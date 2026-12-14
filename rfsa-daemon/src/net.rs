//! UDP transport: one serde_json-encoded `Msg` per datagram, the sender identified by its source
//! address. Lossy by design: the replica's fetch retries and frontier syncs recover.
//! A snapshot too big for a datagram goes over a one-shot TCP connection to the same address
//! instead: the sender's UDP address, a newline, then the sealed JSON.
//! Every message is sealed: a 32-byte HMAC-SHA256 tag under the cluster key (--key-file), over the
//! sender's address and the JSON, then the JSON. Anything without a valid tag is dropped before it
//! is parsed, so only key holders can talk to a node, and a member's message can't be passed off
//! as another's. Not encrypted, and a captured message can be replayed (see README, limits).
use std::cell::{Cell, RefCell};
use std::collections::hash_map::RandomState;
use std::collections::{HashMap, HashSet};
use std::hash::BuildHasher;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio::time::timeout;

use hmac::{Hmac, Mac};
use serde::Deserialize;
use sha2::Sha256;

use crate::core::node::{valid_vote, Action, Msg, Net, Node, MAX_NODES};
use crate::scheduler::Sim;
use crate::sm::StateMachine;

pub const MAX_DATAGRAM: usize = 60_000; // under the 65,507-byte UDP payload limit
const MAX_STREAM: u64 = 256 << 20;
const STREAM_TIMEOUT: Duration = Duration::from_secs(10);
const TAG: usize = 32;
const NONCE_HDR: usize = 16; // boot_id (u64 LE) + pkt_seq (u64 LE)

/// The cluster key, ready to tag messages.
pub type PeerKey = Hmac<Sha256>;

pub fn peer_key(secret: &[u8]) -> PeerKey {
    PeerKey::new_from_slice(secret).expect("HMAC takes any key length")
}

fn tagger(key: &PeerKey, from: &str, bytes: &[u8]) -> PeerKey {
    let mut m = key.clone();
    m.update(from.as_bytes());
    m.update(b"\n"); // an address has no newline: (from, bytes) can't be re-split
    m.update(bytes);
    m
}

/// `bytes` from `from`, behind an HMAC-SHA256 tag and a `(boot_id, pkt_seq)` replay header.
pub fn seal_frame(key: &PeerKey, from: &str, boot_id: u64, pkt_seq: u64, bytes: &[u8]) -> Vec<u8> {
    let mut framed = Vec::with_capacity(NONCE_HDR + bytes.len());
    framed.extend_from_slice(&boot_id.to_le_bytes());
    framed.extend_from_slice(&pkt_seq.to_le_bytes());
    framed.extend_from_slice(bytes);
    let mut out = Vec::with_capacity(TAG + framed.len());
    out.extend_from_slice(&tagger(key, from, &framed).finalize().into_bytes());
    out.extend_from_slice(&framed);
    out
}

/// Verify the HMAC tag for `from` and return `(boot_id, pkt_seq, payload)`.
fn open_frame<'a>(key: &PeerKey, from: &str, buf: &'a [u8]) -> Option<(u64, u64, &'a [u8])> {
    let (tag, framed) = buf.split_at_checked(TAG)?;
    tagger(key, from, framed).verify_slice(tag).ok()?;
    let (hdr, payload) = framed.split_at_checked(NONCE_HDR)?;
    let boot_id = u64::from_le_bytes(hdr[0..8].try_into().ok()?);
    let pkt_seq = u64::from_le_bytes(hdr[8..16].try_into().ok()?);
    Some((boot_id, pkt_seq, payload))
}

#[derive(Default)]
struct ReplayWindow {
    max_seq: u64,
    bits: [u64; 4], // 256-packet sliding window behind max_seq
}

impl ReplayWindow {
    fn check(&mut self, seq: u64) -> bool {
        if seq == 0 {
            return false;
        }
        if seq > self.max_seq {
            let shift = (seq - self.max_seq) as usize;
            if shift >= 256 {
                self.bits = [1, 0, 0, 0];
            } else {
                let word_shift = shift / 64;
                let bit_shift = shift % 64;
                let mut next = [0u64; 4];
                for i in 0..4 {
                    if i + word_shift < 4 {
                        next[i + word_shift] |= self.bits[i] << bit_shift;
                    }
                    if bit_shift > 0 && i + word_shift + 1 < 4 {
                        next[i + word_shift + 1] |= self.bits[i] >> (64 - bit_shift);
                    }
                }
                next[0] |= 1;
                self.bits = next;
            }
            self.max_seq = seq;
            return true;
        }
        let diff = (self.max_seq - seq) as usize;
        if diff >= 256 {
            return false;
        }
        let w = diff / 64;
        let b = diff % 64;
        if (self.bits[w] & (1u64 << b)) != 0 {
            return false;
        }
        self.bits[w] |= 1u64 << b;
        true
    }
}

#[derive(Default)]
pub struct ReplayGuard {
    // Keep current and previous (boot_id, window) per peer so a restart doesn't let a single
    // straggler packet flip the active boot_id back.
    peers: HashMap<String, Vec<(u64, ReplayWindow)>>,
}

impl ReplayGuard {
    fn accept(&mut self, from: &str, boot_id: u64, seq: u64) -> bool {
        if boot_id == 0 || seq == 0 {
            return false;
        }
        let entries = self.peers.entry(from.to_string()).or_default();
        if let Some((_, w)) = entries.iter_mut().find(|(b, _)| *b == boot_id) {
            return w.check(seq);
        }
        let mut w = ReplayWindow::default();
        if !w.check(seq) {
            return false;
        }
        entries.push((boot_id, w));
        if entries.len() > 2 {
            entries.remove(0);
        }
        true
    }
}

#[derive(Clone)]
pub struct UdpNet {
    pub sock: Arc<UdpSocket>,
    pub blocked: Rc<RefCell<HashSet<String>>>, // partitioned-off peer addresses: nothing sent or accepted
    pub loss: Rc<Cell<f64>>,                   // fraction of incoming datagrams dropped (tests)
    pub delay_ms: Rc<Cell<(f64, f64)>>,        // (base, exp_jitter) ms delay on outgoing datagrams (tests)
    pub key: PeerKey,
    pub boot_id: u64,
    pub tx_seq: Rc<RefCell<HashMap<SocketAddr, u64>>>,
    pub replay: Rc<RefCell<ReplayGuard>>,
}

impl UdpNet {
    pub fn new(sock: Arc<UdpSocket>, key: PeerKey) -> Self {
        UdpNet {
            sock,
            blocked: Rc::default(),
            loss: Rc::default(),
            delay_ms: Rc::default(),
            key,
            boot_id: RandomState::new().hash_one(0x7266_7361u64) | 1,
            tx_seq: Rc::default(),
            replay: Rc::default(),
        }
    }

    fn next_seq(&self, to: SocketAddr) -> u64 {
        let mut map = self.tx_seq.borrow_mut();
        let e = map.entry(to).or_insert(0);
        *e += 1;
        *e
    }

    fn send_msg(&self, msg: Msg, from: &str, to: SocketAddr) {
        let bytes = serde_json::to_vec(&msg).expect("Msg serializes");
        if bytes.len() + TAG + NONCE_HDR > MAX_DATAGRAM {
            match msg {
                // a sync batch is a list of independent events: split it until it fits
                Msg::SyncReply(mut evs) if evs.len() > 1 => {
                    let rest = evs.split_off(evs.len() / 2);
                    self.send_msg(Msg::SyncReply(evs), from, to);
                    self.send_msg(Msg::SyncReply(rest), from, to);
                }
                // lost like a datagram if it fails: the peer asks again and is served again
                Msg::Snapshot(_) => {
                    let seq = self.next_seq(to);
                    drop(tokio::spawn(send_stream(to, from.to_string(), seal_frame(&self.key, from, self.boot_id, seq, &bytes))));
                }
                _ => eprintln!("rfsa-daemon: dropping {}-byte message to {to}", bytes.len()),
            }
            return;
        }
        // full socket buffer = a lost packet, which the protocol already tolerates
        let seq = self.next_seq(to);
        let sealed = seal_frame(&self.key, from, self.boot_id, seq, &bytes);
        let (base, jit) = self.delay_ms.get();
        if base > 0.0 || jit > 0.0 {
            let u = (RandomState::new().hash_one(()) as f64) / (u64::MAX as f64);
            let extra = if jit > 0.0 { -jit * (1.0 - u.min(0.9999)).ln() } else { 0.0 };
            let d = (base + extra).min(500.0);
            let sock = self.sock.clone();
            tokio::spawn(async move {
                tokio::time::sleep(Duration::from_secs_f64(d / 1000.0)).await;
                let _ = sock.try_send_to(&sealed, to);
            });
        } else {
            let _ = self.sock.try_send_to(&sealed, to);
        }
    }

    /// The sender's id (None if it isn't a member, as far as `node` knows) and the message, or None
    /// if it is from a blocked peer or lost to `loss`, isn't sealed with the cluster key for `from`, fails replay checks, is malformed, carries an event whose id doesn't check out or whose
    /// payload is neither a vote nor an operation of `S`, or comes from a stranger and is anything
    /// but a hello (or a snapshot, while joining).
    pub fn decode<S: StateMachine>(&self, buf: &[u8], from: SocketAddr, node: &Node<S>) -> Option<(Option<usize>, Msg)> {
        let from = from.to_string();
        // RandomState is keyed afresh on every call: a uniform draw without a rand crate
        let lost = self.loss.get() > 0.0 && (RandomState::new().hash_one(()) as f64) < self.loss.get() * u64::MAX as f64;
        if lost || self.blocked.borrow().contains(&from) {
            return None;
        }
        let (boot_id, seq, buf) = open_frame(&self.key, &from, buf)?;
        if !self.replay.borrow_mut().accept(&from, boot_id, seq) {
            return None;
        }
        let src = node.peers.iter().position(|p| *p == from);
        let msg: Msg = serde_json::from_slice(buf).ok()?;
        let stranger_ok = matches!(msg, Msg::Hello(_) | Msg::XShardAck(_))
            || matches!(&msg, Msg::XShardCredit { from: claimed, payload, .. } if claimed == &from && S::Operation::deserialize(payload).is_ok())
            || matches!(msg, Msg::Snapshot(_)) && node.joining.is_some();
        if src.is_none() && !stranger_ok {
            return None;
        }
        let evs = match &msg {
            Msg::Event(e) | Msg::FetchReply(e) => std::slice::from_ref(e),
            Msg::SyncReply(evs) => evs.as_slice(),
            Msg::Snapshot(s) => s.store.as_slice(),
            _ => &[],
        };
        let ok = evs.iter().all(|e| {
            let p = &e.payload;
            let payload = if p["op"] == "evict" { valid_vote(p) } else { S::Operation::deserialize(p).is_ok() };
            e.author < MAX_NODES && e.height < 1 << 53 && payload && e.id_matches()
        });
        ok.then_some((src, msg))
    }
}

async fn send_stream(to: SocketAddr, from: String, bytes: Vec<u8>) {
    let send = async {
        let mut s = TcpStream::connect(to).await?;
        s.write_all(format!("{from}\n").as_bytes()).await?;
        s.write_all(&bytes).await?;
        s.shutdown().await
    };
    match timeout(STREAM_TIMEOUT, send).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => eprintln!("rfsa-daemon: stream to {to}: {e}"),
        Err(_) => eprintln!("rfsa-daemon: stream to {to}: timed out"),
    }
}

/// Accept stream messages on this node's own address, passing on (sender's UDP address, JSON) to
/// be decoded like a datagram from there. The claimed address must have the IP the connection
/// comes from; its port is ephemeral, so that is all TCP gives. The tag covers the claim.
pub async fn listen_streams(me: SocketAddr, tx: mpsc::Sender<(SocketAddr, Vec<u8>)>) -> io::Result<()> {
    let listener = TcpListener::bind(me).await?;
    tokio::spawn(async move {
        loop {
            let Ok((s, conn)) = listener.accept().await else { continue };
            let tx = tx.clone();
            tokio::spawn(async move {
                let read = async {
                    let mut r = BufReader::new(s).take(MAX_STREAM);
                    let mut line = String::new();
                    r.read_line(&mut line).await.ok()?;
                    let from: SocketAddr = line.trim().parse().ok()?;
                    (from.ip() == conn.ip()).then_some(())?;
                    let mut bytes = Vec::new();
                    r.read_to_end(&mut bytes).await.ok()?;
                    Some((from, bytes))
                };
                if let Ok(Some(m)) = timeout(STREAM_TIMEOUT, read).await {
                    let _ = tx.send(m).await;
                }
            });
        }
    });
    Ok(())
}

impl Net for UdpNet {
    fn send(&mut self, _sim: &mut Sim<Action>, msg: Msg, _src: Option<usize>, from: &str, to: &str, _size: usize) {
        if self.blocked.borrow().contains(to) {
            return;
        }
        match to.parse() {
            Ok(addr) => self.send_msg(msg, from, addr),
            Err(_) => eprintln!("rfsa-daemon: bad peer address {to:?}"),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_a_valid_tag_for_the_sender_opens() {
        let (k, from, msg) = (peer_key(b"0123456789abcdef"), "127.0.0.1:7000", br#"{"Hello":"x"}"#);
        let sealed = seal_frame(&k, from, 42, 1, msg);
        assert_eq!(open_frame(&k, from, &sealed), Some((42, 1, &msg[..])));
        assert_eq!(open_frame(&peer_key(b"0123456789abcdeX"), from, &sealed), None, "wrong key");
        assert_eq!(open_frame(&k, "127.0.0.1:7001", &sealed), None, "another member's address");
        assert_eq!(open_frame(&k, from, msg), None, "no tag");
        assert_eq!(open_frame(&k, from, &sealed[..TAG - 1]), None, "short");
        let mut bad = sealed.clone();
        *bad.last_mut().unwrap() ^= 1;
        assert_eq!(open_frame(&k, from, &bad), None, "tampered");
    }

    #[test]
    fn replay_guard_drops_duplicates_and_stale_packets() {
        let mut g = ReplayGuard::default();
        let p = "127.0.0.1:7000";
        assert!(g.accept(p, 10, 1));
        assert!(g.accept(p, 10, 3));
        assert!(g.accept(p, 10, 2), "reordered within 256 window must pass");
        assert!(!g.accept(p, 10, 2), "replayed seq 2 must be dropped");
        assert!(!g.accept(p, 10, 3), "replayed seq 3 must be dropped");
        assert!(g.accept(p, 10, 300));
        assert!(!g.accept(p, 10, 40), "stale outside 256 window must be dropped");
        assert!(g.accept(p, 11, 1), "fresh boot_id after restart must reset cleanly");
    }

    /// A snapshot too big for a datagram goes over TCP and arrives sealed for its sender.
    #[tokio::test]
    async fn a_big_snapshot_goes_over_tcp() {
        use crate::core::event::CausalEvent;
        use crate::core::node::Snapshot;
        let me: SocketAddr = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        listen_streams(me, tx).await.unwrap();
        let sock = Arc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let from = sock.local_addr().unwrap().to_string();
        let net = UdpNet::new(sock, peer_key(b"0123456789abcdef"));
        let ev = |k: u64| CausalEvent::new(0, k, k, vec![], serde_json::json!({"op": "deposit", "acct": "a", "amt": k}));
        let store: Vec<CausalEvent> = (1..1000).map(ev).collect();
        let snap = Snapshot {
            epoch: 0,
            out: Default::default(),
            peers: vec![],
            void: Default::default(),
            base: vec![],
            folded: None,
            fseq: Default::default(),
            store,
            count: 999,
            tips: vec![],
            max_h: 999,
            top: Default::default(),
            calm_folded: Default::default(),
            seen_tx: Default::default(),
            acked_xshard: Default::default(),
            cluster_id: String::new(),
            next_xseq: 0,
            xshard_tx_seq: Default::default(),
            acked_base: 0,
            seen_tx_seq: Default::default(),
            xshard_floor: Default::default(),
        };
        net.send_msg(Msg::Snapshot(Box::new(snap)), &from, me);
        let (got_from, bytes) = timeout(STREAM_TIMEOUT, rx.recv()).await.unwrap().unwrap();
        assert!(bytes.len() > MAX_DATAGRAM && got_from.to_string() == from);
        let (_, _, payload) = open_frame(&net.key, &from, &bytes).unwrap();
        let Ok(Msg::Snapshot(s)) = serde_json::from_slice(payload) else { panic!() };
        assert_eq!((s.store.len(), s.count), (999, 999));
    }
}
