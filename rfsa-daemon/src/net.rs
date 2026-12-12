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
use std::collections::HashSet;
use std::hash::BuildHasher;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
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

/// `bytes` from `from`, behind their tag.
fn seal(key: &PeerKey, from: &str, bytes: &[u8]) -> Vec<u8> {
    [&tagger(key, from, bytes).finalize().into_bytes()[..], bytes].concat()
}

/// The message in `buf` if its tag is right for `from` (checked in constant time).
fn open<'a>(key: &PeerKey, from: &str, buf: &'a [u8]) -> Option<&'a [u8]> {
    let (tag, bytes) = buf.split_at_checked(TAG)?;
    tagger(key, from, bytes).verify_slice(tag).ok()?;
    Some(bytes)
}

#[derive(Clone)]
pub struct UdpNet {
    pub sock: Rc<UdpSocket>,
    pub blocked: Rc<RefCell<HashSet<String>>>, // partitioned-off peer addresses: nothing sent or accepted
    pub loss: Rc<Cell<f64>>,                   // fraction of incoming datagrams dropped (tests)
    pub key: PeerKey,
}

impl UdpNet {
    fn send_msg(&self, msg: Msg, from: &str, to: SocketAddr) {
        let bytes = serde_json::to_vec(&msg).expect("Msg serializes");
        if bytes.len() + TAG > MAX_DATAGRAM {
            match msg {
                // a sync batch is a list of independent events: split it until it fits
                Msg::SyncReply(mut evs) if evs.len() > 1 => {
                    let rest = evs.split_off(evs.len() / 2);
                    self.send_msg(Msg::SyncReply(evs), from, to);
                    self.send_msg(Msg::SyncReply(rest), from, to);
                }
                // lost like a datagram if it fails: the peer asks again and is served again
                Msg::Snapshot(_) => drop(tokio::spawn(send_stream(to, from.to_string(), seal(&self.key, from, &bytes)))),
                _ => eprintln!("rfsa-daemon: dropping {}-byte message to {to}", bytes.len()),
            }
            return;
        }
        // full socket buffer = a lost packet, which the protocol already tolerates
        let _ = self.sock.try_send_to(&seal(&self.key, from, &bytes), to);
    }

    /// The sender's id (None if it isn't a member, as far as `node` knows) and the message, or None
    /// if it is from a blocked peer or lost to `loss`, isn't sealed with the cluster key for `from`, is malformed, carries an event whose id doesn't check out or whose
    /// payload is neither a vote nor an operation of `S`, or comes from a stranger and is anything
    /// but a hello (or a snapshot, while joining).
    pub fn decode<S: StateMachine>(&self, buf: &[u8], from: SocketAddr, node: &Node<S>) -> Option<(Option<usize>, Msg)> {
        let from = from.to_string();
        // RandomState is keyed afresh on every call: a uniform draw without a rand crate
        let lost = self.loss.get() > 0.0 && (RandomState::new().hash_one(()) as f64) < self.loss.get() * u64::MAX as f64;
        if lost || self.blocked.borrow().contains(&from) {
            return None;
        }
        let buf = open(&self.key, &from, buf)?;
        let src = node.peers.iter().position(|p| *p == from);
        let msg: Msg = serde_json::from_slice(buf).ok()?;
        let stranger_ok = matches!(msg, Msg::Hello(_)) || matches!(msg, Msg::Snapshot(_)) && node.joining.is_some();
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
        let sealed = seal(&k, from, msg);
        assert_eq!(open(&k, from, &sealed), Some(&msg[..]));
        assert_eq!(open(&peer_key(b"0123456789abcdeX"), from, &sealed), None, "wrong key");
        assert_eq!(open(&k, "127.0.0.1:7001", &sealed), None, "another member's address");
        assert_eq!(open(&k, from, msg), None, "no tag");
        assert_eq!(open(&k, from, &sealed[..TAG - 1]), None, "short");
        let mut bad = sealed.clone();
        *bad.last_mut().unwrap() ^= 1;
        assert_eq!(open(&k, from, &bad), None, "tampered");
    }

    /// A snapshot too big for a datagram goes over TCP and arrives sealed for its sender.
    #[tokio::test]
    async fn a_big_snapshot_goes_over_tcp() {
        use crate::core::event::CausalEvent;
        use crate::core::node::Snapshot;
        let me: SocketAddr = std::net::TcpListener::bind("127.0.0.1:0").unwrap().local_addr().unwrap();
        let (tx, mut rx) = mpsc::channel(1);
        listen_streams(me, tx).await.unwrap();
        let sock = Rc::new(UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let from = sock.local_addr().unwrap().to_string();
        let net = UdpNet { sock, blocked: Rc::default(), loss: Rc::default(), key: peer_key(b"0123456789abcdef") };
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
        };
        net.send_msg(Msg::Snapshot(Box::new(snap)), &from, me);
        let (got_from, bytes) = timeout(STREAM_TIMEOUT, rx.recv()).await.unwrap().unwrap();
        assert!(bytes.len() > MAX_DATAGRAM && got_from.to_string() == from);
        let Ok(Msg::Snapshot(s)) = serde_json::from_slice(open(&net.key, &from, &bytes).unwrap()) else { panic!() };
        assert_eq!((s.store.len(), s.count), (999, 999));
    }
}
