//! UDP transport: one serde_json-encoded `Msg` per datagram, the sender identified by its source
//! address. Lossy by design: the replica's fetch retries and frontier syncs recover.
//! A snapshot too big for a datagram goes over a one-shot TCP connection to the same address
//! instead: the sender's id, a newline, then the JSON.
use std::cell::RefCell;
use std::collections::HashSet;
use std::io;
use std::net::SocketAddr;
use std::rc::Rc;
use std::time::Duration;

use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio::time::timeout;

use crate::core::ledger::{valid_payload, Balances};
use crate::core::node::{valid_vote, Action, Msg, Net};
use crate::scheduler::Sim;

pub const MAX_DATAGRAM: usize = 60_000; // under the 65,507-byte UDP payload limit
const MAX_STREAM: u64 = 256 << 20;
const STREAM_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct UdpNet {
    pub me: usize,
    pub sock: Rc<UdpSocket>,
    pub peers: Vec<SocketAddr>,               // index = node id
    pub blocked: Rc<RefCell<HashSet<usize>>>, // partitioned-off peers: nothing sent or accepted
}

impl UdpNet {
    fn send_msg(&self, msg: Msg, dst: usize) {
        let bytes = serde_json::to_vec(&msg).expect("Msg serializes");
        if bytes.len() > MAX_DATAGRAM {
            match msg {
                // a sync batch is a list of independent events: split it until it fits
                Msg::SyncReply(mut evs) if evs.len() > 1 => {
                    let rest = evs.split_off(evs.len() / 2);
                    self.send_msg(Msg::SyncReply(evs), dst);
                    self.send_msg(Msg::SyncReply(rest), dst);
                }
                // lost like a datagram if it fails: the peer asks again and is served again
                Msg::Snapshot(_) => drop(tokio::spawn(send_stream(self.peers[dst], self.me, bytes))),
                _ => eprintln!("rfsa-daemon: dropping {}-byte message to {dst}", bytes.len()),
            }
            return;
        }
        // full socket buffer = a lost packet, which the protocol already tolerates
        let _ = self.sock.try_send_to(&bytes, self.peers[dst]);
    }

    /// Sender index and message of a datagram, or None if it is from a stranger or a blocked peer,
    /// malformed, or carries an event whose id or payload doesn't check out.
    pub fn decode(&self, buf: &[u8], from: SocketAddr, accounts: &Balances) -> Option<(usize, Msg)> {
        let src = self.peers.iter().position(|p| *p == from)?;
        Some((src, self.decode_from(src, buf, accounts)?))
    }

    /// `decode` for a message whose sender is already known: one that came in over a stream.
    pub fn decode_from(&self, src: usize, buf: &[u8], accounts: &Balances) -> Option<Msg> {
        if self.blocked.borrow().contains(&src) {
            return None;
        }
        let msg: Msg = serde_json::from_slice(buf).ok()?;
        let evs = match &msg {
            Msg::Event(e) | Msg::FetchReply(e) => std::slice::from_ref(e),
            Msg::SyncReply(evs) => evs.as_slice(),
            Msg::Snapshot(s) => s.store.as_slice(),
            _ => &[],
        };
        let ok = evs.iter().all(|e| {
            let n = self.peers.len();
            let payload = valid_payload(&e.payload, accounts) || valid_vote(&e.payload, n);
            e.author < n && e.height < 1 << 53 && payload && e.id_matches()
        });
        ok.then_some(msg)
    }
}

async fn send_stream(to: SocketAddr, me: usize, bytes: Vec<u8>) {
    let send = async {
        let mut s = TcpStream::connect(to).await?;
        s.write_all(format!("{me}
").as_bytes()).await?;
        s.write_all(&bytes).await?;
        s.shutdown().await
    };
    match timeout(STREAM_TIMEOUT, send).await {
        Ok(Ok(())) => {}
        Ok(Err(e)) => eprintln!("rfsa-daemon: stream to {to}: {e}"),
        Err(_) => eprintln!("rfsa-daemon: stream to {to}: timed out"),
    }
}

/// Accept stream messages on this node's own address, passing on (sender id, JSON). A sender's
/// claimed id must match the IP it connects from; its port is ephemeral, so that is all TCP gives.
pub async fn listen_streams(peers: Vec<SocketAddr>, me: usize, tx: mpsc::Sender<(usize, Vec<u8>)>) -> io::Result<()> {
    let listener = TcpListener::bind(peers[me]).await?;
    tokio::spawn(async move {
        loop {
            let Ok((s, from)) = listener.accept().await else { continue };
            let (peers, tx) = (peers.clone(), tx.clone());
            tokio::spawn(async move {
                let read = async {
                    let mut r = BufReader::new(s).take(MAX_STREAM);
                    let mut id = String::new();
                    r.read_line(&mut id).await.ok()?;
                    let src: usize = id.trim().parse().ok()?;
                    (peers.get(src)?.ip() == from.ip()).then_some(())?;
                    let mut bytes = Vec::new();
                    r.read_to_end(&mut bytes).await.ok()?;
                    Some((src, bytes))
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
    fn send(&mut self, _sim: &mut Sim<Action>, msg: Msg, _src: usize, dst: usize, _size: usize) {
        if !self.blocked.borrow().contains(&dst) {
            self.send_msg(msg, dst);
        }
    }
}
