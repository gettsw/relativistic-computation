//! UDP transport: one serde_json-encoded `Msg` per datagram, the sender identified by its source
//! address. Lossy by design: the replica's fetch retries and frontier syncs recover.
//! A snapshot too big for a datagram goes over a one-shot TCP connection to the same address
//! instead: the sender's UDP address, a newline, then the JSON.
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

use serde::Deserialize;

use crate::core::node::{valid_vote, Action, Msg, Net, Node, MAX_NODES};
use crate::scheduler::Sim;
use crate::sm::StateMachine;

pub const MAX_DATAGRAM: usize = 60_000; // under the 65,507-byte UDP payload limit
const MAX_STREAM: u64 = 256 << 20;
const STREAM_TIMEOUT: Duration = Duration::from_secs(10);

#[derive(Clone)]
pub struct UdpNet {
    pub sock: Rc<UdpSocket>,
    pub blocked: Rc<RefCell<HashSet<String>>>, // partitioned-off peer addresses: nothing sent or accepted
}

impl UdpNet {
    fn send_msg(&self, msg: Msg, from: &str, to: SocketAddr) {
        let bytes = serde_json::to_vec(&msg).expect("Msg serializes");
        if bytes.len() > MAX_DATAGRAM {
            match msg {
                // a sync batch is a list of independent events: split it until it fits
                Msg::SyncReply(mut evs) if evs.len() > 1 => {
                    let rest = evs.split_off(evs.len() / 2);
                    self.send_msg(Msg::SyncReply(evs), from, to);
                    self.send_msg(Msg::SyncReply(rest), from, to);
                }
                // lost like a datagram if it fails: the peer asks again and is served again
                Msg::Snapshot(_) => drop(tokio::spawn(send_stream(to, from.to_string(), bytes))),
                _ => eprintln!("rfsa-daemon: dropping {}-byte message to {to}", bytes.len()),
            }
            return;
        }
        // full socket buffer = a lost packet, which the protocol already tolerates
        let _ = self.sock.try_send_to(&bytes, to);
    }

    /// The sender's id (None if it isn't a member, as far as `node` knows) and the message, or None
    /// if it is from a blocked peer, malformed, carries an event whose id doesn't check out or whose
    /// payload is neither a vote nor an operation of `S`, or comes from a stranger and is anything
    /// but a hello (or a snapshot, while joining).
    pub fn decode<S: StateMachine>(&self, buf: &[u8], from: SocketAddr, node: &Node<S>) -> Option<(Option<usize>, Msg)> {
        let from = from.to_string();
        if self.blocked.borrow().contains(&from) {
            return None;
        }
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
/// comes from; its port is ephemeral, so that is all TCP gives.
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
