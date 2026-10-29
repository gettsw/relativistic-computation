//! UDP transport: one serde_json-encoded `Msg` per datagram, the sender identified by its source
//! address. Lossy by design: the replica's fetch retries and frontier syncs recover.
use std::cell::RefCell;
use std::collections::HashSet;
use std::net::SocketAddr;
use std::rc::Rc;

use tokio::net::UdpSocket;

use crate::core::ledger::{valid_payload, Balances};
use crate::core::node::{Action, Msg, Net};
use crate::scheduler::Sim;

pub const MAX_DATAGRAM: usize = 60_000; // under the 65,507-byte UDP payload limit

#[derive(Clone)]
pub struct UdpNet {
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
        if self.blocked.borrow().contains(&src) {
            return None;
        }
        let msg: Msg = serde_json::from_slice(buf).ok()?;
        let evs = match &msg {
            Msg::Event(e) | Msg::FetchReply(e) => std::slice::from_ref(e),
            Msg::SyncReply(evs) => evs.as_slice(),
            _ => &[],
        };
        let ok = evs.iter().all(|e| {
            e.author < self.peers.len() && e.height < 1 << 53 && valid_payload(&e.payload, accounts) && e.id_matches()
        });
        ok.then_some((src, msg))
    }
}

impl Net for UdpNet {
    fn send(&mut self, _sim: &mut Sim<Action>, msg: Msg, _src: usize, dst: usize, _size: usize) {
        if !self.blocked.borrow().contains(&dst) {
            self.send_msg(msg, dst);
        }
    }
}
