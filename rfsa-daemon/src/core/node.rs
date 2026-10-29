//! Reference replica: content-addressed causal DAG, local frontiers, pull-based sync.
//! Line-for-line port of rfsa_sim/core/node.py; see its docstring for the protocol.
use std::collections::{BTreeMap, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::event::{CausalEvent, HASH};
use super::ledger::{Balances, Ledger};
use super::prune::is_stable;
use crate::scheduler::Sim;

#[derive(Serialize, Deserialize)]
pub enum Msg {
    Event(CausalEvent),
    FetchReply(CausalEvent),
    Frontier(Vec<String>),
    Fetch(String),
    Sync(Vec<String>),
    SyncReply(Vec<CausalEvent>),
}

impl Msg {
    pub fn kind(&self) -> &'static str {
        match self {
            Msg::Event(_) => "event",
            Msg::FetchReply(_) => "fetch_reply",
            Msg::Frontier(_) => "frontier",
            Msg::Fetch(_) => "fetch",
            Msg::Sync(_) => "sync",
            Msg::SyncReply(_) => "sync_reply",
        }
    }
}

pub enum Action {
    Advertise(usize),
    Compact(usize),
    Emit(usize, Value),
    Deliver { src: usize, dst: usize, msg: Msg },
    Fetch { node: usize, pid: String, target: usize },
    Sync { node: usize, src: usize, tips: Vec<String> },
}

impl Action {
    /// The node this action runs on.
    pub fn node(&self) -> usize {
        match self {
            Action::Advertise(i) | Action::Compact(i) | Action::Emit(i, _) => *i,
            Action::Deliver { dst, .. } => *dst,
            Action::Fetch { node, .. } | Action::Sync { node, .. } => *node,
        }
    }
}

/// Transport. An implementation either schedules `Action::Deliver` on `sim` or drops the message.
pub trait Net {
    fn send(&mut self, sim: &mut Sim<Action>, msg: Msg, src: usize, dst: usize, size: usize);
}

#[derive(Default)]
pub struct Stats {
    pub counters: BTreeMap<String, u64>, // created on first increment, like Python's defaultdict
    pub parents: Vec<usize>,
    pub attempts: Vec<u32>,
    pub fold_lag_h: Vec<u64>,
}

impl Stats {
    fn inc(&mut self, k: &str, by: u64) {
        *self.counters.entry(k.to_string()).or_default() += by;
    }
}

/// What the nodes share: event loop, transport, timing, delivery hook, counters.
pub struct Ctx {
    pub sim: Sim<Action>,
    pub net: Box<dyn Net>,
    pub stats: Stats,
    pub hook: Box<dyn FnMut(usize, &CausalEvent)>, // (node index, event) on every delivery
    pub n: usize,
    pub fetch_after: f64,
    pub rtx: f64,
    pub hb: f64,
}

impl Ctx {
    fn send(&mut self, src: usize, dst: usize, msg: Msg, size: usize) {
        self.net.send(&mut self.sim, msg, src, dst, size);
    }
}

pub struct Cluster {
    pub nodes: Vec<Node>,
    pub cx: Ctx,
}

impl Cluster {
    pub fn new(cx: Ctx, accounts: &Balances) -> Self {
        let nodes = (0..cx.n).map(|i| Node::new(i, cx.n, accounts.clone())).collect();
        Cluster { nodes, cx }
    }

    /// offsets[i] = (first advert, first compaction) delay; then every hb / 50 ms.
    pub fn start(&mut self, offsets: &[(f64, f64)]) {
        for (i, &(adv, cmp)) in offsets.iter().enumerate() {
            self.cx.sim.at(adv, Action::Advertise(i));
            self.cx.sim.at(cmp, Action::Compact(i));
        }
    }

    pub fn run(&mut self, until: f64) {
        while let Some(a) = self.cx.sim.next(until) {
            self.nodes[a.node()].handle(a, &mut self.cx);
        }
        self.cx.sim.t = until;
    }
}

fn never_synced() -> f64 {
    -1e9
}

#[derive(Serialize, Deserialize)]
pub struct Node {
    pub i: usize,
    pub n: usize,
    pub store: HashMap<String, (u64, CausalEvent)>, // id -> (insertion no., event) until stable
    stored: u64,
    pub delivered: HashSet<String>,
    pub pending: HashMap<String, CausalEvent>,
    waiting: HashMap<String, Vec<String>>, // missing parent id -> waiting child ids
    requested: HashMap<String, u32>,       // missing id -> fetch attempts so far
    #[serde(skip, default = "never_synced")] // sim time restarts with the process
    last_sync: f64,
    pub tips: Vec<(String, u64)>, // the local frontier, in insertion order (it goes on the wire)
    pub max_h: u64,
    seq: u64,
    pub known: Vec<HashSet<String>>, // known[j]: unstable ids j is known to hold
    pub ledger: Ledger,
}

impl Node {
    pub fn new(i: usize, n: usize, accounts: Balances) -> Self {
        Node {
            i,
            n,
            store: HashMap::new(),
            stored: 0,
            delivered: HashSet::new(),
            pending: HashMap::new(),
            waiting: HashMap::new(),
            requested: HashMap::new(),
            last_sync: never_synced(),
            tips: Vec::new(),
            max_h: 0,
            seq: 0,
            known: vec![HashSet::new(); n],
            ledger: Ledger::new(accounts),
        }
    }

    fn tip_ids(&self) -> Vec<String> {
        self.tips.iter().map(|(id, _)| id.clone()).collect()
    }

    /// Run one scheduled action addressed to this node; timers reschedule themselves.
    pub fn handle(&mut self, a: Action, cx: &mut Ctx) {
        match a {
            Action::Advertise(i) => {
                self.advertise(cx);
                cx.sim.at(cx.hb, Action::Advertise(i));
            }
            Action::Compact(i) => {
                self.compact(cx);
                cx.sim.at(50.0, Action::Compact(i));
            }
            Action::Emit(_, payload) => {
                self.emit(payload, cx);
            }
            Action::Deliver { src, msg, .. } => self.on_msg(src, msg, cx),
            Action::Fetch { pid, target, .. } => self.fetch(pid, target, cx),
            Action::Sync { src, tips, .. } => self.sync(src, tips, cx),
        }
    }

    /// After loading from disk: fetch timers did not survive, so re-arm one per outstanding fetch.
    pub fn resume(&self, cx: &mut Ctx) {
        for pid in self.requested.keys() {
            let target = (self.i + 1) % self.n;
            cx.sim.at(cx.fetch_after, Action::Fetch { node: self.i, pid: pid.clone(), target });
        }
    }

    /// Replay one event from a durable log after a restart, in original delivery order. Skips
    /// what is already delivered (the log may overlap the checkpoint) and, defensively, anything
    /// whose parents are unknown: peers resend it. Keeps `seq` ahead of this node's own events.
    pub fn restore(&mut self, ev: CausalEvent, cx: &mut Ctx) {
        if ev.author == self.i {
            self.seq = self.seq.max(ev.seq);
        }
        if !self.delivered.contains(&ev.id) && ev.parents.iter().all(|p| self.delivered.contains(p)) {
            self.deliver(ev, cx);
        }
    }

    // --- sending
    pub fn emit(&mut self, payload: Value, cx: &mut Ctx) -> String {
        self.seq += 1;
        let mut parents = self.tip_ids();
        parents.sort();
        let height = 1 + self.tips.iter().map(|t| t.1).max().unwrap_or(0);
        let ev = CausalEvent::new(self.i, self.seq, height, parents, payload);
        cx.stats.parents.push(ev.parents.len());
        self.deliver(ev.clone(), cx);
        for j in (0..self.n).filter(|&j| j != self.i) {
            cx.send(self.i, j, Msg::Event(ev.clone()), ev.size());
        }
        ev.id
    }

    pub fn advertise(&mut self, cx: &mut Ctx) {
        let tips = self.tip_ids();
        for j in (0..self.n).filter(|&j| j != self.i) {
            cx.send(self.i, j, Msg::Frontier(tips.clone()), HASH * tips.len() + 8);
        }
    }

    // --- receiving
    pub fn on_msg(&mut self, src: usize, msg: Msg, cx: &mut Ctx) {
        match msg {
            Msg::Event(ev) => self.on_event(ev, src, "event", cx),
            Msg::FetchReply(ev) => self.on_event(ev, src, "fetch_reply", cx),
            Msg::Frontier(tips) => self.on_frontier(tips, src, cx),
            Msg::Fetch(pid) => self.on_fetch(&pid, src, cx),
            Msg::Sync(tips) => self.on_sync(&tips, src, cx),
            Msg::SyncReply(evs) => {
                for ev in evs {
                    self.on_event(ev, src, "sync_reply", cx);
                }
            }
        }
    }

    fn on_event(&mut self, ev: CausalEvent, src: usize, kind: &str, cx: &mut Ctx) {
        if self.delivered.contains(&ev.id) || self.pending.contains_key(&ev.id) {
            cx.stats.inc(&format!("dup_{kind}"), 1);
            return;
        }
        if let Some(a) = self.requested.remove(&ev.id) {
            cx.stats.attempts.push(a);
        }
        let missing: Vec<String> = ev.parents.iter().filter(|p| !self.delivered.contains(*p)).cloned().collect();
        if missing.is_empty() {
            self.deliver(ev, cx);
            return;
        }
        let id = ev.id.clone();
        self.pending.insert(id.clone(), ev);
        for p in missing {
            self.waiting.entry(p.clone()).or_default().push(id.clone());
            self.want(p, src, cx);
        }
    }

    fn want(&mut self, pid: String, src: usize, cx: &mut Ctx) {
        if self.delivered.contains(&pid) || self.pending.contains_key(&pid) || self.requested.contains_key(&pid) {
            return;
        }
        self.requested.insert(pid.clone(), 0);
        cx.sim.at(cx.fetch_after, Action::Fetch { node: self.i, pid, target: src });
    }

    pub fn fetch(&mut self, pid: String, target: usize, cx: &mut Ctx) {
        let Some(a) = self.requested.get_mut(&pid) else { return }; // arrived meanwhile
        *a += 1;
        cx.stats.inc("fetch_requests", 1);
        cx.send(self.i, target, Msg::Fetch(pid.clone()), HASH + 8);
        let mut nxt = (target + 1) % self.n;
        if nxt == self.i {
            nxt = (nxt + 1) % self.n;
        }
        cx.sim.at(cx.rtx, Action::Fetch { node: self.i, pid, target: nxt });
    }

    fn on_fetch(&mut self, pid: &str, src: usize, cx: &mut Ctx) {
        match self.store.get(pid) {
            Some((_, ev)) => cx.send(self.i, src, Msg::FetchReply(ev.clone()), ev.size()),
            None => cx.stats.inc("fetch_miss", 1),
        }
    }

    fn on_frontier(&mut self, tips: Vec<String>, src: usize, cx: &mut Ctx) {
        if tips.iter().any(|t| !self.delivered.contains(t)) {
            cx.sim.at(cx.fetch_after, Action::Sync { node: self.i, src, tips });
            return; // walk only once every advertised tip is delivered here
        }
        let mut stack = tips;
        while let Some(x) = stack.pop() {
            // already known, or already stable and folded
            if self.known[src].contains(&x) || !self.ledger.live.contains_key(&x) {
                continue;
            }
            stack.extend(self.store[&x].1.parents.iter().cloned());
            self.known[src].insert(x);
        }
    }

    pub fn sync(&mut self, src: usize, tips: Vec<String>, cx: &mut Ctx) {
        if tips.iter().all(|t| self.delivered.contains(t)) || cx.sim.t - self.last_sync < cx.rtx {
            return; // gap closed, or this node synced recently (one sync per node per window)
        }
        self.last_sync = cx.sim.t;
        cx.stats.inc("syncs", 1);
        let mine = self.tip_ids();
        let size = HASH * mine.len() + 8;
        cx.send(self.i, src, Msg::Sync(mine), size);
    }

    /// Reply with every stored event outside the closure of the requester's tips, by height.
    fn on_sync(&mut self, tips: &[String], src: usize, cx: &mut Ctx) {
        let mut have = HashSet::new();
        let mut stack: Vec<&String> = tips.iter().filter(|t| self.store.contains_key(*t)).collect();
        while let Some(x) = stack.pop() {
            if !have.insert(x) {
                continue;
            }
            if let Some((_, ev)) = self.store.get(x) {
                stack.extend(ev.parents.iter());
            }
        }
        // Python sorts the insertion-ordered store stably by height: ties keep insertion order
        let mut batch: Vec<&(u64, CausalEvent)> = self.store.values().filter(|(_, e)| !have.contains(&e.id)).collect();
        batch.sort_by_key(|(no, e)| (e.height, *no));
        let batch: Vec<CausalEvent> = batch.into_iter().map(|(_, e)| e.clone()).collect();
        cx.stats.inc("sync_events", batch.len() as u64);
        if !batch.is_empty() {
            let size = batch.iter().map(CausalEvent::size).sum();
            cx.send(self.i, src, Msg::SyncReply(batch), size);
        }
    }

    fn deliver(&mut self, ev: CausalEvent, cx: &mut Ctx) {
        let mut work = vec![ev];
        while let Some(ev) = work.pop() {
            self.delivered.insert(ev.id.clone());
            self.tips.retain(|(id, _)| !ev.parents.contains(id));
            self.tips.push((ev.id.clone(), ev.height));
            self.max_h = self.max_h.max(ev.height);
            self.ledger.add(&ev);
            (cx.hook)(self.i, &ev);
            for c in self.waiting.remove(&ev.id).unwrap_or_default() {
                let ready = self.pending.get(&c).is_some_and(|ch| ch.parents.iter().all(|q| self.delivered.contains(q)));
                if ready {
                    work.push(self.pending.remove(&c).unwrap());
                }
            }
            self.stored += 1;
            self.store.insert(ev.id.clone(), (self.stored, ev));
        }
    }

    // --- housekeeping
    /// Fold the longest stable canonical prefix; folded events leave the store.
    pub fn compact(&mut self, cx: &mut Ctx) {
        for (h, _, eid, ..) in self.ledger.sorted_live() {
            if !is_stable(&eid, &self.known, self.i) {
                break;
            }
            self.ledger.fold(&eid);
            cx.stats.fold_lag_h.push(self.max_h - h); // how far behind the frontier
            for k in &mut self.known {
                k.remove(&eid);
            }
            self.store.remove(&eid);
        }
    }

    pub fn balances(&self) -> Balances {
        self.ledger.balances()
    }
}
