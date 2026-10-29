//! Reference replica: content-addressed causal DAG, local frontiers, pull-based sync.
//! Line-for-line port of rfsa_sim/core/node.py; see its docstring for the protocol.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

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
    Snapshot(Box<Snapshot>),
}

/// (lo, hi, epoch): an author's seqs lo < s < hi are no-ops; hi is None until it votes back in.
pub type Gap = (u64, Option<u64>, u64);

/// What an evicted node needs to rejoin: a member's whole replicated state.
#[derive(Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub epoch: u64,
    pub out: BTreeSet<usize>,
    pub void: BTreeMap<usize, Vec<Gap>>,
    pub base: Balances,
    pub store: Vec<CausalEvent>, // in insertion order
    pub delivered: Vec<String>,
    pub tips: Vec<(String, u64)>,
    pub max_h: u64,
    pub top: BTreeMap<usize, u64>,
}

pub fn quorum(n: usize) -> usize {
    n / 2 + 1 // any two quorums share a node
}

/// A peer's membership vote: {"op": "evict", "epoch": k, "out": [[node, seq], ...]}, nodes < n.
pub fn valid_vote(p: &Value, n: usize) -> bool {
    let pair = |x: &Value| x[0].as_u64().is_some_and(|j| j < n as u64) && x[1].is_u64();
    p["op"] == "evict" && p["epoch"].is_u64() && p["out"].as_array().is_some_and(|o| o.iter().all(pair))
}

/// A vote's out-set, each evicted node with the highest seq the voter had from it.
fn vote_out(ev: &CausalEvent) -> BTreeMap<usize, u64> {
    let pairs = ev.payload["out"].as_array().into_iter().flatten();
    pairs.filter_map(|x| Some((x[0].as_u64()? as usize, x[1].as_u64()?))).collect()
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
            Msg::Snapshot(_) => "snapshot",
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
    pub t_evict: Option<f64>, // None: never evict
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
    #[serde(default)]
    top: BTreeMap<usize, u64>, // highest seq delivered from each author
    #[serde(skip)] // 0 = process start, like last_sync
    heard: BTreeMap<usize, f64>, // when each peer was last heard from
    #[serde(default)]
    pub epoch: u64, // membership changes decided so far
    #[serde(default)]
    pub out: BTreeSet<usize>, // evicted nodes
    #[serde(default)]
    votes: BTreeMap<u64, BTreeMap<usize, CausalEvent>>, // epoch -> voter -> vote event
    #[serde(default)]
    my_vote: Option<BTreeSet<usize>>, // out-set this node voted for in the current epoch
    #[serde(default)]
    pinned: BTreeSet<usize>, // evicted peers sent a snapshot: hold their events until they're back
    #[serde(skip)]
    served: BTreeMap<usize, f64>, // when each was last sent one
    #[serde(default)]
    void: BTreeMap<usize, Vec<Gap>>,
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
            top: BTreeMap::new(),
            heard: BTreeMap::new(),
            epoch: 0,
            out: BTreeSet::new(),
            votes: BTreeMap::new(),
            my_vote: None,
            pinned: BTreeSet::new(),
            served: BTreeMap::new(),
            void: BTreeMap::new(),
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
        self.check_members(cx);
    }

    // --- membership
    /// Vote out peers silent for longer than t_evict, if enough members remain to decide it.
    fn check_members(&mut self, cx: &mut Ctx) {
        let Some(t_evict) = cx.t_evict else { return };
        if self.my_vote.is_some() || self.out.contains(&self.i) {
            return;
        }
        let mut out = self.out.clone();
        out.extend((0..self.n).filter(|&j| j != self.i && cx.sim.t - self.heard(j) > t_evict));
        if out != self.out && self.n - out.len() >= quorum(self.n) {
            self.vote(out, cx);
        }
    }

    fn heard(&self, j: usize) -> f64 {
        self.heard.get(&j).copied().unwrap_or(0.0)
    }

    fn vote(&mut self, out: BTreeSet<usize>, cx: &mut Ctx) {
        let pairs: Vec<Value> = out.iter().map(|&j| json!([j, self.top.get(&j).copied().unwrap_or(0)])).collect();
        self.my_vote = Some(out);
        self.emit(json!({"op": "evict", "epoch": self.epoch, "out": pairs}), cx);
    }

    /// Apply each decided membership change in epoch order; second a peer asking back in.
    fn tally(&mut self, cx: &mut Ctx) {
        loop {
            let vs = self.votes.get(&self.epoch).cloned().unwrap_or_default();
            let outs: BTreeMap<usize, BTreeSet<usize>> =
                vs.iter().map(|(&v, ev)| (v, vote_out(ev).into_keys().collect())).collect();
            let won = outs.values().find(|o| {
                self.n.saturating_sub(o.len()) >= quorum(self.n)
                    && (0..self.n).filter(|j| !o.contains(j)).all(|j| outs.get(&j) == Some(*o))
            });
            if let Some(o) = won.cloned() {
                self.decide(o, &vs);
                continue;
            }
            let back = outs.iter().find(|(v, o)| {
                let mut rest = self.out.clone();
                rest.remove(v);
                self.out.contains(v) && **o == rest
            });
            if let Some((_, o)) = back.filter(|_| self.my_vote.is_none() && !self.out.contains(&self.i)) {
                self.vote(o.clone(), cx);
                continue;
            }
            return;
        }
    }

    fn decide(&mut self, out: BTreeSet<usize>, vs: &BTreeMap<usize, CausalEvent>) {
        for &j in out.difference(&self.out) {
            // only what every voter had seen from j still counts
            let cut = (0..self.n).filter(|v| !out.contains(v)).map(|v| vote_out(&vs[&v])[&j]).min().unwrap();
            self.void.entry(j).or_default().push((cut, None, self.epoch));
            let ids: Vec<String> = (self.ledger.live.iter())
                .filter(|(eid, e)| e.1 == j && self.store[*eid].1.seq > cut)
                .map(|(eid, _)| eid.clone())
                .collect();
            for eid in ids {
                self.ledger.void(&eid);
            }
        }
        self.votes.remove(&self.epoch);
        self.out = out;
        self.epoch += 1;
        self.my_vote = None;
        self.pinned.clear();
    }

    fn is_void(&self, ev: &CausalEvent) -> bool {
        let gaps = self.void.get(&ev.author).into_iter().flatten();
        gaps.into_iter().any(|&(lo, hi, _)| lo < ev.seq && hi.is_none_or(|h| ev.seq < h))
    }

    /// Send an evicted peer this node's state to rejoin from; hold its events until it is back.
    fn serve(&mut self, j: usize, cx: &mut Ctx) {
        self.served.insert(j, cx.sim.t);
        self.pinned.insert(j);
        cx.stats.inc("snapshots", 1);
        let mut store: Vec<&(u64, CausalEvent)> = self.store.values().collect();
        store.sort_by_key(|(no, _)| *no);
        let mut delivered: Vec<String> = self.delivered.iter().cloned().collect();
        delivered.sort();
        let snap = Snapshot {
            epoch: self.epoch,
            out: self.out.clone(),
            void: self.void.clone(),
            base: self.ledger.base.clone(),
            store: store.into_iter().map(|(_, e)| e.clone()).collect(),
            delivered,
            tips: self.tips.clone(),
            max_h: self.max_h,
            top: self.top.clone(),
        };
        let size = snap.store.iter().map(CausalEvent::size).sum::<usize>()
            + HASH * snap.delivered.len()
            + 16 * snap.base.len()
            + 8;
        cx.send(self.i, j, Msg::Snapshot(Box::new(snap)), size);
    }

    /// Evicted: replace local state with a member's, then vote this node back in.
    fn on_snapshot(&mut self, snap: Snapshot, cx: &mut Ctx) {
        if !snap.out.contains(&self.i)
            || snap.epoch < self.epoch
            || (self.out.contains(&self.i) && self.my_vote.is_some())
        {
            return;
        }
        cx.stats.inc("installs", 1);
        self.epoch = snap.epoch;
        self.out = snap.out;
        self.void = snap.void;
        self.ledger = Ledger::new(snap.base);
        self.store.clear();
        self.votes.clear();
        self.stored = 0;
        for ev in snap.store {
            self.ledger.add(&ev);
            if self.is_void(&ev) {
                self.ledger.void(&ev.id);
            }
            if ev.payload["op"] == "evict" {
                let k = ev.payload["epoch"].as_u64().unwrap_or(0);
                self.votes.entry(k).or_default().insert(ev.author, ev.clone());
            }
            self.stored += 1;
            self.store.insert(ev.id.clone(), (self.stored, ev));
        }
        self.delivered = snap.delivered.into_iter().collect();
        self.tips = snap.tips;
        self.max_h = snap.max_h;
        self.top = snap.top;
        self.pending.clear();
        self.waiting.clear();
        self.requested.clear();
        self.known = vec![HashSet::new(); self.n];
        self.my_vote = None;
        self.pinned.clear();
        self.heard = (0..self.n).map(|j| (j, cx.sim.t)).collect();
        let back = self.out.iter().copied().filter(|&j| j != self.i).collect();
        self.vote(back, cx);
    }

    // --- receiving
    pub fn on_msg(&mut self, src: usize, msg: Msg, cx: &mut Ctx) {
        self.heard.insert(src, cx.sim.t);
        let asked_back = self.votes.get(&self.epoch).is_some_and(|v| v.contains_key(&src));
        let since = cx.sim.t - self.served.get(&src).copied().unwrap_or(-1e9);
        if self.out.contains(&src) && !asked_back && since >= cx.rtx {
            self.serve(src, cx); // evicted and not yet asking back in
        }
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
            Msg::Snapshot(snap) => self.on_snapshot(*snap, cx),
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
            let top = self.top.entry(ev.author).or_default();
            *top = (*top).max(ev.seq);
            self.ledger.add(&ev);
            if ev.payload["op"] == "evict" {
                let k = ev.payload["epoch"].as_u64().unwrap_or(0);
                self.votes.entry(k).or_default().insert(ev.author, ev.clone());
                for g in self.void.get_mut(&ev.author).into_iter().flatten() {
                    if g.1.is_none() && k > g.2 {
                        g.1 = Some(ev.seq); // its first vote after eviction: back in
                    }
                }
            }
            if self.is_void(&ev) {
                self.ledger.void(&ev.id);
            }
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
        self.tally(cx);
    }

    // --- housekeeping
    /// Fold the longest stable canonical prefix; folded events leave the store.
    pub fn compact(&mut self, cx: &mut Ctx) {
        let mut out = match &self.my_vote {
            None => self.out.clone(),
            Some(v) => self.out.intersection(v).copied().collect(),
        };
        out.retain(|j| !self.pinned.contains(j));
        let pending: Vec<BTreeMap<usize, u64>> =
            self.votes.get(&self.epoch).map(|vs| vs.values().map(vote_out).collect()).unwrap_or_default();
        for (h, author, eid, ..) in self.ledger.sorted_live() {
            let seq = self.store[&eid].1.seq;
            // a pending vote that hasn't seen this event may still make it void
            if !is_stable(&eid, &self.known, self.i, &out) || pending.iter().any(|p| p.get(&author).is_some_and(|&s| seq > s)) {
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
