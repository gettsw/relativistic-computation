//! Reference replica: content-addressed causal DAG, local frontiers, pull-based sync.
//! Line-for-line port of rfsa_sim/core/node.py; see its docstring for the protocol.
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};

use serde::{Deserialize, Serialize};
use serde_json::{json, Value};

use super::event::{CausalEvent, Ref, HASH, REF};
use super::ledger::{Key, Ledger};
use super::prune::is_stable;
use crate::scheduler::Sim;
use crate::sm::StateMachine;

const XSHARD_KEEP: u64 = 128;

fn is_zero(n: &u64) -> bool {
    *n == 0
}

#[derive(Clone, Serialize, Deserialize)]
pub struct OutboxItem {
    pub to: Vec<String>,
    pub payload: Value,
    #[serde(default)]
    pub tries: usize,
    #[serde(default)]
    pub xseq: u64,
    #[serde(skip, default = "never_synced")]
    pub last_try: f64,
}

#[derive(Serialize, Deserialize)]
pub enum Msg {
    Event(CausalEvent),
    FetchReply(CausalEvent),
    Frontier(Vec<Tip>),
    Fetch(String),
    Sync(Vec<String>),
    SyncReply(Vec<CausalEvent>),
    Snapshot(Box<Snapshot>),
    Hello(String), // a node asking to join, by address (or a new member waiting for its snapshot)
    XShardCredit {
        tx_id: String,
        from: String,
        payload: Value,
        #[serde(default)]
        src_shard: String,
        #[serde(default)]
        xseq: u64,
        #[serde(default)]
        settled: u64,
    },
    XShardAck(String),
}

/// A frontier entry: (id, author, seq, height), on the wire as [id, author, seq, height].
pub type Tip = (String, usize, u64, u64);

/// (lo, hi, epoch): an author's seqs lo < s < hi are no-ops; hi is None until it votes back in.
pub type Gap = (u64, Option<u64>, u64);

/// What an evicted or new node needs to (re)join: a member's whole replicated state.
#[derive(Clone, Serialize, Deserialize)]
pub struct Snapshot {
    pub epoch: u64,
    pub out: BTreeSet<usize>,
    pub peers: Vec<String>,
    pub void: BTreeMap<usize, Vec<Gap>>,
    // ponytail: StateMachine::snapshot bytes go out as a JSON number array (~3.5x); hex or a
    // binary frame if application states get big
    pub base: Vec<u8>,
    #[serde(default)]
    pub folded: Option<Key>, // how far base goes
    #[serde(default)]
    pub fseq: BTreeMap<usize, u64>, // author -> highest seq folded
    pub store: Vec<CausalEvent>, // in insertion order
    #[serde(default)]
    pub count: u64,
    pub tips: Vec<Tip>,
    pub max_h: u64,
    pub top: BTreeMap<usize, u64>,
    #[serde(default, skip_serializing_if = "HashSet::is_empty")]
    pub calm_folded: HashSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub seen_tx: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub acked_xshard: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cluster_id: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub next_xseq: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub xshard_tx_seq: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub acked_base: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub seen_tx_seq: BTreeMap<String, (String, u64)>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub xshard_floor: BTreeMap<String, u64>,
}

pub fn quorum(n: usize) -> usize {
    n / 2 + 1 // any two quorums share a node
}

/// Adverts a member waits before proposing again after a dead epoch it didn't lead.
const DEFER: u32 = 3;
/// Of t_evict: a member this long silent may be dying, so changes that need it wait.
const QUIET: f64 = 0.25;
/// A retired node's void gap ends here: it never comes back under its id.
const RETIRED: u64 = 1 << 53;

/// Upper bound on node ids, so a peer's id can't make this node grow a table without limit.
pub const MAX_NODES: usize = 1 << 16;

/// A peer's membership vote: {"op": "evict", "epoch": k, "out": [[node, seq], ...]} plus, to admit
/// nodes, "add": [address, ...], and to retire out nodes, "retire": [node, ...].
pub fn valid_vote(p: &Value) -> bool {
    let id = |j: &Value| j.as_u64().is_some_and(|j| j < MAX_NODES as u64);
    let pair = |x: &Value| id(&x[0]) && x[1].is_u64();
    let add = p.get("add").is_none_or(|a| a.as_array().is_some_and(|a| a.iter().all(Value::is_string)));
    let retire = p.get("retire").is_none_or(|r| r.as_array().is_some_and(|r| r.iter().all(id)));
    p["op"] == "evict" && p["epoch"].is_u64() && p["out"].as_array().is_some_and(|o| o.iter().all(pair)) && add && retire
}

/// A vote's out-set, each evicted node with the highest seq the voter had from it.
fn vote_out(ev: &CausalEvent) -> BTreeMap<usize, u64> {
    let pairs = ev.payload["out"].as_array().into_iter().flatten();
    pairs.filter_map(|x| Some((x[0].as_u64()? as usize, x[1].as_u64()?))).collect()
}

/// What a vote proposes: the next out-set, the addresses to admit, the out nodes to retire.
type Change = (BTreeSet<usize>, Vec<String>, BTreeSet<usize>);

fn vote_change(ev: &CausalEvent) -> Change {
    let add = ev.payload["add"].as_array().into_iter().flatten();
    let retire = ev.payload["retire"].as_array().into_iter().flatten();
    (
        vote_out(ev).into_keys().collect(),
        add.filter_map(|a| Some(a.as_str()?.to_string())).collect(),
        retire.filter_map(|j| Some(j.as_u64()? as usize)).collect(),
    )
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
            Msg::Hello(_) => "hello",
            Msg::XShardCredit { .. } => "xshard_credit",
            Msg::XShardAck(_) => "xshard_ack",
        }
    }
}

/// Timers and deliveries carry the index of the node they run on, which the simulator takes to be
/// its id (spares are admitted in index order); the daemon runs one node and ignores it.
pub enum Action {
    Advertise(usize),
    Compact(usize),
    Emit(usize, Value),
    Deliver { src: Option<usize>, dst: usize, msg: Msg }, // src: the sender's id, None before it has one
    Fetch { node: usize, pid: String, target: usize },
    Sync { node: usize, src: usize, tips: Vec<Tip> },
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
/// `src` is the sender's id (None while joining); `from` and `to` are addresses.
pub trait Net {
    fn send(&mut self, sim: &mut Sim<Action>, msg: Msg, src: Option<usize>, from: &str, to: &str, size: usize);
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
    pub notice: Box<dyn FnMut(Value)>, // {"final": id, "applied"} on folding, {"changed": id, "applied"}
    pub n: usize,
    pub fetch_after: f64,
    pub rtx: f64,
    pub hb: f64,
    pub t_evict: Option<f64>, // None: never evict
    pub t_retire: Option<f64>, // retire a node out this long (None: never)
}

impl Ctx {
    fn send(&mut self, src: Option<usize>, from: &str, to: &str, msg: Msg, size: usize) {
        self.net.send(&mut self.sim, msg, src, from, to, size);
    }
}

pub struct Cluster<S: StateMachine> {
    pub nodes: Vec<Node<S>>,
    pub cx: Ctx,
}

impl<S: StateMachine> Cluster<S> {
    /// Every node starts from a copy of `sm`. `spares` extra nodes, at indices n.., start outside
    /// the cluster and ask node 0 to join.
    pub fn new(cx: Ctx, sm: &S, spares: usize) -> Self {
        let addr = |i: usize| i.to_string();
        let peers: Vec<String> = (0..cx.n).map(addr).collect();
        let mut nodes: Vec<Node<S>> = (0..cx.n).map(|i| Node::new(i, peers.clone(), sm.clone())).collect();
        nodes.extend((cx.n..cx.n + spares).map(|k| Node::joiner(addr(k), addr(0), sm.clone())));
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
            let n = a.node();
            self.nodes[n].handle(a, &mut self.cx);
            self.nodes[n].flush_pending(&mut self.cx);
        }
        self.cx.sim.t = until;
    }
}

fn never_synced() -> f64 {
    -1e9
}

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Node<S: StateMachine> {
    pub i: usize, // meaningless while joining
    pub n: usize,
    #[serde(default)] // filled from --peers when loading a pre-join state.json
    pub peers: Vec<String>, // peers[j]: node j's address
    #[serde(default)]
    pub addr: String,
    #[serde(default)]
    pub joining: Option<String>, // a seed's address, until this new node holds a snapshot
    pub store: HashMap<String, (u64, CausalEvent)>, // id -> (insertion no., event) until stable
    stored: u64,
    #[serde(default)]
    pub count: u64, // events delivered here, stable or not
    pub pending: HashMap<String, CausalEvent>,
    waiting: HashMap<String, Vec<String>>, // missing parent id -> waiting child ids
    requested: HashMap<String, u32>,       // missing id -> fetch attempts so far
    #[serde(skip, default = "never_synced")] // sim time restarts with the process
    last_sync: f64,
    pub tips: Vec<Tip>, // the local frontier, in insertion order (it goes on the wire)
    pub max_h: u64,
    seq: u64,
    pub known: Vec<HashSet<String>>, // known[j]: unstable ids j is known to hold
    pub ledger: Ledger<S>,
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
    my_vote: Option<Change>, // what this node voted for in the current epoch
    #[serde(skip)] // sim time restarts with the process
    outed: BTreeMap<usize, f64>, // out node -> when this node saw it voted out
    #[serde(default)]
    pinned: BTreeSet<usize>, // evicted peers sent a snapshot: hold their events until they're back
    #[serde(skip)]
    served: BTreeMap<usize, f64>, // when each was last sent one
    #[serde(default)]
    void: BTreeMap<usize, Vec<Gap>>,
    #[serde(default)]
    defer: u32, // adverts left before it may propose again (dead epochs)
    #[serde(default)]
    reask: bool, // evicted, asking back in: ask again once defer runs out
    #[serde(default)]
    fseq: BTreeMap<usize, u64>, // author -> highest seq folded here
    #[serde(skip)]
    tentative: HashMap<String, bool>, // each unstable operation's outcome at the last compaction
    #[serde(default)]
    pub calm: bool,
    #[serde(default)]
    pub mono_keys: BTreeSet<String>,
    #[serde(default)]
    pub calm_folded: HashSet<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub outbox: BTreeMap<String, OutboxItem>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub seen_xshard: BTreeSet<String>,
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub acked_xshard: BTreeSet<String>,
    #[serde(skip)]
    pub new_xshard_acks: Vec<String>,
    #[serde(skip)]
    pub pending_xshard_ack_sends: Vec<(String, String)>,
    #[serde(skip)]
    pub pending_calm_notices: Vec<Value>,
    #[serde(skip)]
    pub needs_wal_sync: bool,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub cluster_id: String,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub next_xseq: u64,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub xshard_tx_seq: BTreeMap<String, u64>,
    #[serde(default, skip_serializing_if = "is_zero")]
    pub acked_base: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    reemit_mono: Vec<(String, Value)>,
    #[serde(skip)]
    epoch_vote_at: Option<f64>,
    #[serde(skip)]
    pub needs_checkpoint: bool,
    #[serde(skip)]
    pub can_evict: bool,
}

impl<S: StateMachine> Node<S> {
    pub fn new(i: usize, peers: Vec<String>, sm: S) -> Self {
        let n = peers.len();
        let cluster_id = if peers.is_empty() {
            String::new()
        } else {
            CausalEvent::new(0, 0, 0, vec![], Value::Array(peers.iter().cloned().map(Value::String).collect())).id
        };
        Node {
            i,
            n,
            addr: peers[i].clone(),
            peers,
            joining: None,
            store: HashMap::new(),
            stored: 0,
            count: 0,
            pending: HashMap::new(),
            waiting: HashMap::new(),
            requested: HashMap::new(),
            last_sync: never_synced(),
            tips: Vec::new(),
            max_h: 0,
            seq: 0,
            known: vec![HashSet::new(); n],
            ledger: Ledger::new(sm),
            top: BTreeMap::new(),
            heard: BTreeMap::new(),
            epoch: 0,
            out: BTreeSet::new(),
            votes: BTreeMap::new(),
            my_vote: None,
            outed: BTreeMap::new(),
            pinned: BTreeSet::new(),
            served: BTreeMap::new(),
            void: BTreeMap::new(),
            defer: 0,
            reask: false,
            fseq: BTreeMap::new(),
            tentative: HashMap::new(),
            calm: false,
            mono_keys: BTreeSet::new(),
            calm_folded: HashSet::new(),
            outbox: BTreeMap::new(),
            seen_xshard: BTreeSet::new(),
            acked_xshard: BTreeSet::new(),
            new_xshard_acks: Vec::new(),
            pending_xshard_ack_sends: Vec::new(),
            pending_calm_notices: Vec::new(),
            needs_wal_sync: false,
            cluster_id,
            next_xseq: 0,
            xshard_tx_seq: BTreeMap::new(),
            acked_base: 0,
            reemit_mono: Vec::new(),
            epoch_vote_at: None,
            needs_checkpoint: false,
            can_evict: false,
        }
    }

    pub fn ensure_cluster_id(&mut self) {
        if self.cluster_id.is_empty() && !self.peers.is_empty() {
            let v = Value::Array(self.peers.iter().cloned().map(Value::String).collect());
            self.cluster_id = CausalEvent::new(0, 0, 0, vec![], v).id;
        }
    }

    fn prune_acked_xshard(&mut self) {
        let cont = self
            .outbox
            .values()
            .filter(|item| item.xseq > 0)
            .map(|item| item.xseq)
            .min()
            .map_or(self.next_xseq, |m| m.saturating_sub(1));
        let safe_settled = cont.saturating_sub(XSHARD_KEEP);
        if safe_settled <= self.acked_base {
            return;
        }
        self.acked_base = safe_settled;
        let old: Vec<String> = self
            .xshard_tx_seq
            .iter()
            .filter_map(|(id, &q)| (q <= safe_settled).then(|| id.clone()))
            .collect();
        for id in old {
            self.xshard_tx_seq.remove(&id);
            self.acked_xshard.remove(&id);
        }
    }

    pub fn flush_pending(&mut self, cx: &mut Ctx) {
        for (to, tx_id) in self.pending_xshard_ack_sends.drain(..) {
            cx.send(None, &self.addr, &to, Msg::XShardAck(tx_id.clone()), tx_id.len() + 8);
        }
        for notice in self.pending_calm_notices.drain(..) {
            (cx.notice)(notice);
        }
    }

    fn enqueue_xshard_on_fold(&mut self, ev: &CausalEvent, cx: &Ctx) {
        if self.ledger.final_outcome(&ev.id).flatten() != Some(true) {
            return;
        }
        if let Ok(op) = S::Operation::deserialize(&ev.payload) {
            if let Some((to, mut payload)) = self.ledger.base.xshard_target(&op) {
                let xseq = *self.xshard_tx_seq.entry(ev.id.clone()).or_insert_with(|| {
                    self.next_xseq += 1;
                    self.next_xseq
                });
                if self.out.contains(&self.i)
                    || xseq <= self.acked_base
                    || self.acked_xshard.contains(&ev.id)
                {
                    self.prune_acked_xshard();
                    return;
                }
                if let Some(obj) = payload.as_object_mut() {
                    obj.insert("tx_id".into(), Value::String(ev.id.clone()));
                }
                let last_try = if ev.author == self.i {
                    never_synced()
                } else {
                    let rank = self
                        .members()
                        .into_iter()
                        .filter(|&m| m != ev.author && m < self.i)
                        .count();
                    cx.sim.t + (rank as f64) * cx.rtx
                };
                self.outbox.entry(ev.id.clone()).or_insert(OutboxItem {
                    to,
                    payload,
                    tries: 0,
                    xseq,
                    last_try,
                });
            }
        }
    }

    pub fn replay_xshard_ack(&mut self, tx_id: &str) {
        self.outbox.remove(tx_id);
        self.acked_xshard.insert(tx_id.to_string());
        self.prune_acked_xshard();
    }

    fn is_mono_key_op(&self, ev: &CausalEvent) -> bool {
        if !self.calm || ev.payload["op"] == "evict" {
            return false;
        }
        let Ok(op) = S::Operation::deserialize(&ev.payload) else {
            return false;
        };
        self.ledger.base.is_monotonic(&op)
            && self.ledger.base.partition_key(&op).is_some_and(|k| self.mono_keys.contains(&k))
    }

    fn is_calm_key_op(&self, ev: &CausalEvent) -> bool {
        self.is_mono_key_op(ev)
    }

    /// A new node at `addr` that will ask `seed` to let it join.
    pub fn joiner(addr: String, seed: String, sm: S) -> Self {
        let mut nd = Node::new(0, vec![String::new()], sm);
        (nd.n, nd.peers, nd.known, nd.addr, nd.joining) = (0, vec![], vec![], addr, Some(seed));
        nd
    }

    /// This node's id as it goes on the wire: None until it has one.
    fn id(&self) -> Option<usize> {
        self.joining.is_none().then_some(self.i)
    }

    fn send(&self, j: usize, msg: Msg, size: usize, cx: &mut Ctx) {
        if !self.peers[j].is_empty() {
            // "": retired
            cx.send(self.id(), &self.addr, &self.peers[j], msg, size);
        }
    }

    fn members(&self) -> Vec<usize> {
        (0..self.n).filter(|j| !self.out.contains(j)).collect()
    }

    fn tip_ids(&self) -> Vec<String> {
        self.tips.iter().map(|t| t.0.clone()).collect()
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
            // evicted: writes are refused until it is back in, as the ingress refuses them
            Action::Emit(_, payload) if !self.out.contains(&self.i) || payload["op"] == "evict" => {
                self.emit(payload, cx);
            }
            Action::Emit(..) => {}
            Action::Deliver { src, msg, .. } => self.on_msg(src, msg, cx),
            Action::Fetch { pid, target, .. } => self.fetch(pid, target, cx),
            Action::Sync { src, tips, .. } => self.sync(src, tips, cx),
        }
    }

    /// After loading from disk: fetch timers did not survive, so re-arm one per outstanding fetch.
    pub fn resume(&self, cx: &mut Ctx) {
        if self.joining.is_some() {
            return;
        }
        for pid in self.requested.keys() {
            let target = (self.i + 1) % self.n;
            cx.sim.at(cx.fetch_after, Action::Fetch { node: self.i, pid: pid.clone(), target });
        }
    }

    /// Replay one event from a durable log after a restart, in original delivery order. Skips
    /// what is already stored or settled (the log may overlap the checkpoint) and, defensively,
    /// anything whose parents are unknown: peers resend it. Keeps `seq` ahead of this node's own
    /// events.
    pub fn restore(&mut self, ev: CausalEvent, cx: &mut Ctx) {
        if ev.author == self.i {
            self.seq = self.seq.max(ev.seq);
        }
        if !self.store.contains_key(&ev.id) && !self.settled_event(&ev) && self.missing(&ev).is_empty() {
            self.deliver(ev, cx);
        }
    }

    /// Replay a fold marker from the event log after a restart: fold, in canonical order, the
    /// unstable entries up to `upto`. They were stable when first folded, and stability holds once
    /// reached; gone ones are skipped, as compaction skips them.
    pub fn refold(&mut self, upto: &Key, cx: &mut Ctx) {
        for (h, author, eid) in self.ledger.sorted_live() {
            if (h, author, &eid) > (upto.0, upto.1, &upto.2) {
                break;
            }
            let seq = self.store[&eid].1.seq;
            if self.gone(author, seq) {
                continue;
            }
            let ev = self.store[&eid].1.clone();
            self.ledger.fold(&eid);
            self.enqueue_xshard_on_fold(&ev, cx);
            let f = self.fseq.entry(author).or_default();
            *f = (*f).max(seq);
            for k in &mut self.known {
                k.remove(&eid);
            }
            self.store.remove(&eid);
        }
        cx.stats.inc("refolds", 1);
    }

    // --- sending
    pub fn emit(&mut self, payload: Value, cx: &mut Ctx) -> String {
        self.seq += 1;
        let mut tips = self.tips.clone();
        tips.sort();
        let height = 1 + self.tips.iter().map(|t| t.3).max().unwrap_or(0);
        let parents = tips.iter().map(|t| t.0.clone()).collect();
        let mut ev = CausalEvent::new(self.i, self.seq, height, parents, payload);
        ev.refs = tips.iter().map(|t| (t.1, t.2, t.3)).collect();
        cx.stats.parents.push(ev.parents.len());
        self.deliver(ev.clone(), cx);
        for j in (0..self.n).filter(|&j| j != self.i) {
            self.send(j, Msg::Event(ev.clone()), ev.size(), cx);
        }
        ev.id
    }

    pub fn advertise(&mut self, cx: &mut Ctx) {
        if let Some(seed) = &self.joining {
            // still joining: ask again until a snapshot arrives
            cx.send(None, &self.addr, seed, Msg::Hello(self.addr.clone()), self.addr.len() + 8);
            return;
        }
        self.defer = self.defer.saturating_sub(1);
        if self.reask && self.defer == 0 {
            self.reask = false;
            if self.out.contains(&self.i) && self.my_vote.is_none() {
                let back = self.out.iter().copied().filter(|&j| j != self.i).collect();
                self.vote((back, vec![], BTreeSet::new()), cx);
            }
        }
        if !self.out.contains(&self.i) && !self.reemit_mono.is_empty() {
            let pending = std::mem::take(&mut self.reemit_mono);
            for (orig_id, p) in pending {
                if !self.store.contains_key(&orig_id) && !self.calm_folded.contains(&orig_id) {
                    self.emit(p, cx);
                    self.needs_wal_sync = true;
                }
            }
            self.needs_checkpoint = true;
        }
        let tips = self.tips.clone();
        for j in (0..self.n).filter(|&j| j != self.i) {
            self.send(j, Msg::Frontier(tips.clone()), (HASH + REF) * tips.len() + 8, cx);
        }
        let credits: Vec<(String, String, Value, u64)> = self
            .outbox
            .iter_mut()
            .filter(|(_, item)| !item.to.is_empty() && cx.sim.t - item.last_try >= cx.rtx)
            .map(|(tx_id, item)| {
                let target = item.to[item.tries % item.to.len()].clone();
                item.tries += 1;
                item.last_try = cx.sim.t;
                (tx_id.clone(), target, item.payload.clone(), item.xseq)
            })
            .collect();
        for (tx_id, target, payload, xseq) in credits {
            let size = tx_id.len() + payload.to_string().len() + 24;
            cx.send(
                None,
                &self.addr,
                &target,
                Msg::XShardCredit {
                    tx_id,
                    from: self.addr.clone(),
                    payload,
                    src_shard: self.cluster_id.clone(),
                    xseq,
                    settled: self.acked_base,
                },
                size,
            );
        }
        self.check_members(cx);
    }

    // --- membership
    /// Members this node hasn't heard from for longer than frac * t_evict.
    fn silent(&self, frac: f64, cx: &Ctx) -> BTreeSet<usize> {
        let Some(t_evict) = cx.t_evict else { return BTreeSet::new() };
        let quiet = |j: &usize| *j != self.i && cx.sim.t - self.heard(*j) > frac * t_evict;
        self.members().into_iter().filter(quiet).collect()
    }

    fn others_voted(&self) -> bool {
        self.votes.get(&self.epoch).is_some_and(|vs| vs.keys().any(|&v| v != self.i))
    }

    /// Second an open change if this node agrees; otherwise vote out peers silent for longer than
    /// t_evict, if enough members remain to decide it and no other member has gone quiet;
    /// otherwise, if an open vote would evict a member this node still hears, vote for no change.
    /// A quiet member is likely cut off too (two nodes lost at once): voting before it is silent
    /// long enough to go with the rest leaves a change that needs its vote, which never comes.
    fn check_members(&mut self, cx: &mut Ctx) {
        let Some(t_evict) = cx.t_evict else { return };
        if self.out.contains(&self.i) {
            return;
        }
        self.tally(cx);
        if self.my_vote.is_some() {
            if let Some(t0) = self.epoch_vote_at {
                if cx.sim.t - t0 >= 2.5 * t_evict {
                    let vs = self.votes.get(&self.epoch).cloned().unwrap_or_default();
                    let mem = self.members();
                    let silent = self.silent(1.0, cx);
                    let stalled_nonvoter = mem.iter().any(|j| silent.contains(j) && !vs.contains_key(j));
                    let remaining = mem.iter().filter(|j| !silent.contains(j)).count();
                    if stalled_nonvoter && remaining >= quorum(mem.len()) {
                        let keys: BTreeMap<usize, Change> = vs.iter().map(|(&v, ev)| (v, vote_change(ev))).collect();
                        self.die(&keys, &mem, cx);
                    }
                }
            }
        }
        if self.my_vote.is_some() {
            return;
        }
        let mut out = self.out.clone();
        out.extend(self.silent(1.0, cx));
        let mem = self.members();
        if out != self.out
            && self.defer == 0
            && self.silent(QUIET, cx).is_subset(&out)
            && mem.iter().filter(|j| !out.contains(j)).count() >= quorum(mem.len())
        {
            return self.vote((out, vec![], BTreeSet::new()), cx);
        }
        if let Some(t_retire) = cx.t_retire.filter(|_| self.defer == 0 && !self.others_voted()) {
            let t = cx.sim.t;
            let old = self.retirable().into_iter().filter(|j| t - self.outed.get(j).copied().unwrap_or(t) > t_retire);
            let old: BTreeSet<usize> = old.collect();
            if !old.is_empty() {
                return self.vote((self.out.clone(), vec![], old), cx);
            }
        }
        // an open vote would evict a member this node still hears: vote for no change, so the
        // epoch can end (else that vote holds back the folding of the member's events for good)
        let quiet = self.silent(QUIET, cx);
        let hears = |j: &usize| mem.contains(j) && !quiet.contains(j);
        if self.votes.get(&self.epoch).is_some_and(|vs| vs.values().any(|ev| vote_out(ev).keys().any(hears))) {
            self.vote((self.out.clone(), vec![], BTreeSet::new()), cx);
        }
    }

    /// Out nodes not retired and not asking back in.
    fn retirable(&self) -> BTreeSet<usize> {
        let open = |j: &usize| self.void.get(j).is_some_and(|gs| gs.iter().any(|g| g.1.is_none()));
        self.out.iter().copied().filter(|j| !self.peers[*j].is_empty() && open(j)).collect()
    }

    fn heard(&self, j: usize) -> f64 {
        self.heard.get(&j).copied().unwrap_or(0.0)
    }

    fn vote(&mut self, change: Change, cx: &mut Ctx) {
        let (out, add, retire) = &change;
        let pairs: Vec<Value> = out.iter().map(|&j| json!([j, self.top.get(&j).copied().unwrap_or(0)])).collect();
        let mut payload = json!({"op": "evict", "epoch": self.epoch, "out": pairs});
        if !add.is_empty() {
            payload["add"] = json!(add);
        }
        if !retire.is_empty() {
            payload["retire"] = json!(retire);
        }
        self.my_vote = Some(change);
        self.emit(payload, cx);
    }

    /// Apply each decided membership change in epoch order; second a peer asking back in, or the
    /// sponsor's vote to add a node.
    fn tally(&mut self, cx: &mut Ctx) {
        loop {
            let vs = self.votes.get(&self.epoch).cloned().unwrap_or_default();
            let keys: BTreeMap<usize, Change> = vs.iter().map(|(&v, ev)| (v, vote_change(ev))).collect();
            let mem = self.members();
            let won = keys.values().find(|k| {
                let stay: Vec<&usize> = mem.iter().filter(|j| !k.0.contains(j)).collect();
                stay.len() >= quorum(mem.len()) && stay.iter().all(|j| keys.get(j) == Some(*k))
            });
            if let Some(k) = won.cloned() {
                self.decide(k, &vs, cx.sim.t);
                continue;
            }
            if Self::dead(&keys, &mem) {
                self.die(&keys, &mem, cx);
                continue;
            }
            // second: a peer asking back in or the sponsor's admission, unless a member they need
            // has gone quiet (its vote may never come); an eviction this node agrees with that
            // leaves no quiet member to vote; a retirement
            let mut evict = self.out.clone();
            evict.extend(self.silent(1.0, cx));
            let quiet = self.silent(QUIET, cx);
            let retirable = self.retirable();
            let back = keys.iter().find(|(v, k)| {
                let mut rest = self.out.clone();
                rest.remove(v);
                let plain = k.1.is_empty() && k.2.is_empty();
                (self.out.contains(v) && k.0 == rest && plain || mem.contains(v) && !k.1.is_empty() && k.0 == self.out && k.2.is_empty())
                    && quiet.is_empty()
                    || mem.contains(v) && plain && self.out.is_subset(&k.0) && self.out != k.0 && k.0.is_subset(&evict) && quiet.is_subset(&k.0)
                    || mem.contains(v) && k.0 == self.out && k.1.is_empty() && !k.2.is_empty() && k.2.is_subset(&retirable)
            });
            if let Some((_, k)) = back.filter(|_| self.my_vote.is_none() && !self.out.contains(&self.i)) {
                self.vote(k.clone(), cx);
                continue;
            }
            return;
        }
    }

    /// No change can win this epoch any more: each one voted for needs a member who voted
    /// otherwise, and fewer than a quorum of members are left to vote for a new one.
    fn dead(keys: &BTreeMap<usize, Change>, mem: &[usize]) -> bool {
        let lost = |k: &Change| mem.iter().any(|j| !k.0.contains(j) && keys.get(j).is_some_and(|x| x != k));
        keys.values().all(lost) && mem.iter().filter(|j| !keys.contains_key(j)).count() < quorum(mem.len())
    }

    /// Move on from a dead epoch with no change. A node asking back in asks again: the lowest-id
    /// one at once, each other one DEFER adverts later per place behind it, so members second the
    /// first one's vote before the others' arrive and two returns don't split the epoch again.
    fn die(&mut self, keys: &BTreeMap<usize, Change>, mem: &[usize], cx: &mut Ctx) {
        cx.stats.inc("dead_epochs", 1);
        let lead = keys.iter().find(|(v, _)| mem.contains(v)).map(|(_, k)| k.clone());
        let mine = self.my_vote.take();
        let mut rest = self.out.clone();
        rest.remove(&self.i);
        let back = (rest, vec![], BTreeSet::new());
        let askers: Vec<usize> = (keys.iter())
            .filter(|(v, k)| {
                let mut rest = self.out.clone();
                rest.remove(v);
                self.out.contains(v) && *k == &(rest, vec![], BTreeSet::new())
            })
            .map(|(&v, _)| v)
            .collect(); // ascending: keys is a BTreeMap
        self.votes.remove(&self.epoch);
        self.epoch += 1;
        self.epoch_vote_at = None;
        self.defer = if mine.is_some() && mine != lead { DEFER } else { 0 };
        if self.out.contains(&self.i) && mine.as_ref() == Some(&back) {
            match askers.iter().position(|&v| v == self.i).unwrap_or(0) {
                0 => self.vote(back, cx),
                place => (self.defer, self.reask) = (DEFER * place as u32, true),
            }
        }
    }

    fn decide(&mut self, (out, add, retire): Change, vs: &BTreeMap<usize, CausalEvent>, t: f64) {
        let stay: Vec<usize> = self.members().into_iter().filter(|v| !out.contains(v)).collect();
        for &j in out.difference(&self.out) {
            // only what every voter had seen from j still counts
            let cut = stay.iter().map(|v| vote_out(&vs[v])[&j]).min().unwrap();
            // j's vote back in may be here already, delivered with the votes that put it out
            let later = self.votes.range(self.epoch + 1..).filter_map(|(_, vs)| vs.get(&j));
            let hi = later.map(|ev| ev.seq).min();
            self.void.entry(j).or_default().push((cut, hi, self.epoch));
            let ids: Vec<String> = (self.ledger.live.iter())
                .filter(|(eid, e)| {
                    let ev = &self.store[*eid].1;
                    let seq = ev.seq;
                    e.1 == j && cut < seq && hi.is_none_or(|h| seq < h) && !self.is_mono_key_op(ev)
                })
                .map(|(eid, _)| eid.clone())
                .collect();
            for eid in ids {
                self.ledger.void(&eid);
            }
            self.outed.insert(j, t);
        }
        for j in retire {
            // its gap closes for good: all it wrote past the cut is gone
            for g in self.void.entry(j).or_default().iter_mut().filter(|g| g.1.is_none()) {
                g.1 = Some(RETIRED);
            }
            self.peers[j] = String::new();
            self.outed.remove(&j);
        }
        for a in add {
            // the same order everywhere, so the same id everywhere
            if !self.peers.contains(&a) {
                self.peers.push(a);
                self.heard.insert(self.n, t); // silent from now on counts toward eviction
                self.n += 1;
                self.known.push(HashSet::new());
            }
        }
        self.votes.remove(&self.epoch);
        self.out = out;
        self.epoch += 1;
        self.epoch_vote_at = None;
        self.my_vote = None;
        self.pinned.clear();
        self.outed.retain(|j, _| self.out.contains(j));
    }

    /// A node asking to join (or a new member still waiting for its snapshot).
    fn on_hello(&mut self, addr: String, cx: &mut Ctx) {
        if self.joining.is_some() || self.out.contains(&self.i) {
            return;
        }
        if let Some(j) = self.peers.iter().position(|p| *p == addr) {
            // admitted: send it the state to start from
            if !self.out.contains(&j) && cx.sim.t - self.served.get(&j).copied().unwrap_or(-1e9) >= cx.rtx {
                self.serve(j, false, cx);
            }
            return;
        }
        let sponsor = self.members()[0];
        if sponsor != self.i {
            let size = addr.len() + 8;
            self.send(sponsor, Msg::Hello(addr), size, cx);
        } else if self.my_vote.is_none() && self.defer == 0 && !self.others_voted() && self.silent(QUIET, cx).is_empty() {
            // otherwise busy with another change this epoch, or a member is quiet (evictions first:
            // admitting needs every member's vote): the newcomer asks again
            self.vote((self.out.clone(), vec![addr], BTreeSet::new()), cx);
        }
    }

    fn is_void(&self, ev: &CausalEvent) -> bool {
        if self.is_mono_key_op(ev) {
            return false;
        }
        let gaps = self.void.get(&ev.author).into_iter().flatten();
        gaps.into_iter().any(|&(lo, hi, _)| lo < ev.seq && hi.is_none_or(|h| ev.seq < h))
    }

    /// Void for good: its author has voted back in since, replacing its own events with a
    /// snapshot's, so the event and its ancestors may exist nowhere.
    fn gone(&self, author: usize, seq: u64) -> bool {
        let gaps = self.void.get(&author).into_iter().flatten();
        gaps.into_iter().any(|&(lo, hi, _)| lo < seq && hi.is_some_and(|h| seq < h))
    }

    /// Event `eid` is gone, or folded here (or folded past, as a no-op): nothing it names is still to
    /// apply. An author's events fold in seq order, each descending from the one before.
    fn settled(&self, _eid: &str, (author, seq, _): Ref) -> bool {
        self.gone(author, seq) || self.fseq.get(&author).is_some_and(|&f| seq <= f)
    }

    fn retired(&self, author: usize, seq: u64) -> bool {
        let gaps = self.void.get(&author).into_iter().flatten();
        gaps.into_iter().any(|&(lo, hi, _)| lo < seq && hi == Some(RETIRED))
    }

    /// Under `--calm`, monotonic-key operations bypass eviction cuts once accepted so replicas
    /// converge even across `(lo, hi)` gaps; non-monotonic ops follow `settled`.
    fn settled_event(&self, ev: &CausalEvent) -> bool {
        if self.is_mono_key_op(ev) {
            self.fseq.get(&ev.author).is_some_and(|&f| ev.seq <= f)
        } else {
            self.settled(&ev.id, ev.r())
        }
    }

    fn has(&self, eid: &str, r: Option<Ref>) -> bool {
        self.store.contains_key(eid) || r.is_some_and(|r| self.settled(eid, r))
    }

    /// The parents of `ev` neither stored here nor settled. Refs that don't match the parents
    /// (an older peer) count for nothing.
    fn missing(&self, ev: &CausalEvent) -> Vec<String> {
        let refs = ev.refs.len() == ev.parents.len();
        let r = |k: usize| refs.then(|| ev.refs[k]);
        (ev.parents.iter().enumerate()).filter(|(k, p)| !self.has(p, r(*k))).map(|(_, p)| p.clone()).collect()
    }

    /// `ev` no longer waits for parents: stop fetching those nothing else waits for.
    fn unwait(&mut self, ev: &CausalEvent) {
        for p in &ev.parents {
            let Some(w) = self.waiting.get_mut(p) else { continue };
            let Some(k) = w.iter().position(|c| *c == ev.id) else { continue };
            w.remove(k);
            if w.is_empty() {
                self.waiting.remove(p);
                self.requested.remove(p); // its fetch timer finds it gone and stops
            }
        }
    }

    /// Send a peer this node's state to start from. An evicted peer's events are held until it is
    /// back (pin); a new member's are held anyway, since stability waits for every member.
    fn serve(&mut self, j: usize, pin: bool, cx: &mut Ctx) {
        let Ok(base) = self.ledger.base.snapshot() else {
            return cx.stats.inc("snapshot_errors", 1); // the peer asks again
        };
        self.served.insert(j, cx.sim.t);
        if pin {
            self.pinned.insert(j);
        }
        cx.stats.inc("snapshots", 1);
        self.ensure_cluster_id();
        let mut store: Vec<&(u64, CausalEvent)> = self.store.values().collect();
        store.sort_by_key(|(no, _)| *no);
        let snap = Snapshot {
            epoch: self.epoch,
            out: self.out.clone(),
            peers: self.peers.clone(),
            void: self.void.clone(),
            base,
            folded: self.ledger.folded.clone(),
            fseq: self.fseq.clone(),
            store: store.into_iter().map(|(_, e)| e.clone()).collect(),
            count: self.count,
            tips: self.tips.clone(),
            max_h: self.max_h,
            top: self.top.clone(),
            calm_folded: self.calm_folded.clone(),
            seen_tx: self.ledger.seen_tx.clone(),
            acked_xshard: self.acked_xshard.clone(),
            cluster_id: self.cluster_id.clone(),
            next_xseq: self.next_xseq,
            xshard_tx_seq: self.xshard_tx_seq.clone(),
            acked_base: self.acked_base,
            seen_tx_seq: self.ledger.seen_tx_seq.clone(),
            xshard_floor: self.ledger.xshard_floor.clone(),
        };
        let size = snap.store.iter().map(CausalEvent::size).sum::<usize>() + self.ledger.base.wire_size() + 8;
        self.send(j, Msg::Snapshot(Box::new(snap)), size, cx);
    }

    /// Joining: start from a member's state. Evicted: replace local state with a member's, then
    /// vote this node back in at its next advert (the daemon saves the snapshot first: once members
    /// count it back in, they will not send it another).
    fn on_snapshot(&mut self, snap: Snapshot, cx: &mut Ctx) {
        if self.joining.is_some() {
            if let Some(i) = snap.peers.iter().position(|p| *p == self.addr) {
                if self.install(snap, cx) {
                    (self.i, self.joining) = (i, None);
                }
            }
            return;
        }
        if !snap.out.contains(&self.i)
            || snap.epoch < self.epoch
            || (self.out.contains(&self.i) && (self.my_vote.is_some() || self.reask)) // asking already
            || !self.install(snap, cx)
            || self.my_vote.is_some() // the snapshot holds this node's vote for its epoch already
        {
            return;
        }
        self.reask = true; // at the next advert: the daemon saves the snapshot first
    }

    /// False, changing nothing, if the application can't restore the snapshot's state. Events
    /// this node held that the snapshot lacks are offered again afterwards: it may have advertised
    /// them already, and peers may have folded them since. That includes its own votes (peers
    /// count them, and its next event must descend from them), but not its own writes: those are
    /// past its cut, void, and gone once it is back.
    fn install(&mut self, snap: Snapshot, cx: &mut Ctx) -> bool {
        let mine = !self.calm && self.ledger.folded > snap.folded; // keep checkpoint in non-CALM only
        if !mine {
            if self.ledger.base.restore(&snap.base).is_err() {
                cx.stats.inc("bad_snapshots", 1);
                return false;
            }
            self.ledger.folded = snap.folded;
            self.fseq = snap.fseq;
            self.ledger.seen_tx = snap.seen_tx;
            self.ledger.seen_tx_seq = snap.seen_tx_seq;
            self.ledger.xshard_floor = snap.xshard_floor;
        } else {
            self.ledger.seen_tx.extend(snap.seen_tx);
            for (k, v) in snap.seen_tx_seq {
                self.ledger.seen_tx_seq.entry(k).or_insert(v);
            }
            for (s, q) in snap.xshard_floor {
                let dropped = self.ledger.advance_xshard_floor(&s, q);
                for id in dropped {
                    self.seen_xshard.remove(&id);
                }
            }
        }
        if self.cluster_id.is_empty() && !snap.cluster_id.is_empty() {
            self.cluster_id = snap.cluster_id;
        }
        self.next_xseq = self.next_xseq.max(snap.next_xseq);
        for (k, v) in snap.xshard_tx_seq {
            self.xshard_tx_seq.entry(k).or_insert(v);
        }
        self.acked_base = self.acked_base.max(snap.acked_base);
        self.acked_xshard.extend(snap.acked_xshard);
        self.prune_acked_xshard();
        self.outbox.retain(|_, item| item.xseq == 0 || item.xseq > self.acked_base);
        for tx_id in &self.acked_xshard {
            self.outbox.remove(tx_id);
        }
        cx.stats.inc("installs", 1);
        if mine {
            cx.stats.inc("kept_checkpoint", 1);
        }
        let mut held: Vec<CausalEvent> = self.store.drain().map(|(_, (_, e))| e).chain(self.pending.drain().map(|(_, e)| e)).collect();
        held.sort_by(|a, b| (a.height, a.author, &a.id).cmp(&(b.height, b.author, &b.id)));
        self.n = snap.peers.len();
        self.peers = snap.peers;
        self.epoch = snap.epoch;
        self.out = snap.out;
        self.void = snap.void;
        self.ledger.live.clear();
        self.store.clear();
        self.votes.clear();
        self.calm_folded.clear();
        self.seen_xshard = self.ledger.seen_tx.clone();
        self.stored = 0;
        for ev in snap.store {
            if ev.payload["op"] == "evict" {
                let k = ev.payload["epoch"].as_u64().unwrap_or(0);
                self.votes.entry(k).or_default().insert(ev.author, ev.clone());
            }
            if mine && Some((ev.height, ev.author, ev.id.clone())) <= self.ledger.folded {
                continue; // in the checkpoint already, or a voided no-op
            }
            if !mine && snap.calm_folded.contains(&ev.id) {
                self.calm_folded.insert(ev.id.clone());
            } else {
                self.ledger.add(&ev);
            if let Ok(op) = S::Operation::deserialize(&ev.payload) {
                if let Some(tx) = self.ledger.base.dedup_id(&op) {
                    self.seen_xshard.insert(tx.to_string());
                }
            }
                if self.is_void(&ev) {
                    self.ledger.void(&ev.id);
                }
            }
            self.stored += 1;
            self.store.insert(ev.id.clone(), (self.stored, ev));
        }
        self.count = snap.count;
        self.tips = snap.tips;
        self.max_h = snap.max_h;
        self.top = snap.top;
        self.pending.clear();
        self.waiting.clear();
        self.requested.clear();
        self.known = vec![HashSet::new(); self.n];
        self.my_vote = self.votes.get(&self.epoch).and_then(|vs| vs.get(&self.i)).map(vote_change);
        self.epoch_vote_at = self.my_vote.is_some().then_some(cx.sim.t);
        self.pinned.clear();
        self.heard = (0..self.n).map(|j| (j, cx.sim.t)).collect();
        (self.defer, self.reask) = (0, false);
        self.outed = self.out.iter().map(|&j| (j, cx.sim.t)).collect();
        for ev in held {
            if self.store.contains_key(&ev.id) || self.pending.contains_key(&ev.id) || self.settled_event(&ev) {
                continue;
            }
            if ev.author == self.i && ev.payload["op"] != "evict" {
                if self.calm && self.is_mono_key_op(&ev) {
                    if self.ledger.final_outcome(&ev.id).is_none() {
                        self.ledger.remember(ev.id.clone(), Some(true));
                    }
                    self.reemit_mono.push((ev.id.clone(), ev.payload.clone()));
                } else {
                    self.ledger.remember(ev.id, None); // past its cut: its client hears "voided"
                }
                continue;
            }
            cx.stats.inc("kept_events", 1);
            let missing = self.missing(&ev);
            if missing.is_empty() {
                self.deliver(ev, cx);
            } else {
                for p in missing {
                    self.waiting.entry(p).or_default().push(ev.id.clone());
                }
                self.pending.insert(ev.id.clone(), ev);
            }
        }
        true
    }

    // --- receiving
    /// `src`: the sender's id as it knows it, None if it has none yet. One this node hasn't
    /// admitted yet (an id past n) is treated like a stranger: only hello is accepted.
    pub fn on_msg(&mut self, src: Option<usize>, msg: Msg, cx: &mut Ctx) {
        if self.joining.is_some() {
            if let Msg::Snapshot(snap) = msg {
                self.on_snapshot(*snap, cx); // joining: wait for the snapshot
            }
            return;
        }
        match msg {
            Msg::XShardCredit { tx_id, from, payload, src_shard, xseq, settled } => {
                if self.out.contains(&self.i) {
                    return;
                }
                let src_key = if src_shard.is_empty() { from.as_str() } else { src_shard.as_str() };
                if settled > 0 {
                    let dropped = self.ledger.advance_xshard_floor(src_key, settled);
                    for id in dropped {
                        self.seen_xshard.remove(&id);
                    }
                }
                let floor = self.ledger.xshard_floor.get(src_key).copied().unwrap_or(0);
                let stale = xseq > 0 && xseq <= floor;
                if !stale {
                    if xseq > 0 {
                        self.ledger.seen_tx_seq.entry(tx_id.clone()).or_insert_with(|| (src_key.to_string(), xseq));
                    }
                    if self.seen_xshard.insert(tx_id.clone()) {
                        if let Ok(op) = S::Operation::deserialize(&payload) {
                            if self.ledger.base.check(&op).is_ok() {
                                if let Ok(mut v) = serde_json::to_value(&op) {
                                    if xseq > 0 {
                                        if let Some(obj) = v.as_object_mut() {
                                            obj.insert("_xsrc".into(), Value::String(src_key.to_string()));
                                            obj.insert("_xseq".into(), Value::from(xseq));
                                            if settled > 0 {
                                                obj.insert("_xsettled".into(), Value::from(settled));
                                            }
                                        }
                                    }
                                    self.emit(v, cx);
                                    self.needs_wal_sync = true;
                                }
                            }
                        }
                    }
                }
                self.pending_xshard_ack_sends.push((from, tx_id));
                return;
            }
            Msg::XShardAck(tx_id) => {
                if self.acked_xshard.insert(tx_id.clone()) {
                    self.outbox.remove(&tx_id);
                    self.new_xshard_acks.push(tx_id.clone());
                    self.prune_acked_xshard();
                    if src.is_none() {
                        for j in (0..self.n).filter(|&j| j != self.i) {
                            self.send(j, Msg::XShardAck(tx_id.clone()), tx_id.len() + 8, cx);
                        }
                    }
                }
                return;
            }
            _ => {}
        }
        // a stranger, or retired
        let Some(src) = src.filter(|&s| s < self.n && !self.peers[s].is_empty()) else {
            if let Msg::Hello(addr) = msg {
                self.on_hello(addr, cx);
            }
            return;
        };
        self.heard.insert(src, cx.sim.t);
        let asked_back = self.votes.get(&self.epoch).is_some_and(|v| v.contains_key(&src));
        let since = cx.sim.t - self.served.get(&src).copied().unwrap_or(-1e9);
        if self.out.contains(&src) && !asked_back && since >= cx.rtx {
            self.serve(src, true, cx); // evicted and not yet asking back in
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
            Msg::Hello(addr) => self.on_hello(addr, cx),
            Msg::XShardCredit { .. } | Msg::XShardAck(_) => {}
        }
    }

    fn on_event(&mut self, ev: CausalEvent, src: usize, kind: &str, cx: &mut Ctx) {
        if self.store.contains_key(&ev.id) || self.pending.contains_key(&ev.id) {
            cx.stats.inc(&format!("dup_{kind}"), 1);
            return;
        }
        if let Some(a) = self.requested.remove(&ev.id) {
            cx.stats.attempts.push(a);
        }
        if self.settled_event(&ev) {
            // folded here already, or a no-op; references to it are settled
            return cx.stats.inc("dup_settled", 1);
        }
        let missing = self.missing(&ev);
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
        if self.store.contains_key(&pid) || self.pending.contains_key(&pid) || self.requested.contains_key(&pid) {
            return;
        }
        self.requested.insert(pid.clone(), 0);
        cx.sim.at(cx.fetch_after, Action::Fetch { node: self.i, pid, target: src });
    }

    pub fn fetch(&mut self, pid: String, target: usize, cx: &mut Ctx) {
        let Some(a) = self.requested.get_mut(&pid) else { return }; // arrived meanwhile
        *a += 1;
        cx.stats.inc("fetch_requests", 1);
        self.send(target, Msg::Fetch(pid.clone()), HASH + 8, cx);
        let mut nxt = (target + 1) % self.n;
        if nxt == self.i {
            nxt = (nxt + 1) % self.n;
        }
        cx.sim.at(cx.rtx, Action::Fetch { node: self.i, pid, target: nxt });
    }

    fn on_fetch(&mut self, pid: &str, src: usize, cx: &mut Ctx) {
        match self.store.get(pid) {
            Some((_, ev)) => self.send(src, Msg::FetchReply(ev.clone()), ev.size(), cx),
            None => cx.stats.inc("fetch_miss", 1),
        }
    }

    fn has_tips(&self, tips: &[Tip]) -> bool {
        tips.iter().all(|t| {
            self.store.contains_key(&t.0)
                || if self.calm {
                    self.retired(t.1, t.2) || self.fseq.get(&t.1).is_some_and(|&f| t.2 <= f)
                } else {
                    self.settled(&t.0, (t.1, t.2, t.3))
                }
        })
    }

    fn on_frontier(&mut self, tips: Vec<Tip>, src: usize, cx: &mut Ctx) {
        if !self.has_tips(&tips) {
            cx.sim.at(cx.fetch_after, Action::Sync { node: self.i, src, tips });
            return; // walk only once every advertised tip is here or settled
        }
        let mut stack: Vec<String> = tips.into_iter().map(|t| t.0).collect();
        while let Some(x) = stack.pop() {
            // already known, or already stable and folded
            if self.known[src].contains(&x) || (!self.ledger.live.contains_key(&x) && !self.calm_folded.contains(&x)) {
                continue;
            }
            stack.extend(self.store[&x].1.parents.iter().cloned());
            self.known[src].insert(x);
        }
    }

    pub fn sync(&mut self, src: usize, tips: Vec<Tip>, cx: &mut Ctx) {
        if self.has_tips(&tips) || cx.sim.t - self.last_sync < cx.rtx {
            return; // gap closed, or this node synced recently (one sync per node per window)
        }
        self.last_sync = cx.sim.t;
        cx.stats.inc("syncs", 1);
        let mine = self.tip_ids();
        let size = HASH * mine.len() + 8;
        self.send(src, Msg::Sync(mine), size, cx);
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
            self.send(src, Msg::SyncReply(batch), size, cx);
        }
    }

    fn deliver(&mut self, ev: CausalEvent, cx: &mut Ctx) {
        let mut work = vec![ev];
        while let Some(ev) = work.pop() {
            // The canonical order and the fold rule rely on a child sorting above its parents
            // (lean/RFSA/Protocol.lean); a peer's hash covers its height but not its correctness.
            // A stored parent's height is its own; a settled one's is what the reference claims.
            let refs = ev.refs.len() == ev.parents.len();
            let low = ev.parents.iter().enumerate().any(|(k, p)| {
                let h = self.store.get(p).map(|(_, e)| e.height).or(refs.then(|| ev.refs[k].2));
                h.is_some_and(|h| h >= ev.height)
            });
            if low {
                cx.stats.inc("bad_height", 1);
                continue;
            }
            if ev.author >= self.n {
                // a newcomer's: the votes admitting it are ancestors, delivered in this batch but
                // not yet tallied
                self.tally(cx);
            }
            self.count += 1;
            self.tips.retain(|t| !ev.parents.contains(&t.0));
            self.tips.push((ev.id.clone(), ev.author, ev.seq, ev.height));
            self.max_h = self.max_h.max(ev.height);
            let top = self.top.entry(ev.author).or_default();
            *top = (*top).max(ev.seq);
            self.ledger.add(&ev);
            if let Ok(op) = S::Operation::deserialize(&ev.payload) {
                if let Some(tx) = self.ledger.base.dedup_id(&op) {
                    if let (Some(src), Some(q)) = (ev.payload["_xsrc"].as_str(), ev.payload["_xseq"].as_u64()) {
                        if let Some(s) = ev.payload["_xsettled"].as_u64() {
                            let dropped = self.ledger.advance_xshard_floor(src, s);
                            for id in dropped {
                                self.seen_xshard.remove(&id);
                            }
                        }
                        let floor = self.ledger.xshard_floor.get(src).copied().unwrap_or(0);
                        if q > floor {
                            self.ledger.seen_tx_seq.entry(tx.to_string()).or_insert_with(|| (src.to_string(), q));
                            self.seen_xshard.insert(tx.to_string());
                        }
                    } else {
                        self.seen_xshard.insert(tx.to_string());
                    }
                }
            }
            if ev.payload["op"] == "evict" {
                let k = ev.payload["epoch"].as_u64().unwrap_or(0);
                self.votes.entry(k).or_default().insert(ev.author, ev.clone());
                if ev.author == self.i && k == self.epoch {
                    // also when replayed: a restarted node never votes twice
                    self.my_vote = Some(vote_change(&ev));
                    self.epoch_vote_at.get_or_insert(cx.sim.t);
                }
                for g in self.void.get_mut(&ev.author).into_iter().flatten() {
                    if g.1.is_none() && k > g.2 {
                        g.1 = Some(ev.seq); // its first vote after eviction: back in
                    }
                }
            }
            if self.is_void(&ev) {
                self.ledger.void(&ev.id);
                (cx.hook)(self.i, &ev);
            } else if self.is_calm_key_op(&ev) {
                let applied = self.ledger.fold_calm(&ev.id);
                self.calm_folded.insert(ev.id.clone());
                self.needs_wal_sync = true;
                (cx.hook)(self.i, &ev);
                self.pending_calm_notices.push(json!({"final": ev.id, "applied": applied}));
            } else {
                (cx.hook)(self.i, &ev);
            }
            // stored before its children are checked: they find it here
            self.stored += 1;
            let id = ev.id.clone();
            self.store.insert(id.clone(), (self.stored, ev));
            for c in self.waiting.remove(&id).unwrap_or_default() {
                if self.pending.get(&c).is_some_and(|ch| self.missing(ch).is_empty()) {
                    let child = self.pending.remove(&c).unwrap();
                    self.unwait(&child);
                    work.push(child);
                }
            }
        }
        self.tally(cx);
    }

    // --- housekeeping
    /// Fold the longest stable canonical prefix; folded events leave the store, and so do gone ones
    /// on the way. Then settle pending events: drop the settled ones, and deliver those whose
    /// missing parents have become settled.
    pub fn compact(&mut self, cx: &mut Ctx) {
        if self.joining.is_some() {
            return;
        }
        let mut out = match &self.my_vote {
            None => self.out.clone(),
            Some(v) => self.out.intersection(&v.0).copied().collect(),
        };
        out.retain(|j| !self.pinned.contains(j));
        let pending: Vec<BTreeMap<usize, u64>> =
            self.votes.get(&self.epoch).map(|vs| vs.values().map(vote_out).collect()).unwrap_or_default();
        let mut passed = vec![]; // gone entries skipped on the way: they leave once every member knows
        for (h, author, eid) in self.ledger.sorted_live() {
            let seq = self.store[&eid].1.seq;
            if self.gone(author, seq) {
                passed.push((author, seq, eid));
                continue;
            }
            // a pending vote that hasn't seen this event may still make it void
            if !is_stable(&eid, &self.known, self.i, &out) || pending.iter().any(|p| p.get(&author).is_some_and(|&s| seq > s)) {
                break;
            }
            let ev = self.store[&eid].1.clone();
            self.ledger.fold(&eid);
            self.enqueue_xshard_on_fold(&ev, cx);
            let f = self.fseq.entry(author).or_default();
            *f = (*f).max(seq); // each of an author's events descends from the last
            let applied = self.ledger.final_outcome(&eid).flatten();
            (cx.notice)(json!({"final": eid, "applied": applied}));
            cx.stats.fold_lag_h.push(self.max_h - h); // how far behind the frontier
            for k in &mut self.known {
                k.remove(&eid);
            }
            self.store.remove(&eid);
        }
        let votes: Vec<&CausalEvent> = self.store.values().map(|(_, e)| e).filter(|e| e.payload["op"] == "evict").collect();
        let back: HashSet<(usize, u64)> = votes.iter().map(|e| (e.author, e.seq)).collect();
        let retiring: HashSet<usize> = votes.iter().flat_map(|e| vote_change(e).2).collect();
        for (author, seq, eid) in passed {
            let gaps = self.void.get(&author).into_iter().flatten();
            let hi = gaps.filter_map(|&(lo, hi, _)| hi.filter(|&h| lo < seq && seq < h)).next();
            // the vote that brought its author back (or retired it) is folded: every member holds it
            let known = |h: u64| if h == RETIRED { !retiring.contains(&author) } else { !back.contains(&(author, h)) };
            if hi.is_some_and(known) {
                self.ledger.drop(&eid);
                for k in &mut self.known {
                    k.remove(&eid);
                }
                self.store.remove(&eid);
            }
        }
        let min_live = self.ledger.sorted_live().into_iter().next();
        let mut calm_ready: Vec<(u64, usize, String, u64)> = self
            .calm_folded
            .iter()
            .filter_map(|eid| self.store.get(eid).map(|(_, ev)| (ev.height, ev.author, ev.id.clone(), ev.seq)))
            .collect();
        calm_ready.sort();
        for (h, author, eid, seq) in calm_ready {
            let lower_live = self.ledger.live.values().any(|&(_, a, ref id, _)| {
                a == author && self.store.get(id).is_some_and(|(_, ev)| ev.seq < seq)
            });
            if lower_live
                || !is_stable(&eid, &self.known, self.i, &out)
                || pending.iter().any(|p| p.get(&author).is_some_and(|&s| seq > s))
            {
                continue;
            }
            self.calm_folded.remove(&eid);
            if !self.gone(author, seq) {
                let f = self.fseq.entry(author).or_default();
                *f = (*f).max(seq);
                if min_live.as_ref().is_none_or(|k| (h, author, &eid) < (k.0, k.1, &k.2)) {
                    self.ledger.folded = self.ledger.folded.take().max(Some((h, author, eid.clone())));
                }
            }
            for k in &mut self.known {
                k.remove(&eid);
            }
            self.store.remove(&eid);
        }
        // Prune closed non-RETIRED void gaps once fseq >= hi and no live/pending event precedes hi.
        let void_authors: Vec<usize> = self.void.keys().copied().collect();
        for author in void_authors {
            let fseq = self.fseq.get(&author).copied().unwrap_or(0);
            let min_live_seq = self
                .store
                .values()
                .map(|(_, ev)| ev)
                .chain(self.pending.values())
                .filter(|ev| ev.author == author)
                .map(|ev| ev.seq)
                .min()
                .unwrap_or(u64::MAX);
            if let Some(gaps) = self.void.get_mut(&author) {
                gaps.retain(|&(_, hi, _)| !hi.is_some_and(|h| h < RETIRED && fseq >= h && min_live_seq >= h));
            }
        }
        self.void.retain(|_, gs| !gs.is_empty());
        let mut ids: Vec<String> = self.pending.keys().cloned().collect();
        ids.sort();
        for eid in &ids {
            let ev = &self.pending[eid];
            if self.settled_event(ev) {
                let ev = self.pending.remove(eid).unwrap();
                self.unwait(&ev);
                cx.stats.inc("dropped_settled", 1);
            }
        }
        for eid in &ids {
            if self.pending.get(eid).is_some_and(|ev| self.missing(ev).is_empty()) {
                let ev = self.pending.remove(eid).unwrap();
                self.unwait(&ev);
                self.deliver(ev, cx);
            }
        }
        self.announce_changes(cx);
    }

    /// The tentative state: the checkpoint plus every unstable operation, in canonical order.
    pub fn state(&self) -> S {
        self.ledger.state()
    }

    /// What became of event `id` here: {"stage": "tentative" | "final" | "voided" | "unknown",
    /// "applied": whether the operation took effect (null for a vote)}.
    pub fn status(&self, id: &str) -> Value {
        if let Some((_, ev)) = self.store.get(id) {
            if self.is_void(ev) {
                return json!({"stage": "voided", "applied": false});
            }
            if self.calm && self.calm_folded.contains(id) {
                return json!({"stage": "final", "applied": self.ledger.final_outcome(id).flatten().unwrap_or(true)});
            }
            if self.calm
                && !self.can_evict
                && !self.out.contains(&ev.author)
                && self.ledger.is_op_monotonic(id) == Some(true)
                && self.ledger.outcomes().get(id) == Some(&true)
            {
                return json!({"stage": "final", "applied": true});
            }
            return json!({"stage": "tentative", "applied": self.ledger.outcomes().get(id)});
        }
        match self.ledger.final_outcome(id) {
            Some(None) => json!({"stage": "voided", "applied": false}), // or a vote
            Some(Some(applied)) => json!({"stage": "final", "applied": applied}),
            None => json!({"stage": "unknown"}),
        }
    }

    /// Announce each unstable operation whose outcome changed since the last compaction.
    fn announce_changes(&mut self, cx: &mut Ctx) {
        let now = self.ledger.outcomes();
        for (id, &applied) in &now {
            if self.tentative.get(id).is_some_and(|&before| before != applied) {
                (cx.notice)(json!({"changed": id, "applied": applied}));
            }
        }
        self.tentative = now;
    }
}

#[cfg(test)]
mod height_tests {
    use super::*;
    use crate::apps::bank::BankLedger;

    struct Drop;
    impl Net for Drop {
        fn send(&mut self, _: &mut Sim<Action>, _: Msg, _: Option<usize>, _: &str, _: &str, _: usize) {}
    }

    #[test]
    fn rejects_a_child_not_above_its_parent() {
        let mut cx = Ctx {
            sim: Sim::default(),
            net: Box::new(Drop),
            stats: Stats::default(),
            hook: Box::new(|_, _| {}),
            notice: Box::new(|_| {}),
            n: 2,
            fetch_after: 1.0,
            rtx: 1.0,
            hb: 50.0,
            t_evict: None,
            t_retire: None,
        };
        let mut nd = Node::new(0, vec!["0".into(), "1".into()], BankLedger::default());
        let op = json!({"op": "deposit", "acct": "a", "amt": 1});
        let parent = nd.emit(op.clone(), &mut cx); // height 1
        for (h, ok) in [(1, false), (2, true)] {
            let mut ev = CausalEvent::new(1, h, h, vec![parent.clone()], op.clone());
            ev.refs = vec![(0, 1, 1)];
            nd.on_msg(Some(1), Msg::Event(ev.clone()), &mut cx);
            assert_eq!(nd.store.contains_key(&ev.id), ok, "height {h}");
        }
        assert_eq!(cx.stats.counters["bad_height"], 1);
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::apps::bank::BankLedger;
    use std::collections::BTreeMap;

    struct NoNet;
    impl Net for NoNet {
        fn send(&mut self, _: &mut Sim<Action>, _: Msg, _: Option<usize>, _: &str, _: &str, _: usize) {}
    }

    fn cx(n: usize) -> Ctx {
        Ctx {
            sim: Sim::default(),
            net: Box::new(NoNet),
            stats: Stats::default(),
            hook: Box::new(|_, _| {}),
            notice: Box::new(|_| {}),
            n,
            fetch_after: 10.0,
            rtx: 200.0,
            hb: 50.0,
            t_evict: None,
            t_retire: None,
        }
    }

    #[test]
    fn snapshot_preserves_calm_folded_without_double_apply() {
        let mut sm = BankLedger(BTreeMap::from([("m0".into(), 1000), ("x0".into(), 1000)]));
        let mut c = cx(2);
        let peers = vec!["127.0.0.1:7000".into(), "127.0.0.1:7001".into()];
        let mut n0 = Node::new(0, peers.clone(), sm.clone());
        n0.calm = true;
        n0.mono_keys.insert("m0".into());

        let eid = n0.emit(json!({"op": "deposit", "acct": "m0", "amt": 40}), &mut c);
        assert!(n0.calm_folded.contains(&eid));
        assert_eq!(n0.state().0["m0"], 1040);
        assert_eq!(n0.ledger.live.len(), 0);

        sm.0.clear();
        let mut n2 = Node::joiner("127.0.0.1:7002".into(), peers[0].clone(), sm);
        n2.calm = true;
        n2.mono_keys.insert("m0".into());
        let mut snap = Snapshot {
            epoch: n0.epoch,
            out: n0.out.clone(),
            peers: vec![peers[0].clone(), peers[1].clone(), "127.0.0.1:7002".into()],
            void: n0.void.clone(),
            base: n0.ledger.base.snapshot().unwrap(),
            folded: n0.ledger.folded.clone(),
            fseq: n0.fseq.clone(),
            store: n0.store.values().map(|(_, e)| e.clone()).collect(),
            count: n0.count,
            tips: n0.tips.clone(),
            max_h: n0.max_h,
            top: n0.top.clone(),
            calm_folded: n0.calm_folded.clone(),
            seen_tx: Default::default(),
            acked_xshard: Default::default(),
            cluster_id: n0.cluster_id.clone(),
            next_xseq: n0.next_xseq,
            xshard_tx_seq: n0.xshard_tx_seq.clone(),
            acked_base: n0.acked_base,
            seen_tx_seq: n0.ledger.seen_tx_seq.clone(),
            xshard_floor: n0.ledger.xshard_floor.clone(),
        };
        snap.store.sort_by_key(|e| e.seq);
        n2.on_msg(None, Msg::Snapshot(Box::new(snap)), &mut c);
        assert_eq!(n2.state().0["m0"], 1040, "calm_folded must not double-apply on snapshot install");
        assert_eq!(n2.ledger.live.len(), 0);
        assert_eq!(n2.status(&eid), json!({"stage": "final", "applied": true}));
    }

    #[test]
    fn snapshot_preserves_seen_tx_without_double_credit() {
        let mut sm = BankLedger(BTreeMap::from([("s1".into(), 1000)]));
        let mut c = cx(2);
        let peers = vec!["127.0.0.1:7100".into(), "127.0.0.1:7101".into()];
        let mut n0 = Node::new(0, peers.clone(), sm.clone());
        let tx_id = "tx_deadbeef".to_string();

        // Simulate receiving XShardCredit and compacting it out of store.
        let payload = json!({"op": "deposit", "acct": "s1", "amt": 150, "tx_id": tx_id});
        n0.on_msg(
            None,
            Msg::XShardCredit {
                tx_id: tx_id.clone(),
                from: "127.0.0.1:7200".into(),
                payload: payload.clone(),
                src_shard: String::new(),
                xseq: 0,
                settled: 0,
            },
            &mut c,
        );
        assert_eq!(n0.state().0["s1"], 1150);
        for eid in n0.store.keys().cloned().collect::<Vec<_>>() {
            n0.known[1].insert(eid);
        }
        n0.compact(&mut c);
        assert!(n0.store.is_empty(), "credit event must leave store after compaction");
        assert!(n0.ledger.seen_tx.contains(&tx_id));

        // Joiner starts from compacted snapshot and receives a late retry of the same XShardCredit.
        sm.0.clear();
        let mut n2 = Node::joiner("127.0.0.1:7102".into(), peers[0].clone(), sm);
        let snap = Snapshot {
            epoch: n0.epoch,
            out: n0.out.clone(),
            peers: vec![peers[0].clone(), peers[1].clone(), "127.0.0.1:7102".into()],
            void: n0.void.clone(),
            base: n0.ledger.base.snapshot().unwrap(),
            folded: n0.ledger.folded.clone(),
            fseq: n0.fseq.clone(),
            store: vec![],
            count: n0.count,
            tips: n0.tips.clone(),
            max_h: n0.max_h,
            top: n0.top.clone(),
            calm_folded: n0.calm_folded.clone(),
            seen_tx: n0.ledger.seen_tx.clone(),
            acked_xshard: n0.acked_xshard.clone(),
            cluster_id: n0.cluster_id.clone(),
            next_xseq: n0.next_xseq,
            xshard_tx_seq: n0.xshard_tx_seq.clone(),
            acked_base: n0.acked_base,
            seen_tx_seq: n0.ledger.seen_tx_seq.clone(),
            xshard_floor: n0.ledger.xshard_floor.clone(),
        };
        n2.on_msg(None, Msg::Snapshot(Box::new(snap)), &mut c);
        assert_eq!(n2.state().0["s1"], 1150);
        n2.on_msg(
            None,
            Msg::XShardCredit {
                tx_id,
                from: "127.0.0.1:7200".into(),
                payload,
                src_shard: String::new(),
                xseq: 0,
                settled: 0,
            },
            &mut c,
        );
        assert_eq!(n2.state().0["s1"], 1150, "joiner must ignore late cross-shard retry after compaction");
    }

    #[test]
    fn xshard_watermark_prunes_seen_tx_and_acked_xshard() {
        let sm = BankLedger(BTreeMap::from([("s1".into(), 100_000), ("s2".into(), 100_000)]));
        let mut c = cx(2);
        let peers = vec!["127.0.0.1:7300".into(), "127.0.0.1:7301".into()];
        let mut n0 = Node::new(0, peers, sm);

        // Target side: receive > XSHARD_KEEP credits with advancing `settled` watermark.
        let total = XSHARD_KEEP + 40;
        for q in 1..=total {
            let tx_id = format!("tx_{q}");
            let payload = json!({"op": "deposit", "acct": "s1", "amt": 1, "tx_id": tx_id});
            let settled = q.saturating_sub(XSHARD_KEEP);
            n0.on_msg(
                None,
                Msg::XShardCredit {
                    tx_id,
                    from: "127.0.0.1:7400".into(),
                    payload,
                    src_shard: "shard_a".into(),
                    xseq: q,
                    settled,
                },
                &mut c,
            );
        }
        assert_eq!(n0.state().0["s1"], 100_000 + total as i64);
        assert!(n0.ledger.seen_tx.len() <= XSHARD_KEEP as usize);
        assert!(n0.seen_xshard.len() <= XSHARD_KEEP as usize);
        assert_eq!(n0.ledger.xshard_floor.get("shard_a").copied(), Some(total - XSHARD_KEEP));

        // Late retry of an already-settled xseq=1 must be dropped without crediting again.
        n0.on_msg(
            None,
            Msg::XShardCredit {
                tx_id: "tx_1".into(),
                from: "127.0.0.1:7400".into(),
                payload: json!({"op": "deposit", "acct": "s1", "amt": 500, "tx_id": "tx_1"}),
                src_shard: "shard_a".into(),
                xseq: 1,
                settled: total - XSHARD_KEEP,
            },
            &mut c,
        );
        assert_eq!(n0.state().0["s1"], 100_000 + total as i64);

        // Source side: enqueue > XSHARD_KEEP outbox items and acknowledge all of them.
        for q in 1..=total {
            let ev = CausalEvent::new(
                0,
                q,
                q,
                vec![],
                json!({
                    "op": "withdraw_if",
                    "acct": "s2",
                    "amt": 1,
                    "xshard": {"to": ["127.0.0.1:7400"], "acct": "dst"}
                }),
            );
            n0.ledger.remember(ev.id.clone(), Some(true));
            n0.enqueue_xshard_on_fold(&ev, &mut c);
            assert!(!n0.outbox.is_empty(), "expected outbox item for q={q}");
            n0.on_msg(Some(1), Msg::XShardAck(ev.id), &mut c);
        }
        assert!(n0.outbox.is_empty());
        assert!(n0.acked_base >= total - XSHARD_KEEP);
        assert!(n0.acked_xshard.len() <= XSHARD_KEEP as usize);
        assert!(n0.xshard_tx_seq.len() <= XSHARD_KEEP as usize);
    }

    #[test]
    fn void_gaps_prune_after_rejoin_compaction() {
        let sm = BankLedger(BTreeMap::from([("a".into(), 1000)]));
        let mut c = cx(2);
        let peers = vec!["127.0.0.1:7500".into(), "127.0.0.1:7501".into()];
        let mut n0 = Node::new(0, peers, sm);
        n0.void.insert(1, vec![(2, Some(5), 1), (10, Some(RETIRED), 2)]);
        n0.fseq.insert(1, 5);
        n0.compact(&mut c);
        assert_eq!(n0.void.get(&1), Some(&vec![(10, Some(RETIRED), 2)]));
    }

    #[test]
    fn stalled_epoch_recovers_after_mid_vote_death() {
        let sm = BankLedger(BTreeMap::from([("a".into(), 100)]));
        let mut c = cx(4);
        c.t_evict = Some(1.0);
        let peers = vec![
            "127.0.0.1:7600".into(),
            "127.0.0.1:7601".into(),
            "127.0.0.1:7602".into(),
            "127.0.0.1:7603".into(),
        ];
        let mut n0 = Node::new(0, peers.clone(), sm);
        // Nodes 0, 1, 2 heard recently; node 3 fell silent at t=0.
        n0.heard.insert(1, 3.0);
        n0.heard.insert(2, 3.0);
        n0.heard.insert(3, 0.0);

        // Node 0 initiates an add-peer vote at t=0.1; node 3 dies before voting.
        c.sim.t = 0.1;
        n0.vote((BTreeSet::new(), vec!["127.0.0.1:7604".into()], BTreeSet::new()), &mut c);
        assert_eq!(n0.epoch, 0);
        assert!(n0.my_vote.is_some());

        // Past 2.5 * t_evict, node 0 detects node 3 is a silent non-voter while quorum remains.
        c.sim.t = 3.1;
        n0.heard.insert(1, 3.0);
        n0.heard.insert(2, 3.0);
        n0.advertise(&mut c);
        assert_eq!(n0.epoch, 1, "stalled epoch must advance when a non-voter went permanently silent");
    }
}
