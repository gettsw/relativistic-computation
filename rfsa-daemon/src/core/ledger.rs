//! A state machine's checkpoint (every stable operation applied) plus the unstable operations,
//! replayed on a copy in canonical order (height, author, id) for the tentative state.
use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};

use serde::{Deserialize, Serialize};

use super::event::CausalEvent;
use crate::sm::StateMachine;

/// (height, author, event_id, op); the first three are the canonical order (ids are unique). op is
/// None for a membership vote, a voided write, or a payload this application can't parse.
pub type Entry<O> = (u64, usize, String, Option<O>);

/// An entry's place in the canonical order: (height, author, id).
pub type Key = (u64, usize, String);

/// How many folded entries' outcomes are kept for `status`.
const FINALS: usize = 10_000;

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Ledger<S: StateMachine> {
    pub base: S,
    pub live: HashMap<String, Entry<S::Operation>>,
    #[serde(default)]
    pub folded: Option<Key>, // the greatest key in the checkpoint
    // ponytail: the last FINALS folded outcomes, searched linearly; older ids answer "unknown"
    #[serde(default)]
    finals: VecDeque<(String, Option<bool>)>, // id -> applied (None: a vote, or void)
    #[serde(default, skip_serializing_if = "BTreeSet::is_empty")]
    pub seen_tx: BTreeSet<String>, // idempotency keys already folded into `base`
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub seen_tx_seq: BTreeMap<String, (String, u64)>, // tx_id -> (src_shard, xseq) for watermark pruning
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub xshard_floor: BTreeMap<String, u64>, // src_shard -> highest settled xseq already pruned
}

impl<S: StateMachine> Ledger<S> {
    pub fn new(base: S) -> Self {
        Ledger {
            base,
            live: HashMap::new(),
            folded: None,
            finals: VecDeque::new(),
            seen_tx: BTreeSet::new(),
            seen_tx_seq: BTreeMap::new(),
            xshard_floor: BTreeMap::new(),
        }
    }

    /// Advance the contiguous cross-shard settled floor for `src_shard` and prune older dedup keys.
    pub fn advance_xshard_floor(&mut self, src_shard: &str, settled: u64) -> Vec<String> {
        let cur = self.xshard_floor.get(src_shard).copied().unwrap_or(0);
        if settled <= cur {
            return Vec::new();
        }
        self.xshard_floor.insert(src_shard.to_string(), settled);
        let drop_ids: Vec<String> = self
            .seen_tx_seq
            .iter()
            .filter_map(|(id, (s, q))| (s == src_shard && *q <= settled).then(|| id.clone()))
            .collect();
        for id in &drop_ids {
            self.seen_tx_seq.remove(id);
            self.seen_tx.remove(id);
        }
        drop_ids
    }

    pub fn add(&mut self, ev: &CausalEvent) {
        let op = (ev.payload["op"] != "evict").then(|| S::Operation::deserialize(&ev.payload).ok()).flatten();
        self.live.insert(ev.id.clone(), (ev.height, ev.author, ev.id.clone(), op));
    }

    /// An evicted node's write past its cut: it stays in the order but has no effect.
    pub fn void(&mut self, eid: &str) {
        if let Some(e) = self.live.get_mut(eid) {
            e.3 = None;
        }
    }

    fn apply_with_dedup(base: &mut S, seen: &mut BTreeSet<String>, op: &S::Operation) -> bool {
        if let Some(tx) = base.dedup_id(op) {
            if !seen.insert(tx.to_string()) {
                return false;
            }
        }
        base.apply(op).is_ok()
    }

    /// Move a stable entry into the checkpoint. Callers fold in canonical order.
    pub fn fold(&mut self, eid: &str) {
        let ent = self.live.remove(eid).expect("fold of unknown entry");
        self.folded = self.folded.take().max(Some((ent.0, ent.1, ent.2.clone())));
        let applied = ent.3.as_ref().map(|op| Self::apply_with_dedup(&mut self.base, &mut self.seen_tx, op));
        self.remember(ent.2, applied);
    }

    /// CALM fast-fold for monotonic-only partition keys: applies directly to `base` on delivery
    /// without advancing `folded` (which tracks only the canonical global prefix).
    pub fn fold_calm(&mut self, eid: &str) -> Option<bool> {
        let ent = self.live.remove(eid).expect("fold_calm of unknown entry");
        let applied = ent.3.as_ref().map(|op| Self::apply_with_dedup(&mut self.base, &mut self.seen_tx, op));
        self.remember(ent.2, applied);
        applied
    }

    pub fn is_op_monotonic(&self, eid: &str) -> Option<bool> {
        self.live.get(eid).and_then(|e| e.3.as_ref()).map(|op| self.base.is_monotonic(op))
    }

    pub fn remember(&mut self, id: String, applied: Option<bool>) {
        self.finals.push_back((id, applied));
        if self.finals.len() > FINALS {
            self.finals.pop_front();
        }
    }

    /// A folded entry's outcome, if it is among the last FINALS: Some(applied), None for a vote or
    /// a voided write.
    pub fn final_outcome(&self, id: &str) -> Option<Option<bool>> {
        self.finals.iter().rev().find(|f| f.0 == id).map(|f| f.1)
    }

    /// Whether each unstable operation applies, replayed in canonical order (votes and voided
    /// writes left out).
    pub fn outcomes(&self) -> HashMap<String, bool> {
        let mut s = self.base.clone();
        let mut seen = self.seen_tx.clone();
        let ops = self.sorted().into_iter().filter_map(|e| Some((&e.2, e.3.as_ref()?)));
        ops.map(|(id, op)| (id.clone(), Self::apply_with_dedup(&mut s, &mut seen, op))).collect()
    }

    /// Remove a no-op entry out of order (a gone event): it changes nothing, and it must not move
    /// `folded`, which only stable entries may.
    pub fn drop(&mut self, eid: &str) {
        if self.live.remove(eid).is_some() {
            self.remember(eid.to_string(), None);
        }
    }

    fn sorted(&self) -> Vec<&Entry<S::Operation>> {
        let mut v: Vec<_> = self.live.values().collect();
        v.sort_by(|a, b| (a.0, a.1, &a.2).cmp(&(b.0, b.1, &b.2)));
        v
    }

    /// (height, author, id) of each unstable entry, in canonical order.
    pub fn sorted_live(&self) -> Vec<(u64, usize, String)> {
        self.sorted().into_iter().map(|e| (e.0, e.1, e.2.clone())).collect()
    }

    pub fn state(&self) -> S {
        let mut s = self.base.clone();
        let mut seen = self.seen_tx.clone();
        for op in self.sorted().into_iter().filter_map(|e| e.3.as_ref()) {
            let _ = Self::apply_with_dedup(&mut s, &mut seen, op);
        }
        s
    }
}
