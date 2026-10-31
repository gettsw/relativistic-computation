//! A state machine's checkpoint (every stable operation applied) plus the unstable operations,
//! replayed on a copy in canonical order (height, author, id) for the tentative state.
use std::collections::{HashMap, VecDeque};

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
}

impl<S: StateMachine> Ledger<S> {
    pub fn new(base: S) -> Self {
        Ledger { base, live: HashMap::new(), folded: None, finals: VecDeque::new() }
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

    /// Move a stable entry into the checkpoint. Callers fold in canonical order.
    pub fn fold(&mut self, eid: &str) {
        let ent = self.live.remove(eid).expect("fold of unknown entry");
        self.folded = self.folded.take().max(Some((ent.0, ent.1, ent.2.clone())));
        let applied = ent.3.as_ref().map(|op| self.base.apply(op).is_ok()); // Err: a no-op everywhere
        self.remember(ent.2, applied);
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
        let ops = self.sorted().into_iter().filter_map(|e| Some((&e.2, e.3.as_ref()?)));
        ops.map(|(id, op)| (id.clone(), s.apply(op).is_ok())).collect()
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
        for op in self.sorted().into_iter().filter_map(|e| e.3.as_ref()) {
            let _ = s.apply(op);
        }
        s
    }
}
