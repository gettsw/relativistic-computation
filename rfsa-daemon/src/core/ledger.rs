//! A state machine's checkpoint (every stable operation applied) plus the unstable operations,
//! replayed on a copy in canonical order (height, author, id) for the tentative state.
use std::collections::HashMap;

use serde::{Deserialize, Serialize};

use super::event::CausalEvent;
use crate::sm::StateMachine;

/// (height, author, event_id, op); the first three are the canonical order (ids are unique). op is
/// None for a membership vote, a voided write, or a payload this application can't parse.
pub type Entry<O> = (u64, usize, String, Option<O>);

/// An entry's place in the canonical order: (height, author, id).
pub type Key = (u64, usize, String);

#[derive(Serialize, Deserialize)]
#[serde(bound = "")]
pub struct Ledger<S: StateMachine> {
    pub base: S,
    pub live: HashMap<String, Entry<S::Operation>>,
    #[serde(default)]
    pub folded: Option<Key>, // the greatest key in the checkpoint
}

impl<S: StateMachine> Ledger<S> {
    pub fn new(base: S) -> Self {
        Ledger { base, live: HashMap::new(), folded: None }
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
        if let Some(op) = &ent.3 {
            let _ = self.base.apply(op); // Err: a no-op on every replica
        }
    }

    /// Remove a no-op entry out of order (a gone event): it changes nothing, and it must not move
    /// `folded`, which only stable entries may.
    pub fn drop(&mut self, eid: &str) {
        self.live.remove(eid);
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
