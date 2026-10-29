//! Replicated account ledger: checkpoint of the stable prefix plus unstable entries, replayed in
//! canonical order (height, author, id).
use std::collections::{BTreeMap, HashMap};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use super::event::CausalEvent;

/// (height, author, event_id, op, acct, amt); derived Ord is the canonical order (ids are unique).
pub type Entry = (u64, usize, String, String, String, i64);

pub type Balances = BTreeMap<String, i64>;

const MAX_AMT: i64 = 1_000_000_000_000;

/// Ingress check for payloads from clients or peers: `apply` panics on an unknown account.
pub fn valid_payload(p: &Value, accounts: &Balances) -> bool {
    let op = matches!(p.get("op").and_then(Value::as_str), Some("deposit" | "withdraw" | "withdraw_if"));
    let acct = p.get("acct").and_then(Value::as_str).is_some_and(|a| accounts.contains_key(a));
    let amt = p.get("amt").and_then(Value::as_i64).is_some_and(|a| (0..=MAX_AMT).contains(&a));
    op && acct && amt
}

fn apply(bal: &mut Balances, (_, _, _, op, acct, amt): &Entry) {
    if !matches!(op.as_str(), "deposit" | "withdraw" | "withdraw_if") {
        return; // a membership vote, or a voided write: no account
    }
    let b = bal.get_mut(acct).unwrap_or_else(|| panic!("unknown account {acct:?}"));
    match op.as_str() {
        "deposit" => *b += amt,
        "withdraw" => *b -= amt,
        "withdraw_if" if *b >= *amt => *b -= amt,
        _ => {} // rejected withdraw_if
    }
}

#[derive(Serialize, Deserialize)]
pub struct Ledger {
    pub base: Balances,
    pub live: HashMap<String, Entry>,
}

impl Ledger {
    pub fn new(accounts: Balances) -> Self {
        Ledger { base: accounts, live: HashMap::new() }
    }

    pub fn add(&mut self, ev: &CausalEvent) {
        let p = &ev.payload;
        let s = |k: &str| p.get(k).and_then(|v| v.as_str()).unwrap_or_default().to_string();
        let amt = p.get("amt").and_then(|v| v.as_i64()).unwrap_or(0);
        self.live.insert(ev.id.clone(), (ev.height, ev.author, ev.id.clone(), s("op"), s("acct"), amt));
    }

    /// An evicted node's write past its cut: it stays in the order but has no effect.
    pub fn void(&mut self, eid: &str) {
        if let Some(e) = self.live.get_mut(eid) {
            e.3 = "void".into();
        }
    }

    /// Move a stable entry into the checkpoint. Callers fold in canonical order.
    pub fn fold(&mut self, eid: &str) {
        let ent = self.live.remove(eid).expect("fold of unknown entry");
        apply(&mut self.base, &ent);
    }

    pub fn sorted_live(&self) -> Vec<Entry> {
        let mut v: Vec<Entry> = self.live.values().cloned().collect();
        v.sort();
        v
    }

    pub fn balances(&self) -> Balances {
        let mut bal = self.base.clone();
        for ent in self.sorted_live() {
            apply(&mut bal, &ent);
        }
        bal
    }
}
