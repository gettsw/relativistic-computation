//! A replicated key-value register, to show the engine holds nothing specific to the bank ledger.
//! put overwrites; cas writes only if the key holds `expect` (null: absent), so of concurrent cas
//! on one key exactly one wins, the same one on every replica.
use std::collections::BTreeMap;
use std::io;

use serde::{Deserialize, Serialize};

use crate::sm::StateMachine;

#[derive(Clone, Default, Serialize, Deserialize)]
#[serde(transparent)]
pub struct KvStore(pub BTreeMap<String, String>);

/// {"op": "put", "key": K, "val": V} or {"op": "cas", "key": K, "expect": V | null, "val": V}
#[derive(Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum KvOp {
    Put { key: String, val: String },
    Cas { key: String, #[serde(default)] expect: Option<String>, val: String },
}

impl StateMachine for KvStore {
    type Operation = KvOp;
    type Error = io::Error;

    fn apply(&mut self, op: &KvOp) -> io::Result<()> {
        match op {
            KvOp::Put { key, val } => drop(self.0.insert(key.clone(), val.clone())),
            KvOp::Cas { key, expect, val } if self.0.get(key) == expect.as_ref() => drop(self.0.insert(key.clone(), val.clone())),
            KvOp::Cas { .. } => return Err(io::Error::other("cas: value changed")), // lost the race: a no-op
        }
        Ok(())
    }
}
