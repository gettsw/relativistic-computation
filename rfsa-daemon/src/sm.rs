//! What an application plugs into the engine. The engine orders operations (the causal DAG,
//! canonical order height -> author -> id), decides membership and moves snapshots; the state
//! machine only applies operations. See src/apps for two implementations.
use serde::de::DeserializeOwned;
use serde::Serialize;

/// A replicated application. Every replica applies the same operations in the same order, so
/// `apply` must be deterministic: no clocks, no randomness, no I/O.
///
/// Serialize/Deserialize persist the state in state.json and show it to clients (`state`).
/// Clone gives the tentative view: the checkpoint plus not-yet-stable operations replayed on a copy.
pub trait StateMachine: Clone + Serialize + DeserializeOwned + 'static {
    /// One client write, as it travels in an event's payload. A JSON object whose "op" is "evict"
    /// is a membership vote, never an operation.
    type Operation: Clone + Serialize + DeserializeOwned;
    type Error: std::error::Error + From<serde_json::Error>;

    /// Apply one operation in canonical order. Err leaves the state unchanged, and since every
    /// replica gets the same Err the operation is simply a no-op everywhere.
    fn apply(&mut self, op: &Self::Operation) -> Result<(), Self::Error>;

    /// Ingress check against the checkpoint before a client's write is accepted; Err refuses it.
    /// Operations from peers skip this, so `apply` must still reject what it can't handle.
    fn check(&self, _op: &Self::Operation) -> Result<(), Self::Error> {
        Ok(())
    }

    /// The state for a joining or rejoining node (sent over TCP when big).
    fn snapshot(&self) -> Result<Vec<u8>, Self::Error> {
        Ok(serde_json::to_vec(self)?)
    }

    /// Replace the state with a snapshot's. Err leaves it unchanged.
    fn restore(&mut self, data: &[u8]) -> Result<(), Self::Error> {
        *self = serde_json::from_slice(data)?;
        Ok(())
    }

    /// Bytes the state costs in a snapshot, for the simulator's bandwidth accounting.
    fn wire_size(&self) -> usize {
        self.snapshot().map_or(0, |b| b.len())
    }

    /// Whether `op` is order-independent / monotonic (CALM): its own success never depends on
    /// prior ordering once checked, and on monotonic-only partition keys it folds immediately.
    fn is_monotonic(&self, _op: &Self::Operation) -> bool {
        false
    }

    /// Optional partition key touched by `op` for CALM per-key fast-folding.
    fn partition_key(&self, _op: &Self::Operation) -> Option<String> {
        None
    }

    /// If `op` triggers a cross-shard credit upon stabilizing, returns `(dest_peers, credit_op)`.
    fn xshard_target(&self, _op: &Self::Operation) -> Option<(Vec<String>, serde_json::Value)> {
        None
    }

    /// Optional idempotency key for cross-shard credits so concurrent retries apply at most once.
    fn dedup_id<'a>(&self, _op: &'a Self::Operation) -> Option<&'a str> {
        None
    }
}
