//! Rust port of the reference replica (rfsa_sim/core), generic over the replicated application
//! (sm::StateMachine). Behaviour is pinned by rfsa_sim/contract_golden.json; see
//! tests/contract_verification.rs.
pub mod core;
pub mod net;
pub mod scheduler;
pub mod sm;

/// The applications the daemon can run (--app).
pub mod apps {
    pub mod bank;
    pub mod kv;
}
