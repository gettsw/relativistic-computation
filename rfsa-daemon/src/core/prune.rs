//! The only pruning rule: an event may leave memory once every peer is known to hold it.
use std::collections::HashSet;

/// known[j]: ids peer j is known to hold (from its frontier adverts).
pub fn is_stable(eid: &str, known: &[HashSet<String>], me: usize) -> bool {
    known.iter().enumerate().all(|(j, k)| j == me || k.contains(eid))
}
