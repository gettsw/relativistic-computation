//! The only pruning rule: an event may leave memory once every member is known to hold it.
use std::collections::{BTreeSet, HashSet};

/// known[j]: ids peer j is known to hold (from its frontier adverts); `out`: evicted peers.
pub fn is_stable(eid: &str, known: &[HashSet<String>], me: usize, out: &BTreeSet<usize>) -> bool {
    known.iter().enumerate().all(|(j, k)| j == me || out.contains(&j) || k.contains(eid))
}
