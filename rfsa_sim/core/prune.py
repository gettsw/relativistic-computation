"""The only pruning rule: an event may leave memory once every peer is known to hold it.

Age cutoffs were measured and rejected (RESULTS.md section 9): above the largest stability lag
they free nothing that this rule doesn't, and below it they stall compaction for good."""


def is_stable(eid, known, me) -> bool:
    """known[j]: ids peer j is known to hold (from its frontier adverts)."""
    return all(eid in k for j, k in enumerate(known) if j != me)
