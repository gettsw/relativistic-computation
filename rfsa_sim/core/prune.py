"""The only pruning rule: an event may leave memory once every member is known to hold it.

Age cutoffs were measured and rejected (RESULTS.md section 9): above the largest stability lag
they free nothing that this rule doesn't, and below it they stall compaction for good."""


def is_stable(eid, known, me, out=()) -> bool:
    """known[j]: ids peer j is known to hold (from its frontier adverts); `out`: evicted peers."""
    return all(eid in k for j, k in enumerate(known) if j != me and j not in out)
