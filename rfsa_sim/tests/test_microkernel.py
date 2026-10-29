import pytest

from rfsa_sim.agents.router import Router
from rfsa_sim.sim.microkernel_sim import (Ledger, LedgerNode, apply_entry, ledger_delta,
                                          naive_delta, simulate)

ACC = {"acct": 100}


def wif(amt):
    return {"op": "withdraw_if", "acct": "acct", "amt": amt}


def test_validator_separates_ledger_from_apply_on_arrival():
    a, b = LedgerNode(0, 2, ACC), LedgerNode(1, 2, ACC)
    e1, e2 = a.emit(wif(80))[0], b.emit(wif(50))[0]
    assert Router.audit(naive_delta, dict(ACC), [e1, e2]) == [(e1, e2)]  # order-dependent
    assert Router.audit(ledger_delta, a.q, [e1, e2]) == []               # commutes


def test_conflicting_concurrent_withdrawals_resolve_identically_everywhere():
    A, B, C = (LedgerNode(i, 3, ACC) for i in range(3))
    t1, t2 = A.emit(wif(80))[0], B.emit(wif(50))[0]  # only one can fit in 100
    for node, evs in ((C, (t2, t1)), (A, (t2,)), (B, (t1,))):
        for e in evs:
            node.receive(e)
    finals = [n.balances["acct"] for n in (A, B, C)]
    assert len(set(finals)) == 1 and finals[0] in (20, 50)  # exactly one winner, same everywhere


def test_dependent_event_is_held_until_its_cause_arrives():
    A, B, C = (LedgerNode(i, 3, ACC) for i in range(3))
    dep = A.emit({"op": "deposit", "acct": "acct", "amt": 500})[0]
    B.receive(dep)
    wd = B.emit({"op": "withdraw", "acct": "acct", "amt": 550})[0]
    C.receive(wd)
    assert C.balances["acct"] == 100 and C.pending == [wd]  # prototype applied it: -450
    C.receive(dep)
    assert C.balances["acct"] == 50 and not C.pending


@pytest.mark.parametrize("seed", range(6))
def test_network_converges_to_canonical_replay_with_bounded_state(seed):
    nodes, _ = simulate(n=5, steps=300, seed=seed, jitter=4.0, record=True)
    events = [e for n in nodes for e in n.emitted]
    # oracle: replay every event ever emitted, in canonical order, from the initial balances
    oracle = {"alice": 100, "bob": 100}
    for ent in sorted(ledger_delta(Ledger(()), events)[0].live):
        apply_entry(oracle, ent)
    assert all(not n.pending for n in nodes)
    assert all(n.balances == oracle for n in nodes)
    assert any(n.buffered for n in nodes)                        # reordering really happened
    assert all(len(n.poset) <= 5 * (n.dmax + 1) for n in nodes)  # thermal horizon bound holds
    assert max(len(n.q.live) for n in nodes) < len(events) / 5   # log compacts via causal stability
