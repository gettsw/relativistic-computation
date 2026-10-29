"""Property-based search for counterexamples to Theorem 1 (needs `hypothesis`).

Scale with FUZZ_EXAMPLES=100000 pytest rfsa_sim/tests/test_fuzz.py
"""
import copy
import os

import pytest
from hypothesis import given, settings, strategies as st

from rfsa_sim.agents.base import RFSAAgent
from rfsa_sim.agents.router import Router
from rfsa_sim.core.event import is_concurrent

EXAMPLES = int(os.environ.get("FUZZ_EXAMPLES", 2000))
fuzz = settings(max_examples=EXAMPLES, deadline=None, database=None)


def commutative(q, evs):
    return {"sum": q["sum"] + sum(e.payload["v"] for e in evs),
            "seen": q["seen"] | {e.event_id for e in evs}}, []


def last_writer_wins(q, evs):
    return {"sum": next(iter(evs)).payload["v"], "seen": q["seen"]}, []


Q0 = {"sum": 0, "seen": frozenset()}
# action, which agent / which in-flight message, value
SCRIPT = st.lists(st.tuples(st.sampled_from(["emit", "deliver", "drop", "dup"]),
                            st.integers(0, 10**6), st.integers(1, 9)), max_size=80)


def execute(delta, n, script):
    """Adversarial network: any in-flight message may be delivered next, lost, or duplicated.
    Lost messages are retransmitted at the end (without retransmission a dropped event
    stalls its causal successors forever, so convergence cannot be asked of it)."""
    agents = [RFSAAgent(i, n, delta, Q0) for i in range(n)]
    flight, lost, events = [], [], []

    def bcast(src, evs):
        for e in evs:
            events.append(e)
            flight.extend((a.id, e) for a in agents if a.id != src)

    for op, x, v in script:
        if op == "emit":
            a = agents[x % n]
            bcast(a.id, a.emit({"v": v}))
        elif flight:
            i = x % len(flight)
            if op == "deliver":
                dst, e = flight.pop(i)
                bcast(dst, agents[dst].receive(e))
            elif op == "drop":
                lost.append(flight.pop(i))
            else:
                flight.append(flight[i])
    flight.extend(lost)
    while flight:
        dst, e = flight.pop()
        bcast(dst, agents[dst].receive(e))
    return agents, events


@fuzz
@given(st.integers(2, 5), SCRIPT)
def test_commutative_operator_always_converges(n, script):
    agents, events = execute(commutative, n, script)
    assert all(not a.pending for a in agents)
    assert all(a.q == agents[0].q for a in agents)
    assert agents[0].q["seen"] == {e.event_id for e in events}


@fuzz
@given(st.integers(2, 5), SCRIPT)
def test_every_concurrent_pair_commutes(n, script):
    _, events = execute(commutative, n, script)
    for i, a in enumerate(events):
        for b in events[i + 1:]:
            if is_concurrent(a, b):
                assert Router.check_commutativity(commutative, copy.deepcopy(Q0), a, b)


def test_fuzzer_finds_counterexample_for_noncommutative_operator():
    @fuzz
    @given(st.integers(2, 5), SCRIPT)
    def prop(n, script):
        agents, _ = execute(last_writer_wins, n, script)
        assert all(a.q == agents[0].q for a in agents)

    with pytest.raises(AssertionError):
        prop()
