"""Nodes keep no ids beyond their store: references at or below the checkpoint count as present,
so a minute of writes leaves nothing behind, a late copy of a folded event is dropped, and an event
citing long-folded parents is delivered without fetching them."""
import random

from rfsa_sim.core.ledger import BankLedger
from rfsa_sim.core.node import CausalEvent, Cluster
from rfsa_sim.core.transport import Sim, Transport


def cluster(seed=0, loss=0.05):
    sim = Sim()
    net = Transport(sim, random.Random(seed), base=5, jitter=20, loss=loss)
    cl = Cluster(3, sim, net, BankLedger({"a": 100}), fetch_after=10, rtx=200)
    cl.start(50, [(i, 25 + i) for i in range(3)])
    return sim, cl


def test_a_minute_of_writes_leaves_nothing_behind():
    sim, cl = cluster()
    rng, sizes, writes = random.Random(1), [], 12_000  # 200 a second for 60 s
    for k in range(writes):
        op = rng.choice([("deposit", 7), ("withdraw_if", 15)])
        sim.at(5 * k, lambda k=k, op=op: cl.nodes[k % 3].emit({"op": op[0], "acct": "a", "amt": op[1]}))
    for t in range(0, 60_000, 1000):
        sim.at(t, lambda: sizes.append(max(len(nd.store) + len(nd.pending) for nd in cl.nodes)))
    sim.run(62_000)

    assert max(sizes[40:]) < 1000 and max(sizes[40:]) <= 2 * max(sizes[10:30]), sizes
    a, b, c = cl.nodes
    assert a.balances() == b.balances() == c.balances() and a.ledger.base == b.ledger.base == c.ledger.base
    assert a.count == b.count == c.count == writes
    assert not any(nd.store or nd.pending or nd.requested or any(nd.known) for nd in cl.nodes)


def test_late_copies_are_dropped_and_folded_parents_count_as_present():
    sim, cl = cluster(loss=0)
    events = []
    cl.hook = lambda i, ev: i == 0 and events.append(ev)
    for k in range(20):
        sim.at(10 * k, lambda k=k: cl.nodes[k % 3].emit({"op": "deposit", "acct": "a", "amt": 1}))
    sim.run(1000)
    a = cl.nodes[0]
    assert not a.store and a.ledger.base == {"a": 120}

    a.on_event(events[3], 1, "event")  # long folded: a duplicate
    assert cl.stats["dup_settled"] == 1 and not a.pending and a.ledger.base == {"a": 120}

    old = events[:2]  # cited by a lagging peer: folded here and gone from the store
    ev = CausalEvent(1, 999, 50, sorted(e.id for e in old), {"op": "deposit", "acct": "a", "amt": 5},
                     [e.ref() for e in sorted(old, key=lambda e: e.id)])
    fetches = cl.stats["fetch_requests"]
    a.on_event(ev, 1, "event")
    assert ev.id in a.store and not a.pending and cl.stats["fetch_requests"] == fetches
    assert a.balances() == {"a": 125}
