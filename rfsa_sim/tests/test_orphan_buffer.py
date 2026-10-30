"""A child that arrives before its parent waits in `pending`, then both are delivered parent first:
whether the parent turns up late, is lost and fetched, or (under heavy seeded jitter and loss)
any mix of the two. Nothing is dropped and nothing stays pending."""
import random

import pytest

from rfsa_sim.core.ledger import BankLedger
from rfsa_sim.core.node import Cluster
from rfsa_sim.core.transport import Sim, Transport


class ScriptedNet:
    """delay(kind, src, dst, nth) -> ms, or None to lose the message; nth counts per (kind, src, dst)."""

    def __init__(self, sim, delay):
        self.sim, self.delay, self.count = sim, delay, {}

    def send(self, deliver, msg, src=None, dst=None, size=0, kind="msg"):
        nth = self.count.get((kind, src, dst), 0)
        self.count[kind, src, dst] = nth + 1
        d = self.delay(kind, src, dst, nth)
        if d is not None:
            self.sim.at(d, lambda: deliver(msg))


def chain(delay, fetch_after=50):
    """Node 0 writes e1 then e2 (e2's parent is e1); returns the cluster, e1, e2 and node 1's order."""
    sim, order = Sim(), []
    cl = Cluster(2, sim, ScriptedNet(sim, delay), BankLedger({"a": 0}), fetch_after=fetch_after, rtx=40,
                 hook=lambda i, ev: order.append(ev.id) if i == 1 else None)
    cl.start(50, [(0, 25), (1, 26)])
    a, b = cl.nodes
    a.emit({"op": "deposit", "acct": "a", "amt": 1})
    a.emit({"op": "deposit", "acct": "a", "amt": 2})
    e1, e2 = sorted(a.store.values(), key=lambda e: e.seq)
    assert e2.parents == [e1.id]
    return sim, cl, e1, e2, order


def test_parent_arriving_late_is_waited_for():
    # e1 (the first event 0 -> 1) takes 30 ms, everything else 1 ms: e2 lands first
    sim, cl, e1, e2, order = chain(lambda k, s, d, nth: 30 if (k, s, d, nth) == ("event", 0, 1, 0) else 1)
    b = cl.nodes[1]
    sim.run(5)
    assert e2.id in b.pending and e1.id not in b.delivered and order == []
    sim.run(40)
    assert order == [e1.id, e2.id] and not b.pending
    assert cl.stats["fetch_requests"] == 0  # e1 came on its own, before the fetch timer
    sim.run(500)
    assert b.balances() == {"a": 3} and not b.store  # folded once both nodes advertised it


def test_lost_parent_is_fetched():
    sim, cl, e1, e2, order = chain(lambda k, s, d, nth: None if (k, s, d, nth) == ("event", 0, 1, 0) else 1,
                                   fetch_after=10)
    b = cl.nodes[1]
    sim.run(5)
    assert e2.id in b.pending
    sim.run(500)
    assert order == [e1.id, e2.id] and not b.pending and cl.stats["fetch_requests"] >= 1
    assert b.balances() == {"a": 3}


@pytest.mark.parametrize("seed", range(5))
def test_heavy_jitter_never_drops_or_stalls(seed):
    sim, events, order = Sim(), {}, [[] for _ in range(4)]

    def hook(i, ev):
        events[ev.id] = ev
        order[i].append(ev.id)

    net = Transport(sim, random.Random(seed), base=1, jitter=80, loss=0.1)  # delays 1 ms .. 500 ms
    cl = Cluster(4, sim, net, BankLedger({"a": 1000}), fetch_after=10, rtx=100, hook=hook)
    cl.start(50, [(i, 25 + i) for i in range(4)])
    rng = random.Random(seed + 1)
    for t in range(0, 2000, 5):
        sim.at(t, lambda: rng.choice(cl.nodes).emit({"op": "withdraw_if", "acct": "a", "amt": rng.randint(1, 9)}))
    peak = 0

    def watch():
        nonlocal peak
        peak = max(peak, max(len(nd.pending) for nd in cl.nodes))
        sim.at(5, watch)

    sim.at(0, watch)
    sim.run(6000)
    assert peak > 0  # children really did arrive before parents
    for nd, seen in zip(cl.nodes, order):
        assert len(seen) == len(events) == 400 and not nd.pending  # nothing lost, nothing stuck
        pos = {eid: k for k, eid in enumerate(seen)}
        assert all(pos[p] < pos[eid] for eid in seen for p in events[eid].parents)  # parents first
        assert nd.balances() == cl.nodes[0].balances() and not nd.store
