"""Membership changes race each other: two newcomers ask to join at random times, one member dies
for good, and others are cut off for a while, under writes and packet loss. However the votes
interleave, no epoch stays open: once the network is calm, every live node agrees on the
membership, the dead node is out, both newcomers are in, and nothing waits on a vote.

One case is known to hang (ROADMAP.md, item 2): the dead node dies after every other member has
voted for a change that also needs its vote. It may have decided that change before dying, so the
survivors can't safely move on without a quorum-based membership protocol. Those seeds xfail."""
import random

import pytest

from rfsa_sim.core.ledger import BankLedger
from rfsa_sim.core.node import Cluster
from rfsa_sim.core.transport import Sim, Transport

N, SPARES, LOAD, END = 5, 2, 12_000, 25_000


def run(seed):
    rng = random.Random(seed)
    sim = Sim()
    net = Transport(sim, random.Random(seed), base=5, jitter=10, loss=0.02)
    dead, t_dead = rng.randrange(1, N), rng.uniform(1000, 6000)
    cuts = [(k, t, t + rng.uniform(300, 2500)) for k, t in ((rng.randrange(N), rng.uniform(500, 9000)) for _ in range(4))]

    def cut(s, d):
        t = sim.t
        if t >= t_dead and (s == dead) != (d == dead):
            return True
        return any(a <= t < b and (s == k) != (d == k) for k, a, b in cuts)

    net.cut = cut
    cl = Cluster(N, sim, net, BankLedger({"a": 100}), fetch_after=10, rtx=200, t_evict=600, spares=SPARES)
    joins = [rng.uniform(500, 9000) for _ in range(SPARES)]
    cl.start(50, [(i, 25 + i) for i in range(N)] + [(t, t) for t in joins])

    def write():
        live = [nd for nd in cl.nodes if nd.i is not None and nd.i not in nd.out and nd.i != dead]
        rng.choice(live).emit({"op": "deposit", "acct": "a", "amt": 1})

    for t in range(5, LOAD, 20):
        sim.at(t, write)
    sim.run(END)
    return cl, dead


def waits_on_the_dead(nd, dead):
    """An open change that every member it needs voted for, except the dead node."""
    keys = {v: (frozenset(j for j, _ in ev.payload["out"]), tuple(ev.payload.get("add", ())))
            for v, ev in nd.votes.get(nd.epoch, {}).items()}
    mem = nd.members()
    return any(dead in mem and dead not in k[0] and dead not in keys
               and all(keys.get(j) == k for j in mem if j not in k[0] and j != dead) for k in keys.values())


@pytest.mark.parametrize("seed", range(20))
def test_membership_settles_however_votes_race(seed):
    cl, dead = run(seed)
    live = [nd for k, nd in enumerate(cl.nodes) if k != dead]
    if any(nd.i is not None and waits_on_the_dead(nd, dead) for nd in live):
        pytest.xfail("a member died after everyone else voted for a change that needs it")
    a = live[0]
    assert all(nd.i is not None for nd in live), "a newcomer was never admitted"
    assert all((nd.epoch, nd.out, nd.peers) == (a.epoch, a.out, a.peers) for nd in live)
    assert a.out == {dead} and len(a.peers) == N + SPARES
    assert all(not nd.votes.get(nd.epoch) and nd.my_vote is None for nd in live), "an epoch is still open"
    assert all(nd.balances() == a.balances() and not nd.ledger.live for nd in live)


class Links:
    """Scripted network: delay(src, dst) ms plus an optional random extra, unless cut(src, dst, t)."""

    def __init__(self, sim, delay, cut=lambda s, d, t: False, extra=lambda: 0.0):
        self.sim, self.delay, self.cut, self.extra = sim, delay, cut, extra

    def send(self, deliver, msg, src, dst, size, kind):
        if not self.cut(src, dst, self.sim.t):
            self.sim.at(self.delay(src, dst) + self.extra(), lambda: deliver(msg))


def two_return(load, extra=lambda: 0.0):
    """Nodes 3 and 4 are cut off together and voted out, then both ask back in at once. Node 3 is
    near nodes 0 and 1 and far from 2; node 4 the other way round, so members see their votes in
    different orders."""
    far = {(3, 2), (2, 3), (4, 0), (4, 1), (0, 4), (1, 4)}
    sim = Sim()
    net = Links(sim, lambda s, d: 40 if (s, d) in far else 5,
                lambda s, d, t: 100 <= t < 1500 and (s in (3, 4)) != (d in (3, 4)), extra)
    cl = Cluster(5, sim, net, BankLedger({"a": 100}), fetch_after=10, rtx=200, t_evict=300)
    cl.start(50, [(i, 25 + i) for i in range(5)])
    for t in range(10, load, 100):
        sim.at(t, lambda: cl.nodes[0].emit({"op": "deposit", "acct": "a", "amt": 1}))
    sim.run(load + 5000)  # then calm
    return cl


def settled(cl):
    a = cl.nodes[0]
    return all(nd.out == set() and nd.epoch == a.epoch and nd.balances() == a.balances() for nd in cl.nodes)


def test_two_nodes_asking_back_in_at_once_both_get_back():
    """Members split between the two votes, so the epoch dies. Both used to ask again at once and
    split the next one too, for good (2,078 dead epochs in 20 s); now the lower id asks first."""
    cl = two_return(5000)
    assert settled(cl), [(nd.epoch, sorted(nd.out)) for nd in cl.nodes]
    assert cl.stats["dead_epochs"] < 10


@pytest.mark.parametrize("seed", range(12))
def test_two_nodes_cut_off_together_are_both_voted_out(seed):
    """Nodes 0 and 1 lose the rest at once, for good, as in the 5-node soak's 2-3 split. Their last
    messages arrive at slightly different times, so for a moment only one is past t_evict. Members
    used to vote that one out alone, a change that needs the other's vote, which never came; half
    the seeds stalled membership, and with it finality, until the cut healed."""
    rng = random.Random(seed)
    sim = Sim()
    net = Transport(sim, random.Random(seed), base=1, jitter=2, loss=0.0)
    t_cut = 2000 + rng.uniform(0, 100)
    net.cut = lambda s, d: sim.t >= t_cut and (s < 2) != (d < 2)
    cl = Cluster(5, sim, net, BankLedger({"a": 100}), fetch_after=10, rtx=200, t_evict=600)
    cl.start(50, [(i, 25 + i) for i in range(5)])
    for t in range(5, 6000, 20):
        sim.at(t, lambda: rng.choice(cl.nodes[2:] if sim.t >= t_cut else cl.nodes).emit({"op": "deposit", "acct": "a", "amt": 1}))
    sim.run(8000)
    rest = cl.nodes[2:]
    assert all(nd.out == {0, 1} for nd in rest), [(nd.epoch, sorted(nd.out)) for nd in rest]
    assert all(not nd.ledger.live for nd in rest), "writes on the majority side never became final"


def test_a_snapshot_does_not_drop_the_nodes_own_votes():
    """With jitter, node 4 votes in an epoch that a member has already decided, and installs that
    member's snapshot, sent before the vote existed. It used to drop the vote; peers had folded
    it, so node 4 fetched it for ever, and folding stopped on every node."""
    rng = random.Random(5)
    cl = two_return(20_000, lambda: rng.expovariate(1 / 10))
    assert settled(cl) and not any(nd.ledger.live for nd in cl.nodes), [(nd.epoch, len(nd.ledger.live)) for nd in cl.nodes]


def test_an_evicted_node_cannot_write_below_a_checkpoint():
    """Node 2 is voted out, installs a snapshot and asks back in; node 1 folds a withdrawal before
    it hears of that vote. A write node 2 tried meanwhile would sort below the withdrawal, and
    node 1 would apply the pair in the other order from everyone else. Node 2 refuses it."""
    def cut(s, d, t):
        return (100 <= t < 600 and 2 in (s, d) or 610 <= t < 800 and (s, d) == (2, 0)
                or 100 <= t < 850 and {s, d} == {1, 2})

    sim = Sim()
    cl = Cluster(3, sim, Links(sim, lambda s, d: 5, cut), BankLedger({"a": 100}), fetch_after=10, rtx=200, t_evict=300)
    cl.start(50, [(i, 25 + i) for i in range(3)])
    w = lambda op, amt: {"op": op, "acct": "a", "amt": amt}  # noqa: E731
    for t, i, p in [(20, 0, w("deposit", 10)), (608, 1, w("deposit", 1)), (609, 1, w("deposit", 1)),
                    (610, 1, w("withdraw_if", 70)), (615, 2, w("withdraw_if", 50))]:
        sim.at(t, lambda i=i, p=p: cl.nodes[i].emit(p))
    sim.run(3000)
    assert all(nd.ledger.base == {"a": 42} and not nd.ledger.live for nd in cl.nodes), [nd.ledger.base for nd in cl.nodes]
