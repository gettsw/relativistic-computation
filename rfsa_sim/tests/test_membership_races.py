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
