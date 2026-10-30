"""A 3-node cluster grows to 5 under writes and packet loss: both newcomers ask at the same moment,
are admitted one per epoch, start from snapshots and write. Then node 1 is cut off long enough to
be evicted from the grown cluster (4 of 5 decide) and rejoins. Everyone ends identical, equal to
the canonical replay of every write except node 1's voided stretch."""
import random

import pytest

from rfsa_sim.core.ledger import BankLedger, apply_entry
from rfsa_sim.core.node import Cluster
from rfsa_sim.core.transport import Sim, Transport

CUT = (3000, 6000)


def run(seed, loss=0.02):
    sim, events = Sim(), {}
    net = Transport(sim, random.Random(seed), base=5, jitter=5, loss=loss)
    net.cut = lambda s, d: CUT[0] <= sim.t < CUT[1] and (s == 1) != (d == 1)
    cl = Cluster(3, sim, net, BankLedger({"a": 100}), fetch_after=10, rtx=200,
                 hook=lambda i, ev: events.setdefault(ev.id, ev), t_evict=600, spares=2)
    cl.start(50, [(i, 25 + i) for i in range(3)] + [(300, 300), (300, 300)])
    rng = random.Random(seed + 1)

    def write():
        live = [nd for nd in cl.nodes if nd.i is not None and nd.i not in nd.out]
        op = rng.choice([("deposit", 7), ("withdraw_if", 15), ("withdraw_if", 40)])
        rng.choice(live).emit({"op": op[0], "acct": "a", "amt": op[1]})

    for t in range(5, 9000, 10):
        sim.at(t, write)
    sim.run(12000)
    return cl, events


@pytest.mark.parametrize("seed", range(5))
def test_cluster_grows_under_load_then_evicts_and_readmits(seed):
    cl, events = run(seed)
    nodes = cl.nodes
    assert all(nd.i is not None for nd in nodes) and cl.stats["installs"] >= 3  # 2 joins + 1 rejoin
    assert {nd.i for nd in nodes} == set(range(5))
    assert all(nd.peers == nodes[0].peers and nd.n == 5 for nd in nodes)
    # 2 joins + evict + readmit, nobody left out
    assert all(nd.epoch == 4 and not nd.out for nd in nodes), [(nd.epoch, nd.out) for nd in nodes]
    assert all(nd.balances() == nodes[0].balances() and nd.ledger.base == nodes[0].ledger.base for nd in nodes)
    assert not any(nd.store for nd in nodes)  # everything folded once all 5 hold it

    by_id = {nd.i: nd for nd in nodes}
    assert any(e.author in (3, 4) for e in events.values())  # the newcomers' writes count
    [(lo, hi, _)] = by_id[0].void[1]
    voided = {e.id for e in events.values() if e.author == 1 and lo < e.seq < hi}
    assert voided  # node 1 kept writing while cut off
    bal = {"a": 100}
    for e in sorted(events.values(), key=lambda e: (e.height, e.author, e.id)):
        if e.id not in voided:
            apply_entry(bal, (0, 0, 0, e.payload["op"], e.payload.get("acct"), e.payload.get("amt", 0)))
    assert nodes[0].balances() == bal
