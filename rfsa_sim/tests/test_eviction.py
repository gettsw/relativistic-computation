"""Node 2 is cut off for 7 s under steady writes: with eviction the other two keep folding (flat
memory), node 2's writes from the cut-off stretch become no-ops, and it rejoins from a snapshot."""
import random

from rfsa_sim.contract import SCENARIOS
from rfsa_sim.contract import run as run_contract
from rfsa_sim.core.ledger import BankLedger, Ledger, apply_entry
from rfsa_sim.core.node import Cluster
from rfsa_sim.core.transport import Sim, Transport

CUT = (1000, 8000)


def run(t_evict, seed=0):
    sim, events, mem = Sim(), {}, []
    net = Transport(sim, random.Random(seed), base=5, jitter=2, loss=0.01)
    net.cut = lambda s, d: CUT[0] <= sim.t < CUT[1] and (s == 2) != (d == 2)
    cl = Cluster(3, sim, net, BankLedger({"a": 100}), fetch_after=10, rtx=200,
                 hook=lambda i, ev: events.setdefault(ev.id, ev), t_evict=t_evict)
    cl.start(50, [(i, 25 + i) for i in range(3)])
    rng = random.Random(seed + 1)
    for k in range(1100):  # a write every 10 ms on 0/1, every 100 ms on 2 (except while it rejoins)
        t, op = 10 * k + 5, rng.choice([("deposit", 7), ("withdraw_if", 15), ("withdraw_if", 40)])
        sim.at(t, lambda k=k, op=op: cl.nodes[k % 2].emit({"op": op[0], "acct": "a", "amt": op[1]}))
        if k % 10 == 0 and not 8000 <= t < 9000:
            sim.at(t, lambda op=op: cl.nodes[2].emit({"op": op[0], "acct": "a", "amt": op[1]}))
    for t in range(0, 14000, 250):
        sim.at(t, lambda: mem.append((sim.t, [len(nd.store) for nd in cl.nodes])))
    sim.run(14000)
    return cl, events, mem


def test_offline_node_is_evicted_memory_stays_flat_and_it_rejoins():
    cl, events, mem = run(t_evict=500)
    a, b, c = cl.nodes
    during = [m for t, m in mem if CUT[0] + 1500 <= t < CUT[1]]
    assert max(max(m[0], m[1]) for m in during) < 60, during  # folding never stalled

    assert [nd.epoch for nd in cl.nodes] == [2, 2, 2] and all(not nd.out for nd in cl.nodes)  # out, back in
    assert cl.stats["installs"] == 1
    assert a.balances() == b.balances() == c.balances()
    assert a.ledger.base == b.ledger.base == c.ledger.base and not (a.store or b.store or c.store)

    # the folded result is the canonical replay of every event except node 2's voided stretch
    [(lo, hi, _)] = a.void[2]
    voided = {e.id for e in events.values() if e.author == 2 and lo < e.seq < hi}
    assert len(voided) >= 60  # its writes while cut off
    bal = {"a": 100}
    for e in sorted(events.values(), key=lambda e: (e.height, e.author, e.id)):
        if e.id not in voided:
            apply_entry(bal, (0, 0, 0, e.payload["op"], e.payload.get("acct"), e.payload.get("amt", 0)))
    assert a.balances() == bal


def test_rejoin_never_takes_a_checkpoint_back_and_peers_stop_fetching_what_it_discarded(monkeypatch):
    """Contract scenario rejoin-ahead: node 2 is served a snapshot behind its own checkpoint, and
    its write at the heal hangs on writes it discards when it installs."""
    folds, fold = [], Ledger.fold
    monkeypatch.setattr(Ledger, "fold", lambda self, eid: folds.append((id(self), self.live[eid])) or fold(self, eid))
    out = run_contract(SCENARIOS["rejoin-ahead"])
    last = {}
    for ledger, ent in folds:
        if ent[3] is not None:  # a vote or a voided write changes nothing, whenever it folds
            assert ent[:3] > last.get(ledger, ()), "a checkpoint went backwards"
            last[ledger] = ent[:3]
    assert out["stats"]["kept_checkpoint"] == 1 and out["stats"]["dropped_settled"] == 2
    nodes = out["nodes"]
    assert all(nd["checkpoint"] == nodes[0]["checkpoint"] and not nd["pending"] for nd in nodes)
    assert not [r for r in out["log"] if r[1] == "fetch" and r[0] > 1000]  # no fetch loop left


def test_without_eviction_memory_grows_while_a_node_is_offline():
    _, _, mem = run(t_evict=None)
    before_heal = [m[0] for t, m in mem if t < CUT[1]]
    assert before_heal[-1] > 500  # v0.1: nothing folds while node 2 is away
