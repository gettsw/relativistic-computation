"""Behavioural contract for the reference replica (core/node.py, core/ledger.py, core/prune.py).

    python -m rfsa_sim.contract            # check the reference against contract_golden.json
    python -m rfsa_sim.contract --write    # regenerate it: only for an intended behaviour change

contract_golden.json holds each scenario's inputs and expected output. A port passes when, for
every scenario, it produces the same JSON value as "expect" from "input". Nothing is random.

Driver semantics (what a port needs besides the three core modules):
  clock    ms; the event queue runs ties in scheduling order (core/transport.Sim). Node timers
           are scheduled first, then writes in input order.
  timers   node i first advertises at t = i and first compacts at t = 25 + i, then every
           `hb` and every 50 ms respectively. A spare's i is its join_at time instead, if given
  network  a message from i to j arrives delay[i][j] ms after it is sent, unless it is cut
           (cut = [start, end, side]: links crossing `side` are blocked for start <= t < end) or
           matches a drop rule [kind, src, dst, nth] (the nth such message on that link, from 0)
  writes   [t, node, payload]: node emits payload at time t
  t_evict  optional, passed to Cluster (eviction off when absent)
  t_retire optional, passed to Cluster (retirement off when absent)
  spares   optional: that many extra nodes (indices n, n+1, ...) start outside the cluster and ask
           node 0 to join; their timers follow the same rule as members'. Delay matrices cover them
  join_at  optional: for each spare, when its timers start (so when it first asks)
  log      every send: [t, kind, src, dst, bytes, body, fate]; body is the event id (event,
           fetch_reply), the requested id (fetch), the tip list (frontier, sync) or the id list
           (sync_reply), [epoch, checkpoint] (snapshot), the address (hello); fate is "ok", "cut"
           or "dropped"
"""
from __future__ import annotations

import json
import os
import sys
from collections import Counter

from .core.ledger import BankLedger
from .core.node import Cluster
from .core.transport import Sim

GOLDEN = os.path.join(os.path.dirname(__file__), "contract_golden.json")


def _delay(n, base, step):  # asymmetric, so nodes see concurrent events in different orders
    return [[0 if i == j else base + step * ((i + 2 * j) % 3) for j in range(n)] for i in range(n)]


def _w(op, amt, acct="acct"):
    return {"op": op, "acct": acct, "amt": amt}


SCENARIOS = {
    "conflict": dict(  # two withdraw_if race for the same funds; every node must pick the same winner
        n=3, accounts={"acct": 100}, delay=_delay(3, 5, 7), drops=[], cut=None,
        hb=50, rtx=200, fetch_after=0, until=600,
        writes=[[10, 0, _w("withdraw_if", 80)], [10, 1, _w("withdraw_if", 50)], [12, 2, _w("deposit", 30)],
                [40, 2, _w("withdraw_if", 60)]]),
    "lost-parent": dict(  # e1 to node 2 lost, then node 2's first fetch lost: retry goes to node 1
        n=3, accounts={"acct": 100}, delay=_delay(3, 5, 7), drops=[["event", 0, 2, 0], ["fetch", 2, 0, 0]],
        cut=None, hb=50, rtx=40, fetch_after=5, until=600,
        writes=[[10, 0, _w("deposit", 10)], [20, 0, _w("withdraw_if", 105)], [30, 1, _w("withdraw", 5)]]),
    "partition-heal": dict(  # both sides write while split; frontier adverts trigger sync on heal
        n=4, accounts={"a": 50, "b": 50}, delay=_delay(4, 4, 6), drops=[], cut=[0, 300, [0, 1]],
        hb=50, rtx=200, fetch_after=10, until=900,
        writes=[[20, 0, _w("withdraw_if", 40, "a")], [30, 2, _w("withdraw_if", 30, "a")],
                [60, 1, _w("deposit", 5, "b")], [90, 3, _w("withdraw", 70, "b")],
                [150, 0, _w("withdraw_if", 20, "a")], [320, 2, _w("deposit", 1, "a")]]),
    "evict-rejoin": dict(  # node 2 cut off past t_evict: voted out, its writes voided; rejoins by snapshot
        n=3, accounts={"acct": 100}, delay=_delay(3, 5, 7), drops=[], cut=[100, 1200, [2]],
        hb=50, rtx=200, fetch_after=10, until=2500, t_evict=300,
        writes=[[20, 0, _w("deposit", 10)], [150, 0, _w("withdraw_if", 80)], [160, 2, _w("withdraw", 50)],
                [170, 1, _w("deposit", 5)], [400, 2, _w("withdraw_if", 60)], [700, 1, _w("withdraw_if", 30)],
                [2000, 2, _w("deposit", 1)], [2010, 0, _w("withdraw_if", 20)]]),
    # node 2's second frontier to node 0 is lost, so node 0 can't fold what node 2 has. Evicted, node 2
    # gets node 0's snapshot, behind its own checkpoint, and keeps that checkpoint. Its write at the heal
    # hangs on its writes from the cut, which it discards on install: peers stop fetching once it's back
    "rejoin-ahead": dict(
        n=3, accounts={"acct": 100}, delay=[[0, 5, 5], [5, 0, 5], [10, 30, 0]], drops=[["frontier", 2, 0, 1]],
        cut=[100, 405, [2]], hb=50, rtx=200, fetch_after=10, until=1500, t_evict=300,
        writes=[[20, 1, _w("deposit", 10)], [200, 2, _w("withdraw_if", 50)], [300, 2, _w("deposit", 3)],
                [405, 2, _w("withdraw", 5)], [600, 0, _w("withdraw_if", 30)], [700, 2, _w("deposit", 1)]]),
    # rejoin-ahead with more writes and losses: node 2's voided writes, cited by events here and gone
    # once it is back, count as present, and pending events that settle are dropped
    "settle": dict(
        n=3, accounts={"acct": 100}, delay=[[0, 5, 5], [5, 0, 5], [10, 30, 0]],
        drops=[["frontier", 2, 0, 1], ["event", 0, 2, 1], ["fetch_reply", 1, 2, 1]],
        cut=[100, 405, [2]], hb=50, rtx=200, fetch_after=10, until=1500, t_evict=300,
        writes=[[20, 1, _w("deposit", 10)], [126, 1, _w("withdraw_if", 47)], [154, 2, _w("withdraw_if", 14)],
                [200, 2, _w("withdraw_if", 50)], [243, 0, _w("withdraw_if", 30)], [279, 0, _w("withdraw_if", 9)],
                [300, 2, _w("deposit", 3)], [317, 1, _w("deposit", 25)], [405, 2, _w("withdraw", 5)],
                [407, 2, _w("deposit", 39)], [520, 0, _w("withdraw_if", 25)], [600, 0, _w("withdraw_if", 30)],
                [700, 2, _w("deposit", 1)]]),
    # node 2 goes silent for good. Its last advert reaches node 0, the sponsor, late, so node 1 votes it
    # out just as node 0 votes to admit node 3, which asks at 390. Neither change can win, so the epoch
    # dies, and the same race kills the next one. Then node 0 finds node 2 quiet too and admits no
    # one: the eviction wins epoch 2 (node 1 deferred, then node 0 seconded) and the admission epoch
    # 3. Before dead epochs, epoch 0 stalled for good and node 3 was never admitted
    "stall-revote": dict(
        n=3, spares=1, join_at=[390], accounts={"acct": 100},
        delay=[[0, 10, 5, 5], [5, 0, 5, 5], [330, 5, 0, 5], [5, 5, 5, 0]],
        drops=[], cut=[100, 3000, [2]], hb=50, rtx=200, fetch_after=10, until=1500, t_evict=300,
        writes=[[20, 0, _w("deposit", 10)], [150, 1, _w("withdraw_if", 50)], [160, 2, _w("deposit", 5)],
                [1000, 3, _w("withdraw_if", 40)], [1010, 1, _w("deposit", 7)]]),
    # node 2's first write reaches no one, its second reaches both peers, then node 2 is gone for good.
    # Its peers hold the second pending and fetch the first, which exists nowhere. Voted out, then
    # retired 400 ms later: both writes are gone, the pending one is dropped, fetches stop, and
    # nothing is sent to node 2 any more. Without t_retire the fetches never stop
    "retire": dict(
        n=3, accounts={"acct": 100}, delay=_delay(3, 5, 7), drops=[["event", 2, 0, 0], ["event", 2, 1, 0]],
        cut=[80, 3000, [2]], hb=50, rtx=200, fetch_after=10, until=1500, t_evict=300, t_retire=400,
        writes=[[20, 0, _w("deposit", 10)], [60, 2, _w("withdraw", 5)], [70, 2, _w("deposit", 7)],
                [500, 1, _w("withdraw_if", 30)], [1200, 0, _w("deposit", 1)]]),
    # nodes 3 and 4 are cut off together and voted out, then both ask back in at once. 3 is near 0 and 1,
    # 4 near 2, so members split between the two votes and the epoch dies; then node 3 asks again first
    "two-rejoin": dict(
        n=5, accounts={"acct": 100},
        delay=[[0 if i == j else 40 if (i, j) in {(3, 2), (2, 3), (4, 0), (4, 1), (0, 4), (1, 4)} else 5
                for j in range(5)] for i in range(5)],
        drops=[], cut=[100, 1500, [3, 4]], hb=50, rtx=200, fetch_after=10, until=2500, t_evict=300,
        writes=[[20, 0, _w("deposit", 10)], [1000, 1, _w("withdraw_if", 50)], [2200, 3, _w("withdraw_if", 40)],
                [2210, 4, _w("withdraw_if", 30)]]),
    # the same with uneven links: nodes 3 and 4 install snapshots that lack votes of their own, and offer
    # those votes again
    "rejoin-own-vote": dict(
        n=5, accounts={"acct": 100},
        delay=[[0, 10, 120, 5, 80], [5, 0, 10, 5, 5], [5, 120, 0, 80, 5], [40, 120, 5, 0, 40], [120, 5, 80, 5, 0]],
        drops=[], cut=[100, 1500, [3, 4]], hb=50, rtx=200, fetch_after=10, until=3000, t_evict=300,
        writes=[[20, 0, _w("deposit", 10)], [1000, 1, _w("withdraw_if", 50)], [2200, 3, _w("withdraw_if", 40)],
                [2210, 4, _w("withdraw_if", 30)]]),
    # nodes 3 and 4 are cut off together for good; 4's last messages arrive later, so for a moment only 3 is
    # past t_evict. Members wait for 4 to go silent too and vote both out: a vote for 3 alone would need
    # 4's vote, which never comes
    "split-two": dict(
        n=5, accounts={"acct": 100}, delay=[[0 if i == j else 20 if 4 in (i, j) else 5 for j in range(5)] for i in range(5)],
        drops=[], cut=[100, 3000, [3, 4]], hb=50, rtx=200, fetch_after=10, until=1500, t_evict=300,
        writes=[[20, 0, _w("deposit", 10)], [90, 4, _w("withdraw_if", 30)], [1000, 1, _w("withdraw_if", 50)]]),
    "join": dict(  # node 3 asks node 0 to join while 1 and 2 write; admitted by vote, starts from a snapshot
        n=3, spares=1, accounts={"acct": 100}, delay=_delay(4, 5, 7), drops=[], cut=None,
        hb=50, rtx=200, fetch_after=10, until=1200,
        writes=[[20, 0, _w("deposit", 10)], [60, 1, _w("withdraw_if", 50)], [100, 2, _w("deposit", 5)],
                [500, 3, _w("withdraw_if", 40)], [510, 1, _w("withdraw_if", 30)], [700, 0, _w("deposit", 1)]]),
}


class ScriptNet:
    def __init__(self, sim, sc, log):
        self.sim, self.sc, self.log = sim, sc, log
        self.drops = {tuple(d) for d in sc["drops"]}
        self.count = Counter()

    def send(self, deliver, msg, src, dst, size, kind):
        nth = self.count[kind, src, dst]
        self.count[kind, src, dst] += 1
        start, end, side = self.sc["cut"] or (0, 0, [])
        if start <= self.sim.t < end and (src in side) != (dst in side):
            fate = "cut"
        elif (kind, src, dst, nth) in self.drops:
            fate = "dropped"
        else:
            fate = "ok"
            self.sim.at(self.sc["delay"][src][dst], lambda: deliver(msg))
        body = (msg.id if kind in ("event", "fetch_reply") else [e.id for e in msg] if kind == "sync_reply"
                else list(msg) if kind in ("frontier", "sync")
                else [msg["epoch"], json.loads(msg["base"])] if kind == "snapshot"  # the bank's snapshot is JSON
                else msg)
        self.log.append([self.sim.t, kind, src, dst, size, body, fate])


def run(sc):
    n, sim, log, events = sc["n"], Sim(), [], {}
    total = n + sc.get("spares", 0)
    order = [[] for _ in range(total)]

    def hook(i, ev):
        events[ev.id] = ev
        order[i].append(ev.id)

    cl = Cluster(n, sim, ScriptNet(sim, sc, log), BankLedger(sc["accounts"]), sc["fetch_after"], sc["rtx"], hook,
                 sc.get("t_evict"), sc.get("spares", 0), sc.get("t_retire"))
    starts = list(range(n)) + sc.get("join_at", list(range(n, total)))
    cl.start(sc["hb"], [(t, 25 + t) for t in starts])
    for t, i, payload in sc["writes"]:
        sim.at(t, lambda i=i, payload=payload: cl.nodes[i].emit(payload))
    sim.run(sc["until"])
    evs = sorted(events.values(), key=lambda e: (e.height, e.author, e.id))
    return dict(
        events=[dict(id=e.id, author=e.author, seq=e.seq, height=e.height, parents=e.parents, payload=e.payload)
                for e in evs],
        nodes=[dict(delivered=order[k], balances=nd.balances(), checkpoint=nd.ledger.base,
                    live=sorted(nd.ledger.live), store=sorted(nd.store), pending=sorted(nd.pending),
                    tips=sorted(nd.tips), known=[sorted(k) for k in nd.known], epoch=nd.epoch, out=sorted(nd.out),
                    peers=nd.peers)
               for k, nd in enumerate(cl.nodes)],
        stats={k: v for k, v in sorted(cl.stats.items())},
        log=log)


def build():
    return {name: dict(input=sc, expect=run(sc)) for name, sc in SCENARIOS.items()}


def check():
    """Names of scenarios whose output differs from the golden file."""
    with open(GOLDEN) as f:
        golden = json.load(f)
    return [name for name, g in golden.items() if json.loads(json.dumps(run(g["input"]))) != g["expect"]]


if __name__ == "__main__":
    if "--write" in sys.argv:
        with open(GOLDEN, "w") as f:
            json.dump(build(), f, indent=1)
        print("wrote", GOLDEN)
    else:
        bad = check()
        print("contract OK" if not bad else f"contract BROKEN: {bad}")
        sys.exit(1 if bad else 0)
