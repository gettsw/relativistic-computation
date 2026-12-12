"""Local regions instead of full replication: does per-node cost stop growing with n?

    python -m rfsa_sim.benchmarks.regions [--nodes 10 20 40 80 160] [--r 3 5 | --r-auto]
                                          [--stability adverts chain sweep] [--layout ring zoned]
                                          [--cross 0 0.1 0.5] [--skip 1000]

n nodes sit on a ring. The accounts are split into n regions, and region g is replicated only by
the r nodes g, g+1, ..., g+r-1 (mod n), so each node hosts r replicas. Every region runs the DAG
replica (core/node.py) among its r nodes. Bank operations on different accounts commute, so no order
between regions is needed. There are no operations across regions yet.

stability  adverts: the unchanged replica; each replica sends its frontier to the r-1 others every
           hb ms, so a node sends r(r-1) adverts per tick.
           chain: no frontier adverts. A region's replicas form a chain along the ring (position k
           is node g+k), so every chain link is a ring link (i, i+1). Holdings are causally closed,
           so a replica's holdings are its per-author highest seq (`top`, r entries). Along the
           chain each replica passes back D = min(top, successor's D) with S, each replica's own
           seq, and the head forwards both as G and H. An event folds once G says every replica
           holds it and this replica holds everything up to H (ChainNode.stable). Neighbours also
           exchange `top`, and a replica behind a neighbour asks it for a sync (this replaces the
           adverts' loss recovery). Each node sends at most one message per tick to each ring
           neighbour: the entries that changed, for all regions at once, on a reliable in-order
           stream (Link) with a cumulative ack.
           sweep: the chain without a head. The minimum and the own seqs travel both ways: each
           replica gets min(top) and S over everyone before it from its predecessor and over
           everyone after it from its successor (the chain's D and S), so it computes G and H
           itself. Same links and bytes as the chain; a write settles in about r-1 hops instead of
           2(r-1), and no replica is special (SweepNode).
--layout   ring: WAN zone = position % 3, so every ring link crosses zones (the worst case for the
           chain and sweep). zoned: zones in blocks of consecutive positions, the fewest blocks
           (so the fewest zone crossings along a region's path) that is spread as well as the ring:
           no more regions with a majority in one zone, and no region with more replicas in one zone
           than the ring's worst (zones()).
--cross    the share of writes that are transfers to an account in another region, chosen uniformly
           (so almost always far away on the ring). A transfer is a debit in the source region, a
           withdraw_if carrying the destination ("to"); whether it goes through is final once it
           folds. Then the replica that wrote it sends the credit, a deposit, to one replica of the
           destination region (retried until acked; that replica emits it once). A deposit cannot
           fail, so the two regions never coordinate: no locks, no two-phase commit, and no
           global order. Until the credit lands the money is in flight, in neither region.
--skip     ms of load to leave out of the traffic rates (credits start only once debits settle).
--r-auto   r per n from durability: the smallest odd r with n * P(a region loses its majority) <=
           EPS when each node fails with probability P_FAIL.

Workload and network as `scale_transport` (section 10): 10 writes/s per node, each to a random
account of a region the writing node covers, 3 WAN regions (node % 3, so every replica group spans
WAN regions), 10 ms jitter, 1% loss, 0.5 s warm-up, 2 s load, 6 s heal (long enough for chain
stability to settle every write at r = 17). Traffic rates are per node over the 2 s load window
(cluster totals / n, exact here because every node hosts the same load): the whole-run average
would favour the chain, which goes quiet when writes stop while adverts keep their 20 Hz. settle =
submit to folded at all r replicas (compaction runs every 50 ms).
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
from collections import Counter
from math import comb
from multiprocessing import Pool

import numpy as np

from ..core.ledger import BankLedger, apply_entry
from ..core.node import HASH, Cluster, Node
from ..core.transport import Sim, Transport
from .jitter_test import CALM

OUT = os.path.join(os.path.dirname(__file__), "results")
NET = dict(base=5.0, jitter=10.0, loss=0.01)
WARM, DURATION, HEAL, RATE, HB, RTX = 500.0, 2000.0, 6000.0, 10.0, 50.0, 200.0
ACCTS = 2  # accounts per region
P_FAIL, EPS = 0.01, 1e-6
ENTRY = 10  # bytes per chain entry: region, field + author, seq


def r_auto(n, p=P_FAIL, eps=EPS):
    def lost(r):
        return sum(comb(r, k) * p**k * (1 - p)**(r - k) for k in range(r - r // 2, r + 1))
    r = 3
    while n * lost(r) > eps:
        r += 2
    return r


def zones(n, r, layout):
    """WAN zone of each ring position."""
    ring = [i % 3 for i in range(n)]

    def worst(z):  # regions a single zone outage would take below a majority; most replicas in one zone
        most = [max(Counter(z[(g + k) % n] for k in range(r)).values()) for g in range(n)]
        return sum(m > r // 2 for m in most), max(most)
    if layout == "zoned":
        for m in range(3, n + 1, 3):  # m blocks, a multiple of 3 so the zones line up where the ring wraps
            z = [i * m // n % 3 for i in range(n)]
            if all(a <= b for a, b in zip(worst(z), worst(ring))):
                return z
    return ring


class OnRing:
    """A region's view of the shared network: its replica k is physical node phys[k]."""

    def __init__(self, net, phys):
        self.net, self.phys = net, phys

    def send(self, deliver, msg, src, dst, size, kind):
        self.net.send(deliver, msg, self.phys[src], self.phys[dst], size, kind)


class ChainNode(Node):
    """A replica that learns stability from the chain instead of frontier adverts.

    G[a]: every replica holds author a's events up to seq G[a]. H[b]: author b's own seq when it
    contributed to that G. An event (a, s) folds once G[a] >= s and this replica holds every author
    b up to H[b]: an event that sorts below it and is still unknown here would have been written by
    some b before b held it, so at most H[b] (the frontier adverts' rule, which walks a peer's tips
    only once they are all here, gives the same guarantee)."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        r = self.n
        self.G, self.H = [0] * r, [0] * r      # from the head, forwarded down the chain
        self.Dn, self.Sn = [0] * r, [0] * r    # from the successor: its D and S
        self.nbr = {}  # neighbour position -> its top

    def advertise(self):
        pass

    def stable(self, eid, out):
        ev = self.store[eid]
        return self.G[ev.author] >= ev.seq and all(t >= h for t, h in zip(self.top, self.H))

    def DS(self):
        """D = min of top over me and everyone after me in the chain; S[b] = b's own seq, b >= me."""
        if self.i == self.n - 1:
            D, S = list(self.top), [0] * self.n
        else:
            D, S = [min(a, b) for a, b in zip(self.top, self.Dn)], list(self.Sn)
        S[self.i] = self.top[self.i]
        return D, S


class SweepNode(ChainNode):
    """The chain without a head: Lp and SLp are the predecessor's L and SL, the mirror of D and S,
    so G = min(L, D) and H = max(SL, S) cover every replica. Each side's minimum arrives with its
    seqs in one message, so ChainNode's safety argument holds per side."""

    def __init__(self, *a, **kw):
        super().__init__(*a, **kw)
        self.Lp, self.SLp = [0] * self.n, [0] * self.n  # from the predecessor: its L and SL

    def LS(self):
        """L = min of top over me and everyone before me; SL[b] = b's own seq, b <= me."""
        if self.i == 0:
            L, S = list(self.top), [0] * self.n
        else:
            L, S = [min(a, b) for a, b in zip(self.top, self.Lp)], list(self.SLp)
        S[self.i] = self.top[self.i]
        return L, S

    def stable(self, eid, out):
        (D, S), (L, SL) = self.DS(), self.LS()
        ev = self.store[eid]
        return (min(D[ev.author], L[ev.author]) >= ev.seq
                and all(t >= max(a, b) for t, a, b in zip(self.top, S, SL)))


class Link:
    """One direction of a ring link: a reliable in-order stream of changed entries. Messages are
    resent until the other side's cumulative ack covers them and are applied in seq order, so the
    entries of one message (a D with its S, a G with its H) always land together."""

    def __init__(self):
        self.last, self.out, self.seq = {}, {}, 0   # key -> value enqueued; seq -> [entries, t sent]
        self.next, self.early = 1, {}               # receiving: next seq to apply; seq -> entries
        self.acked = 0                              # highest ack sent

    def build(self, cur, t):
        """Messages to send now: a new one with the entries that changed, plus any unacked ones
        older than RTX."""
        new = [(*k, v) for k, v in cur.items() if v > self.last.get(k, 0)]
        if new:
            self.seq += 1
            self.out[self.seq] = [new, -1e9]
            for *k, v in new:
                self.last[tuple(k)] = v
        due = [q for q, (_, ts) in self.out.items() if t - ts >= RTX]
        for q in due:
            self.out[q][1] = t
        return [(q, self.out[q][0]) for q in due]

    def ack(self, upto):
        for q in [q for q in self.out if q <= upto]:
            del self.out[q]

    def receive(self, q, entries):
        """Entries now applicable, in order."""
        if q >= self.next:
            self.early[q] = entries
        ready = []
        while self.next in self.early:
            ready += self.early.pop(self.next)
            self.next += 1
        return ready


def run(n, r, stability="adverts", seed=1, layout="ring", cross=0.0, skip=0.0):
    wall0 = time.perf_counter()
    zone = zones(n, r, layout)

    def zid(i):  # the id the network sees for position i: its zone is zid % 3
        return 3 * i + zone[i]
    sim, rng = Sim(), random.Random(seed + 3)
    net = Transport(sim, random.Random(seed + 2), **CALM, regions=3)
    rec, events = {}, [dict() for _ in range(n)]  # rec[op id] = [replicas, t_submit, t_quorum, t_all, folds, t_settle]
    q = r // 2 + 1

    def hook_for(g):
        def hook(i, ev):
            events[g][ev.id] = ev
            x = rec[ev.payload["id"]]
            x[0] += 1
            if x[0] == q:
                x[2] = sim.t
            if x[0] == r:
                x[3] = sim.t
        return hook

    def fold_for(g, nd):
        fold = nd.ledger.fold

        def wrapped(eid):
            _, author, _, op = nd.ledger.live[eid]
            debit = op is not None and "to" in op and author == nd.i
            before = nd.ledger.base[op["acct"]] if debit else None
            fold(eid)
            x = rec[events[g][eid].payload["id"]]
            x[4] += 1
            if x[4] == r:
                x[5] = sim.t
            if debit and nd.ledger.base[op["acct"]] != before:  # it went through: credit the destination
                send_credit(g, nd.i, op)
        return wrapped

    accounts = [{f"a{g}_{k}": 1000 for k in range(ACCTS)} for g in range(n)]
    regions = []
    for g in range(n):
        cl = Cluster(r, sim, OnRing(net, [zid((g + k) % n) for k in range(r)]), BankLedger(accounts[g]),
                     0.0, RTX, hook_for(g), node={"chain": ChainNode, "sweep": SweepNode}.get(stability))
        for nd in cl.nodes:
            nd.ledger.fold = fold_for(g, nd)
        cl.start(HB, [(rng.uniform(0, HB), rng.uniform(0, 50)) for _ in cl.nodes])
        regions.append(cl)
    sim.at(WARM, lambda: net.set(**NET))

    def replica(i, g):  # physical node i's replica of region g, if it hosts one
        k = (i - g) % n
        return regions[g].nodes[k] if k < r else None

    if stability != "adverts":
        links = [{+1: Link(), -1: Link()} for _ in range(n)]  # links[i][d]: i's stream to and from i+d

        def values(i, d):
            """What node i tells neighbour i+d, for every region both host: its top always; D and S
            backwards (to the predecessor); forwards (to the successor) G and H on the chain, L and
            SL on the sweep."""
            cur = {}
            for k in range(r):
                if not 0 <= k + d < r:
                    continue
                g = (i - k) % n
                nd = regions[g].nodes[k]
                if d < 0:
                    vecs = dict(zip("DS", nd.DS()))
                else:
                    vecs = dict(G=nd.G, H=nd.H) if stability == "chain" else dict(zip(("L", "SL"), nd.LS()))
                vecs["t"] = nd.top
                for f, vec in vecs.items():
                    for a, v in enumerate(vec):
                        cur[(g, f, a)] = v
            return cur

        def on_link(i, d, msg):  # node i hears from neighbour i+d
            lk = links[i][d]
            lk.ack(msg["ack"])
            for q, entries in msg["m"]:
                for g, f, a, v in lk.receive(q, entries):
                    nd = replica(i, g)
                    if f == "t":
                        top = nd.nbr.setdefault((i + d - g) % n, [0] * r)
                        top[a] = max(top[a], v)
                    else:
                        vec = getattr(nd, dict(D="Dn", S="Sn", G="G", H="H", L="Lp", SL="SLp")[f])
                        vec[a] = max(vec[a], v)

        def tick(i):
            for k in range(r):
                nd = regions[(i - k) % n].nodes[k]
                if k == 0 and stability == "chain":  # the head: G and H come from its own D and S, together
                    D, S = nd.DS()
                    nd.G, nd.H = [max(a, b) for a, b in zip(nd.G, D)], [max(a, b) for a, b in zip(nd.H, S)]
                for kn, top in nd.nbr.items():  # behind a neighbour: ask it for what I lack
                    if any(b > a for a, b in zip(nd.top, top)) and sim.t - nd.last_sync >= RTX:
                        nd.last_sync = sim.t
                        nd.cl.stats["syncs"] += 1
                        nd.send(kn, "sync", list(nd.tips), HASH * len(nd.tips) + 8)
            for d in (+1, -1):
                lk, j = links[i][d], (i + d) % n
                msgs = lk.build(values(i, d), sim.t)
                ack = lk.next - 1
                if msgs or ack > lk.acked:
                    lk.acked = ack
                    size = 12 + sum(4 + ENTRY * len(e) for _, e in msgs)
                    net.send(lambda m, j=j, d=d: on_link(j, -d, m), dict(ack=ack, m=msgs), zid(i), zid(j), size, "link")
            sim.at(HB, lambda: tick(i))

        for i in range(n):
            sim.at(rng.uniform(0, HB), lambda i=i: tick(i))

    # physical node i hosts replica k = (i - g) % n of each region g = i - k, k < r
    wrng, oid = random.Random(seed), 0
    for i in range(n):
        t = 0.0
        while (t := t + wrng.expovariate(RATE / 1000.0)) < DURATION:
            k = wrng.randrange(r)
            g = (i - k) % n
            op = {"id": oid, "op": wrng.choice(["deposit", "withdraw", "withdraw_if", "withdraw_if"]),
                  "acct": f"a{g}_{wrng.randrange(ACCTS)}", "amt": wrng.randint(1, 60)}
            if cross and wrng.random() < cross:
                h = (g + wrng.randrange(1, n)) % n
                # up to 400, so some are rejected for funds and the no-credit path runs too
                op.update(op="withdraw_if", to=f"a{h}_{wrng.randrange(ACCTS)}", amt=wrng.randint(1, 400))
            rec[oid] = [0, None, None, None, 0, None]
            oid += 1

            def submit(g=g, k=k, op=op):
                rec[op["id"]][1] = sim.t
                regions[g].nodes[k].emit(op)
            sim.at(WARM + t, submit)

    # transfers: debit id -> credit op id. ponytail: both grow for the whole run; a real node would
    # forget a credit once the debit's region has folded past the ack.
    credited, acked, cids = {}, set(), iter(range(oid, 10**9))

    def send_credit(g, k, op):
        h, kd = int(op["to"][1:].split("_")[0]), op["id"] % r
        src, dst = (g + k) % n, (h + kd) % n

        def attempt():
            if op["id"] not in acked:
                net.send(lambda m: on_credit(h, kd, src, dst, m), op, zid(src), zid(dst), 64, "xfer")
                sim.at(RTX, attempt)
        attempt()

    def on_credit(h, kd, src, dst, op):
        if op["id"] not in credited:
            cid = credited[op["id"]] = next(cids)
            rec[cid] = [0, sim.t, None, None, 0, None]
            regions[h].nodes[kd].emit({"id": cid, "op": "deposit", "acct": op["to"], "amt": op["amt"],
                                       "xfer": op["id"]})
        net.send(acked.add, op["id"], zid(dst), zid(src), 24, "xfer_ack")

    peak = Counter()

    def sample():
        per = [0.0] * n  # estimated bytes held by each physical node
        for g, cl in enumerate(regions):
            ev_b = 64 + HASH * float(np.mean(cl.stats["parents"] or [0]))
            for k, nd in enumerate(cl.nodes):
                fp = nd.footprint()
                per[(g + k) % n] += ((fp["store"] + fp["pending"]) * ev_b + 48 * fp["ledger"]
                                     + HASH * fp["known"])
        peak["bytes"] = max(peak["bytes"], max(per))
        sim.at(50.0, sample)

    sim.at(50.0, sample)
    sim.run(WARM + skip)
    b0, s0, k0 = net.bytes, net.sent, Counter(net.kind_bytes)
    sim.run(WARM + DURATION)
    load = (DURATION - skip) / 1000
    sent, kb, by_kind = ((net.sent - s0) / n / load, (net.bytes - b0) / n / load / 1024,
                         {k: (v - k0[k]) / n / load / 1024 for k, v in net.kind_bytes.items()})
    net.set(**CALM)
    sim.run(WARM + DURATION + HEAL)
    ok, debits = True, set()  # debits: transfers whose debit went through in the canonical replay
    for g, cl in enumerate(regions):
        for nd in cl.nodes:
            nd.compact()
        oracle = dict(accounts[g])
        for ev in sorted(events[g].values(), key=lambda e: (e.height, e.author, e.id)):
            p = ev.payload
            if apply_entry(oracle, (ev.height, ev.author, ev.id, p["op"], p.get("acct"), p.get("amt", 0)))                     and "to" in p:
                debits.add(p["id"])
        ok &= all(nd.balances() == oracle for nd in cl.nodes)
    credits = Counter(ev.payload["xfer"] for evs in events for ev in evs.values() if "xfer" in ev.payload)
    ok &= credits == Counter(debits)  # every debit that went through is credited exactly once, and no other
    nx = sum("to" in ev.payload for evs in events for ev in evs.values())
    x_dur = [rec[c][2] - rec[d][1] for d, c in credited.items() if rec[c][2] is not None]  # debit submit to
    x_set = [rec[c][5] - rec[d][1] for d, c in credited.items() if rec[c][5] is not None]  # credit durable/settled

    def pct(xs, q):
        return float(np.percentile(xs, q)) if xs else None
    ok &= all(x[0] == r for x in rec.values())
    lat = [x[2] - x[1] for x in rec.values() if x[2] is not None]
    prop = [x[3] - x[1] for x in rec.values() if x[3] is not None]
    settle = [x[5] - x[1] for x in rec.values() if x[5] is not None]
    parents = [p for cl in regions for p in cl.stats["parents"]]
    zs = [[zone[(g + k) % n] for k in range(r)] for g in range(n)]
    return dict(n=n, r=r, stability=stability, seed=seed, layout=layout,
                wan_hops=float(np.mean([sum(a != c for a, c in zip(z, z[1:])) for z in zs])),
                max_zone=max(max(Counter(z).values()) for z in zs), msgs_node_s=sent, kb_node_s=kb, kb_by_kind=by_kind,
                peak_kb=peak["bytes"] / 1024, durable_p50=float(np.percentile(lat, 50)),
                durable_p99=float(np.percentile(lat, 99)), to_all_p99=float(np.percentile(prop, 99)),
                settle_p50=float(np.percentile(settle, 50)) if settle else None,
                settle_p99=float(np.percentile(settle, 99)) if settle else None,
                unsettled=len(rec) - len(settle), cross=cross, transfers=nx, transfers_rejected=nx - len(debits),
                xfer_durable_p50=pct(x_dur, 50), xfer_durable_p99=pct(x_dur, 99),
                xfer_settle_p50=pct(x_set, 50), xfer_settle_p99=pct(x_set, 99), parents_mean=float(np.mean(parents)),
                converged=bool(ok), cpu_s=time.perf_counter() - wall0)


def cell(args):
    return run(*args)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", type=int, nargs="+", default=[10, 20, 40, 80, 160])
    ap.add_argument("--r", type=int, nargs="+", default=[3, 5])
    ap.add_argument("--r-auto", action="store_true", help=f"r from durability (P_FAIL={P_FAIL}, EPS={EPS})")
    ap.add_argument("--stability", nargs="+", default=["adverts"], choices=["adverts", "chain", "sweep"])
    ap.add_argument("--seeds", type=int, nargs="+", default=[1])
    ap.add_argument("--layout", nargs="+", default=["ring"], choices=["ring", "zoned"])
    ap.add_argument("--cross", type=float, nargs="+", default=[0.0])
    ap.add_argument("--skip", type=float, default=0.0)
    ap.add_argument("--out", default="regions.json")
    a = ap.parse_args()
    rs = (lambda n: [r_auto(n)]) if a.r_auto else (lambda n: [r for r in a.r if r <= n])
    jobs = [(n, r, s, sd, ly, c, a.skip) for c in a.cross for ly in a.layout for s in a.stability
            for n in a.nodes for r in rs(n) for sd in a.seeds]
    with Pool(min(len(jobs), os.cpu_count())) as pool:
        rows = pool.map(cell, jobs)
    print(f"{'n':>4} {'r':>2} {'stability':9} {'layout':6} {'wan hops':>8} {'msgs/node/s':>11} {'KB/node/s':>10} {'peak KB':>8} "
          f"{'durable p50/p99':>16} {'settle p50/p99':>15} {'unsettled':>9} {'cpu s':>6} converged {'cross':>5} "
          f"{'xfers':>5} {'rej':>4} {'xfer durable/settle p50':>23}  KB/node/s by kind")
    for x in rows:
        st = f"{x['settle_p50']:.0f}/{x['settle_p99']:.0f}" if x["settle_p50"] is not None else "-"
        print(f"{x['n']:>4} {x['r']:>2} {x['stability']:9} {x['layout']:6} {x['wan_hops']:>8.1f} {x['msgs_node_s']:>11.0f} {x['kb_node_s']:>10.1f} "
              f"{x['peak_kb']:>8.0f} {x['durable_p50']:>7.0f}/{x['durable_p99']:<8.0f} {st:>15} "
              f"{x['unsettled']:>9} {x['cpu_s']:>6.0f} {str(x['converged']):>9} {x['cross']:>5.2f} "
              f"{x['transfers']:>5} {x['transfers_rejected']:>4} "
              + (f"{x['xfer_durable_p50']:>11.0f}/{x['xfer_settle_p50']:<11.0f}" if x["xfer_settle_p50"] else f"{'-':>23}")
              + "  "
              + ", ".join(f"{k}={v:.1f}" for k, v in sorted(x["kb_by_kind"].items())))
    fits = {}
    for s in [f"{st}/{ly}/x{c}" for c in a.cross for ly in a.layout for st in a.stability]:
        sub = [x for x in rows if f"{x['stability']}/{x['layout']}/x{x['cross']}" == s]
        for var, other in (("n", "r"), ("r", "n")):
            groups = {"r=auto": sub} if a.r_auto else {}
            for x in ([] if a.r_auto else sub):
                groups.setdefault(f"{other}={x[other]}", []).append(x)
            for gk, xs in groups.items():
                vals = [x[var] for x in xs]
                if len(set(vals)) < 2:
                    continue
                e = {k: float(np.polyfit(np.log(vals), np.log([x[k] for x in xs]), 1)[0])
                     for k in ("msgs_node_s", "kb_node_s", "peak_kb", "settle_p50")}
                fits[f"{s} {gk} vs {var}"] = e
                print(f"{s:9} {gk}: growth exponents vs {var}: msgs ~ {var}^{e['msgs_node_s']:.2f}, "
                      f"bytes ~ {var}^{e['kb_node_s']:.2f}, peak memory ~ {var}^{e['peak_kb']:.2f}, "
                      f"settle p50 ~ {var}^{e['settle_p50']:.2f}")
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, a.out), "w") as f:
        json.dump(dict(rows=rows, fits=fits), f, indent=1)
    if not all(x["converged"] for x in rows):
        raise SystemExit("a run did not converge")


if __name__ == "__main__":
    main()
