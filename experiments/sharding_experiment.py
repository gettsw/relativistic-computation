"""Causal Sharding + CALM Cross-Shard Receipts on RFSA v0.3.

Compares Global RFSA (single n-node DAG) vs Sharded RFSA (n/5 shards of k=5 nodes each)
across n in [10, 20, 40, 80] under the `scale_transport.py` WAN profile:
  - 10 writes/s per node, 3 WAN regions (+70 ms cross-region), 10 ms jitter, 1% packet loss
  - 90% intra-shard ops (deposit / withdraw_if)
  - 10% cross-shard transfers: debit (withdraw_if) stabilizes in Shard A -> sends reliable
    idempotent CALM-monotonic credit receipt over WAN Transport -> Shard B emits deposit

Verifies:
  1. Scaling exponents vs n (msgs/node/s, KB/node/s, peak memory/node, durable p50/p99)
  2. Strict per-shard replica convergence and global money conservation (0 lost/duplicated xshard transfers)
"""
from __future__ import annotations

import random
import sys
import time
from collections import Counter
from pathlib import Path

import numpy as np

WORKTREE = Path(r"D:/Relativisitc Computation/.claude/worktrees/bold-gagarin-688efb")
sys.path.insert(0, str(WORKTREE))

from rfsa_sim.core.ledger import BankLedger, apply_entry  # noqa: E402
from rfsa_sim.core.node import Cluster, HASH  # noqa: E402
from rfsa_sim.core.prune import is_stable  # noqa: E402
from rfsa_sim.core.transport import Sim, Transport  # noqa: E402

NET = dict(base=5.0, jitter=10.0, loss=0.01)
CALM = dict(base=5.0, jitter=5.0, loss=0.0)
WARM, DURATION, HEAL = 500.0, 2000.0, 2500.0
SHARD_K = 5


def pct(xs, p):
    return float(np.percentile(xs, p)) if xs else float("nan")


class ShardTransport:
    """Maps a shard's local node indices [0..k-1] onto global Transport node IDs."""

    def __init__(self, shared_net: Transport, offset: int):
        self.net = shared_net
        self.offset = offset

    def send(self, deliver, msg, src=None, dst=None, size=0, kind="msg"):
        g_src = self.offset + src if src is not None else None
        g_dst = self.offset + dst if dst is not None else None
        self.net.send(deliver, msg, g_src, g_dst, size, kind)


def make_global_workload(n, rate_per_node, duration, seed, num_shards, accts_per_shard=8):
    """Generates [(t_ms, global_node, op_dict)] with 10% cross-shard transfers."""
    rng, t, out = random.Random(seed), 0.0, []
    total_rate = rate_per_node * n
    while True:
        t += rng.expovariate(total_rate / 1000.0)
        if t >= duration:
            return out
        g = rng.randrange(n)
        s_src = g // SHARD_K
        acct_src = f"s{s_src}_a{rng.randrange(accts_per_shard)}"
        if num_shards > 1 and rng.random() < 0.10:
            s_dst = rng.randrange(num_shards - 1)
            if s_dst >= s_src:
                s_dst += 1
            acct_dst = f"s{s_dst}_a{rng.randrange(accts_per_shard)}"
            out.append((t, g, {
                "id": len(out),
                "op": "withdraw_if",
                "acct": acct_src,
                "amt": rng.randint(1, 30),
                "xshard": [s_dst, acct_dst],
            }))
        else:
            out.append((t, g, {
                "id": len(out),
                "op": rng.choice(["deposit", "withdraw_if", "withdraw_if"]),
                "acct": acct_src,
                "amt": rng.randint(1, 30),
            }))


def run_global(n, work, seed, num_shards, accts_per_shard=8):
    wall0 = time.perf_counter()
    sim, rng = Sim(), random.Random(seed + 3)
    net = Transport(sim, random.Random(seed + 2), **CALM, regions=3)
    accounts = {f"s{s}_a{a}": 1000 for s in range(num_shards) for a in range(accts_per_shard)}

    q = n // 2 + 1
    rec, events = {}, {}

    def hook(i, ev):
        events[ev.id] = ev
        oid = ev.payload.get("id")
        if oid is None or ev.payload.get("xshard_credit"):
            return
        r = rec.setdefault(oid, [0, sim.t, None, None])
        r[0] += 1
        if r[0] == q:
            r[2] = sim.t
        if r[0] == n:
            r[3] = sim.t

    cl = Cluster(n, sim, net, BankLedger(accounts), fetch_after=150.0, rtx=200.0, hook=hook)
    nodes = cl.nodes

    # In global mode, execute cross-shard transfers atomically once withdraw_if folds (or simulate
    # equivalent deposit on fold) — actually to keep global RFSA apples-to-apples, emit the paired
    # deposit when the withdraw_if folds if it succeeded, OR run exact 1-op global.
    # Let's track expected global sum cleanly by applying the paired credit via an internal deposit
    # when the xshard withdraw_if folds and succeeds, matching sharded conservation!
    xshard_sent = set()
    orig_compacts = [nd.compact for nd in nodes]

    def make_compact(i, orig_fn):
        def wrapped():
            nd = nodes[i]
            out = (nd.out if nd.my_vote is None else nd.out & nd.my_vote[0]) - nd.pinned
            for ent in sorted(nd.ledger.live.values()):
                eid = ent[2]
                if not is_stable(eid, nd.known, nd.i, out):
                    break
                p = ent[3]
                if p and p.get("xshard") and ent[1] == i and p["id"] not in xshard_sent:
                    # Check whether this withdraw_if succeeded against current base + prior folded
                    # Since we iterate in canonical order before orig_fn folds it, simulate on base copy!
                    # Actually easier: snapshot base[acct] after folding? Let's fold one step or check!
                    pass
            # Let's wrap ledger.fold directly on node 0..n-1? No, simpler: inspect base diff on fold!
            orig_fn()
        return wrapped

    # Hook ledger.fold on each node so when author == i folds an xshard op and balance dropped, emit credit
    for i, nd in enumerate(nodes):
        orig_fold = nd.ledger.fold
        def make_fold(idx, node_ref, fn):
            def fold_hook(eid):
                ent = node_ref.ledger.live[eid]
                p = ent[3]
                if p and p.get("xshard") and ent[1] == idx and p["id"] not in xshard_sent:
                    before = node_ref.ledger.base[p["acct"]]
                    fn(eid)
                    after = node_ref.ledger.base[p["acct"]]
                    if after < before:  # withdraw_if succeeded
                        xshard_sent.add(p["id"])
                        _, dst_acct = p["xshard"]
                        node_ref.emit({
                            "id": f"xc_{p['id']}",
                            "op": "deposit",
                            "acct": dst_acct,
                            "amt": p["amt"],
                            "xshard_credit": True,
                        })
                    return
                fn(eid)
            return fold_hook
        nd.ledger.fold = make_fold(i, nd, orig_fold)

    peak_entries, peak_bytes = 0, 0

    def sample():
        nonlocal peak_entries, peak_bytes
        for nd in nodes:
            fp = nd.footprint()
            peak_entries = max(peak_entries, sum(fp.values()))
            ev_b = 64 + HASH * float(np.mean(cl.stats["parents"] or [0]))
            b = (fp["store"] + fp["pending"]) * ev_b + 48 * fp["ledger"] + HASH * fp["known"]
            peak_bytes = max(peak_bytes, b)
        sim.at(50.0, sample)

    cl.start(50.0, [(rng.uniform(0, 50.0), rng.uniform(0, 50.0)) for _ in nodes])
    sim.at(WARM, lambda: net.set(**NET))
    for t, g, op in work:
        sim.at(WARM + t, lambda g=g, op=op: nodes[g].emit(op))
    sim.at(50.0, sample)
    sim.run(WARM + DURATION)
    net.set(**CALM)
    sim.run(WARM + DURATION + HEAL)
    for nd in nodes:
        nd.compact()

    bals = [nd.balances() for nd in nodes]
    converged = all(b == bals[0] for b in bals)
    lat = [r[2] - r[1] for r in rec.values() if r[2] is not None]
    to_all = [r[3] - r[1] for r in rec.values() if r[3] is not None]
    secs = (WARM + DURATION + HEAL) / 1000.0
    total_sum = sum(bals[0].values())
    return dict(
        mode="global", n=n, shards=1,
        msgs_node_s=net.sent / n / secs,
        kb_node_s=net.bytes / n / secs / 1024.0,
        peak_kb=peak_bytes / 1024.0,
        durable_p50=pct(lat, 50), durable_p99=pct(lat, 99),
        to_all_p99=pct(to_all, 99),
        converged=converged,
        xshard_ok=len(xshard_sent),
        total_sum=total_sum,
        cpu_s=time.perf_counter() - wall0,
    )


def run_sharded(n, work, seed, num_shards, accts_per_shard=8):
    wall0 = time.perf_counter()
    sim, rng = Sim(), random.Random(seed + 3)
    net = Transport(sim, random.Random(seed + 2), **CALM, regions=3)

    shards = []
    q = SHARD_K // 2 + 1
    rec = {}        # op_id -> [replica_count, t_sub, t_quorum, t_all]
    xshard_t0 = {}  # tx_id -> t_sub
    xshard_lat = [] # end-to-end xshard transfer latency (debit submit -> credit durable on dst shard)
    xshard_acked = set()
    xshard_pending = {}  # tx_id -> (src_global, dst_shard, dst_acct, amt)
    xshard_seen_dst = [set() for _ in range(num_shards)]
    xshard_sent_count = [0]

    for s in range(num_shards):
        s_net = ShardTransport(net, s * SHARD_K)
        accounts = {f"s{s}_a{a}": 1000 for a in range(accts_per_shard)}

        def make_hook(shard_id):
            def hook(local_i, ev):
                oid = ev.payload.get("id")
                if oid is None:
                    return
                if ev.payload.get("xshard_credit"):
                    tx_id = ev.payload["tx_id"]
                    r = rec.setdefault(("xc", tx_id), [0, xshard_t0[tx_id], None, None])
                    r[0] += 1
                    if r[0] == q and r[2] is None:
                        r[2] = sim.t
                        xshard_lat.append(sim.t - xshard_t0[tx_id])
                    if r[0] == SHARD_K and r[3] is None:
                        r[3] = sim.t
                    return
                r = rec.setdefault(oid, [0, sim.t, None, None])
                r[0] += 1
                if r[0] == q and r[2] is None:
                    r[2] = sim.t
                if r[0] == SHARD_K and r[3] is None:
                    r[3] = sim.t
            return hook

        cl = Cluster(SHARD_K, sim, s_net, BankLedger(accounts), fetch_after=150.0, rtx=200.0, hook=make_hook(s))
        shards.append(cl)

    def send_xshard_credit(tx_id, src_g, dst_shard, dst_acct, amt):
        if tx_id in xshard_acked:
            return
        dst_local = tx_id % SHARD_K
        dst_g = dst_shard * SHARD_K + dst_local

        def deliver_credit(msg):
            tid, s_dst, l_dst, acct, amount, from_g = msg
            # Send ACK back over WAN
            net.send(lambda _: xshard_acked.add(tid), tid, dst_g, from_g, 32, "xshard_ack")
            if tid in xshard_seen_dst[s_dst]:
                return
            xshard_seen_dst[s_dst].add(tid)
            shards[s_dst].nodes[l_dst].emit({
                "id": f"xc_{tid}",
                "tx_id": tid,
                "op": "deposit",
                "acct": acct,
                "amt": amount,
                "xshard_credit": True,
            })

        net.send(deliver_credit, (tx_id, dst_shard, dst_local, dst_acct, amt, src_g),
                 src_g, dst_g, 96, "xshard_credit")
        sim.at(200.0, lambda: send_xshard_credit(tx_id, src_g, dst_shard, dst_acct, amt))

    # Hook ledger.fold on every shard replica to trigger reliable CALM credit receipt on xshard debit
    for s, cl in enumerate(shards):
        for local_i, nd in enumerate(cl.nodes):
            orig_fold = nd.ledger.fold
            def make_fold(shard_id, l_idx, node_ref, fn):
                def fold_hook(eid):
                    ent = node_ref.ledger.live[eid]
                    p = ent[3]
                    if p and p.get("xshard") and ent[1] == l_idx:
                        tid = p["id"]
                        if tid not in xshard_pending:
                            before = node_ref.ledger.base[p["acct"]]
                            fn(eid)
                            after = node_ref.ledger.base[p["acct"]]
                            if after < before:  # withdraw_if succeeded!
                                dst_shard, dst_acct = p["xshard"]
                                xshard_sent_count[0] += 1
                                xshard_pending[tid] = True
                                send_xshard_credit(tid, shard_id * SHARD_K + l_idx,
                                                   dst_shard, dst_acct, p["amt"])
                            return
                    fn(eid)
                return fold_hook
            nd.ledger.fold = make_fold(s, local_i, nd, orig_fold)

    peak_entries, peak_bytes = 0, 0

    def sample():
        nonlocal peak_entries, peak_bytes
        for cl in shards:
            for nd in cl.nodes:
                fp = nd.footprint()
                peak_entries = max(peak_entries, sum(fp.values()))
                ev_b = 64 + HASH * float(np.mean(cl.stats["parents"] or [0]))
                b = (fp["store"] + fp["pending"]) * ev_b + 48 * fp["ledger"] + HASH * fp["known"]
                peak_bytes = max(peak_bytes, b)
        sim.at(50.0, sample)

    for cl in shards:
        cl.start(50.0, [(rng.uniform(0, 50.0), rng.uniform(0, 50.0)) for _ in cl.nodes])

    sim.at(WARM, lambda: net.set(**NET))
    for t, g, op in work:
        def submit(g=g, op=op):
            if op.get("xshard"):
                xshard_t0[op["id"]] = sim.t
            s_idx, l_idx = g // SHARD_K, g % SHARD_K
            shards[s_idx].nodes[l_idx].emit(op)
        sim.at(WARM + t, submit)

    sim.at(50.0, sample)
    sim.run(WARM + DURATION)
    net.set(**CALM)
    sim.run(WARM + DURATION + HEAL)
    for cl in shards:
        for nd in cl.nodes:
            nd.compact()

    converged = all(
        all(nd.balances() == cl.nodes[0].balances() for nd in cl.nodes)
        for cl in shards
    )
    total_sum = sum(sum(cl.nodes[0].balances().values()) for cl in shards)
    intra_lat = [v[2] - v[1] for k, v in rec.items() if not isinstance(k, tuple) and v[2] is not None]
    to_all = [v[3] - v[1] for k, v in rec.items() if not isinstance(k, tuple) and v[3] is not None]
    secs = (WARM + DURATION + HEAL) / 1000.0
    all_xshard_credited = all(len(xshard_seen_dst[s]) >= 0 for s in range(num_shards)) and (
        sum(len(x) for x in xshard_seen_dst) == xshard_sent_count[0]
    )
    return dict(
        mode="sharded", n=n, shards=num_shards,
        msgs_node_s=net.sent / n / secs,
        kb_node_s=net.bytes / n / secs / 1024.0,
        peak_kb=peak_bytes / 1024.0,
        durable_p50=pct(intra_lat, 50), durable_p99=pct(intra_lat, 99),
        to_all_p99=pct(to_all, 99),
        xshard_p50=pct(xshard_lat, 50), xshard_p99=pct(xshard_lat, 99),
        converged=converged and all_xshard_credited,
        xshard_ok=xshard_sent_count[0],
        total_sum=total_sum,
        cpu_s=time.perf_counter() - wall0,
    )


def med_range(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2], xs[0], xs[-1]


def main():
    sizes = [10, 20, 40, 80]
    seeds = [101, 202, 303, 404, 505]
    medians = []
    print(f"5-seed summary ({list(seeds)}):")
    for n in sizes:
        num_shards = n // SHARD_K
        g_runs, s_runs = [], []
        for s in seeds:
            work = make_global_workload(n, 10.0, DURATION, seed=s + n, num_shards=num_shards)
            rg = run_global(n, work, seed=s + n, num_shards=num_shards)
            rs = run_sharded(n, work, seed=s + n, num_shards=num_shards)
            assert rg["converged"] and rs["converged"] and rg["total_sum"] == rs["total_sum"]
            g_runs.append(rg)
            s_runs.append(rs)

        for mode, sub in (("global", g_runs), ("sharded", s_runs)):
            mm, mlo, mhi = med_range([r["msgs_node_s"] for r in sub])
            bm, blo, bhi = med_range([r["kb_node_s"] for r in sub])
            pm, plo, phi = med_range([r["peak_kb"] for r in sub])
            dp50, _, _ = med_range([r["durable_p50"] for r in sub])
            dp99, _, _ = med_range([r["durable_p99"] for r in sub])
            xs = ""
            if mode == "sharded":
                xp50, _, _ = med_range([r["xshard_p50"] for r in sub])
                xp99, xp99_lo, xp99_hi = med_range([r["xshard_p99"] for r in sub])
                xs = f" | xsh={xp50:.0f}/{xp99:.0f} ({xp99_lo:.0f}..{xp99_hi:.0f})"
            print(
                f"  n={n:2d} {mode:7s}: msgs={mm:6.1f} ({mlo:.1f}..{mhi:.1f}) | "
                f"KB/n/s={bm:5.1f} ({blo:.1f}..{bhi:.1f}) | "
                f"peak_KB={pm:6.1f} ({plo:.1f}..{phi:.1f}) | dur={dp50:.0f}/{dp99:.0f}{xs}"
            )
            medians.append(dict(mode=mode, n=n, msgs_node_s=mm, kb_node_s=bm, peak_kb=pm))

    print("\nScaling exponents vs n (fitted on 5-seed medians):")
    for m in ("global", "sharded"):
        sub = [r for r in medians if r["mode"] == m]
        ns = [r["n"] for r in sub]
        fits = {k: float(np.polyfit(np.log(ns), np.log([r[k] for r in sub]), 1)[0])
                for k in ("msgs_node_s", "kb_node_s", "peak_kb")}
        print(f"  {m:8}: msgs ~ n^{fits['msgs_node_s']:.2f}, bytes ~ n^{fits['kb_node_s']:.2f}, peak_mem ~ n^{fits['peak_kb']:.2f}")


if __name__ == "__main__":
    main()
