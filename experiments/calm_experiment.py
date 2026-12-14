"""CALM Theorem experiment on RFSA v0.3 (rfsa_sim).

Tests whether commutativity / monotonicity awareness (CALM: Consistency As Logical Monotonicity)
eliminates global frontier-stability stalls for monotonic partitions while preserving exact
replica convergence—and empirically pinpoints the exact boundary where naive folding breaks.

Experiments:
  1. Pure Monotonic (deposit-only, 7 nodes, 10% loss + 100ms jitter + 4s 3v4 partition)
  2. Mixed Workload (deposit + withdraw_if, 7 nodes, segregated vs shared keys, + unsafe control)
  3. Straggler Immunity (7 nodes, 1 node isolated 5s without eviction)
"""
from __future__ import annotations

import copy
import random
import sys
from pathlib import Path

import numpy as np

# Point at the latest v0.3 worktree (claude/item4-soak) without modifying it
WORKTREE = Path(r"D:/Relativisitc Computation/.claude/worktrees/bold-gagarin-688efb")
sys.path.insert(0, str(WORKTREE))

from rfsa_sim.core.ledger import BankLedger, apply_entry  # noqa: E402
from rfsa_sim.core.node import Cluster, HASH  # noqa: E402
from rfsa_sim.core.prune import is_stable  # noqa: E402
from rfsa_sim.core.transport import Sim, Transport  # noqa: E402


def pct(xs, p):
    return float(np.percentile(xs, p)) if xs else float("nan")


def halves(n):
    return lambda a, b: (a < n // 2) != (b < n // 2)


def isolate_one(target):
    return lambda a, b: a == target or b == target


def make_workload(n, rate, duration, seed, accounts, mono_accts, mono_frac=0.5):
    """Deterministic Poisson workload."""
    rng, t, out = random.Random(seed), 0.0, []
    accts = list(accounts)
    non_mono_accts = [a for a in accts if a not in mono_accts]
    while True:
        t += rng.expovariate(rate / 1000.0)
        if t >= duration:
            return out
        if mono_accts and (not non_mono_accts or rng.random() < mono_frac):
            acct = rng.choice(mono_accts)
            op = "deposit"
        else:
            acct = rng.choice(non_mono_accts)
            op = rng.choice(["deposit", "withdraw_if", "withdraw_if"])
        out.append((t, rng.randrange(n), {
            "id": len(out),
            "op": op,
            "acct": acct,
            "amt": rng.randint(1, 60),
        }))


def run_calm_sim(
    n: int,
    scen: dict,
    work: list,
    duration: float,
    heal: float,
    seed: int,
    accounts: dict,
    mono_accts: set[str],
    mode: str,
    cut_fn=None,
    cut_window=(3000.0, 7000.0),
    warm: float = 1000.0,
    hb: float = 50.0,
):
    """Run RFSA v0.3 under one of four stability modes:
      - 'baseline': standard all-n is_stable
      - 'calm_key': keys in mono_accts fold & finalize immediately on delivery (no is_stable wait)
      - 'calm_op_ack': deposits' own acks finalize immediately on creation; ledger folding stays canonical
      - 'unsafe_naive_fold': folds deposits early even on mixed keys (violates CALM boundary)
    """
    sim, rng = Sim(), random.Random(seed + 11)
    calm = dict(base=5.0, jitter=5.0, loss=0.0)
    net = Transport(sim, random.Random(seed + 7), **calm)

    if cut_fn is not None:
        sim.at(warm + cut_window[0], lambda: setattr(net, "cut", cut_fn))
        sim.at(warm + cut_window[1], lambda: setattr(net, "cut", None))

    # Track per-op submission, delivery, and finality timestamps on origin node
    submitted = {}     # op_id -> (t_sub, origin_node, payload)
    final_t = {}       # op_id -> t_final on origin node
    tentative_ok = {}  # op_id -> bool at origin emit time
    origin_ev_id = {}  # op_id -> event id
    events = {}        # eid -> CausalEvent

    # Per-node tracking of ops folded via CALM fast-path (kept in store for anti-entropy!)
    calm_folded = [set() for _ in range(n)]
    peak_live = [0]

    def hook(i, ev):
        events[ev.id] = ev
        oid = ev.payload.get("id")
        if oid is None:
            return
        if oid not in origin_ev_id and ev.author == i:
            origin_ev_id[oid] = ev.id
            # CALM immediate client finality check
            op = ev.payload["op"]
            acct = ev.payload["acct"]
            if mode == "calm_key" and acct in mono_accts:
                final_t[oid] = sim.t
            elif mode == "calm_op_ack" and op == "deposit":
                final_t[oid] = sim.t
            elif mode == "unsafe_naive_fold" and op == "deposit":
                final_t[oid] = sim.t

        # CALM fast-fold into base checkpoint on delivery
        nd = cl.nodes[i]
        op = ev.payload["op"]
        acct = ev.payload["acct"]
        if mode == "calm_key" and acct in mono_accts:
            if ev.id in nd.ledger.live:
                ent = nd.ledger.live.pop(ev.id)
                nd.ledger.base.apply(ent[3])
                calm_folded[i].add(ev.id)
        elif mode == "unsafe_naive_fold" and op == "deposit":
            if ev.id in nd.ledger.live:
                ent = nd.ledger.live.pop(ev.id)
                nd.ledger.base.apply(ent[3])
                calm_folded[i].add(ev.id)

    cl = Cluster(n, sim, net, BankLedger(accounts), fetch_after=0.0, rtx=200.0, hook=hook)
    nodes = cl.nodes

    # Wrap compact() to record baseline finality latencies + peak live ledger size
    orig_compacts = [nd.compact for nd in nodes]

    def make_compact(i, orig_fn):
        def wrapped():
            nd = nodes[i]
            # Check which ops owned by node i are about to fold (become globally stable)
            out = (nd.out if nd.my_vote is None else nd.out & nd.my_vote[0]) - nd.pinned
            for ent in sorted(nd.ledger.live.values()):
                eid = ent[2]
                ev = nd.store[eid]
                if not is_stable(eid, nd.known, nd.i, out):
                    break
                oid = ev.payload.get("id")
                if oid is not None and ev.author == i and oid not in final_t:
                    final_t[oid] = sim.t
            orig_fn()
            peak_live[0] = max(peak_live[0], max(len(x.ledger.live) for x in nodes))
        return wrapped

    for i, nd in enumerate(nodes):
        nd.compact = make_compact(i, orig_compacts[i])

    # Wrap on_frontier slightly so calm-folded events in store still walk properly:
    # Note: node.py line 568 skips x if x not in self.ledger.live!
    # Wait: if x was calm-folded out of ledger.live, we still want non-calm entries to know peer holds x?
    # Let's check! If x is calm-folded on delivery, its children CAN still be in ledger.live, and if we
    # stop walking at x because x not in ledger.live, that's actually fine ONLY if x itself doesn't need
    # is_stable, AND its parents above/below? Wait: what if a non-calm event is an ANCESTOR of a calm-folded event?!
    # GREAT CATCH!! Look at node.py:568:
    # `if x in known or x not in self.ledger.live: continue`
    # If calm event C has parent N (non-calm), and we pop C from ledger.live early, on_frontier stops walking at C
    # and NEVER marks N as known!
    # That's why in a real CALM-aware engine, on_frontier walks while `x in self.store` (until all parents are known or folded by stability)!
    # Let's patch on_frontier on nodes for calm_key / unsafe_naive_fold to walk store until x in known or (x not in live and x not in calm_folded)!
    if mode in ("calm_key", "unsafe_naive_fold"):
        for i, nd in enumerate(nodes):
            def make_on_frontier(idx, node_ref):
                def on_frontier_calm(tips, src):
                    if not all(node_ref.has(t, r) for t, *r in tips):
                        node_ref.cl.sim.at(node_ref.cl.fetch_after, lambda: node_ref.sync(src, tips))
                        return
                    known, stack = node_ref.known[src], [t for t, *_ in tips]
                    while stack:
                        x = stack.pop()
                        if x in known or (x not in node_ref.ledger.live and x not in calm_folded[idx]):
                            continue
                        known.add(x)
                        stack.extend(node_ref.store[x].parents)
                return on_frontier_calm
            nd.on_frontier = make_on_frontier(i, nd)

    cl.start(hb, [(rng.uniform(0, hb), rng.uniform(0, 50)) for _ in nodes])
    sim.at(warm, lambda: net.set(**scen))

    for t, i, op in work:
        def submit(i=i, op=op):
            nd = nodes[i]
            pre = nd.state()[op["acct"]]
            ok_tent = (op["op"] != "withdraw_if") or (pre >= op["amt"])
            tentative_ok[op["id"]] = ok_tent
            submitted[op["id"]] = (sim.t, i, op)
            nd.emit(op)
        sim.at(warm + t, submit)

    # Sample during partition/outage to count ops finalized BEFORE heal
    split_final_count = [0]
    if cut_fn is not None:
        sim.at(warm + cut_window[1] - 1.0, lambda: split_final_count.__setitem__(0, len(final_t)))

    sim.run(warm + duration)
    net.set(**calm)
    sim.run(warm + duration + heal)
    for nd in nodes:
        nd.compact()

    # Canonical oracle
    oracle = dict(accounts)
    final_op_outcome = {}
    for ev in sorted(events.values(), key=lambda e: (e.height, e.author, e.id)):
        p = ev.payload
        res = apply_entry(oracle, (ev.height, ev.author, ev.id, p["op"], p.get("acct"), p.get("amt", 0)))
        if "id" in p:
            final_op_outcome[p["id"]] = res

    bals = [nd.balances() for nd in nodes]
    converged = all(b == bals[0] for b in bals)
    matches_oracle = all(b == oracle for b in bals)

    lats = [final_t[oid] - submitted[oid][0] for oid in submitted if oid in final_t]
    mono_key_lats = [final_t[oid] - submitted[oid][0] for oid in submitted
                     if oid in final_t and submitted[oid][2]["acct"] in mono_accts]
    mixed_dep_lats = [final_t[oid] - submitted[oid][0] for oid in submitted
                      if oid in final_t and submitted[oid][2]["acct"] not in mono_accts
                      and submitted[oid][2]["op"] == "deposit"]
    mixed_wd_lats = [final_t[oid] - submitted[oid][0] for oid in submitted
                     if oid in final_t and submitted[oid][2]["acct"] not in mono_accts
                     and submitted[oid][2]["op"] != "deposit"]
    reversals = sum(1 for oid, tok in tentative_ok.items() if final_op_outcome.get(oid) != tok)
    max_div = max(
        sum(abs(b[k] - oracle[k]) for k in oracle)
        for b in bals
    )

    return dict(
        mode=mode,
        ops=len(submitted),
        finalized=len(lats),
        final_during_cut=split_final_count[0],
        p50_ms=pct(lats, 50),
        p99_ms=pct(lats, 99),
        mono_key_p50_ms=pct(mono_key_lats, 50),
        mono_key_p99_ms=pct(mono_key_lats, 99),
        mixed_dep_p50_ms=pct(mixed_dep_lats, 50),
        mixed_dep_p99_ms=pct(mixed_dep_lats, 99),
        mixed_wd_p50_ms=pct(mixed_wd_lats, 50),
        mixed_wd_p99_ms=pct(mixed_wd_lats, 99),
        peak_live=peak_live[0],
        reversals=reversals,
        converged=converged,
        matches_oracle=matches_oracle,
        max_div=max_div,
    )


def print_row(r):
    print(
        f"  {r['mode']:<18} | ops={r['ops']:<4} fin_cut={r['final_during_cut']:<4} | "
        f"final p50/p99={r['p50_ms']:6.1f}/{r['p99_ms']:6.1f} ms | "
        f"peak_live={r['peak_live']:<4} | rev={r['reversals']:<3} | "
        f"conv={str(r['converged']):<5} oracle={str(r['matches_oracle']):<5} div={r['max_div']}"
    )


def med_range(xs):
    xs = sorted(xs)
    return xs[len(xs) // 2], xs[0], xs[-1]


def summarize_runs(label, runs):
    print(f"--- {label} (5 seeds) ---")
    for mode in dict.fromkeys(r["mode"] for r in runs):
        sub = [r for r in runs if r["mode"] == mode]
        ops_m, ops_lo, ops_hi = med_range([r["ops"] for r in sub])
        fin_m, fin_lo, fin_hi = med_range([r["final_during_cut"] for r in sub])
        pk_m, pk_lo, pk_hi = med_range([r["peak_live"] for r in sub])
        rev_m, rev_lo, rev_hi = med_range([r["reversals"] for r in sub])
        div_m, div_lo, div_hi = med_range([r["max_div"] for r in sub])
        conv_all = all(r["converged"] for r in sub)
        orc_all = all(r["matches_oracle"] for r in sub)

        def fmt(k):
            vals = [r[k] for r in sub if not np.isnan(r[k])]
            if not vals:
                return "---"
            m, lo, hi = med_range(vals)
            return f"{m:.1f} ({lo:.1f}..{hi:.1f})"

        print(
            f"  {mode:<18} | fin={fin_m}/{ops_m} ({fin_lo}..{fin_hi}) | "
            f"mono={fmt('mono_key_p50_ms')} / {fmt('mono_key_p99_ms')} | "
            f"dep={fmt('mixed_dep_p50_ms')} / {fmt('mixed_dep_p99_ms')} | "
            f"wd={fmt('mixed_wd_p50_ms')} / {fmt('mixed_wd_p99_ms')} | "
            f"live={pk_m} ({pk_lo}..{pk_hi}) | rev={rev_m} ({rev_lo}..{rev_hi}) | "
            f"conv={conv_all} oracle={orc_all} div={div_m} ({div_lo}..{div_hi})"
        )


def main():
    chaos = dict(base=5.0, jitter=100.0, loss=0.10)
    calm = dict(base=5.0, jitter=5.0, loss=0.0)
    accts_16 = {f"k{i}": 1000 for i in range(16)}
    all_keys = list(accts_16.keys())
    half_keys = all_keys[:8]
    seeds = range(5)

    r1 = []
    for s in seeds:
        w = make_workload(7, 200.0, 10000.0, seed=42 + s * 100, accounts=accts_16, mono_accts=all_keys, mono_frac=1.0)
        for mode in ("baseline", "calm_key"):
            r1.append(run_calm_sim(7, chaos, w, 10000.0, 3000.0, 42 + s * 100, accts_16, set(all_keys), mode, cut_fn=halves(7)))
    summarize_runs("EXPERIMENT 1: Pure Monotonic", r1)

    r2a = []
    for s in seeds:
        w = make_workload(7, 200.0, 10000.0, seed=43 + s * 100, accounts=accts_16, mono_accts=half_keys, mono_frac=0.5)
        for mode in ("baseline", "calm_key"):
            r2a.append(run_calm_sim(7, chaos, w, 10000.0, 3000.0, 43 + s * 100, accts_16, set(half_keys), mode, cut_fn=halves(7)))
    summarize_runs("EXPERIMENT 2A: Segregated (8/8)", r2a)

    r2b = []
    for s in seeds:
        w = make_workload(7, 200.0, 10000.0, seed=44 + s * 100, accounts=accts_16, mono_accts=[], mono_frac=0.0)
        for mode in ("baseline", "calm_op_ack", "unsafe_naive_fold"):
            r2b.append(run_calm_sim(7, chaos, w, 10000.0, 3000.0, 44 + s * 100, accts_16, set(), mode, cut_fn=halves(7)))
    summarize_runs("EXPERIMENT 2B: Shared (16 mixed)", r2b)

    r3 = []
    for s in seeds:
        w = make_workload(7, 200.0, 10000.0, seed=45 + s * 100, accounts=accts_16, mono_accts=half_keys, mono_frac=0.5)
        for mode in ("baseline", "calm_key"):
            r3.append(run_calm_sim(7, calm, w, 10000.0, 3000.0, 45 + s * 100, accts_16, set(half_keys), mode,
                                   cut_fn=isolate_one(6), cut_window=(2000.0, 7000.0)))
    summarize_runs("EXPERIMENT 3: Straggler (node 6 out 5s, calm)", r3)


if __name__ == "__main__":
    main()
