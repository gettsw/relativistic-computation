"""Where does age pruning of the DAG history stop compaction for good?

    python -m rfsa_sim.benchmarks.pruning_sweep [--quick]

20 nodes, 300 ops/s, chaos network (10% loss, 100 ms mean jitter), DAG transport, three seeds.
For each seed an unpruned baseline measures how many heights per second the DAG grows under load
and each event's *stability lag*: how far below the frontier (in heights) it was when it finally
folded. The sweep keeps 2.0 to 8.0 s of history, plus 0.5x to 1.5x of the largest lag.
Hypothesis: a single walk into pruned history is terminal, so compaction survives only if the
window exceeds the largest lag the run produces.
"""
from __future__ import annotations

import argparse
import json
import os
from multiprocessing import Pool

import numpy as np

from .dag_transport import run_dag
from .jitter_test import SCENARIOS, workload

OUT = os.path.join(os.path.dirname(__file__), "results")


def run(args):
    n, duration, seed, dmax_h = args
    work = workload(n, 300.0, duration, seed)
    r = run_dag(n, SCENARIOS["chaos"], work, duration, 3000.0, seed, fetch_after=150.0, dmax_h=dmax_h)
    folded = 1 - r["unstable_total"] / (n * r["events_total"])
    lag = r["fold_lag_h"]
    return dict(seed=seed, dmax_h=dmax_h, heights_per_s=r["heights_per_s"], compaction_success_rate=folded,
                unstable_backlog=r["unstable_end"], memory_peak_bytes=r["peak"]["bytes"],
                walk_hit_pruned=r["walk_hit_pruned"], converged=r["ok"], lost=r["lost"],
                lag_h_max=max(lag) if lag else None, lag_h_p99=float(np.percentile(lag, 99)) if lag else None,
                lag_ms_max=max(r["fold_lag_ms"]) if lag else None)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    a = ap.parse_args()
    n, duration, seeds = (6, 1500.0, (1, 2)) if a.quick else (20, 5000.0, (1, 2, 3))
    windows = np.arange(2.0, 8.01, 0.5)
    with Pool(len(seeds)) as pool:
        base = {b["seed"]: b for b in pool.map(run, [(n, duration, s, None) for s in seeds])}
    jobs = []
    for s in seeds:  # the requested 2-8 s grid, plus 0.5x-1.5x of this seed's largest stability lag
        hs = {max(1, round(w * base[s]["heights_per_s"])) for w in windows}
        hs |= {max(1, round(base[s]["lag_h_max"] * f)) for f in np.arange(0.5, 1.51, 0.1)}
        jobs += [(n, duration, s, h) for h in sorted(hs)]
    with Pool(min(len(jobs), 24)) as pool:
        rows = pool.map(run, jobs)
    print("baselines (no pruning):")
    for s, b in base.items():
        print(f"  seed {s}: {b['heights_per_s']:.1f} heights/s; stability lag at fold max {b['lag_h_max']} heights "
              f"(p99 {b['lag_h_p99']:.0f}) = {b['lag_h_max'] / b['heights_per_s']:.2f} s; max {b['lag_ms_max']:.0f} ms "
              f"after delivery; peak {b['memory_peak_bytes'] / 1024:.0f} KB")
    print(f"{'seed':>4} {'window s':>8} {'dmax_h':>6} {'> max lag?':>10} {'compacted':>9} {'backlog':>7} "
          f"{'peak KB':>8} {'walk hits':>9} {'converged':>9}")
    for r in rows:
        b = base[r["seed"]]
        w = r["dmax_h"] / b["heights_per_s"]
        print(f"{r['seed']:>4} {w:>8.1f} {r['dmax_h']:>6} {str(r['dmax_h'] > b['lag_h_max']):>10} "
              f"{r['compaction_success_rate']:>9.1%} {r['unstable_backlog']:>7} "
              f"{r['memory_peak_bytes'] / 1024:>8.0f} {r['walk_hit_pruned']:>9} {str(r['converged']):>9}")
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "pruning_sweep.json"), "w") as f:
        json.dump(dict(baselines=list(base.values()), sweep=rows), f, indent=1, default=float)


if __name__ == "__main__":
    main()
