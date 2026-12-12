"""Transport scaling at 40-160 nodes: legacy vector clocks, vector clocks + bulk sync, DAG.

    python -m rfsa_sim.benchmarks.scale_transport [--nodes 40 80 120 160] [--total-rate R] [--variants dag]

Same workload and network as `stress scale` (section 1): 10 writes/s per node, 3 WAN regions
(+70 ms between regions), 10 ms jitter, 1% loss, 0.5 s warm-up, 2 s load, 2 s heal. All twelve runs
go in parallel. Byte figures for memory are estimates from entry counts (vector-clock entries carry
an n-entry clock; DAG entries are events or 16 B references).

--total-rate R holds the cluster's write rate at R/s for every n instead of 10 writes/s per node. Every
node must receive every write, so this holds the data each node needs constant: what still grows with n
is protocol overhead alone.
"""
from __future__ import annotations

import argparse
import json
import os
from multiprocessing import Pool

import numpy as np

from .dag_transport import run_dag
from .jitter_test import run_rfsa, workload

OUT = os.path.join(os.path.dirname(__file__), "results")
NET = dict(base=5.0, jitter=10.0, loss=0.01)
WARM, DURATION, HEAL = 500.0, 2000.0, 2000.0


def cell(args):
    variant, n, total = args
    work = workload(n, total or 10.0 * n, DURATION, 1)
    kw = dict(warm=WARM, regions=3)
    if variant == "vc":
        r = run_rfsa(n, NET, work, DURATION, HEAL, 1, **kw)
    elif variant == "vc+sync":
        r = run_rfsa(n, NET, work, DURATION, HEAL, 1, sync_after=150.0, **kw)
    else:
        r = run_dag(n, NET, work, DURATION, HEAL, 1, fetch_after=150.0, **kw)
    net, secs = r["_net"], (WARM + DURATION + HEAL) / 1000
    if variant == "dag":
        peak_entries, peak_bytes = r["peak"]["total"], r["peak"]["bytes"]
    else:
        peak_entries = r["mem"]["total"]
        peak_bytes = peak_entries * (48 + 8 * n) + 8 * n * n  # events/ledger entries carry clocks + ack matrix
    prop = [v[3] - v[1] for v in r["_rec"].values() if v[3] is not None]
    return dict(variant=variant, n=n, msgs_node_s=net.sent / n / secs, kb_node_s=net.bytes / n / secs / 1024,
                by_kind={k: v / n / secs for k, v in net.kinds.items()},
                kb_by_kind={k: v / n / secs / 1024 for k, v in net.kind_bytes.items()}, peak_entries=peak_entries,
                peak_kb=peak_bytes / 1024, durable_p50=float(np.percentile(r["lat"], 50)),
                durable_p99=float(np.percentile(r["lat"], 99)), to_all_p99=float(np.percentile(prop, 99)),
                converged=r["ok"], cpu_s=r["cpu"]["wall"])


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", type=int, nargs="+", default=[40, 80, 120, 160])
    ap.add_argument("--total-rate", type=float, help="cluster writes/s, the same at every n")
    ap.add_argument("--variants", nargs="+", default=["vc", "vc+sync", "dag"])
    a = ap.parse_args()
    jobs = [(v, n, a.total_rate) for n in a.nodes for v in a.variants]
    with Pool(len(jobs)) as pool:
        rows = pool.map(cell, jobs)
    print(f"{'n':>4} {'variant':8} {'msgs/node/s':>11} {'KB/node/s':>10} {'peak entries':>12} {'peak KB':>8} "
          f"{'durable p50/p99':>16} {'to-all p99':>10} {'cpu s':>6} converged  traffic by kind (msgs/node/s)")
    for x in rows:
        print(f"{x['n']:>4} {x['variant']:8} {x['msgs_node_s']:>11.0f} {x['kb_node_s']:>10.1f} {x['peak_entries']:>12} "
              f"{x['peak_kb']:>8.0f} {x['durable_p50']:>7.0f}/{x['durable_p99']:<8.0f} {x['to_all_p99']:>10.0f} "
              f"{x['cpu_s']:>6.0f} {str(x['converged']):>9}  "
              + ", ".join(f"{k}={v:.0f}" for k, v in sorted(x["by_kind"].items()))
              + "  KB/node/s by kind: " + ", ".join(f"{k}={v:.1f}" for k, v in sorted(x["kb_by_kind"].items())))
    fits = {}
    for v in ("vc", "vc+sync", "dag"):
        sub = [x for x in rows if x["variant"] == v]
        if len(sub) > 1:
            ns = [x["n"] for x in sub]
            fits[v] = {k: float(np.polyfit(np.log(ns), np.log([x[k] for x in sub]), 1)[0])
                       for k in ("msgs_node_s", "kb_node_s", "peak_kb")}
            print(f"{v:8} growth exponents vs n: msgs ~ n^{fits[v]['msgs_node_s']:.2f}, "
                  f"bytes ~ n^{fits[v]['kb_node_s']:.2f}, peak memory ~ n^{fits[v]['peak_kb']:.2f}")
    for n in a.nodes:
        by = {x["variant"]: x for x in rows if x["n"] == n}
        if {"vc+sync", "dag"} <= by.keys():
            print(f"n={n}: DAG traffic advantage over VC+sync {by['vc+sync']['kb_node_s'] / by['dag']['kb_node_s']:.1f}x, "
                  f"over legacy VC {by['vc']['kb_node_s'] / by['dag']['kb_node_s']:.1f}x")
    os.makedirs(OUT, exist_ok=True)
    name = f"scale_transport_total{a.total_rate:g}.json" if a.total_rate else "scale_transport.json"
    with open(os.path.join(OUT, name), "w") as f:
        json.dump(dict(rows=rows, fits=fits, total_rate=a.total_rate), f, indent=1)


if __name__ == "__main__":
    main()
