"""What a content-addressed parent-hash DAG would carry, measured on the same executions.

    python -m rfsa_sim.benchmarks.content_dag

With full causal fidelity an event's parents are its author's frontier tips at emit time: the
maximal events it has delivered. Causal delivery ("deliver once all parents are here") then admits
exactly the orders the vector-clock simulator admits, so each event's parent set can be read off a
vector-clock run: the latest delivered event of every origin, minus those that are ancestors of
another. No refactor is needed to know the DAG's wire cost.

Bytes: dense vector clock 8 B/entry (today); parent hashes 16 B each (SHA-256 truncated, as in the
proposal; 32 B untruncated). Frontier advertisements and fetch traffic are not counted, so the DAG
figures are a lower bound.
"""
from __future__ import annotations

import json
import os

import numpy as np

from .jitter_test import run_rfsa, workload

HASH = 16
OUT = os.path.join(os.path.dirname(__file__), "results")


def dag_parents(v, src, clocks):
    """Parent tips of the event with clock v authored by src. clocks[(origin, counter)] -> clock of
    every earlier event. Latest delivered event per origin, minus ancestors of another candidate."""
    cands = [(j, int(v[j]) - (j == src)) for j in range(len(v))]
    cands = [(j, c) for j, c in cands if c > 0]
    if not cands:
        return []
    M = np.array([clocks[c] for c in cands])
    js, cs = zip(*cands)
    below = M[:, js] >= np.array(cs)  # below[b, a]: candidate a is an ancestor of b (or a itself)
    np.fill_diagonal(below, False)
    return [c for c, anc in zip(cands, below.any(axis=0)) if not anc]


def measure(n, heartbeats=True, duration=2000.0, seed=1):
    clocks, parents = {}, []

    def tap(msg, src, dst, kind):
        if kind not in ("data", "heartbeat"):
            return
        key = (src, int(msg.vector_clock[src]))
        if key in clocks:  # only the first transmission of an event
            return
        clocks[key] = msg.vector_clock
        parents.append(len(dag_parents(msg.vector_clock, src, clocks)))

    work = workload(n, 10.0 * n, duration, seed)
    r = run_rfsa(n, dict(base=5.0, jitter=10.0, loss=0.01), work, duration, 2000.0, seed,
                 warm=500.0, regions=3, tap=tap, heartbeats=heartbeats)
    p = np.array(parents)
    return dict(n=n, heartbeats=heartbeats, events=len(p), parents_mean=float(p.mean()),
                parents_p99=float(np.percentile(p, 99)), parents_max=int(p.max()),
                vc_bytes=8 * n, dag_bytes=HASH * float(p.mean()), ok=r["ok"])


def main():
    rows = []
    print(f"{'n':>4} {'heartbeats':>10} {'events':>7} {'parents mean/p99/max':>22} "
          f"{'VC B/msg':>9} {'DAG B/msg':>10} {'DAG/VC':>7}")
    for hb in (True, False):
        for n in (10, 20, 40, 80):
            x = measure(n, hb)
            rows.append(x)
            print(f"{n:>4} {str(hb):>10} {x['events']:>7} "
                  f"{x['parents_mean']:>9.1f} / {x['parents_p99']:>4.0f} / {x['parents_max']:>4} "
                  f"{x['vc_bytes']:>9} {x['dag_bytes']:>10.0f} {x['dag_bytes'] / x['vc_bytes']:>7.2f}",
                  flush=True)
    for hb in (True, False):
        sub = [x for x in rows if x["heartbeats"] == hb]
        k = np.polyfit(np.log([x["n"] for x in sub]), np.log([x["parents_mean"] for x in sub]), 1)[0]
        print(f"heartbeats={hb}: parents per event ~ n^{k:.2f}")
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "content_dag.json"), "w") as f:
        json.dump(dict(measured=rows), f, indent=1, default=float)


if __name__ == "__main__":
    main()
