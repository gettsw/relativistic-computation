"""Sync deduplication: Bloom filter of held events vs skipping recently delivered events.

    python -m rfsa_sim.benchmarks.sync_dedup [--quick]

Both pull-only transports (vector clock + sync, DAG), 20 nodes, two settings: steady state under
chaos (10% loss, 100 ms mean jitter) and the section-2 partition heal. Each duplicate a sync
delivers is classified at the requester: *had* (it arrived before the request went out, so a
summary of the requester's holdings could have excluded it) or *in flight* (it arrived while the
request/reply was travelling, which no summary can know about).
"""
from __future__ import annotations

import argparse
import json
import os
from multiprocessing import Pool

import numpy as np

from .dag_transport import run_dag
from .jitter_test import CALM, SCENARIOS, run_rfsa, workload

OUT = os.path.join(os.path.dirname(__file__), "results")
VARIANTS = {"base": {}, "bloom": dict(sync_bloom=True), "recent200": dict(sync_recent=200.0),
            "both": dict(sync_bloom=True, sync_recent=200.0)}


def cell(args):
    transport, variant, setting, n, quick = args
    kw = VARIANTS[variant]
    if setting == "partition":
        pre, part, post = (1000.0, 2000.0, 2000.0) if quick else (3000.0, 10000.0, 10000.0)
        duration, scen, extra = pre + part + post, CALM, dict(partition=(pre, pre + part))
        heal = 5000.0
    else:
        duration, scen, extra, heal = (1500.0 if quick else 5000.0), SCENARIOS["chaos"], {}, 3000.0
    work = workload(n, 300.0, duration, 1)
    if transport == "vc+sync":
        r = run_rfsa(n, scen, work, duration, heal, 1, sync_after=150.0, **extra, **kw)
    else:
        r = run_dag(n, scen, work, duration, heal, 1, fetch_after=150.0, **extra, **kw)
    out = dict(transport=transport, variant=variant, setting=setting, ok=r["ok"], lost=r["lost"],
               shipped=r["sync_events"], dup_had=r["dup_had"], dup_inflight=r["dup_inflight"],
               req_kb=r["sync_req_bytes"] / 1024, reply_kb=r["sync_reply_bytes"] / 1024,
               total_kb=r["_net"].bytes / 1024,
               p50=float(np.percentile(r["lat"], 50)), p99=float(np.percentile(r["lat"], 99)))
    if setting == "partition":
        t_heal = r["warm"] + pre + part
        before = [v for v in r["_rec"].values() if v[1] < t_heal]
        out["heal_quorum_ms"] = max(v[2] for v in before) - t_heal
        out["heal_all_ms"] = max(v[3] for v in before) - t_heal
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--quick", action="store_true")
    a = ap.parse_args()
    n = 6 if a.quick else 20
    jobs = [(t, v, s, n, a.quick) for s in ("chaos", "partition") for t in ("vc+sync", "dag") for v in VARIANTS]
    with Pool(len(jobs)) as pool:
        rows = pool.map(cell, jobs)
    for x in rows:
        dups = x["dup_had"] + x["dup_inflight"]
        heal = (f" heal quorum/all {x['heal_quorum_ms']:.0f}/{x['heal_all_ms']:.0f} ms"
                if "heal_quorum_ms" in x else "")
        print(f"{x['setting']:9} {x['transport']:7} {x['variant']:9} shipped={x['shipped']:6} "
              f"dups={dups:6} (had {x['dup_had']}, in flight {x['dup_inflight']}) "
              f"sync KB req/reply={x['req_kb']:.0f}/{x['reply_kb']:.0f} total KB={x['total_kb']:.0f} "
              f"durable p50/p99={x['p50']:.0f}/{x['p99']:.0f}{heal} converged={x['ok']}")
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "sync_dedup.json"), "w") as f:
        json.dump(rows, f, indent=1)


if __name__ == "__main__":
    main()
