"""DAG transport (rfsa_sim.core.node) in the same harness as the vector-clock ledger.

    python -m rfsa_sim.benchmarks.dag_transport fetch|partition [--quick]

fetch      extra round trips from missing parents under jitter, vs vector clocks with and without sync
partition  heal time and traffic after the `stress partition` split: vector clock, VC+sync, DAG
"""
from __future__ import annotations

import argparse
import json
import os
import random
import time
from collections import Counter

import numpy as np

from ..core.ledger import BankLedger, apply_entry
from ..core.node import HASH, Cluster
from ..core.transport import Sim, Transport
from .jitter_test import ACCOUNTS, CALM, SCENARIOS, WARM, halves, run_rfsa, workload

OUT = os.path.join(os.path.dirname(__file__), "results")


def run_dag(n, scen, work, duration, heal, seed, warm=WARM, hb=50.0, rtx=200.0, fetch_after=0.0,
            regions=None, partition=None, accounts=ACCOUNTS):
    wall0 = time.perf_counter()
    sim, rng = Sim(), random.Random(seed + 3)
    net = Transport(sim, random.Random(seed + 2), **CALM, regions=regions)
    if partition:
        sim.at(warm + partition[0], lambda: setattr(net, "cut", halves(n)))
        sim.at(warm + partition[1], lambda: setattr(net, "cut", None))
    q, rec, events = n // 2 + 1, {}, {}  # rec[op id] = [replica count, t_submit, t_quorum, t_all]

    def hook(i, ev):
        events[ev.id] = ev
        r = rec.setdefault(ev.payload["id"], [0, sim.t, None, None])
        r[0] += 1
        if r[0] == q:
            r[2] = sim.t
        if r[0] == n:
            r[3] = sim.t

    cl = Cluster(n, sim, net, BankLedger(accounts), fetch_after, rtx, hook)
    nodes = cl.nodes
    cl.start(hb, [(rng.uniform(0, hb), rng.uniform(0, 50)) for _ in nodes])
    sim.at(warm, lambda: net.set(**scen))
    for t, i, op in work:
        sim.at(warm + t, lambda i=i, op=op: nodes[i].emit(op))
    peak = Counter()

    def sample():
        for nd in nodes:
            fp = nd.footprint()
            for k, v in fp.items():
                peak[k] = max(peak[k], v)
            peak["total"] = max(peak["total"], sum(v for k, v in fp.items() if k != "delivered_ids"))
            ev_b = 64 + HASH * float(np.mean(cl.stats["parents"] or [0]))  # bytes per stored event
            peak["bytes"] = max(peak["bytes"], (fp["store"] + fp["pending"]) * ev_b
                                + 48 * fp["ledger"] + HASH * (fp["known"] + fp["delivered_ids"]))
        sim.at(50.0, sample)

    sim.at(50.0, sample)
    sim.run(warm + duration)
    done = sum(1 for r in rec.values() if r[2] is not None and r[2] <= warm + duration)
    h_load = max(nd.max_h for nd in nodes)  # heights only grow while clients write
    net.set(**CALM)
    sim.run(warm + duration + heal)
    for nd in nodes:
        nd.compact()
    oracle = dict(accounts)
    for ev in sorted(events.values(), key=lambda e: (e.height, e.author, e.id)):
        p = ev.payload
        apply_entry(oracle, (ev.height, ev.author, ev.id, p["op"], p.get("acct"), p.get("amt", 0)))
    bal = [nd.balances() for nd in nodes]
    ok = (all(b == oracle for b in bal) and len(rec) == len(work) and all(r[0] == n for r in rec.values()))
    lat = [r[2] - r[1] for r in rec.values() if r[2] is not None]
    st = cl.stats
    return dict(system="dag", durable_per_s=done / duration * 1000, lat=lat, lost=len(work) - len(lat),
                ok=ok, msgs=net.sent, bytes=net.bytes, kinds=dict(net.kinds), peak=dict(peak),
                final=max(sum(v for k, v in nd.footprint().items() if k != "delivered_ids") for nd in nodes),
                unstable_end=max(len(nd.ledger.live) for nd in nodes),
                unstable_total=sum(len(nd.ledger.live) for nd in nodes), events_total=len(events),
                fold_lag_h=list(st["fold_lag_h"]), heights_per_s=h_load / (duration / 1000),
                parents_mean=float(np.mean(st["parents"])), fetch_requests=st["fetch_requests"],
                fetch_attempts=list(st["attempts"]), fetch_miss=st["fetch_miss"], dup_event=st["dup_event"],
                dup_fetch_reply=st["dup_fetch_reply"], syncs=st["syncs"], sync_events=st["sync_events"],
                dup_sync_reply=st["dup_sync_reply"], cpu=dict(wall=time.perf_counter() - wall0),
                warm=warm, _rec=rec, _net=net)


# ---------------------------------------------------------------------------------- experiments
def pct(xs, p):
    return float(np.percentile(xs, p)) if xs else float("nan")


def fetch_exp(n=20, rate=300.0, duration=5000.0, seed=1):
    """Metric 1: extra round trips from missing parents under jitter (with and without loss)."""
    rows = []
    for scen_name, scen in (("jitter", dict(base=5.0, jitter=100.0, loss=0.0)), ("chaos", SCENARIOS["chaos"])):
        work = workload(n, rate, duration, seed)
        vc = run_rfsa(n, scen, work, duration, 3000.0, seed)
        for fa in (0.0, 150.0, 400.0):
            r = run_dag(n, scen, work, duration, 3000.0, seed, fetch_after=fa)
            vs = run_rfsa(n, scen, work, duration, 3000.0, seed, sync_after=fa)  # VC, same pull recovery
            att = r["fetch_attempts"]
            ops_events = len(work)
            x = dict(scenario=scen_name, fetch_after=fa, fetches_per_event=r["fetch_requests"] / ops_events,
                     fetched_ids=sum(1 for a in att if a > 0), resolved_in_grace=sum(1 for a in att if a == 0),
                     attempts_mean=float(np.mean([a for a in att if a > 0])) if any(att) else 0.0,
                     wasted_replies=r["dup_fetch_reply"], p50=pct(r["lat"], 50), p99=pct(r["lat"], 99),
                     vc_p50=pct(vc["lat"], 50), vc_p99=pct(vc["lat"], 99),
                     dag_kb=r["bytes"] / 1024, vc_kb=vc["_net"].bytes / 1024,
                     dag_msgs=r["msgs"], vc_msgs=vc["msgs"], ok=r["ok"], vc_ok=vc["ok"],
                     syncs_per_event=r["syncs"] / ops_events, sync_events=r["sync_events"],
                     sync_dups=r["dup_sync_reply"],
                     vcs_p50=pct(vs["lat"], 50), vcs_p99=pct(vs["lat"], 99), vcs_kb=vs["_net"].bytes / 1024,
                     vcs_syncs_per_event=vs["syncs"] / ops_events, vcs_sync_events=vs["sync_events"],
                     vcs_sync_dups=vs["sync_dups"], vcs_ok=vs["ok"])
            rows.append(x)
            print(f"{scen_name:6} grace={fa:>4.0f}ms fetches/event={x['fetches_per_event']:.2f} "
                  f"ids fetched={x['fetched_ids']} (arrived in grace {x['resolved_in_grace']}) "
                  f"attempts/id={x['attempts_mean']:.2f} wasted replies={x['wasted_replies']} "
                  f"syncs/event={x['syncs_per_event']:.2f} synced events={x['sync_events']} "
                  f"(already had {x['sync_dups']}) | durable p50/p99 "
                  f"DAG {x['p50']:.0f}/{x['p99']:.0f} VC {x['vc_p50']:.0f}/{x['vc_p99']:.0f} "
                  f"VC+sync {x['vcs_p50']:.0f}/{x['vcs_p99']:.0f} ms | KB DAG {x['dag_kb']:.0f} "
                  f"VC {x['vc_kb']:.0f} VC+sync {x['vcs_kb']:.0f} | VC+sync syncs/event="
                  f"{x['vcs_syncs_per_event']:.2f} synced={x['vcs_sync_events']} (already had "
                  f"{x['vcs_sync_dups']}) | converged {x['ok']}/{x['vc_ok']}/{x['vcs_ok']}", flush=True)
    return rows


def partition_exp(n=20, rate=300.0, pre=3000.0, part=10000.0, post=10000.0, heal=5000.0, seed=1):
    """Metric 3: same split as `stress partition`, vector clock vs DAG, same workload."""
    duration = pre + part + post
    work = workload(n, rate, duration, seed)
    out = {}
    for name, r in (("vc", run_rfsa(n, CALM, work, duration, heal, seed, partition=(pre, pre + part))),
                    ("vc+sync", run_rfsa(n, CALM, work, duration, heal, seed, partition=(pre, pre + part),
                                         sync_after=150.0)),
                    ("dag", run_dag(n, CALM, work, duration, heal, seed, partition=(pre, pre + part),
                                    fetch_after=150.0))):
        w, net = r["warm"], r["_net"]
        t_cut, t_heal = w + pre, w + pre + part
        rec = r["_rec"]
        before = [v for v in rec.values() if v[1] < t_heal]
        to_q = max((v[2] if v[2] is not None else float("inf")) for v in before) - t_heal
        to_all = max((v[3] if v[3] is not None else float("inf")) for v in before) - t_heal
        base = float(np.median([net.series[b] for b in range(int((w + 500) // 100), int(t_cut // 100))]))
        spike = max(net.series[b] for b in range(int(t_heal // 100), int((t_heal + 5000) // 100)))
        out[name] = dict(heal_to_quorum_ms=to_q, heal_to_all_ms=to_all, msgs_per_100ms_base=base,
                         msgs_per_100ms_peak_after_heal=spike, total_kb=net.bytes / 1024, ok=r["ok"],
                         lost=r["lost"])
        print(f"{name:7} heal->quorum {to_q:6.0f} ms  heal->all {to_all:6.0f} ms  traffic peak "
              f"{spike}/100ms vs steady {base:.0f} ({spike / base:.1f}x)  total {net.bytes / 1024:,.0f} KB  "
              f"lost={r['lost']} converged={r['ok']}", flush=True)
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("experiment", choices=["fetch", "partition"])
    ap.add_argument("--quick", action="store_true")
    a = ap.parse_args()
    q = dict(n=6, duration=1500.0) if a.quick else {}
    if a.experiment == "fetch":
        res = fetch_exp(**q)
    else:
        res = partition_exp(**(dict(n=6, pre=1000.0, part=2000.0, post=2000.0) if a.quick else {}))
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, f"dag_{a.experiment}.json"), "w") as f:
        json.dump(res, f, indent=1, default=float)


if __name__ == "__main__":
    main()
