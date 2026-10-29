"""Four stress experiments on the RFSA ledger (and Raft where a comparison makes sense).

    python -m rfsa_sim.benchmarks.stress scale|partition|loss|conflict [--quick]

Results print as tables and are saved to rfsa_sim/benchmarks/results/<experiment>.json.
Simulated time is in ms; CPU numbers are wall-clock seconds of this Python simulator.
"""
from __future__ import annotations

import argparse
import json
import os
import random
import statistics

import numpy as np

from ..core.event import is_concurrent
from .jitter_test import CALM, run_raft, run_rfsa, workload

OUT = os.path.join(os.path.dirname(__file__), "results")


def save(name, data):
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, f"{name}.json"), "w") as f:
        json.dump(data, f, indent=1, default=float)


def slope(xs, ys):
    return float(np.polyfit(np.log(xs), np.log(ys), 1)[0])


def pct(xs, p):
    return float(np.percentile(xs, p)) if xs else float("nan")


# 1 ------------------------------------------------------------------------------------------
def scale(ns, per_node_rate=10.0, duration=2000.0, heal=2000.0, seed=1):
    """Fixed load per node, 3 WAN regions (+70 ms between regions), 10 ms jitter, 1% loss."""
    rows = []
    for n in ns:
        work = workload(n, per_node_rate * n, duration, seed)
        r = run_rfsa(n, dict(base=5.0, jitter=10.0, loss=0.01), work, duration, heal, seed,
                     warm=500.0, regions=3)
        net, secs = r["_net"], (500.0 + duration + heal) / 1000
        prop = [x[3] - x[1] for x in r["_rec"].values() if x[3] is not None]
        rows.append(dict(n=n, msgs_node_s=net.sent / n / secs, kb_node_s=net.bytes / n / secs / 1024,
                         by_kind={k: v / n / secs for k, v in net.kinds.items()},
                         prop_p50=pct(prop, 50), prop_p99=pct(prop, 99), peak_mem=r["mem"]["total"],
                         cpu_s=r["cpu"]["wall"], ok=r["ok"]))
        x = rows[-1]
        print(f"n={n:4} msgs/node/s={x['msgs_node_s']:9.0f} KB/node/s={x['kb_node_s']:8.1f} "
              f"[{', '.join(f'{k}={v:.0f}' for k, v in sorted(x['by_kind'].items()))}] "
              f"to-all p50={x['prop_p50']:.0f}ms p99={x['prop_p99']:.0f}ms peakmem={x['peak_mem']} "
              f"cpu={x['cpu_s']:.0f}s converged={x['ok']}", flush=True)
    if len(rows) > 1:
        fit = dict(msgs=slope(ns, [x["msgs_node_s"] for x in rows]),
                   bytes=slope(ns, [x["kb_node_s"] for x in rows]))
        print(f"per-node growth exponent vs n: messages ~ n^{fit['msgs']:.2f}, bytes ~ n^{fit['bytes']:.2f}")
        rows.append(dict(fit=fit))
    save("scale", rows)


# 2 ------------------------------------------------------------------------------------------
def partition(n=20, rate=300.0, pre=3000.0, part=10000.0, post=10000.0, heal=5000.0, seed=1):
    """Even split into two halves for `part` ms under steady load; neither side has a majority."""
    duration = pre + part + post
    work = workload(n, rate, duration, seed)
    out = {}
    for name, run in (("raft", lambda: run_raft(n, CALM, work, duration, heal, seed, retries=10**6,
                                                  partition=(pre, pre + part))),
                      ("rfsa", lambda: run_rfsa(n, CALM, work, duration, heal, seed, track=True,
                                                partition=(pre, pre + part)))):
        r = run()
        w, net = r["warm"], r["_net"]
        t_cut, t_heal = w + pre, w + pre + part
        if name == "raft":
            sub, dur = r["_submit"], r["_durable_t"]
            full = {}
        else:
            sub = {k: v[1] for k, v in r["_rec"].items()}
            dur = {k: v[2] for k, v in r["_rec"].items() if v[2] is not None}
            full = {k: v[3] for k, v in r["_rec"].items() if v[3] is not None}
        during = [k for k, t in sub.items() if t_cut <= t < t_heal]
        before_heal = [k for k, t in sub.items() if t < t_heal]
        recover = max(dur.get(k, float("inf")) for k in before_heal) - t_heal
        conv = max(full.get(k, float("inf")) for k in before_heal) - t_heal if full else None
        base = statistics.median(net.series[b] for b in range(int((w + 500) // 100), int(t_cut // 100)))
        spike = max(net.series[b] for b in range(int(t_heal // 100), int((t_heal + 5000) // 100)))
        x = dict(system=name, ops_during=len(during),
                 durable_during=sum(1 for k in during if dur.get(k, float("inf")) < t_heal),
                 local_ack_during=len(during) if name == "rfsa" else 0,
                 recover_ms=recover, full_convergence_ms=conv, msgs_per_100ms_base=base,
                 msgs_per_100ms_peak_after_heal=spike, lost=r["lost"], consistent=r["ok"],
                 elections=r.get("elections"), reversals=r.get("reversals"),
                 conditional_ops=r.get("conditional"), matches_oracle=r.get("oracle_ok"))
        out[name] = x
        print(" ".join(f"{k}={v:.0f}" if isinstance(v, float) else f"{k}={v}" for k, v in x.items()),
              flush=True)
    save("partition", out)


# 3 ------------------------------------------------------------------------------------------
def loss(n=5, rate=500.0, duration=60000.0, losses=(0.3, 0.4), admissions=(None, 400), seed=1):
    """Sustained high loss under flood load; with and without admission control (backpressure)."""
    rows = []
    work = workload(n, rate, duration, seed)
    for L in losses:
        for adm in admissions:
            r = run_rfsa(n, dict(base=5.0, jitter=50.0, loss=L), work, duration, 5000.0, seed,
                         warm=500.0, admission=adm)
            loaded = [s for s in r["series"] if 500.0 <= s[0] <= 500.0 + duration]
            half = loaded[len(loaded) // 2:]
            growth = float(np.polyfit([s[0] / 1000 for s in half], [s[1] for s in half], 1)[0])
            x = dict(loss=L, admission=adm, admitted=len(work) - r["rejected"], rejected=r["rejected"],
                     durable_per_s=r["durable_per_s"], peak=r["mem"], growth_entries_per_s=growth,
                     final_after_heal=r["final_mem"], series=r["series"], ok=r["ok"],
                     lost=r["lost"] - r["rejected"], cpu_s=r["cpu"]["wall"])
            rows.append(x)
            print(f"loss={L:.0%} admission={adm} admitted={x['admitted']} rejected={x['rejected']} "
                  f"durable/s={x['durable_per_s']:.0f} peak={x['peak']} second-half growth="
                  f"{growth:+.1f} entries/s final={x['final_after_heal']} lost={x['lost']} "
                  f"converged={x['ok']} cpu={x['cpu_s']:.0f}s", flush=True)
    save("loss", rows)


# 4 ------------------------------------------------------------------------------------------
def order_sensitive(a, b):
    """Same key and at least one conditional op: application order can change an outcome."""
    pa, pb = a.payload, b.payload
    return pa["acct"] == pb["acct"] and "withdraw_if" in (pa["op"], pb["op"])


def conflict(n=8, rate=1000.0, duration=3000.0, keys=(1, 4, 16, 256), seed=1, pairs=20000):
    rows = []
    for K in keys:
        accounts = {f"k{i}": 1000 for i in range(K)}
        work = workload(n, rate, duration, seed, accounts)
        scen = dict(base=5.0, jitter=50.0, loss=0.0)
        r = run_rfsa(n, scen, work, duration, 3000.0, seed, track=True, accounts=accounts)
        bare = run_rfsa(n, scen, work, duration, 3000.0, seed, accounts=accounts)  # CPU w/o tracking
        evs, rng = r["_emitted"], random.Random(seed)
        sample = [tuple(rng.sample(evs, 2)) for _ in range(pairs)]
        conc = [(a, b) for a, b in sample if is_concurrent(a, b)]
        sens = sum(order_sensitive(a, b) for a, b in conc)
        ops = len(work)
        cpu = bare["cpu"]
        x = dict(keys=K, concurrent_frac=len(conc) / pairs,
                 order_sensitive_frac_of_concurrent=sens / max(1, len(conc)),
                 commute_natively_frac=1 - sens / max(1, len(conc)),
                 reversals=r["reversals"], conditional_ops=r["conditional"],
                 reversal_rate=r["reversals"] / max(1, r["conditional"]),
                 us_per_op_total=cpu["wall"] / ops * 1e6, us_per_op_receive=cpu["receive"] / ops * 1e6,
                 us_per_op_compact=cpu["compact"] / ops * 1e6, us_per_op_emit=cpu["emit"] / ops * 1e6,
                 converged=r["ok"] and r["oracle_ok"])
        rows.append(x)
        print(" ".join(f"{k}={v:.3f}" if isinstance(v, float) else f"{k}={v}" for k, v in x.items()),
              flush=True)
    save("conflict", rows)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("experiment", choices=["scale", "partition", "loss", "conflict"])
    ap.add_argument("--quick", action="store_true", help="smaller sizes for a smoke run")
    ap.add_argument("--nodes", type=int, nargs="+", help="scale: node counts")
    a = ap.parse_args()
    q = a.quick
    if a.experiment == "scale":
        scale(a.nodes or ([5, 10] if q else [10, 20, 40, 80, 160]))
    elif a.experiment == "partition":
        partition(**(dict(n=6, pre=1000, part=2000, post=2000) if q else {}))
    elif a.experiment == "loss":
        loss(**(dict(duration=6000) if q else {}))
    else:
        conflict(**(dict(rate=300, duration=1000, keys=(1, 16)) if q else {}))


if __name__ == "__main__":
    main()
