"""Causal-metadata cost: RFSA vector clocks vs Dynamo-style per-replica version vectors.

    python -m rfsa_sim.benchmarks.metadata

Metadata means causal context only (clocks / version vectors), not payloads or headers.
Encodings: dense clock = 8 B per entry (position is the node id); sparse entry = 12 B
(4 B node id + 8 B counter), used by version vectors and by delta-encoded clocks.

  measured  RFSA sim runs (same network as `stress scale`), every send tapped.
  exact     protocol formulas: Dynamo VV sizes, churn growth.
  model     not implemented in the simulator (gossip fan-out); labelled as such.
"""
from __future__ import annotations

import json
import math
import os
from collections import Counter

import numpy as np

from .jitter_test import run_rfsa, workload

DENSE, SPARSE = 8, 12
R = 3                    # Dynamo replication factor
DVV_ENTRIES = R + 1      # dotted version vector: one entry per replica + the dot
DYNAMO_TRUNC = 10        # classic Dynamo truncates vector clocks at 10 entries
OP_RATE, HB_RATE = 10.0, 20.0   # per node: client writes/s, heartbeats (and ack vectors)/s
OUT = os.path.join(os.path.dirname(__file__), "results")


# --- measured ---------------------------------------------------------------------------------
def measure(n, duration=2000.0, heal=2000.0, warm=500.0, seed=1):
    bytes_, msgs, last = Counter(), Counter(), {}

    def tap(msg, src, dst, kind):
        vec = msg if kind == "ack" else msg.vector_clock
        prev = last.get((src, dst))
        prev = np.zeros(n, dtype=np.int64) if prev is None else prev
        bytes_["dense"] += DENSE * n
        if kind == "retransmit":  # receiver may hold an older base: send it sparse in full
            bytes_["delta"] += SPARSE * int(np.count_nonzero(vec))
        else:  # Singhal-Kshemkalyani: only entries changed since the last send on this link
            bytes_["delta"] += SPARSE * int(np.count_nonzero(vec != prev))
            last[(src, dst)] = np.maximum(prev, vec)
        msgs[kind] += 1

    work = workload(n, OP_RATE * n, duration, seed)
    r = run_rfsa(n, dict(base=5.0, jitter=10.0, loss=0.01), work, duration, heal, seed,
                 warm=warm, regions=3, tap=tap)
    secs = (warm + duration + heal) / 1000
    entries = r["mem"]["total"]  # peak retained events per node (poset+ledger+held+unacked)
    return dict(n=n, msgs_node_s=sum(msgs.values()) / n / secs,
                dense_B_node_s=bytes_["dense"] / n / secs, delta_B_node_s=bytes_["delta"] / n / secs,
                delta_entries_per_msg=bytes_["delta"] / SPARSE / sum(msgs.values()),
                peak_entries=entries,
                mem_B=entries * DENSE * n + DENSE * n * n + 2 * DENSE * n,  # events + known matrix + clock/acks
                by_kind=dict(msgs), ok=r["ok"])


# --- exact / model ----------------------------------------------------------------------------
def rfsa_model_B_node_s(n, f=None, entry_bytes=None):
    """Sends per node per second x clock bytes. f: heartbeat/ack fan-out (None = all peers)."""
    peers = n - 1 if f is None else min(f, n - 1)
    size = DENSE * n if entry_bytes is None else entry_bytes
    data = OP_RATE * (n - 1) * size              # own writes broadcast to every peer
    control = 2 * HB_RATE * peers * size          # heartbeat events + ack vectors
    return data + control


def dynamo_B_node_s(n, entries):
    """Coordinator: context in (client) + to R-1 replicas + VV back to client; 1/s membership gossip."""
    return OP_RATE * (R + 1) * SPARSE * entries + 16 * n


def stability_lag_ms(n, f):
    """Model: expected wait to hear directly from all n-1 peers when each acks f random peers per
    heartbeat (max of n-1 geometrics, p = f/(n-1))."""
    p = min(1.0, f / (n - 1))
    if p >= 1:
        return 1000 / HB_RATE
    return (sum(1 / k for k in range(1, n)) / -math.log(1 - p) + 0.5) * 1000 / HB_RATE


def main():
    report = {}
    print("== measured RFSA (10 writes/s/node, 3 WAN regions, 1% loss)")
    meas = [measure(n) for n in (5, 10, 20, 40)]
    for m in meas:
        model = rfsa_model_B_node_s(m["n"])
        print(f"n={m['n']:3}  dense {m['dense_B_node_s'] / 1024:8.1f} KB/s (model w/o retransmits "
              f"{model / 1024:8.1f})  delta {m['delta_B_node_s'] / 1024:7.1f} KB/s "
              f"({m['delta_entries_per_msg']:.2f} entries/msg)  peak events {m['peak_entries']:5}  "
              f"mem {m['mem_B'] / 1024:7.1f} KB  converged={m['ok']}")
    report["measured"] = meas
    ns = np.array([m["n"] for m in meas])
    ent_fit = np.polyfit(ns, [m["peak_entries"] for m in meas], 1)        # peak events ~ a n + b
    dfit = np.polyfit(np.log(ns), np.log([m["delta_entries_per_msg"] for m in meas]), 1)
    print(f"fits: peak events ~ {ent_fit[0]:.1f} n + {ent_fit[1]:.0f}; delta entries/msg ~ n^{dfit[0]:.2f}")

    print("\n== per-message causal metadata, bytes (exact)")
    print(f"{'n':>6} {'RFSA dense':>11} {'RFSA delta*':>11} {'Dynamo DVV':>11} {'Dynamo trunc':>12}")
    rows = []
    for n in (3, 5, 6, 8, 10, 15, 20, 50, 100, 1000):
        d = float(np.exp(np.polyval(dfit, np.log(n))))
        row = dict(n=n, rfsa_dense=DENSE * n, rfsa_delta=SPARSE * min(n, d),
                   dvv=SPARSE * DVV_ENTRIES, dynamo_trunc=SPARSE * min(DYNAMO_TRUNC, n))
        rows.append(row)
        print(f"{n:>6} {row['rfsa_dense']:>11} {row['rfsa_delta']:>11.0f} {row['dvv']:>11} {row['dynamo_trunc']:>12}")
    cross = dict(dvv=SPARSE * DVV_ENTRIES / DENSE, trunc=SPARSE * DYNAMO_TRUNC / DENSE)
    print(f"crossover: RFSA dense > DVV for n > {cross['dvv']:.0f}; > truncated Dynamo VV for n > "
          f"{cross['trunc']:.0f}   (*delta = measured fit, extrapolated beyond n=40)")
    report["per_message"], report["crossover_n"] = rows, cross

    print("\n== per-node metadata bandwidth, KB/s (exact formulas; RFSA validated above)")
    print(f"{'n':>6} {'RFSA now':>10} {'+delta':>10} {'+ack f=8':>10} {'+both':>10} {'DVV':>8}  stability lag f=8")
    bw = []
    for n in (5, 10, 20, 50, 100, 200, 500, 1000):
        d = SPARSE * min(n, float(np.exp(np.polyval(dfit, np.log(n)))))
        row = dict(n=n, now=rfsa_model_B_node_s(n), delta=rfsa_model_B_node_s(n, entry_bytes=d),
                   gossip8=rfsa_model_B_node_s(n, f=8), both=rfsa_model_B_node_s(n, f=8, entry_bytes=d),
                   dvv=dynamo_B_node_s(n, DVV_ENTRIES), lag_f8_ms=stability_lag_ms(n, 8))
        bw.append(row)
        print(f"{n:>6} " + " ".join(f"{row[k] / 1024:>10.1f}" for k in ("now", "delta", "gossip8", "both"))
              + f" {row['dvv'] / 1024:>8.2f}  {row['lag_f8_ms']:7.0f} ms")
    report["bandwidth"] = bw

    print("\n== per-node causal-metadata memory (RFSA: measured events x clock + n^2 matrix;"
          " Dynamo: keys held x DVV)")
    mem = []
    for n in (10, 20, 40, 100, 1000):
        ev = max(0.0, np.polyval(ent_fit, n))
        rfsa = ev * DENSE * n + DENSE * n * n + 2 * DENSE * n
        k_star = rfsa / (R / n * SPARSE * DVV_ENTRIES)  # keys in the cluster where Dynamo uses more
        mem.append(dict(n=n, rfsa_B=rfsa, dynamo_B_per_million_keys=1e6 * R / n * SPARSE * DVV_ENTRIES,
                        crossover_keys=k_star))
        print(f"n={n:5}  RFSA {rfsa / 1024:10.1f} KB   Dynamo {mem[-1]['dynamo_B_per_million_keys'] / 1024:9.1f}"
              f" KB per 1M keys   Dynamo larger once the cluster holds > {k_star:,.0f} keys")
    report["memory"] = mem

    print("\n== churn: 20 active nodes, nodes replaced per hour (exact; RFSA never retires a clock slot)")
    churn = []
    for c in (1, 10):
        for days in (1, 30, 365):
            ever = 20 + c * 24 * days
            churn.append(dict(per_hour=c, days=days, rfsa_B=DENSE * ever, rfsa_retired_B=DENSE * 20,
                              dvv_B=SPARSE * DVV_ENTRIES))
            print(f"{c:>3}/h {days:>4} d: clock width {ever:>6} -> RFSA {DENSE * ever:>7} B/msg "
                  f"(with slot retirement {DENSE * 20} B), DVV {SPARSE * DVV_ENTRIES} B")
    report["churn"] = churn
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, "metadata.json"), "w") as f:
        json.dump(report, f, indent=1, default=float)


if __name__ == "__main__":
    main()
