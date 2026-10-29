"""Content-addressed parent-hash DAG transport, run in the same harness as the vector-clock ledger.

    python -m rfsa_sim.benchmarks.dag_transport fetch|pruning|partition [--quick]

Events carry only (author, seq, height, parent hashes, payload); id = SHA-256 of that, 16 bytes.
  delivery  an event is delivered once all its parents are; children wait in `pending`
  recovery  pull-based: a missing parent (from a child, or from a peer's frontier advert) is
            fetched by hash, after a `fetch_after` grace period, retried every `rtx` at random peers
  frontier  every `hb` ms each node sends its tips to every peer (replaces heartbeats + acks)
  stability j has e  <=>  e is an ancestor of j's advertised tips, found by walking the local DAG;
            a walk only runs once all of j's tips are delivered here, so (with causal delivery)
            every event of j's that could sort before e is already here. Fully stable entries
            fold into the ledger checkpoint in canonical order (height, author, id).
  pruning   age cutoff in DAG height (the analogue of the vector-clock dsigma): events more than
            `dmax_h` below the highest delivered height leave the store. An author keeps its own
            events until they are stable, so fetches can always reach the author.
Pruning conflicts counted: a stability walk reaching pruned history (it can't see past it), and a
fetch answered by a node that had the event but pruned it.
"""
from __future__ import annotations

import argparse
import hashlib
import json
import os
import random
import time
from collections import Counter, defaultdict, deque

import numpy as np

from ..sim.microkernel_sim import apply_entry
from .bloom import Bloom
from .jitter_test import ACCOUNTS, CALM, SCENARIOS, WARM, Chaos, Sim, halves, run_rfsa, workload

HASH = 16
BLOOM_WINDOW = 1000.0  # ms of recent deliveries a sync request's Bloom filter covers
OUT = os.path.join(os.path.dirname(__file__), "results")


class Ev:
    __slots__ = ("id", "author", "seq", "height", "parents", "payload")

    def __init__(self, author, seq, height, parents, payload):
        self.author, self.seq, self.height, self.parents, self.payload = author, seq, height, parents, payload
        raw = json.dumps([author, seq, height, parents, payload], sort_keys=True).encode()
        self.id = hashlib.sha256(raw).hexdigest()[:2 * HASH]

    def size(self):  # id + author/seq/height + parent hashes + payload
        return HASH + 16 + HASH * len(self.parents) + 32


class DagNode:
    def __init__(self, i, n, cl, accounts):
        self.i, self.n, self.cl = i, n, cl
        self.store = {}                    # id -> Ev, retained history (age-pruned)
        self.own = {}                      # own events kept until stable (always fetchable)
        self.delivered = set()             # ids ever delivered (needed to recognise duplicates)
        self.pending = {}                  # id -> Ev waiting for parents
        self.waiting = defaultdict(list)   # missing parent id -> waiting child ids
        self.requested = {}                # missing id -> fetch attempts so far
        self.last_sync = -1e9              # time of this node's last sync request
        self.tips = {}                     # id -> height
        self.max_h = self.seq = 0
        self.known = [set() for _ in range(n)]  # known[j]: unstable ids j is known to have
        self.base, self.live = dict(accounts), {}  # ledger checkpoint + unstable entries
        self.arrive, self.deliv_t = {}, {}  # first arrival / delivery time per id (accounting, sync filters)
        self.recent = deque()             # (time, id) delivered within the Bloom window

    # --- sending
    def send(self, j, kind, msg, size):
        cl = self.cl
        cl.net.send(lambda m, j=j: cl.nodes[j].on_msg(self.i, kind, m), msg, self.i, j, size, kind)

    def emit(self, payload):
        self.seq += 1
        parents = sorted(self.tips)
        ev = Ev(self.i, self.seq, 1 + max(self.tips.values(), default=0), parents, payload)
        self.cl.stats["parents"].append(len(parents))
        self.own[ev.id] = ev
        self.deliver(ev)
        for j in range(self.n):
            if j != self.i:
                self.send(j, "event", ev, ev.size())

    def advertise(self):
        tips = list(self.tips)
        for j in range(self.n):
            if j != self.i:
                self.send(j, "frontier", tips, HASH * len(tips) + 8)

    # --- receiving
    def on_msg(self, src, kind, m):
        t0 = time.perf_counter()
        if kind in ("event", "fetch_reply"):
            self.on_event(m, src, kind)
        elif kind == "frontier":
            self.on_frontier(m, src)
        elif kind == "fetch":
            self.on_fetch(m, src)
        elif kind == "sync":
            self.on_sync(m, src)
        elif kind == "sync_reply":
            batch, t_req = m
            for ev in batch:
                if ev.id in self.delivered or ev.id in self.pending:
                    self.cl.stats["dup_had" if self.arrive.get(ev.id, 1e18) < t_req else "dup_inflight"] += 1
                self.on_event(ev, src, kind)
        self.cl.cpu[kind] += time.perf_counter() - t0

    def on_event(self, ev, src, kind):
        self.arrive.setdefault(ev.id, self.cl.sim.t)
        if ev.id in self.delivered or ev.id in self.pending:
            self.cl.stats["dup_" + kind] += 1
            return
        self.arrived(ev.id)
        missing = [p for p in ev.parents if p not in self.delivered]
        if not missing:
            self.deliver(ev)
            return
        self.pending[ev.id] = ev
        for p in missing:
            self.waiting[p].append(ev.id)
            self.want(p, src)

    def arrived(self, eid):
        if eid in self.requested:
            self.cl.stats["attempts"].append(self.requested.pop(eid))

    def want(self, pid, src):
        if pid in self.delivered or pid in self.pending or pid in self.requested:
            return
        self.requested[pid] = 0
        self.cl.sim.at(self.cl.fetch_after, lambda: self.fetch(pid, src))

    def fetch(self, pid, target):
        if pid not in self.requested:
            return  # arrived meanwhile
        self.requested[pid] += 1
        self.cl.stats["fetch_requests"] += 1
        self.send(target, "fetch", pid, HASH + 8)
        nxt = self.cl.rng.choice([j for j in range(self.n) if j != self.i])
        self.cl.sim.at(self.cl.rtx, lambda: self.fetch(pid, nxt))

    def sync(self, src, tips):
        if all(t in self.delivered for t in tips) or self.cl.sim.t - self.last_sync < self.cl.rtx:
            return  # one sync per node per window, whichever peer triggered it
        cl = self.cl
        self.last_sync = cl.sim.t
        cl.stats["syncs"] += 1
        mine, bloom = list(self.tips), None
        if cl.sync_bloom:  # what I hold that the peer may not see from my tips: held back + recent
            while self.recent and self.recent[0][0] < cl.sim.t - BLOOM_WINDOW:
                self.recent.popleft()
            bloom = Bloom(list(self.pending) + [e for _, e in self.recent], salt=cl.stats["syncs"])
        size = HASH * len(mine) + 8 + (bloom.nbytes if bloom else 0)
        cl.stats["sync_req_bytes"] += size
        self.send(src, "sync", (mine, bloom, cl.sim.t), size)

    def lookup(self, eid):
        return self.store.get(eid) or self.own.get(eid)

    def on_sync(self, msg, src):
        """Reply with every retained event not in the closure of the requester's tips, by height
        (minus Bloom matches, and minus events delivered here very recently if sync_recent)."""
        tips, bloom, t_req = msg
        cl = self.cl
        have, stack = set(), [t for t in tips if self.lookup(t)]
        while stack:
            x = stack.pop()
            if x in have:
                continue
            have.add(x)
            ev = self.lookup(x)
            if ev is not None:
                stack.extend(ev.parents)
        ship = {e.id: e for d in (self.store, self.own) for e in d.values()
                if e.id not in have and not (bloom and e.id in bloom)
                and not (cl.sync_recent and cl.sim.t - self.deliv_t.get(e.id, -1e18) < cl.sync_recent)}
        batch = sorted(ship.values(), key=lambda e: e.height)
        cl.stats["sync_events"] += len(batch)
        if batch:
            size = sum(e.size() for e in batch)
            cl.stats["sync_reply_bytes"] += size
            self.send(src, "sync_reply", (batch, t_req), size)

    def on_fetch(self, pid, src):
        ev = self.store.get(pid) or self.own.get(pid)
        if ev is not None:
            self.send(src, "fetch_reply", ev, ev.size())
        elif pid in self.delivered:
            self.cl.stats["fetch_hit_pruned"] += 1  # pruning conflict: had it, threw it away
        else:
            self.cl.stats["fetch_unknown"] += 1

    def deliver(self, ev):
        work = [ev]
        while work:
            ev = work.pop()
            self.delivered.add(ev.id)
            self.store[ev.id] = ev
            self.deliv_t[ev.id] = self.cl.sim.t
            self.recent.append((self.cl.sim.t, ev.id))
            for p in ev.parents:
                self.tips.pop(p, None)
            self.tips[ev.id] = ev.height
            self.max_h = max(self.max_h, ev.height)
            p = ev.payload
            self.live[ev.id] = (ev.height, ev.author, ev.id, p["op"], p.get("acct"), p.get("amt", 0))
            self.cl.hook(ev)
            for c in self.waiting.pop(ev.id, []):
                child = self.pending.get(c)
                if child is not None and all(q in self.delivered for q in child.parents):
                    work.append(self.pending.pop(c))

    def on_frontier(self, tips, src):
        if any(t not in self.delivered for t in tips):
            # after the grace period, if still missing: Git-style negotiation (send my tips, get
            # back everything the peer has beyond them, in one round trip)
            self.cl.sim.at(self.cl.fetch_after, lambda: self.sync(src, tips))
            return  # walk only once every advertised tip is delivered here
        known, stack = self.known[src], list(tips)
        while stack:
            x = stack.pop()
            if x in known or x not in self.live:  # already known, or already stable and folded
                continue
            known.add(x)
            ev = self.store.get(x) or self.own.get(x)
            if ev is None:
                self.cl.stats["walk_hit_pruned"] += 1  # pruning conflict: can't see past it
                continue
            stack.extend(ev.parents)

    # --- housekeeping
    def compact(self):
        peers = [k for j, k in enumerate(self.known) if j != self.i]
        for ent in sorted(self.live.values()):
            eid = ent[2]
            if not all(eid in k for k in peers):
                break
            apply_entry(self.base, ent)
            self.cl.stats["fold_lag_h"].append(self.max_h - ent[0])  # how far behind the frontier at fold
            self.cl.stats["fold_lag_ms"].append(self.cl.sim.t - self.deliv_t.get(eid, self.cl.sim.t))
            del self.live[eid]
            for k in peers:
                k.discard(eid)
            self.own.pop(eid, None)
            self.store.pop(eid, None)
            self.deliv_t.pop(eid, None)  # stable everywhere: nobody will ask for it again
        if self.cl.dmax_h is not None:
            floor = self.max_h - self.cl.dmax_h
            for eid in [e for e, ev in self.store.items() if ev.height < floor]:
                del self.store[eid]

    def balances(self):
        bal = dict(self.base)
        for ent in sorted(self.live.values()):
            apply_entry(bal, ent)
        return bal

    def footprint(self):
        return dict(store=len(self.store), own=len(self.own), pending=len(self.pending),
                    ledger=len(self.live), known=sum(map(len, self.known)), delivered_ids=len(self.delivered))


class Cluster:
    pass


def run_dag(n, scen, work, duration, heal, seed, warm=WARM, hb=50.0, rtx=200.0, fetch_after=0.0,
            dmax_h=None, regions=None, partition=None, accounts=ACCOUNTS, sync_bloom=False, sync_recent=0.0):
    wall0 = time.perf_counter()
    cl = Cluster()
    cl.sim, cl.rng = Sim(), random.Random(seed + 3)
    cl.net = Chaos(cl.sim, random.Random(seed + 2), **CALM, regions=regions)
    cl.rtx, cl.fetch_after, cl.dmax_h = rtx, fetch_after, dmax_h
    cl.sync_bloom, cl.sync_recent = sync_bloom, sync_recent
    cl.stats, cl.cpu = defaultdict(int), Counter()
    cl.stats["parents"], cl.stats["attempts"], cl.stats["fold_lag_h"], cl.stats["fold_lag_ms"] = [], [], [], []
    sim, net = cl.sim, cl.net
    if partition:
        sim.at(warm + partition[0], lambda: setattr(net, "cut", halves(n)))
        sim.at(warm + partition[1], lambda: setattr(net, "cut", None))
    q, rec, events = n // 2 + 1, {}, {}

    def hook(ev):
        events[ev.id] = ev
        r = rec.setdefault(ev.payload["id"], [0, sim.t, None, None])
        r[0] += 1
        if r[0] == q:
            r[2] = sim.t
        if r[0] == n:
            r[3] = sim.t

    cl.hook = hook
    cl.nodes = nodes = [DagNode(i, n, cl, accounts) for i in range(n)]

    def every(dt, fn):
        fn()
        sim.at(dt, lambda: every(dt, fn))

    for nd in nodes:
        sim.at(cl.rng.uniform(0, hb), lambda nd=nd: every(hb, nd.advertise))
        sim.at(cl.rng.uniform(0, 50), lambda nd=nd: every(50.0, nd.compact))
    sim.at(warm, lambda: net.set(**scen))
    for t, i, op in work:
        sim.at(warm + t, lambda i=i, op=op: nodes[i].emit(op))
    peak = Counter()

    def sample():
        for nd in nodes:
            for k, v in nd.footprint().items():
                peak[k] = max(peak[k], v)
            fp = nd.footprint()
            peak["total"] = max(peak["total"], sum(v for k, v in fp.items() if k != "delivered_ids"))
            ev_b = 64 + HASH * float(np.mean(cl.stats["parents"] or [0]))  # bytes per stored event
            peak["bytes"] = max(peak["bytes"], (fp["store"] + fp["own"] + fp["pending"]) * ev_b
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
                unstable_end=max(len(nd.live) for nd in nodes),
                unstable_total=sum(len(nd.live) for nd in nodes), events_total=len(events),
                fold_lag_h=list(st["fold_lag_h"]), fold_lag_ms=list(st["fold_lag_ms"]),
                heights_per_s=h_load / (duration / 1000),
                parents_mean=float(np.mean(st["parents"])), fetch_requests=st["fetch_requests"],
                fetch_attempts=list(st["attempts"]), fetch_hit_pruned=st["fetch_hit_pruned"],
                walk_hit_pruned=st["walk_hit_pruned"], dup_event=st["dup_event"],
                dup_fetch_reply=st["dup_fetch_reply"], syncs=st["syncs"], sync_events=st["sync_events"],
                dup_sync_reply=st["dup_sync_reply"], sync_req_bytes=st["sync_req_bytes"],
                sync_reply_bytes=st["sync_reply_bytes"], dup_had=st["dup_had"], dup_inflight=st["dup_inflight"],
                cpu=dict(cl.cpu, wall=time.perf_counter() - wall0),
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


def pruning_exp(n=20, rate=300.0, duration=5000.0, seed=1):
    """Metric 2: how often age pruning removes history a stability walk or a fetch still needs."""
    rows = []
    work = workload(n, rate, duration, seed)
    for dmax_h in (None, 1600, 800, 400, 200, 100, 40, 10):
        r = run_dag(n, SCENARIOS["chaos"], work, duration, 3000.0, seed, fetch_after=150.0, dmax_h=dmax_h)
        walks = r["walk_hit_pruned"]
        ms = None if dmax_h is None else dmax_h / r["heights_per_s"] * 1000
        x = dict(dmax_h=dmax_h, history_ms=ms, walk_hit_pruned=walks, fetch_hit_pruned=r["fetch_hit_pruned"],
                 per_1k_events=1000 * (walks + r["fetch_hit_pruned"]) / len(work),
                 unstable_at_end=r["unstable_end"], peak=r["peak"], final=r["final"], ok=r["ok"],
                 lost=r["lost"])
        rows.append(x)
        print(f"dmax_h={str(dmax_h):>4} (~{ms or float('inf'):5.0f} ms of history) "
              f"walk hits pruned={walks:6} fetch hits pruned={x['fetch_hit_pruned']:5} "
              f"({x['per_1k_events']:.1f} per 1k events) unstable at end={x['unstable_at_end']:5} "
              f"peak store={r['peak'].get('store', 0)} total={r['peak'].get('total', 0)} final={x['final']} "
              f"lost={x['lost']} converged={x['ok']}", flush=True)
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
    ap.add_argument("experiment", choices=["fetch", "pruning", "partition"])
    ap.add_argument("--quick", action="store_true")
    a = ap.parse_args()
    q = dict(n=6, duration=1500.0) if a.quick else {}
    if a.experiment == "fetch":
        res = fetch_exp(**q)
    elif a.experiment == "pruning":
        res = pruning_exp(**q)
    else:
        res = partition_exp(**(dict(n=6, pre=1000.0, part=2000.0, post=2000.0) if a.quick else {}))
    os.makedirs(OUT, exist_ok=True)
    with open(os.path.join(OUT, f"dag_{a.experiment}.json"), "w") as f:
        json.dump(res, f, indent=1, default=float)


if __name__ == "__main__":
    main()
