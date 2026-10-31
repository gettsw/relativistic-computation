"""Clock chaos: lease-read Raft, ReadIndex Raft and v0.3 when one node's clock drifts or stops,
or the node pauses.

    python -m rfsa_sim.benchmarks.clock_chaos            # the full table
    python -m rfsa_sim.benchmarks.clock_chaos --gate     # CI: exit 1 if a result breaks an expectation

One node, the victim, gets the fault: the Raft leader when the load starts, and the same index for
v0.3. A node's clock drives its timers, which fire after dt / rate real ms, and every time
reading it makes (lease expiry, how long a peer has been silent). A paused node does nothing:
its timers, incoming messages and client requests run when it resumes, in their original order.
Its clock keeps running through the pause, as CLOCK_MONOTONIC does under SIGSTOP, unless the
pause freezes it, as in a suspended VM whose clock catches up later. A constant clock offset is
not modelled: neither system compares clock readings across nodes, so an offset changes nothing.

Raft serves reads (`read_rate`/s, sent to random nodes and forwarded to the leader) in one of
two modes. Both run PreVote, as the production systems that use lease reads do (etcd, TiKV), and
their followers ignore a RequestVote that arrives within the 500 ms minimum election timeout of
hearing from the leader (Raft thesis 6.4). Only the read path differs.
  lease  The leader answers from its own state while its lease holds: 400 ms on its own clock,
         counted from the send time of the newest heartbeat a majority acked. Without a lease it
         falls back to ReadIndex, as TiKV does. Safe while the leader's clock runs at least
         400/500 = 0.8 times as fast as its followers'.
  index  ReadIndex: the leader answers once a majority has acked a heartbeat it sent after the
         read arrived. No clock is involved.
A read is stale (a linearizability violation) if a write committed before the read was issued is
missing from the state that answered it.

v0.3 has no linearizable reads: its tentative state can still change and its checkpoint lags. So
it is judged on its own guarantees:
  - every replica ends equal to the canonical replay of every write that no eviction voided;
  - no replica's checkpoint goes backwards: a write folded at or below one the replica already
    folded (out of canonical order, or a second time after a snapshot replaced its checkpoint)
    means a final answer changed. A voided write may fold late, below writes folded while its
    author was out: it changes nothing;
  - no write that wasn't voided is lost.
Also reported: tentative withdraw_if outcomes later reversed, voided writes, and evictions.
Eviction is on (t_evict = 1000 ms), because it is the one part of v0.3 that reads clocks.

Two v0.3 defects this harness found, both in eviction and rejoin, not caused by clocks, both since
fixed in core/node.py (contract scenario rejoin-ahead reproduces both):
  - a rejoining node installed a snapshot even when the member that served it had folded less
    than the node itself, so the node's checkpoint went backwards until it caught up again
    (seed 4, severe, "isolated 2s, 50% slow");
  - voided events whose parents only their evicted author had stayed pending on peers for good,
    those parents re-fetched every rtx (the `orphans` column; the gate now requires 0).
"""
from __future__ import annotations

import argparse
import bisect
import random
import sys

from ..core.ledger import BankLedger, apply_entry
from ..core.node import Cluster
from ..core.transport import Sim, Transport
from .jitter_test import ACCOUNTS, CALM, SCENARIOS, WARM, Raft, workload

LEASE, ET_MIN, T_EVICT = 400.0, 500.0, 1000.0

# fault: rate = victim's clock rate from load start; isolate = (start, end) ms after load start,
# cut from every peer (clients still reach it); pause = (start, length, frozen clock)
FAULTS = {
    "healthy": {},
    "drift 200ms/min slow": dict(rate=1 - 200 / 60_000),  # 3,333 ppm
    "drift 10% slow": dict(rate=0.9),
    "drift 50% fast": dict(rate=1.5),
    "isolated 2s": dict(isolate=(1000, 3000)),
    "isolated 2s, 10% slow": dict(isolate=(1000, 3000), rate=0.9),
    "isolated 2s, 30% slow": dict(isolate=(1000, 3000), rate=0.7),
    "isolated 2s, 50% slow": dict(isolate=(1000, 3000), rate=0.5),
    "isolated 2s, 90% slow": dict(isolate=(1000, 3000), rate=0.1),  # a clock that has all but stopped
    "paused 5s": dict(pause=(1000, 5000, False)),
    "paused 5s, clock frozen": dict(pause=(1000, 5000, True)),
    "paused 5s frozen, then isolated": dict(pause=(1000, 5000, True), isolate=(6000, 7000)),
}
# lease reads may go stale only past the lease's margin: a leader cut off from its peers (or
# frozen) whose clock runs slower than 0.8x
LEASE_UNSAFE = {"isolated 2s, 30% slow", "isolated 2s, 50% slow", "isolated 2s, 90% slow",
                "paused 5s frozen, then isolated"}


class Clock:
    """One node's time. `t` is its local clock reading; `at(dt, fn)` runs fn after dt local ms;
    `run(fn)` runs fn now, or at the resume if the node is paused. `real` is simulated real time."""

    def __init__(self, sim):
        self.sim, self.rate, self.t0, self.local0 = sim, 1.0, 0.0, 0.0
        self.paused = self.frozen = False
        self.deferred = []

    @property
    def real(self):
        return self.sim.t

    @property
    def t(self):
        return self.local0 if self.frozen else self.local0 + self.rate * (self.sim.t - self.t0)

    def _rebase(self):
        self.local0, self.t0 = self.t, self.sim.t

    def set_rate(self, rate):
        self._rebase()
        self.rate = rate

    def at(self, dt, fn):
        self.sim.at(dt / self.rate, lambda: self.run(fn))

    def run(self, fn):
        if self.paused:
            self.deferred.append(fn)
        else:
            fn()

    def pause(self, length, frozen):
        self._rebase()
        self.paused, self.frozen = True, frozen
        self.sim.at(length, self._resume)

    def _resume(self):
        self._rebase()
        self.paused = self.frozen = False
        fns, self.deferred = self.deferred, []
        for fn in fns:
            fn()


def schedule_faults(sim, net, clock, victim, fault, warm):
    if "rate" in fault:
        sim.at(warm, lambda: clock.set_rate(fault["rate"]))
    if "isolate" in fault:
        t0, t1 = fault["isolate"]
        sim.at(warm + t0, lambda: setattr(net, "cut", lambda s, d: (s == victim) != (d == victim)))
        sim.at(warm + t1, lambda: setattr(net, "cut", None))
    if "pause" in fault:
        t0, length, frozen = fault["pause"]
        sim.at(warm + t0, lambda: clock.pause(length, frozen))


def on_clock(obj, clock):
    """Route a node's incoming messages through its clock (deferred while it is paused)."""
    f = obj.on_msg
    obj.on_msg = lambda *a: clock.run(lambda: f(*a))


# ------------------------------------------------------------------------------- Raft
class ReadRaft(Raft):
    """Raft with reads, served by `mode` (module docstring). `sim` is this node's Clock."""

    def __init__(self, *a, mode, served, commits):
        self.mode, self.served, self.commits = mode, served, commits
        self.heard, self.ae_ts, self.reads, self.noop, self.acked, self.prevotes = -1e9, {}, [], 0, [], set()
        super().__init__(*a)

    def become_leader(self):
        self.noop, self.acked, self.reads = len(self.log), [0] * self.n, []  # the no-op's index
        super().become_leader()

    def step_down(self, t):
        super().step_down(t)
        self.reads = []  # deposed: the clients retry elsewhere

    def on_timeout(self, g):
        """PreVote (Raft thesis 9.6): stand for election only if a majority would vote, so a node
        that was cut off can't depose a working leader by bumping the term."""
        if g != self.gen or self.role == "L":
            return
        self.prevotes = {self.i}
        self.reset_timer()
        for j in range(self.n):
            if j != self.i:
                self.send(j, ("PV", self.term + 1, len(self.log) - 1, self.log[-1][0]))

    def send_ae(self, j):
        super().send_ae(j)
        self.ae_ts[self.ae_seq] = self.sim.t  # local send time, for the lease

    def advance(self):
        super().advance()
        hi = self.commits["hi"]
        for idx in range(hi + 1, self.commit + 1):  # first commit anywhere = acked to the client
            if self.log[idx][1] is not None:
                self.commits["t"].append(self.sim.real)
                self.commits["idx"].append(idx)
        self.commits["hi"] = max(hi, self.commit)

    def on_msg(self, src, m):
        kind = m[0]
        if kind == "RD":
            return self.on_read(m[1])
        if kind == "PV":  # neither message changes anyone's term
            _, t, li, lt = m
            ok = (t > self.term and self.role != "L" and self.sim.t - self.heard >= ET_MIN
                  and (lt, li) >= (self.log[-1][0], len(self.log) - 1))
            return self.send(src, ("PVR", t, ok))
        if kind == "PVR":
            if m[2] and self.role != "L" and m[1] == self.term + 1:
                self.prevotes.add(src)
                if len(self.prevotes) == self.n // 2 + 1:
                    super().on_timeout(self.gen)  # a majority would vote: the real election
            return
        if kind == "RV" and self.role == "F" and self.sim.t - self.heard < ET_MIN:
            return  # heard from a leader too recently: it may hold a lease
        if kind == "AE" and m[1] >= self.term:
            self.heard = self.sim.t
        super().on_msg(src, m)
        if kind == "AER" and self.role == "L" and m[1] == self.term:
            self.acked[src] = max(self.acked[src], m[4])
            self.serve_reads()

    def on_read(self, rid):
        if self.role == "L":
            self.reads.append((rid, self.ae_seq + 1))  # index mode: needs a heartbeat sent from now on
            self.serve_reads()
        elif self.leader is not None:
            self.send(self.leader, ("RD", rid))

    def serve_reads(self):
        if self.role != "L":
            self.reads = []  # deposed: the clients retry elsewhere
            return
        if self.commit < self.noop:
            return  # earlier terms' entries may not be applied here yet
        seq = sorted((self.acked[j] for j in range(self.n) if j != self.i), reverse=True)[self.n // 2 - 1]
        lease = self.mode == "lease" and self.sim.t < self.ae_ts.get(seq, -1e9) + LEASE
        ready = [r for r in self.reads if lease or seq >= r[1]]  # no lease: fall back to ReadIndex
        self.reads = [r for r in self.reads if r not in ready]
        for rid, _ in ready:
            self.served(rid, self)


def reads_workload(n, rate, duration, seed):
    rng, t, out = random.Random(seed + 7), 0.0, []
    while True:
        t += rng.expovariate(rate / 1000.0)
        if t >= duration:
            return out
        out.append((t, rng.randrange(n)))


def run_raft(n, scen, work, reads, duration, heal, seed, fault, mode, warm=WARM):
    sim, rng, crng = Sim(), random.Random(seed + 1), random.Random(seed + 8)
    net = Transport(sim, rng, **CALM)
    clocks = [Clock(sim) for _ in range(n)]
    stats, commits, issued, answered = dict(elections=0, commit={}), dict(hi=0, t=[], idx=[]), {}, {}

    def served(rid, nd):
        if rid in answered:
            return
        k = bisect.bisect_left(commits["t"], issued[rid])  # writes acked before the read was issued
        answered[rid] = k > 0 and commits["idx"][k - 1] > nd.applied

    nodes = []
    nodes.extend(ReadRaft(i, n, clocks[i], net, random.Random(seed * 100 + i), nodes, stats,
                          mode=mode, served=served, commits=commits) for i in range(n))
    for x, c in zip(nodes, clocks):
        on_clock(x, c)

    def client(op, i, attempt=0):
        clocks[i].run(lambda: nodes[i].client_submit(op))
        if attempt < 3:
            sim.at(1000.0, lambda: op["id"] in stats["commit"] or client(op, rng.randrange(n), attempt + 1))

    def read(rid, i, attempt=0):
        clocks[i].run(lambda: nodes[i].on_read(rid))
        if attempt < 20:
            sim.at(300.0, lambda: rid in answered or read(rid, crng.randrange(n), attempt + 1))

    victim = []

    def start():
        net.set(**scen)
        top = max(x.term for x in nodes)
        v = next((x.i for x in nodes if x.role == "L" and x.term == top), 0)
        victim.append(v)
        schedule_faults(sim, net, clocks[v], v, fault, 0.0)

    sim.at(warm, start)
    for t, i, op in work:
        sim.at(warm + t, lambda op=op, i=i: client(op, i))
    for rid, (t, i) in enumerate(reads):
        issued[rid] = warm + t
        sim.at(warm + t, lambda rid=rid, i=i: read(rid, i))
    sim.run(warm + duration)
    net.set(**CALM)
    sim.run(warm + duration + heal)
    ref = max(nodes, key=lambda x: x.commit)
    consistent = all(x.log[:x.commit + 1] == ref.log[:x.commit + 1] for x in nodes)
    return dict(system=f"raft-{mode}", victim=victim[0], ok=consistent, stale=sum(answered.values()),
                reads=len(reads), unanswered=len(reads) - len(answered), elections=stats["elections"],
                lost=len(work) - len(stats["commit"]))


# ------------------------------------------------------------------------------- v0.3
class View:
    """A node's Cluster as the node sees it: the same, except time is its own clock."""

    def __init__(self, cl, clock):
        self._cl, self.sim = cl, clock

    def __getattr__(self, k):
        return getattr(self._cl, k)


def run_dag(n, scen, work, duration, heal, seed, fault, victim, warm=WARM, hb=50.0, rtx=200.0,
            fetch_after=150.0, t_evict=T_EVICT):
    """heal: the most calm-network ms to wait for every replica to hold and fold everything;
    `settle` is how long that took (None: it never did)."""
    sim, rng = Sim(), random.Random(seed + 3)
    net = Transport(sim, random.Random(seed + 2), **CALM)
    clocks = [Clock(sim) for _ in range(n)]
    events, tentative, seen = {}, {}, [set() for _ in range(n)]  # seen[i]: ids node i delivered, forgotten or not

    def hook(i, ev):
        events.setdefault(ev.id, ev)
        seen[i].add(ev.id)

    cl = Cluster(n, sim, net, BankLedger(ACCOUNTS), fetch_after, rtx, hook, t_evict)
    folds, bad = [None] * n, [0]

    def every(c, dt, fn):
        fn()
        c.at(dt, lambda: every(c, dt, fn))

    for i, (nd, c) in enumerate(zip(cl.nodes, clocks)):
        nd.cl = View(cl, c)

        def send(j, kind, msg, size, i=i, send=nd.send):
            if kind == "snapshot":  # what the server had seen: the installer has that, as delivered did
                msg = dict(msg, seen=set(seen[i]))
            send(j, kind, msg, size)

        def install(snap, i=i, nd=nd, install=nd.install):
            mine = nd.ledger.folded > snap["folded"]  # it keeps its own checkpoint, and what is in it
            kept = {x for x in seen[i] if mine and (events[x].height, events[x].author, x) <= nd.ledger.folded}
            seen[i] = snap["seen"] | kept
            install(snap)

        nd.send, nd.install = send, install
        on_clock(nd, c)
        fold = nd.ledger.fold

        def tracked(eid, i=i, nd=nd, fold=fold):
            ent = nd.ledger.live[eid]  # (height, author, id, op): the canonical order, then the op
            if ent[3] is not None:  # a vote or a voided write changes nothing, whenever it folds
                if folds[i] is not None and ent[:3] <= folds[i]:
                    bad[0] += 1
                folds[i] = ent[:3]
            fold(eid)

        nd.ledger.fold = tracked
        c.at(rng.uniform(0, hb), lambda c=c, nd=nd: every(c, hb, nd.advertise))
        c.at(rng.uniform(0, 50), lambda c=c, nd=nd: every(c, 50.0, nd.compact))

    refused = [0]

    def emit(i, op, attempt):
        nd = cl.nodes[i]
        if nd.i in nd.out:  # evicted, rejoining: refused, as the daemon does; retry elsewhere
            refused[0] += 1
            if attempt < 20:
                sim.at(200.0, lambda: write(rng.randrange(n), op, attempt + 1))
            return
        if op["op"] == "withdraw_if":
            tentative[op["id"]] = nd.balances()[op["acct"]] >= op["amt"]
        nd.emit(op)

    def write(i, op, attempt=0):
        clocks[i].run(lambda: emit(i, op, attempt))

    sim.at(warm, lambda: net.set(**scen))
    schedule_faults(sim, net, clocks[victim], victim, fault, warm)
    for t, i, op in work:
        sim.at(warm + t, lambda i=i, op=op: write(i, op))
    sim.run(warm + duration)
    net.set(**CALM)
    nodes, settle, t = cl.nodes, None, warm + duration
    while settle is None and t < warm + duration + heal:  # until every replica holds and has folded everything
        t += 250.0
        sim.run(t)
        # the same events everywhere, voided ones aside: a node may count one present without applying it
        held_ = [{x for x in s if not nodes[0].is_void(events[x])} for s in seen]
        if all(not nd.ledger.live and held_[i] == held_[0] for i, nd in enumerate(nodes)):
            settle = t - warm - duration
    # events still waiting for parents once everything is folded: a fetch loop that never ends
    orphans = sum(len(nd.pending) for nd in nodes)
    assert all(nd.is_void(e) for nd in nodes for e in nd.pending.values()), "a live write is stuck"
    ref = nodes[(victim + 1) % n]
    voided = {e.id for e in events.values() if ref.is_void(e)}
    oracle, final = dict(ACCOUNTS), {}
    for e in sorted(events.values(), key=lambda e: (e.height, e.author, e.id)):
        p = e.payload
        if e.id not in voided and p.get("op") != "evict":
            final[p["id"]] = apply_entry(oracle, (0, 0, 0, p["op"], p["acct"], p["amt"]))
    converged = all(nd.balances() == oracle and nd.ledger.base == ref.ledger.base for nd in nodes)
    writes = {e.payload["id"] for e in events.values() if e.payload.get("op") != "evict"}
    kept = {e.payload["id"] for e in events.values() if e.id not in voided and e.payload.get("op") != "evict"}
    held = all(all(e.id in s for s in seen) for e in events.values() if e.id not in voided)
    return dict(system="v0.3", victim=victim, ok=converged and held, bad_folds=bad[0],
                lost=len(work) - len(writes), refused=refused[0], voided=len(writes - kept),
                reversed=sum(final[k] != v for k, v in tentative.items() if k in final),
                epochs=max(nd.epoch for nd in nodes), settle=settle, orphans=orphans,
                refetching=sum(len(nd.requested) for nd in nodes), ids=max(len(nd.store) + len(nd.pending) for nd in nodes))


# ------------------------------------------------------------------------------- driver
def run_all(faults, nets=("calm", "severe"), n=5, rate=300.0, read_rate=300.0, duration=8000.0, heal=30000.0,
            seed=1):
    """One row per (network, fault, system): raft-lease, raft-index, v0.3."""
    work = workload(n, rate, duration, seed)
    reads = reads_workload(n, read_rate, duration, seed)
    rows = []
    for net in nets:
        for name in faults:
            f, s = FAULTS[name], SCENARIOS[net]
            for mode in ("lease", "index"):
                rows.append(dict(net=net, fault=name, **run_raft(n, s, work, reads, duration, heal, seed, f, mode)))
            victim = rows[-1]["victim"]
            rows.append(dict(net=net, fault=name, **run_dag(n, s, work, duration, heal, seed, f, victim)))
    return rows


def check(rows):
    """What must hold; a list of failures. Lease reads must stay linearizable within the lease's
    margin and the harness must catch them going stale beyond it (or it can't see the hazard)."""
    bad = []
    for r in rows:
        what = f"{r['net']} / {r['fault']} / {r['system']}"
        if not r["ok"]:
            bad.append(f"{what}: replicas diverged")
        if r["system"] == "v0.3" and (r["bad_folds"] or r["lost"] or r["settle"] is None or r["orphans"]
                                      or r["refetching"]):
            bad.append(f"{what}: checkpoint went backwards {r['bad_folds']} times, {r['lost']} writes lost, "
                       f"settled after the heal: {r['settle']}, {r['orphans']} events stuck pending, "
                       f"{r['refetching']} ids fetched forever")
        if r["system"] == "raft-index" and r["stale"]:
            bad.append(f"{what}: {r['stale']} stale reads without any clock in the read path")
        if r["system"] == "raft-lease" and r["fault"] not in LEASE_UNSAFE and r["stale"]:
            bad.append(f"{what}: {r['stale']} stale reads inside the lease's safety margin")
    unsafe = [r for r in rows if r["system"] == "raft-lease" and r["fault"] in LEASE_UNSAFE]
    if unsafe and not any(r["stale"] for r in unsafe):
        bad.append("lease reads never went stale past their margin: the harness can't see the hazard")
    return bad


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--faults", nargs="+", default=list(FAULTS), choices=FAULTS)
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--gate", action="store_true", help="exit 1 if check() finds a failure")
    a = ap.parse_args()
    rows = run_all(a.faults, seed=a.seed)
    print(f"{'net':6} {'fault':32} {'system':10} {'ok':>5}  raft: stale reads, unanswered, elections | "
          f"v0.3: checkpoint backwards, lost, refused, voided, reversed, membership changes, settle ms, orphans, events held")
    for r in rows:
        if r["system"] == "v0.3":
            tail = f"{r['bad_folds']}, {r['lost']}, {r['refused']}, {r['voided']}, {r['reversed']}, {r['epochs']}, " \
                   f"{r['settle']:.0f}, {r['orphans']}, {r['ids']}" if r["settle"] is not None else f"{r} (never settled)"
        else:
            tail = f"{r['stale']} of {r['reads']}, {r['unanswered']}, {r['elections']}"
        print(f"{r['net']:6} {r['fault']:32} {r['system']:10} {r['ok']!s:>5}  {tail}", flush=True)
    bad = check(rows)
    for msg in bad:
        print("FAIL", msg, file=sys.stderr)
    return 1 if a.gate and bad else 0


if __name__ == "__main__":
    raise SystemExit(main())
