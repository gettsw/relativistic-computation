"""Jitter test: RFSA causal-merge ledger vs a simplified Raft, same workload, same chaos.

    python -m rfsa_sim.benchmarks.jitter_test --nodes 5 20 --scenarios calm chaos
    python -m rfsa_sim.benchmarks.jitter_test --nodes 20 --scenarios calm chaos severe \\
        --systems raft dag --markdown

Systems: raft; rfsa = the vector-clock ledger (microkernel_sim); dag = the v0.2 replica the
daemon runs (core/node.py, via dag_transport.run_dag). Exits 1 if any run ended inconsistent.

Times are simulated milliseconds. Both systems see identical client arrivals (Poisson, each op
at a uniformly random node) and statistically identical networks (base delay + exponential
jitter capped at 500 ms, independent loss). After the load stops the network heals and both
systems get `heal` ms to finish, so "lost" means not durable even then.

What is compared:
  durable  = replicated on a majority of nodes. Raft: committed. RFSA: delivered to a quorum.
  local ack= RFSA applies at the origin immediately; Raft cannot ack before commit.
Durable is the only like-for-like latency. RFSA gives eventual consistency (tentative order may
still change), Raft gives linearizable commit, so a durable RFSA op is not equivalent to a
committed Raft op in ordering terms.

Raft here: leader election, log replication, majority commit, client forwarding + retry,
no snapshots, no PreVote/CheckQuorum, no batching beyond one AppendEntries per follower in
flight. RFSA: LedgerNode + heartbeat noops + ack-driven retransmit.

OCC (--systems occ): optimistic concurrency over the same Raft log. A client reads its account's
version from its local replica (possibly stale), and the op carries that version. Every replica
applies the committed log in order; an op whose version is no longer current aborts, and when
the client's own replica applies the abort the client re-reads and resubmits (up to 20 aborts,
then it gives up and the op counts as lost). Durable = the first attempt that commits valid.
"""
from __future__ import annotations

import argparse
import json
import random
import sys
import time
from collections import Counter

import numpy as np

from ..core.ledger import apply_entry
from ..core.transport import Sim, Transport
from ..sim.microkernel_sim import Ledger, LedgerNode, ledger_delta

ACCOUNTS = {"alice": 1000, "bob": 1000}
SCENARIOS = {  # base ms, mean extra jitter ms, loss
    "calm": dict(base=5.0, jitter=5.0, loss=0.0),
    "chaos": dict(base=5.0, jitter=100.0, loss=0.10),
    "severe": dict(base=5.0, jitter=200.0, loss=0.15),
}
WARM = 2000.0  # ms of calm network before load starts (lets Raft elect a leader)
CALM = dict(base=5.0, jitter=5.0, loss=0.0)


def workload(n, rate, duration, seed, accounts=ACCOUNTS):
    """[(t_ms, node, payload)] shared by both systems."""
    rng, t, out = random.Random(seed), 0.0, []
    while True:
        t += rng.expovariate(rate / 1000.0)
        if t >= duration:
            return out
        out.append((t, rng.randrange(n), {
            "id": len(out), "op": rng.choice(["deposit", "withdraw", "withdraw_if", "withdraw_if"]),
            "acct": rng.choice(list(accounts)), "amt": rng.randint(1, 60)}))


# ------------------------------------------------------------------------------- Raft
class Raft:
    def __init__(self, i, n, sim, net, rng, nodes, stats, hb=50.0, et=(500.0, 1000.0)):
        self.i, self.n, self.sim, self.net, self.rng = i, n, sim, net, rng
        self.nodes, self.stats, self.hb, self.et = nodes, stats, hb, et
        self.term, self.voted, self.role, self.leader = 0, None, "F", None
        self.log = [(0, None)]  # index 0 is a sentinel
        self.in_log, self.buf, self.commit, self.gen = set(), [], 0, 0
        self.applied, self.ver, self.on_abort = 0, Counter(), None  # ver: OCC account versions
        self.votes, self.next, self.match, self.inflight = set(), [], [], {}
        self.ae_seq = 0  # AppendEntries sent; each carries its number, and the reply echoes it
        self.reset_timer()

    def send(self, j, m):
        size = 32 + 48 * len(m[5]) if m[0] == "AE" else 48
        self.net.send(lambda m, j=j: self.nodes[j].on_msg(self.i, m), m, self.i, j, size, m[0])

    def reset_timer(self):
        self.gen += 1
        g = self.gen
        self.sim.at(self.rng.uniform(*self.et), lambda: self.on_timeout(g))

    def step_down(self, t):
        self.term, self.voted, self.role, self.leader = t, None, "F", None
        self.reset_timer()

    def on_timeout(self, g):
        if g != self.gen or self.role == "L":
            return
        self.role, self.term, self.voted, self.leader = "C", self.term + 1, self.i, None
        self.votes = {self.i}
        self.reset_timer()
        for j in range(self.n):
            if j != self.i:
                self.send(j, ("RV", self.term, self.i, len(self.log) - 1, self.log[-1][0]))

    def become_leader(self):
        self.role, self.leader, self.inflight = "L", self.i, {}
        self.next, self.match = [len(self.log)] * self.n, [0] * self.n
        self.stats["elections"] += 1
        self.log.append((self.term, None))  # no-op: lets earlier-term entries commit
        term = self.term
        self.flush()
        self.hb_loop(term)

    def hb_loop(self, term):
        if self.role != "L" or self.term != term:
            return
        for j in range(self.n):
            if j != self.i:
                self.send_ae(j)
        self.sim.at(self.hb, lambda: self.hb_loop(term))

    def send_ae(self, j):
        ni = self.next[j]
        self.inflight[j] = self.sim.t
        self.ae_seq += 1
        self.send(j, ("AE", self.term, self.i, ni - 1, self.log[ni - 1][0],
                      self.log[ni:ni + 200], self.commit, self.ae_seq))

    def client_submit(self, op):
        if self.role == "L":
            if key(op) not in self.in_log:
                self.log.append((self.term, op))
                self.in_log.add(key(op))
                for j in range(self.n):
                    if j != self.i and j not in self.inflight:
                        self.send_ae(j)
        elif self.leader is not None:
            self.send(self.leader, ("CLI", op))
        elif len(self.buf) < 10_000:
            self.buf.append(op)

    def flush(self):
        buf, self.buf = self.buf, []
        for op in buf:
            self.client_submit(op)

    def advance(self):
        for N in range(len(self.log) - 1, self.commit, -1):
            if self.log[N][0] == self.term and 1 + sum(m >= N for m in self.match) > self.n // 2:
                self.commit = N
                self.apply()
                return

    def apply(self):
        """Apply the newly committed entries in log order. The leader gets here first, so the
        earliest time recorded for an op is its commit time."""
        while self.applied < self.commit:
            self.applied += 1
            op = self.log[self.applied][1]
            if op is None:
                continue
            if "ver" in op:  # OCC: valid only if nothing wrote the account since the read
                if op["ver"] != self.ver[op["acct"]]:
                    if self.i == op["at"] and op["id"] not in self.stats["commit"]:
                        self.on_abort(op)
                    continue
                self.ver[op["acct"]] += 1
            self.stats["commit"].setdefault(op["id"], self.sim.t)

    def on_msg(self, src, m):
        kind = m[0]
        if kind == "CLI":
            if self.role == "L":
                self.client_submit(m[1])
            return
        t = m[1]
        if t > self.term:
            self.step_down(t)
        if kind == "RV":
            _, _, cand, li, lt = m
            mine = (self.log[-1][0], len(self.log) - 1)
            ok = t == self.term and self.voted in (None, cand) and (lt, li) >= mine
            if ok:
                self.voted = cand
                self.reset_timer()
            self.send(src, ("RVR", self.term, ok))
        elif kind == "RVR":
            if self.role == "C" and t == self.term and m[2]:
                self.votes.add(src)
                if len(self.votes) > self.n // 2:
                    self.become_leader()
        elif kind == "AE":
            _, _, ldr, prev, prevt, entries, lc, seq = m
            if t < self.term:
                self.send(src, ("AER", self.term, False, len(self.log) - 1, seq))
                return
            self.role, self.leader = "F", ldr
            self.reset_timer()
            self.flush()
            if prev >= len(self.log) or self.log[prev][0] != prevt:
                self.send(src, ("AER", self.term, False, min(len(self.log) - 1, prev - 1), seq))
                return
            idx = prev
            for ent in entries:
                idx += 1
                if idx < len(self.log) and self.log[idx][0] != ent[0]:
                    del self.log[idx:]
                    self.in_log = {key(e[1]) for e in self.log if e[1]}
                if idx >= len(self.log):
                    self.log.append(ent)
                    if ent[1]:
                        self.in_log.add(key(ent[1]))
            self.commit = max(self.commit, min(lc, prev + len(entries)))
            self.apply()
            self.send(src, ("AER", self.term, True, prev + len(entries), seq))
        elif kind == "AER":
            if t < self.term or self.role != "L":
                return
            ok, idx = m[2], m[3]
            self.inflight.pop(src, None)
            if ok:
                self.match[src] = max(self.match[src], idx)
                self.next[src] = self.match[src] + 1
                self.advance()
                if self.next[src] < len(self.log):
                    self.send_ae(src)
            else:
                self.next[src] = max(1, min(self.next[src] - 1, idx + 1))
                self.send_ae(src)


def key(op):
    return op["id"], op.get("try", 0)


def halves(n):
    return lambda a, b: (a < n // 2) != (b < n // 2)


def run_raft(n, scen, work, duration, heal, seed, warm=WARM, retries=3, regions=None, partition=None,
             occ=False, max_aborts=20):
    """partition=(t0, t1) ms after load start: split the cluster in two halves.
    occ: optimistic concurrency over the log (module docstring)."""
    sim, rng = Sim(), random.Random(seed + 1)
    net = Transport(sim, rng, **CALM, regions=regions)
    if partition:
        sim.at(warm + partition[0], lambda: setattr(net, "cut", halves(n)))
        sim.at(warm + partition[1], lambda: setattr(net, "cut", None))
    stats = dict(elections=0, commit={})
    nodes = []
    nodes.extend(Raft(i, n, sim, net, random.Random(seed * 100 + i), nodes, stats) for i in range(n))
    submit, aborts = {}, Counter()

    def on_abort(op):
        if op.get("try", 0) != aborts[op["id"]]:
            return  # a stale copy of an earlier attempt (a timeout retry): already resubmitted
        aborts[op["id"]] += 1
        if aborts[op["id"]] <= max_aborts:
            client(dict(op, ver=nodes[op["at"]].ver[op["acct"]], **{"try": op.get("try", 0) + 1}), op["at"])

    for x in nodes:
        x.on_abort = on_abort

    def client(op, i, attempt=0):
        if occ and "ver" not in op:  # speculative read of the local replica
            op = dict(op, at=i, ver=nodes[i].ver[op["acct"]])
        nodes[i].client_submit(op)
        if attempt < retries:  # client retries an unacked op on a random node
            sim.at(1000.0, lambda: op["id"] in stats["commit"] or client(op, rng.randrange(n), attempt + 1))

    sim.at(warm, lambda: net.set(**scen))
    for t, i, op in work:
        submit[op["id"]] = warm + t
        sim.at(warm + t, lambda op=op, i=i: client(op, i))
    mem, leaderless, samples = [0], [0], [0]

    def sample():
        mem[0] = max(mem[0], max(len(x.log) + len(x.buf) for x in nodes))
        top = max(x.term for x in nodes)
        samples[0] += 1
        leaderless[0] += not any(x.role == "L" and x.term == top for x in nodes)
        sim.at(50.0, sample)

    sim.at(50.0, sample)
    sim.run(warm + duration)
    done = sum(1 for k, t in stats["commit"].items() if t <= warm + duration)
    net.set(**CALM)
    sim.run(warm + duration + heal)
    lat = [t - submit[k] for k, t in stats["commit"].items()]
    ref = max(nodes, key=lambda x: x.commit)
    consistent = all(x.log[:x.commit + 1] == ref.log[:x.commit + 1] for x in nodes)
    consistent &= all(x.ver == ref.ver for x in nodes if x.applied == ref.applied)
    extra = f" aborts={sum(aborts.values())} gave_up={sum(v > max_aborts for v in aborts.values())}" if occ else ""
    return dict(system="occ" if occ else "raft", durable_per_s=done / duration * 1000, lat=lat, lost=len(work) - len(lat),
                peak_mem=mem[0], final_mem=max(len(x.log) + len(x.buf) for x in nodes),
                msgs=net.sent, extra=f"elections={stats['elections']} "
                f"leaderless={100 * leaderless[0] / samples[0]:.0f}%{extra}", ok=consistent,
                elections=stats["elections"], warm=warm, _net=net, _durable_t=dict(stats["commit"]),
                _submit=submit)


# ------------------------------------------------------------------------------- RFSA
class BNode(LedgerNode):
    hook = None
    held = None  # (origin, counter) -> delivered event, kept until stable (anti-entropy only)

    def _apply(self, e):
        outs = super()._apply(e)
        if self.held is not None:
            self.held[(e.agent_id, int(e.vector_clock[e.agent_id]))] = e
        self.hook(e)
        return outs


def run_rfsa(n, scen, work, duration, heal, seed, warm=WARM, dmax=3, hb=50.0, rtx=200.0,
             regions=None, partition=None, admission=None, track=False, accounts=ACCOUNTS, tap=None,
             heartbeats=True, sync_after=None):
    """admission: refuse a client op while its origin's footprint (ledger + held-back + un-acked
    events) is at this size (backpressure).
    track: record each withdraw_if's tentative outcome at its origin, to count reversals.
    sync_after: enable bulk anti-entropy. A node that sees a gap (an event held back, or a peer's ack
    vector ahead of its clock) waits this grace period, then sends its clock to that peer, which
    replies with exactly the retained events past it. Nodes then keep delivered events until stable
    and the origin retransmit timer is off (pull-only recovery, like the DAG transport)."""
    wall0 = time.perf_counter()
    sim, rng = Sim(), random.Random(seed + 2)
    net = Transport(sim, rng, **CALM, regions=regions)
    net.tap = tap
    if partition:
        sim.at(warm + partition[0], lambda: setattr(net, "cut", halves(n)))
        sim.at(warm + partition[1], lambda: setattr(net, "cut", None))
    q, rec = n // 2 + 1, {}  # rec[op_id] = [replica count, t_submit, t_quorum, t_all]
    nodes = [BNode(i, n, accounts, dmax=dmax) for i in range(n)]
    cpu, ev_size = Counter(), 48 + 8 * n
    tentative, emitted, rejected = {}, [], [0]
    outbox = [[] for _ in range(n)]  # own events not yet acked by every peer: (counter, event, t)

    def hook(e):
        if e.payload["op"] == "noop":
            return
        r = rec.setdefault(e.payload["id"], [0, sim.t, None, None])
        r[0] += 1
        if r[0] == q:
            r[2] = sim.t
        if r[0] == n:
            r[3] = sim.t

    def receive(j, m, src=None):
        t0 = time.perf_counter()
        nodes[j].receive(m)
        cpu["receive"] += time.perf_counter() - t0
        if sync_after is not None and src is not None and m.event_id in nodes[j]._held:
            want_sync(j, src, m.vector_clock)  # held back: some predecessor is missing

    def bcast(i, evs, peers=None, kind="data"):
        for e in evs:
            k = "heartbeat" if kind == "data" and e.payload["op"] == "noop" else kind
            for j in peers if peers is not None else range(n):
                if j != i:
                    net.send(lambda m, j=j, i=i: receive(j, m, i), e, i, j, ev_size, k)

    # --- bulk anti-entropy (sync_after is not None)
    last_sync, sstats = {}, Counter()

    def want_sync(j, p, target):
        """target: a clock j should reach (an ack's clock, or a held-back event's)."""
        sim.at(sync_after, lambda: do_sync(j, p, target))

    def do_sync(j, p, target):
        nd = nodes[j]
        if not np.any(target > nd.clock) or sim.t - last_sync.get(j, -1e9) < rtx:
            return  # gap closed during the grace period, or this node synced recently
        last_sync[j] = sim.t
        sstats["syncs"] += 1
        net.send(lambda c, j=j, p=p: on_sync(p, j, c), nd.clock.copy(), j, p, 8 * n, "sync")

    def on_sync(p, j, c):
        batch = sorted((e for (o, k), e in nodes[p].held.items() if k > c[o]),
                       key=lambda e: (int(e.vector_clock.sum()), e.agent_id))
        sstats["sync_events"] += len(batch)
        if batch:
            net.send(lambda b, j=j: on_sync_reply(j, b), batch, p, j, ev_size * len(batch), "sync_reply")

    def on_sync_reply(j, batch):
        nd = nodes[j]
        for e in batch:
            o = e.agent_id
            if e.vector_clock[o] <= nd.clock[o] or e.event_id in nd._held:
                sstats["sync_dups"] += 1  # had it at request time, or it arrived while the reply was in flight
            receive(j, e)

    def emit(i, payload):
        if admission is not None and payload["op"] != "noop" and footprint(i) >= admission:
            rejected[0] += 1  # backpressure: the client is told to retry later
            return
        t0 = time.perf_counter()
        evs = nodes[i].emit(payload)
        if track and payload["op"] != "noop":
            emitted.extend(evs)
            if payload["op"] == "withdraw_if":
                tentative[evs[0].event_id] = nodes[i].q.outcomes()[evs[0].event_id]
        cpu["emit"] += time.perf_counter() - t0
        if sync_after is None:  # with anti-entropy, recovery is pull-only (held events serve it)
            outbox[i].extend((int(e.vector_clock[i]), e, sim.t) for e in evs)
        bcast(i, evs)

    def heartbeat(i):
        emit(i, {"op": "noop"})
        sim.at(hb, lambda: heartbeat(i))

    acked = [[0] * n for _ in range(n)]  # acked[i][j]: how many of i's events j reports delivered

    def ack(i):  # control message, outside causal delivery (Raft's AppendEntries replies play this role)
        for j in range(n):
            if j != i:
                net.send(lambda c, j=j: on_ack(j, i, c), nodes[i].clock.copy(), i, j, 8 * n, "ack")
        sim.at(hb, lambda: ack(i))

    def on_ack(j, i, c):
        acked[j][i] = max(acked[j][i], int(c[j]))
        if sync_after is not None and np.any(c > nodes[j].clock):
            want_sync(j, i, c)

    def retransmit(i):
        for j in range(n):
            if j != i:
                old = [e for c, e, t in outbox[i] if c > acked[i][j] and t + rtx <= sim.t][:200]
                bcast(i, old, [j], "retransmit")
        low = min(acked[i][j] for j in range(n) if j != i)
        outbox[i][:] = [x for x in outbox[i] if x[0] > low]
        sim.at(rtx, lambda: retransmit(i))

    def compact(i):
        t0 = time.perf_counter()
        nd = nodes[i]
        nd.compact_now()
        if nd.held is not None:  # stable everywhere: no peer can still need it
            low = nd.known.min(axis=0)
            for key in [k for k in nd.held if k[1] <= low[k[0]]]:
                del nd.held[key]
        cpu["compact"] += time.perf_counter() - t0
        sim.at(50.0, lambda: compact(i))

    for i, nd in enumerate(nodes):
        nd.hook, nd.autocompact = hook, False
        if sync_after is not None:
            nd.held = {}
        if heartbeats:  # without them nothing becomes causally stable: the ledger is never compacted
            sim.at(rng.uniform(0, hb), lambda i=i: heartbeat(i))
        sim.at(rng.uniform(0, hb), lambda i=i: ack(i))
        if sync_after is None:
            sim.at(rng.uniform(0, rtx), lambda i=i: retransmit(i))
        sim.at(rng.uniform(0, 50), lambda i=i: compact(i))
    sim.at(warm, lambda: net.set(**scen))
    for t, i, op in work:
        sim.at(warm + t, lambda i=i, op=op: emit(i, op))
    mem = dict(poset=0, live=0, pending=0, outbox=0, total=0)
    series = []  # every second: (t_ms, max footprint, max outbox, max ledger, max pending) over nodes

    def footprint(i):
        nd = nodes[i]
        return len(nd.poset) + len(nd.q.live) + len(nd.pending) + len(outbox[i]) + len(nd.held or ())

    def sample():
        for i, nd in enumerate(nodes):
            for k, v in (("poset", len(nd.poset)), ("live", len(nd.q.live)),
                         ("pending", len(nd.pending)), ("outbox", len(outbox[i])),
                         ("total", footprint(i))):
                mem[k] = max(mem[k], v)
        if round(sim.t) % 1000 == 0:
            series.append((sim.t, max(map(footprint, range(n))), max(map(len, outbox)),
                           max(len(nd.q.live) for nd in nodes), max(len(nd.pending) for nd in nodes)))
        sim.at(50.0, sample)

    sim.at(50.0, sample)
    sim.run(warm + duration)
    done = sum(1 for r in rec.values() if r[2] is not None and r[2] <= warm + duration)
    net.set(**CALM)
    sim.run(warm + duration + heal)
    for nd in nodes:
        nd.compact_now()
    lat = [r[2] - r[1] for r in rec.values() if r[2] is not None]
    bal = [nd.balances for nd in nodes]
    admitted = len(work) - rejected[0]
    ok = all(b == bal[0] for b in bal) and all(r[0] == n for r in rec.values()) and len(rec) == admitted
    reversals = oracle_ok = None
    if track:  # replay everything ever emitted in canonical order: each op's final outcome
        final, oracle = {}, dict(accounts)
        for ent in sorted(ledger_delta(Ledger(()), emitted)[0].live):
            final[ent[2]] = apply_entry(oracle, ent)
        reversals = sum(final[k] != v for k, v in tentative.items())
        oracle_ok = all(b == oracle for b in bal)
    return dict(system="rfsa", durable_per_s=done / duration * 1000, lat=lat, lost=len(work) - len(lat),
                peak_mem=mem["total"], final_mem=max(map(footprint, range(n))), msgs=net.sent,
                extra=f"local-ack={len(work) / duration * 1000:.0f}/s@0ms peaks: poset={mem['poset']} "
                f"(bound {n * (dmax + 1)}) ledger={mem['live']} pending={mem['pending']} "
                f"outbox={mem['outbox']}", ok=ok, rejected=rejected[0], reversals=reversals,
                syncs=sstats["syncs"], sync_events=sstats["sync_events"], sync_dups=sstats["sync_dups"],
                conditional=len(tentative), oracle_ok=oracle_ok, mem=mem, series=series, warm=warm,
                cpu=dict(cpu, wall=time.perf_counter() - wall0),
                _nodes=nodes, _outbox=outbox, _net=net, _rec=rec, _emitted=emitted)


# ------------------------------------------------------------------------------- driver
def pct(lat, p):
    return f"{np.percentile(lat, p):7.0f}" if lat else "    n/a"


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--nodes", type=int, nargs="+", default=[5, 20])
    ap.add_argument("--scenarios", nargs="+", default=["calm", "chaos"], choices=SCENARIOS)
    ap.add_argument("--rate", type=float, default=1000, help="cluster-wide ops/s")
    ap.add_argument("--duration", type=float, default=5000, help="ms of load")
    ap.add_argument("--heal", type=float, default=3000, help="ms of calm network afterwards")
    ap.add_argument("--seed", type=int, default=1)
    ap.add_argument("--keys", type=int, help="accounts written (default: alice and bob, i.e. hot keys)")
    ap.add_argument("--systems", nargs="+", default=["raft", "rfsa"], choices=["raft", "occ", "rfsa", "dag"])
    ap.add_argument("--markdown", action="store_true", help="print a Markdown table instead")
    ap.add_argument("--gate", action="store_true", help="also exit 1 if a dag run lost a write, or its "
                    "p99 is not below Raft's under chaos or severe")
    ap.add_argument("--json", help="write raw results here")
    a = ap.parse_args()
    from .dag_transport import run_dag  # it imports this module
    accts = {f"k{i}": 1000 for i in range(a.keys)} if a.keys else ACCOUNTS
    runs = dict(raft=run_raft, occ=lambda *x: run_raft(*x, occ=True),
                rfsa=lambda *x: run_rfsa(*x, accounts=accts),
                dag=lambda *x: dag_row(run_dag(*x, fetch_after=150.0, accounts=accts)))
    cols = ["nodes", "scenario", "system", "durable/s", "p50ms", "p95ms", "p99ms", "lost", "peakmem",
            "finalmem", "msgs", "converged", "notes"]
    if a.markdown:
        print("| " + " | ".join(cols) + " |\n|" +"---:|---|---|" + "---:|" * 8 + "---|---|")
    else:
        print(" ".join(f"{c:>9}" for c in cols[:-1]) + "  notes")
    results, fails = [], []
    for n in a.nodes:
        for name in a.scenarios:
            work = workload(n, a.rate, a.duration, a.seed, accts)
            for system in a.systems:
                r = runs[system](n, SCENARIOS[name], work, a.duration, a.heal, a.seed)
                results.append(dict(nodes=n, scenario=name, **r))
                row = [n, name, r["system"], f"{r['durable_per_s']:.0f}", *(pct(r["lat"], q).strip() for q in (50, 95, 99)),
                       r["lost"], r["peak_mem"], r["final_mem"], r["msgs"], r["ok"]]
                if a.markdown:
                    print("| " + " | ".join(map(str, row + [r["extra"]])) + " |", flush=True)
                else:
                    print(" ".join(f"{x!s:>9}" for x in row) + "  " + r["extra"], flush=True)
                if not r["ok"]:
                    fails.append(f"{n} nodes {name} {r['system']}: replicas inconsistent")
                if a.gate and system == "dag" and r["lost"]:
                    fails.append(f"{n} nodes {name} dag: {r['lost']} writes never became durable")
            by = {r["system"]: r for r in results if r["nodes"] == n and r["scenario"] == name}
            if a.gate and name != "calm" and {"raft", "dag"} <= by.keys():
                p_dag, p_raft = (np.percentile(by[s]["lat"], 99) for s in ("dag", "raft"))
                if not p_dag < p_raft:
                    fails.append(f"{n} nodes {name}: dag p99 {p_dag:.0f} ms not below raft {p_raft:.0f} ms")
    if a.json:
        with open(a.json, "w") as f:
            json.dump([{k: v for k, v in r.items() if keep(k, v)} for r in results], f, indent=1)
    for msg in fails:
        print("FAIL", msg, file=sys.stderr)
    return 1 if fails else 0


def keep(k, v):
    """Fields worth saving: not latencies, internals, or other per-event samples (megabytes)."""
    return k != "lat" and not k.startswith("_") and not (isinstance(v, list) and len(v) > 1000)


def dag_row(r):
    """run_dag's result in this table's columns. Memory = stored + pending events, unstable ledger
    entries and frontier bookkeeping per node, as for rfsa (delivered-id set excluded)."""
    return dict(r, peak_mem=int(r["peak"]["total"]), final_mem=r["final"],
                extra=f"peak KB/node={r['peak']['bytes'] / 1024:.0f} syncs={r['syncs']} "
                f"fetches={r['fetch_requests']}")


if __name__ == "__main__":
    raise SystemExit(main())
