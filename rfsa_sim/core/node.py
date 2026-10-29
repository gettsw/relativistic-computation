"""Reference replica: content-addressed causal DAG, local frontiers, pull-based sync.

  event     (author, seq, height, parent hashes, payload); id = first 16 bytes of
            SHA-256(json.dumps([author, seq, height, parents, payload], sort_keys=True)), as hex
  delivery  an event is delivered once all its parents are; children wait in `pending`
  recovery  a missing parent is fetched by hash after `fetch_after` ms, retried every `rtx` ms,
            first from whoever sent the child, then round-robin over the other peers
  frontier  every `hb` ms each node sends its tips to every peer (replaces heartbeats + acks).
            Unknown tips trigger a sync: send my tips, get back everything beyond them
  stability j holds e  <=>  e is an ancestor of j's advertised tips (walked once every tip is
            delivered here). Stable entries fold into the ledger checkpoint in canonical order
            (height, author, id) and leave memory; nothing else is ever pruned
  members   with t_evict set, a node votes out peers it hasn't heard from for t_evict ms (a vote is
            an event: {"op": "evict", "epoch": k, "out": [[peer, highest seq seen from it], ...]}).
            Epoch k's change is decided once every node staying in voted for the same out-set, and
            at least quorum(n) must stay, so two decisions can't both win. An evicted node's writes
            past the cut (the lowest seq its voters had seen) become no-ops everywhere, and
            stability stops waiting for it. Until then nothing a pending vote hasn't seen is folded
  rejoin    a member that hears from an evicted node sends it a snapshot of its state. The node
            installs it and votes itself back in; members second that vote, and until the decision
            the server and the seconders keep holding events for it
"""
from __future__ import annotations

import hashlib
import json
from collections import defaultdict

from .ledger import Ledger
from .prune import is_stable

HASH = 16  # bytes per event id


def quorum(n):
    return n // 2 + 1  # any two quorums share a node


class CausalEvent:
    __slots__ = ("id", "author", "seq", "height", "parents", "payload")

    def __init__(self, author, seq, height, parents, payload):
        self.author, self.seq, self.height, self.parents, self.payload = author, seq, height, parents, payload
        raw = json.dumps([author, seq, height, parents, payload], sort_keys=True).encode()
        self.id = hashlib.sha256(raw).hexdigest()[:2 * HASH]

    def size(self):  # id + author/seq/height + parent hashes + payload
        return HASH + 16 + HASH * len(self.parents) + 32


class Cluster:
    """What the nodes share: event loop, transport, timing, delivery hook, counters."""

    def __init__(self, n, sim, net, accounts, fetch_after=0.0, rtx=200.0, hook=None, t_evict=None):
        self.sim, self.net, self.fetch_after, self.rtx, self.t_evict = sim, net, fetch_after, rtx, t_evict
        self.hook = hook or (lambda i, ev: None)  # hook(node index, event) on every delivery
        self.stats = defaultdict(int)
        self.stats.update(parents=[], attempts=[], fold_lag_h=[])
        self.nodes = [Node(i, n, self, accounts) for i in range(n)]

    def start(self, hb, offsets):
        """offsets[i] = (first advert, first compaction) delay; then every hb / 50 ms."""
        def every(dt, fn):
            fn()
            self.sim.at(dt, lambda: every(dt, fn))

        for nd, (adv, cmp) in zip(self.nodes, offsets):
            self.sim.at(adv, lambda nd=nd: every(hb, nd.advertise))
            self.sim.at(cmp, lambda nd=nd: every(50.0, nd.compact))


class Node:
    def __init__(self, i, n, cl, accounts):
        self.i, self.n, self.cl = i, n, cl
        self.store = {}                    # id -> event, every delivered event until stable
        self.delivered = set()             # ids ever delivered (recognises duplicates)
        self.pending = {}                  # id -> event waiting for parents
        self.waiting = defaultdict(list)   # missing parent id -> waiting child ids
        self.requested = {}                # missing id -> fetch attempts so far
        self.last_sync = -1e9              # time of this node's last sync request
        self.tips = {}                     # id -> height: the local frontier
        self.max_h = self.seq = 0
        self.known = [set() for _ in range(n)]  # known[j]: unstable ids j is known to hold
        self.ledger = Ledger(accounts)
        self.top = [0] * n                 # highest seq delivered from each author
        self.heard = [0.0] * n             # when each peer was last heard from
        self.epoch, self.out = 0, set()    # membership changes decided so far; who is evicted
        self.votes = {}                    # epoch -> {voter: vote event}
        self.my_vote = None                # out-set this node voted for in the current epoch
        self.pinned, self.served = set(), {}  # evicted peers sent a snapshot; when
        self.void = {}                     # author -> [[lo, hi, epoch]]: seqs lo < s < hi are no-ops

    # --- sending
    def send(self, j, kind, msg, size):
        cl = self.cl
        cl.net.send(lambda m, j=j: cl.nodes[j].on_msg(self.i, kind, m), msg, self.i, j, size, kind)

    def emit(self, payload):
        self.seq += 1
        parents = sorted(self.tips)
        ev = CausalEvent(self.i, self.seq, 1 + max(self.tips.values(), default=0), parents, payload)
        self.cl.stats["parents"].append(len(parents))
        self.deliver(ev)
        for j in range(self.n):
            if j != self.i:
                self.send(j, "event", ev, ev.size())

    def advertise(self):
        tips = list(self.tips)
        for j in range(self.n):
            if j != self.i:
                self.send(j, "frontier", tips, HASH * len(tips) + 8)
        self.check_members()

    # --- membership
    def check_members(self):
        """Vote out peers silent for longer than t_evict, if enough members remain to decide it."""
        if self.cl.t_evict is None or self.my_vote is not None or self.i in self.out:
            return
        t = self.cl.sim.t
        out = self.out | {j for j in range(self.n) if j != self.i and t - self.heard[j] > self.cl.t_evict}
        if out != self.out and self.n - len(out) >= quorum(self.n):
            self.vote(out)

    def vote(self, out):
        self.my_vote = set(out)
        self.emit({"op": "evict", "epoch": self.epoch, "out": [[j, self.top[j]] for j in sorted(out)]})

    def tally(self):
        """Apply each decided membership change in epoch order; second a peer asking back in."""
        while True:
            vs = self.votes.get(self.epoch, {})
            outs = {v: {j for j, _ in ev.payload["out"]} for v, ev in vs.items()}
            won = next((o for o in outs.values() if self.n - len(o) >= quorum(self.n)
                        and all(outs.get(j) == o for j in range(self.n) if j not in o)), None)
            if won is not None:
                self.decide(won, vs)
                continue
            back = next((v for v in sorted(vs) if v in self.out and outs[v] == self.out - {v}), None)
            if back is not None and self.my_vote is None and self.i not in self.out:
                self.vote(outs[back])
                continue
            return

    def decide(self, out, vs):
        for j in sorted(out - self.out):  # only what every voter had seen from j still counts
            cut = min(dict(vs[v].payload["out"])[j] for v in range(self.n) if v not in out)
            self.void.setdefault(j, []).append([cut, None, self.epoch])
            for eid, ent in list(self.ledger.live.items()):
                if ent[1] == j and self.store[eid].seq > cut:
                    self.ledger.void(eid)
        self.votes.pop(self.epoch, None)
        self.out, self.epoch, self.my_vote, self.pinned = set(out), self.epoch + 1, None, set()

    def is_void(self, ev):
        return any(lo < ev.seq and (hi is None or ev.seq < hi) for lo, hi, _ in self.void.get(ev.author, []))

    def serve(self, j):
        """Send an evicted peer this node's state to rejoin from; hold its events until it is back."""
        self.served[j] = self.cl.sim.t
        self.pinned.add(j)
        self.cl.stats["snapshots"] += 1
        snap = dict(epoch=self.epoch, out=sorted(self.out),
                    void={a: [list(g) for g in gs] for a, gs in self.void.items()},
                    base=dict(self.ledger.base), store=list(self.store.values()), delivered=sorted(self.delivered),
                    tips=dict(self.tips), max_h=self.max_h, top=list(self.top))
        size = sum(e.size() for e in snap["store"]) + HASH * len(snap["delivered"]) + 16 * len(snap["base"]) + 8
        self.send(j, "snapshot", snap, size)

    def on_snapshot(self, snap):
        """Evicted: replace local state with a member's, then vote this node back in."""
        if self.i not in snap["out"] or snap["epoch"] < self.epoch or (self.i in self.out and self.my_vote is not None):
            return
        self.cl.stats["installs"] += 1
        self.epoch, self.out = snap["epoch"], set(snap["out"])
        self.void = {a: [list(g) for g in gs] for a, gs in snap["void"].items()}
        self.ledger.base, self.ledger.live, self.store, self.votes = dict(snap["base"]), {}, {}, {}
        for ev in snap["store"]:
            self.store[ev.id] = ev
            self.ledger.add(ev)
            if self.is_void(ev):
                self.ledger.void(ev.id)
            if ev.payload["op"] == "evict":
                self.votes.setdefault(ev.payload["epoch"], {})[ev.author] = ev
        self.delivered, self.tips = set(snap["delivered"]), dict(snap["tips"])
        self.max_h, self.top = snap["max_h"], list(snap["top"])
        self.pending, self.waiting, self.requested = {}, defaultdict(list), {}
        self.known = [set() for _ in range(self.n)]
        self.my_vote, self.pinned, self.heard = None, set(), [self.cl.sim.t] * self.n
        self.vote(self.out - {self.i})

    # --- receiving
    def on_msg(self, src, kind, m):
        self.heard[src] = self.cl.sim.t
        if (src in self.out and src not in self.votes.get(self.epoch, {})
                and self.cl.sim.t - self.served.get(src, -1e9) >= self.cl.rtx):
            self.serve(src)  # evicted and not yet asking back in
        if kind in ("event", "fetch_reply"):
            self.on_event(m, src, kind)
        elif kind == "frontier":
            self.on_frontier(m, src)
        elif kind == "fetch":
            self.on_fetch(m, src)
        elif kind == "sync":
            self.on_sync(m, src)
        elif kind == "sync_reply":
            for ev in m:
                self.on_event(ev, src, kind)
        elif kind == "snapshot":
            self.on_snapshot(m)

    def on_event(self, ev, src, kind):
        if ev.id in self.delivered or ev.id in self.pending:
            self.cl.stats["dup_" + kind] += 1
            return
        if ev.id in self.requested:
            self.cl.stats["attempts"].append(self.requested.pop(ev.id))
        missing = [p for p in ev.parents if p not in self.delivered]
        if not missing:
            self.deliver(ev)
            return
        self.pending[ev.id] = ev
        for p in missing:
            self.waiting[p].append(ev.id)
            self.want(p, src)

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
        nxt = (target + 1) % self.n
        if nxt == self.i:
            nxt = (nxt + 1) % self.n
        self.cl.sim.at(self.cl.rtx, lambda: self.fetch(pid, nxt))

    def on_fetch(self, pid, src):
        ev = self.store.get(pid)
        if ev is not None:
            self.send(src, "fetch_reply", ev, ev.size())
        else:
            self.cl.stats["fetch_miss"] += 1

    def on_frontier(self, tips, src):
        if any(t not in self.delivered for t in tips):
            self.cl.sim.at(self.cl.fetch_after, lambda: self.sync(src, tips))
            return  # walk only once every advertised tip is delivered here
        known, stack = self.known[src], list(tips)
        while stack:
            x = stack.pop()
            if x in known or x not in self.ledger.live:  # already known, or already stable and folded
                continue
            known.add(x)
            stack.extend(self.store[x].parents)

    def sync(self, src, tips):
        if all(t in self.delivered for t in tips) or self.cl.sim.t - self.last_sync < self.cl.rtx:
            return  # gap closed, or this node synced recently (one sync per node per window)
        self.last_sync = self.cl.sim.t
        self.cl.stats["syncs"] += 1
        mine = list(self.tips)
        self.send(src, "sync", mine, HASH * len(mine) + 8)

    def on_sync(self, tips, src):
        """Reply with every stored event outside the closure of the requester's tips, by height."""
        have, stack = set(), [t for t in tips if t in self.store]
        while stack:
            x = stack.pop()
            if x in have:
                continue
            have.add(x)
            ev = self.store.get(x)
            if ev is not None:
                stack.extend(ev.parents)
        batch = sorted((e for e in self.store.values() if e.id not in have), key=lambda e: e.height)
        self.cl.stats["sync_events"] += len(batch)
        if batch:
            self.send(src, "sync_reply", batch, sum(e.size() for e in batch))

    def deliver(self, ev):
        work = [ev]
        while work:
            ev = work.pop()
            self.delivered.add(ev.id)
            self.store[ev.id] = ev
            for p in ev.parents:
                self.tips.pop(p, None)
            self.tips[ev.id] = ev.height
            self.max_h = max(self.max_h, ev.height)
            self.top[ev.author] = max(self.top[ev.author], ev.seq)
            self.ledger.add(ev)
            if ev.payload["op"] == "evict":
                self.votes.setdefault(ev.payload["epoch"], {})[ev.author] = ev
                for g in self.void.get(ev.author, []):  # its first vote after eviction: back in
                    if g[1] is None and ev.payload["epoch"] > g[2]:
                        g[1] = ev.seq
            if self.is_void(ev):
                self.ledger.void(ev.id)
            self.cl.hook(self.i, ev)
            for c in self.waiting.pop(ev.id, []):
                child = self.pending.get(c)
                if child is not None and all(q in self.delivered for q in child.parents):
                    work.append(self.pending.pop(c))
        self.tally()

    # --- housekeeping
    def compact(self):
        """Fold the longest stable canonical prefix; folded events leave the store."""
        out = (self.out if self.my_vote is None else self.out & self.my_vote) - self.pinned
        pending = [dict(v.payload["out"]) for v in self.votes.get(self.epoch, {}).values()]
        for ent in sorted(self.ledger.live.values()):
            eid = ent[2]
            ev = self.store[eid]
            # a pending vote that hasn't seen ev may still make it void
            if not is_stable(eid, self.known, self.i, out) or any(ev.seq > p.get(ev.author, ev.seq) for p in pending):
                break
            self.ledger.fold(eid)
            self.cl.stats["fold_lag_h"].append(self.max_h - ent[0])  # how far behind the frontier
            for k in self.known:
                k.discard(eid)
            del self.store[eid]

    def balances(self):
        return self.ledger.balances()

    def footprint(self):
        return dict(store=len(self.store), pending=len(self.pending), ledger=len(self.ledger.live),
                    known=sum(map(len, self.known)), delivered_ids=len(self.delivered))
