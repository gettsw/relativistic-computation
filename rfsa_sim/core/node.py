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
"""
from __future__ import annotations

import hashlib
import json
from collections import defaultdict

from .ledger import Ledger
from .prune import is_stable

HASH = 16  # bytes per event id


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

    def __init__(self, n, sim, net, accounts, fetch_after=0.0, rtx=200.0, hook=None):
        self.sim, self.net, self.fetch_after, self.rtx = sim, net, fetch_after, rtx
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

    # --- receiving
    def on_msg(self, src, kind, m):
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
            self.ledger.add(ev)
            self.cl.hook(self.i, ev)
            for c in self.waiting.pop(ev.id, []):
                child = self.pending.get(c)
                if child is not None and all(q in self.delivered for q in child.parents):
                    work.append(self.pending.pop(c))

    # --- housekeeping
    def compact(self):
        """Fold the longest stable canonical prefix; folded events leave the store."""
        for ent in sorted(self.ledger.live.values()):
            eid = ent[2]
            if not is_stable(eid, self.known, self.i):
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
