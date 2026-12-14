"""Discrete-event loop and lossy network, shared by every transport and baseline."""
from __future__ import annotations

import heapq
import itertools
from collections import Counter

CAP = 500.0  # ms, upper bound on one message's delay


class Sim:
    """Simulated milliseconds; ties run in scheduling order."""

    def __init__(self):
        self.t, self._q, self._n = 0.0, [], itertools.count()

    def at(self, dt, fn):
        heapq.heappush(self._q, (self.t + dt, next(self._n), fn))

    def run(self, until):
        while self._q and self._q[0][0] <= until:
            self.t, _, fn = heapq.heappop(self._q)
            fn()
        self.t = until


class Transport:
    """Base delay + exponential jitter (capped at CAP), independent loss.
    cut(src, dst) -> True blocks a link (partition); regions adds `wan` ms between regions."""

    def __init__(self, sim, rng, base, jitter, loss, regions=None, wan=70.0):
        self.sim, self.rng, self.regions, self.wan = sim, rng, regions, wan
        self.set(base, jitter, loss)
        self.sent = self.dropped = self.blocked = self.bytes = 0
        self.kinds, self.series = Counter(), Counter()  # per message kind; msgs per 100 ms bucket
        self.kind_bytes = Counter()
        self.cut = None
        self.tap = None  # tap(msg, src, dst, kind): sees every send, for external accounting

    def set(self, base, jitter, loss):
        self.base, self.jitter, self.loss = base, jitter, loss

    def send(self, deliver, msg, src=None, dst=None, size=0, kind="msg"):
        if self.tap:
            self.tap(msg, src, dst, kind)
        self.sent += 1
        self.bytes += size
        self.kinds[kind] += 1
        self.kind_bytes[kind] += size
        self.series[int(self.sim.t // 100)] += 1
        if self.cut and self.cut(src, dst):
            self.blocked += 1
            return
        if self.rng.random() < self.loss:
            self.dropped += 1
            return
        d = min(self.base + (self.rng.expovariate(1 / self.jitter) if self.jitter else 0.0), CAP)
        if self.regions and src % self.regions != dst % self.regions:
            d += self.wan
        self.sim.at(d, lambda: deliver(msg))
