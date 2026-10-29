"""Asynchronous transport: latency + exponential jitter => arbitrary reordering."""
from __future__ import annotations

import heapq
import itertools
import math
import random


class Network:
    def __init__(self, latency: float = 1.0, jitter: float = 1.0, seed: int = 0):
        self.latency, self.jitter = latency, jitter
        self.rng = random.Random(seed)
        self._q: list = []
        self._seq = itertools.count()  # tiebreak; Events aren't orderable

    def send(self, now: float, dst: int, event) -> None:
        delay = self.latency + (self.rng.expovariate(1 / self.jitter) if self.jitter else 0.0)
        heapq.heappush(self._q, (now + delay, next(self._seq), dst, event))

    def next_time(self) -> float:
        return self._q[0][0] if self._q else math.inf

    def pop(self):
        t, _, dst, e = heapq.heappop(self._q)
        return t, dst, e

    def __len__(self):
        return len(self._q)
