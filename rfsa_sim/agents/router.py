"""Message router + commutativity (Causal Permutation Invariance) validator."""
from __future__ import annotations

import copy
import math
from itertools import combinations

from ..core.event import Event, is_concurrent


class Router:
    def __init__(self, agents, network):
        assert all(a.id == i for i, a in enumerate(agents)), "agents[i].id must equal i"
        self.agents, self.net = agents, network

    def broadcast(self, src: int, events: list[Event], now: float) -> None:
        for e in events:
            for a in self.agents:
                if a.id != src:
                    self.net.send(now, a.id, e)

    def deliver_until(self, t: float = math.inf) -> None:
        """Deliver every message due by t; replies sent during delivery are routed too."""
        while len(self.net) and self.net.next_time() <= t:
            now, dst, e = self.net.pop()
            self.broadcast(dst, self.agents[dst].receive(e), now)

    @staticmethod
    def check_commutativity(delta, q, ei: Event, ej: Event) -> bool:
        """delta(delta(q,{ei}),{ej}) == delta(delta(q,{ej}),{ei}) for concurrent ei || ej."""
        if not is_concurrent(ei, ej):
            raise ValueError("commutativity is only required for concurrent events")

        def step(s, e):
            return delta(copy.deepcopy(s), frozenset({e}))[0]

        return step(step(q, ei), ej) == step(step(q, ej), ei)

    @classmethod
    def audit(cls, delta, q, events) -> list[tuple[Event, Event]]:
        """Concurrent pairs among events that violate commutativity from state q."""
        return [(a, b) for a, b in combinations(events, 2)
                if is_concurrent(a, b) and not cls.check_commutativity(delta, q, a, b)]
