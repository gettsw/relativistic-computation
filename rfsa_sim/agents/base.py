"""RFSA agent: local state Q_k, vector clock, causal delivery, delta_Rel, thermal pruning."""
from __future__ import annotations

from typing import Callable

import numpy as np

from ..core.alexandrov import AlexandrovHorizon
from ..core.event import Event, staleness
from ..core.poset import CausalPoset
from ..core.thermo import ThermoParams, delta_sigma_max

INF_AGE = 2**62

# delta_Rel: (q, frozenset[Event]) -> (q', [payload, ...]); must be pure and terminating.
Delta = Callable[[object, frozenset], tuple]


class RFSAAgent:
    def __init__(self, agent_id: int, n: int, delta: Delta, q0, dmax: int = INF_AGE,
                 thermo: ThermoParams = ThermoParams()):
        self.id, self.n, self.delta, self.q = agent_id, n, delta, q0
        self.clock = np.zeros(n, dtype=np.int64)
        self.poset = CausalPoset()
        self.pending: list[Event] = []  # received, causal predecessors still missing
        self._held: set[str] = set()    # event_ids in pending
        self.dmax, self.thermo = dmax, thermo
        self.p = None                   # past horizon of A(p, q)
        self.buffered = 0               # arrivals that had to wait (reordering witnesses)

    @property
    def frontier_clock(self):
        """q: execution frontier, one tick past everything this agent has done."""
        q = self.clock.copy()
        q[self.id] += 1
        return q

    def horizon(self) -> AlexandrovHorizon:
        return AlexandrovHorizon(self.poset, self.p, self.frontier_clock)

    def _apply(self, e: Event) -> list[dict]:
        if not self.horizon().contains(e):
            return []
        self.q, outs = self.delta(self.q, frozenset({e}))
        return list(outs)

    def _emit(self, work: list[dict]) -> list[Event]:
        """Create local events for payloads (and cascaded delta outputs)."""
        sent = []
        while work:
            self.clock[self.id] += 1
            e = Event(self.id, self.clock, work.pop(0))
            self.poset.insert(e)
            sent.append(e)
            work += self._apply(e)
        return sent

    def emit(self, payload: dict) -> list[Event]:
        """Local action. Returns every event to broadcast to peers."""
        sent = self._emit([payload])
        self._prune()
        return sent

    def _deliverable(self, e: Event) -> bool:
        j, v = e.agent_id, e.vector_clock
        rest = np.arange(self.n) != j
        return v[j] == self.clock[j] + 1 and bool(np.all(v[rest] <= self.clock[rest]))

    def receive(self, e: Event) -> list[Event]:
        """Causal delivery: hold e until its predecessors arrive; returns events to broadcast."""
        if e.vector_clock[e.agent_id] <= self.clock[e.agent_id] or e.event_id in self._held:
            return []  # duplicate (delivered, or already waiting)
        self.pending.append(e)
        self._held.add(e.event_id)
        if not self._deliverable(e):
            self.buffered += 1
            return []  # clock unchanged, so nothing else can have become deliverable
        sent = []
        while (ready := next((p for p in self.pending if self._deliverable(p)), None)):
            self.pending.remove(ready)
            self._held.discard(ready.event_id)
            self.clock = np.maximum(self.clock, ready.vector_clock)
            self.poset.insert(ready)
            sent += self._emit(self._apply(ready))
        self._prune()
        return sent

    def _prune(self) -> list[Event]:
        return self.poset.prune(self.clock, self.dmax)

    def thermal_update(self, T: float, qdot: float, p_avail: float, rho: float | None = None) -> int:
        """Recompute dsigma_max^thermo from the thermal state and prune to it."""
        evs = list(self.poset)
        if rho is None:  # causal density: live events per logical step of retained history
            rho = len(evs) / max(1, 1 + max((staleness(self.clock, e) for e in evs), default=0))
        h = float(np.mean([e.entropy_bits for e in evs])) if evs else 1.0
        self.dmax = delta_sigma_max(T, qdot, p_avail, rho, h, self.thermo)
        self._prune()
        return self.dmax
