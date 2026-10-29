"""Subjective horizon: Alexandrov set A(p, q) = I+(p) ∩ I-(q) = {x | p < x < q}."""
from __future__ import annotations

from .event import Event, staleness, vc_lt
from .poset import CausalPoset


class AlexandrovHorizon:
    """p, q are vector clocks (past horizon, execution frontier); None = unbounded."""

    def __init__(self, poset: CausalPoset, p=None, q=None):
        self.poset, self.p, self.q = poset, p, q

    def contains(self, e: Event) -> bool:
        v = e.vector_clock  # strict on both ends
        return (self.p is None or vc_lt(self.p, v)) and (self.q is None or vc_lt(v, self.q))

    def events(self, clock=None, dmax: int | None = None) -> list[Event]:
        """Active events in the diamond; with clock+dmax also applies the PTTL cutoff."""
        return [e for e in self.poset if self.contains(e)
                and (dmax is None or staleness(clock, e) <= dmax)]
