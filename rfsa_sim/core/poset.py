"""Local causal set C = (C, <) with Hasse diagram, antichain and dark-matter pruning."""
from __future__ import annotations

from .event import Event, is_causally_prior, staleness


class CausalPoset:
    # ponytail: Hasse/frontier are O(n^2) recomputed on demand; fine because pruning
    # bounds n. Maintain incremental cover sets if n gets large.
    def __init__(self):
        self._ev: dict[str, Event] = {}
        self.dark = 0  # events pruned into the Dark Matter Regime so far

    def insert(self, e: Event) -> bool:
        if e.event_id in self._ev:
            return False
        self._ev[e.event_id] = e
        return True

    def __len__(self):
        return len(self._ev)

    def __iter__(self):
        return iter(list(self._ev.values()))

    def __contains__(self, e: Event):
        return e.event_id in self._ev

    def hasse_edges(self) -> list[tuple[Event, Event]]:
        """Cover relations (lo, hi): lo < hi with nothing strictly between."""
        evs, edges = list(self), []
        for hi in evs:
            below = [lo for lo in evs if is_causally_prior(lo, hi)]
            edges += [(lo, hi) for lo in below
                      if not any(is_causally_prior(lo, m) for m in below)]
        return edges

    def frontier(self) -> list[Event]:
        """Maximal elements: a maximal antichain of mutually concurrent events."""
        evs = list(self)
        return [e for e in evs if not any(is_causally_prior(e, f) for f in evs)]

    def prune(self, clock, dmax: int) -> list[Event]:
        """Drop events with dsigma > dmax; they become dark matter (zero local weight)."""
        gone = [e for e in self if staleness(clock, e) > dmax]
        for e in gone:
            del self._ev[e.event_id]
        self.dark += len(gone)
        return gone
