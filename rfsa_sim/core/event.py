"""Causal events (Def. 1) and vector-clock order."""
from __future__ import annotations

import json
import math
import uuid
from collections import Counter
from dataclasses import dataclass, field

import numpy as np


def payload_entropy(payload) -> float:
    """Shannon entropy (bits) of the canonical JSON bytes: n_bytes * H_per_byte."""
    b = json.dumps(payload, sort_keys=True, default=repr).encode()
    n = len(b)
    return -sum(c * math.log2(c / n) for c in Counter(b).values()) if n else 0.0


@dataclass(frozen=True, eq=False)
class Event:
    agent_id: int
    vector_clock: np.ndarray
    payload: dict = field(default_factory=dict)
    event_id: str = field(default_factory=lambda: uuid.uuid4().hex)
    entropy_bits: float | None = None  # derived from payload when omitted

    def __post_init__(self):
        vc = np.array(self.vector_clock, dtype=np.int64)  # private immutable copy
        vc.flags.writeable = False
        object.__setattr__(self, "vector_clock", vc)
        if self.entropy_bits is None:
            object.__setattr__(self, "entropy_bits", payload_entropy(self.payload))

    def __eq__(self, other):
        return isinstance(other, Event) and self.event_id == other.event_id

    def __hash__(self):
        return hash(self.event_id)


def vc_lt(a, b) -> bool:
    """a < b  <=>  a <= b componentwise and a != b."""
    return bool(np.all(a <= b) and np.any(a < b))


def is_causally_prior(e1: Event, e2: Event) -> bool:
    return vc_lt(e1.vector_clock, e2.vector_clock)


def is_concurrent(e1: Event, e2: Event) -> bool:
    """e1 || e2: distinct and neither precedes the other."""
    return e1 != e2 and not is_causally_prior(e1, e2) and not is_causally_prior(e2, e1)


def staleness(clock, e: Event) -> int:
    """Interval age: dsigma = V_k[j] - V_j[j], later events from j that k has seen.

    Deviates from Def. 4 (V_k[k] - V_j[j]), identical for k's own events. The literal form
    goes negative when peer j's clock runs ahead of k's, so j's events never age and memory
    is unbounded; this form keeps at most dmax+1 events per origin.
    """
    return int(clock[e.agent_id]) - int(e.vector_clock[e.agent_id])
