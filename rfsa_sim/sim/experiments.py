"""Divergence of a deliberately non-commutative operator vs network jitter."""
from __future__ import annotations

import itertools
import statistics

from ..agents.base import RFSAAgent
from ..core.event import is_concurrent
from .network import Network
from .runner import Runner


def last_writer_wins(q, evs):  # non-commutative: result depends on application order
    return next(iter(evs)).payload["v"], []


def divergence(jitter: float, seed: int, n: int = 4, steps: int = 60, p: float = 0.4):
    """-> (fraction of event pairs that are concurrent, fraction of agent pairs in disagreement)."""
    agents = [RFSAAgent(i, n, last_writer_wins, 0) for i in range(n)]
    policy = lambda a, s, rng: {"v": rng.randint(1, 10**6)} if rng.random() < p else None
    r = Runner(agents, Network(0.5, jitter, seed), policy, seed=seed)
    r.run(steps)
    r.drain()
    evs = {e for a in agents for e in a.poset}  # dmax=inf: nothing pruned
    pairs = list(itertools.combinations(evs, 2))
    conc = sum(is_concurrent(a, b) for a, b in pairs) / max(1, len(pairs))
    dis = sum(x.q != y.q for x, y in itertools.combinations(agents, 2)) / (n * (n - 1) / 2)
    return conc, dis


def sweep(jitters=(0, 0.5, 2, 8, 32), seeds=range(10)):
    rows = []
    for j in jitters:
        res = [divergence(j, s) for s in seeds]
        rows.append(dict(jitter=j, concurrent=statistics.mean(r[0] for r in res),
                         disagree=statistics.mean(r[1] for r in res)))
    return rows


if __name__ == "__main__":
    for row in sweep():
        print(row)
