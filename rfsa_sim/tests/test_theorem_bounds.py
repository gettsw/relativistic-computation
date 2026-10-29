"""Scale, complexity and contraction checks. Slow: ~N_GLOBAL * n message deliveries.

THEOREM_N_GLOBAL=5000 pytest rfsa_sim/tests/test_theorem_bounds.py   # quick pass
"""
import itertools
import os
import time

import numpy as np
import pytest

from rfsa_sim.agents.base import RFSAAgent
from rfsa_sim.agents.router import Router
from rfsa_sim.core.event import Event, is_causally_prior, is_concurrent
from rfsa_sim.core.poset import CausalPoset
from rfsa_sim.sim.network import Network

N_GLOBAL = int(os.environ.get("THEOREM_N_GLOBAL", 50_000))


def add(q, evs):
    return q + len(evs), []


# --- 1. local size is independent of global history --------------------------------------
@pytest.mark.parametrize("n", [5, 10, 20])
def test_global_vs_local_size(n):
    dmax = 3
    agents = [RFSAAgent(i, n, add, 0, dmax=dmax) for i in range(n)]
    net = Network(latency=0.5, jitter=2.0, seed=n)
    router, rng = Router(agents, net), np.random.default_rng(n)
    emitted = peak = peak_width = 0
    now = 0.0
    while emitted < N_GLOBAL:
        now += 1.0
        for a, go in zip(agents, rng.random(n) < 0.25):
            if not go:
                continue
            sent = a.emit({})
            emitted += len(sent)
            router.broadcast(a.id, sent, now)
        router.deliver_until(now)
        for a in agents:  # every agent, every tick
            assert len(a.poset) <= n * (a.dmax + 1)
            peak = max(peak, len(a.poset))
        if int(now) % 100 == 0:  # frontier is the true antichain: at most one event per origin
            peak_width = max(peak_width, *(len(a.poset.frontier()) for a in agents))
    router.deliver_until()
    assert emitted >= N_GLOBAL
    assert peak_width <= n and peak <= n * (dmax + 1)
    for a in agents:
        assert not a.pending and a.q == emitted  # all agents converged on every event
        assert a.poset.dark + len(a.poset) == emitted  # everything else is dark matter
        assert a.poset.dark >= emitted - n * (dmax + 1)


# --- 2. cost of the local-horizon primitives vs local size --------------------------------
def antichain(m):
    """m mutually concurrent events (clocks [i, m-i]): worst case for every O(m^2) scan."""
    p = CausalPoset()
    for i in range(m):
        p.insert(Event(i % 2, np.array([i, m - i]), {}, str(i), 0.0))
    return p


def best_time(f, reps=3):
    ts = []
    for _ in range(reps):
        t = time.perf_counter()
        f()
        ts.append(time.perf_counter() - t)
    return min(ts)


def r2(y, yhat):
    return 1 - np.sum((y - yhat) ** 2) / np.sum((y - y.mean()) ** 2)


@pytest.mark.parametrize("name,op", [
    ("frontier", lambda p: p.frontier()),
    ("hasse_edges", lambda p: p.hasse_edges()),
    ("pairwise_vc_compare", lambda p: [is_concurrent(a, b)
                                       for a, b in itertools.combinations(list(p), 2)]),
])
def test_complexity_scaling(name, op):
    ms = np.array([20, 40, 80, 120, 160, 240, 320])
    ts = np.array([best_time(lambda: op(antichain(int(m)))) for m in ms])
    quad = np.polyval(np.polyfit(ms, ts, 2), ms)
    b, a = np.polyfit(ms, np.log(ts), 1)  # exponential model: t = e^a * e^(b m)
    expo = np.exp(a + b * ms)
    slope = np.polyfit(np.log(ms), np.log(ts), 1)[0]  # power-law exponent
    r2_quad, r2_exp = r2(ts, quad), r2(ts, expo)
    print(f"{name}: R2 quadratic={r2_quad:.4f} exponential={r2_exp:.4f} power-law exponent={slope:.2f}")
    # the slope is what catches a regression (a cubic still fits a quadratic with R2 > 0.99);
    # R2 only rules out a non-polynomial shape, and a busy machine can push it to ~0.98
    assert r2_quad >= 0.95 and r2_quad > r2_exp
    assert 1.6 <= slope <= 2.4


# --- 3. thermal spike contracts a bloated antichain ---------------------------------------
def v(n, target):
    return 0.5 * max(0, n - target) ** 2


@pytest.mark.parametrize("decay", [0.0, 0.25])  # Qdot multiplier per epoch: 0 = sharp spike
def test_lyapunov_contraction(decay):
    n = 8
    agents = [RFSAAgent(i, n, add, 0) for i in range(n)]
    nominal = (300.0, 5.0, 5.0)

    def epoch(env):
        for a in agents:
            for e in a.emit({}):
                for b in agents:
                    if b is not a:
                        b.receive(e)
        out = []
        for a in agents:
            before = len(a.poset)
            a.thermal_update(*env)
            out.append((before, len(a.poset), n * (a.dmax + 1)))  # N before/after, threshold
        return out

    for _ in range(150):
        epoch(nominal)
    assert all(len(a.poset) > 10 * n * 2 for a in agents)  # bloated

    qdot, contracting = 5.0, 0
    for k in range(12):
        qdot = 1e-3 if decay == 0 else max(1e-3, qdot * decay)
        for before, after, target in epoch((300.0, qdot, 5.0)):
            if before > target:  # N > N_target: the pruning operator must strictly reduce V
                contracting += 1
                assert v(after, target) < v(before, target)
            assert after <= target  # and lands inside the thermodynamic bound
    assert contracting >= n * (1 if decay == 0 else 2)  # ramp: contraction spans >= 2 epochs
    assert all(a.q == agents[0].q for a in agents)  # contraction corrupted nothing
