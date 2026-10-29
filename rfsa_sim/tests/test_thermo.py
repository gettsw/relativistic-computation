import math

import pytest

from rfsa_sim.agents.base import RFSAAgent
from rfsa_sim.core.thermo import KB, delta_sigma_max, erase_work

NORMAL = (300.0, 5.0, 5.0)    # T, Qdot, P_avail
STRESS = (420.0, 1e-3, 1e-3)  # hot junction, almost no dissipation


def noop(q, evs):
    return q, []


def test_landauer_erasure_work():
    assert erase_work(300, 8) == pytest.approx(KB * 300 * math.log(2) * 8)


def test_cutoff_shrinks_with_heat_and_density():
    base = delta_sigma_max(*NORMAL, rho=1, h_bits=25)
    assert base > delta_sigma_max(399, 5, 5, rho=1, h_bits=25) > 1
    assert delta_sigma_max(*STRESS, rho=1, h_bits=25) == 1
    assert delta_sigma_max(*NORMAL, rho=1e6, h_bits=25) == 1  # rho >> 0 -> aggressive


def test_thermal_stress_collapses_cutoff_and_bounds_memory():
    a0, a1, a2 = (RFSAAgent(i, 3, noop, 0) for i in range(3))

    def pump(rounds, env):  # one event per agent per round; a0 hears both peers
        peak = 0
        for r in range(rounds):
            for src in (a1, a2, a0):
                for e in src.emit({"x": r}):
                    if src is not a0:
                        a0.receive(e)
                a0.thermal_update(*env)
                peak = max(peak, len(a0.poset))
        return peak

    pump(100, NORMAL)
    assert a0.dmax > 100 and len(a0.poset) == 300  # cool: full history retained

    peak = pump(500, STRESS)
    assert a0.dmax == 1
    assert peak <= 3 * (1 + 1)  # n * (dmax + 1), however long the stress lasts
    assert a0.poset.dark >= 290

    pump(1, NORMAL)  # cooling restores the cutoff
    assert a0.dmax > 100
