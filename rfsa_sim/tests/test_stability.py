"""Empirical Lyapunov check of the thermal cutoff, and divergence-vs-asynchrony sweep."""
from rfsa_sim.agents.base import RFSAAgent
from rfsa_sim.sim.experiments import sweep
from rfsa_sim.sim.network import Network
from rfsa_sim.sim.runner import Runner

N_AGENTS, N_TARGET = 4, 4 * (1 + 1)  # N_target = agents * (dmax=1 + 1)
STRESS = lambda s: 40 <= s < 100 or 140 <= s < 170


def add(q, evs):
    return q + sum(e.payload["v"] for e in evs), []


def stressed_run(seed):
    agents = [RFSAAgent(i, N_AGENTS, add, 0) for i in range(N_AGENTS)]
    load = lambda a, s, rng: {"v": 1} if rng.random() < (0.9 if s % 50 < 25 else 0.3) else None
    env = lambda a, s: (430.0, 1e-3, 1e-3) if STRESS(s) else (300.0, 5.0, 5.0)
    r = Runner(agents, Network(0.5, 3.0, seed), load, env, seed)
    r.run(200)
    r.drain()
    return r, agents


def test_pruning_is_a_contraction_and_does_not_corrupt_state():
    V = lambda n: 0.5 * max(0, n - N_TARGET) ** 2  # one-sided: distance to the safe set N <= N_target
    entered = 0
    for seed in range(5):
        r, agents = stressed_run(seed)
        assert all(not a.pending for a in agents)             # no deadlock
        assert all(a.q == agents[0].q for a in agents)        # no state corruption
        for a in agents:
            N = [row["events"] for row in r.log if row["agent"] == a.id]
            for t in range(len(N) - 1):                       # t+1 is step t+2
                if STRESS(t + 2) and N[t] > N_TARGET:
                    entered += 1
                    assert V(N[t + 1]) < V(N[t])              # dV < 0 while N > N_target
        stressed = [row["events"] for row in r.log if STRESS(row["step"])]
        assert max(stressed) <= N_TARGET                      # strictly bounded under stress
    assert entered > 0  # the test actually exercised the N > N_target regime


def test_divergence_grows_with_asynchrony():
    rows = sweep(jitters=(0, 2, 32), seeds=range(8))
    assert rows[0]["concurrent"] < rows[-1]["concurrent"]
    assert rows[0]["disagree"] > 0  # non-commutativity already bites at zero jitter
