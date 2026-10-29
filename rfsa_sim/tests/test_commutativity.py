import pytest

from rfsa_sim.agents.base import RFSAAgent
from rfsa_sim.agents.router import Router
from rfsa_sim.sim.network import Network
from rfsa_sim.sim.runner import Runner

N = 5  # agents 0-3 act; agent 4 only observes


def commutative(q, evs):  # addition + set union
    return {"sum": q["sum"] + sum(e.payload["v"] for e in evs),
            "seen": q["seen"] | {e.event_id for e in evs}}, []


def order_dependent(q, evs):  # q*2 + v: concurrent events don't commute
    return q * 2 + sum(e.payload["v"] for e in evs), []


def simulate(delta, q0, seed):
    agents = [RFSAAgent(i, N, delta, q0) for i in range(N)]
    emitted = []

    def policy(a, step, rng):
        if a.id < 4 and rng.random() < 0.4:
            emitted.append(rng.randint(1, 9))
            return {"v": emitted[-1]}

    r = Runner(agents, Network(latency=0.5, jitter=3.0, seed=seed), policy, seed=seed)
    r.run(60)
    r.drain()
    return agents, emitted


@pytest.mark.parametrize("seed", range(8))
def test_commutative_delta_converges_under_reordering(seed):
    agents, emitted = simulate(commutative, {"sum": 0, "seen": frozenset()}, seed)
    assert sum(a.buffered for a in agents) > 0, "network never reordered causally related events"
    assert all(not a.pending for a in agents)
    assert all(a.q == agents[0].q for a in agents)
    assert agents[0].q["sum"] == sum(emitted) and len(agents[0].q["seen"]) == len(emitted)


def test_validator_flags_noncommutative_delta_and_states_diverge():
    a, b = (RFSAAgent(i, 2, order_dependent, 0) for i in range(2))
    e1, e2 = a.emit({"v": 1})[0], b.emit({"v": 2})[0]
    assert not Router.check_commutativity(order_dependent, 0, e1, e2)
    assert Router.audit(order_dependent, 0, [e1, e2]) == [(e1, e2)]
    assert Router.audit(commutative, {"sum": 0, "seen": frozenset()}, [e1, e2]) == []
    with pytest.raises(ValueError):
        Router.check_commutativity(order_dependent, 0, e1, e1)

    finals = [{a.q for a in simulate(order_dependent, 0, s)[0]} for s in range(8)]
    assert any(len(f) > 1 for f in finals)
