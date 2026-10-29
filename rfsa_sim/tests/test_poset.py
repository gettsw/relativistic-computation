import numpy as np

from rfsa_sim.agents.base import RFSAAgent
from rfsa_sim.core.alexandrov import AlexandrovHorizon
from rfsa_sim.core.event import is_causally_prior, is_concurrent
from rfsa_sim.core.poset import CausalPoset


def noop(q, evs):
    return q, []


def agents(n):
    return [RFSAAgent(i, n, noop, 0) for i in range(n)]


def chain():
    """e1(a) -> e2(b) -> e3(c); e4(a) after e1 but concurrent with e2, e3."""
    a, b, c = agents(3)
    e1 = a.emit({"k": 1})[0]
    e4 = a.emit({"k": 4})[0]
    b.receive(e1)
    e2 = b.emit({"k": 2})[0]
    c.receive(e2)  # arrives before its predecessor e1 -> must be held back
    assert c.buffered == 1 and not c.poset
    c.receive(e1)
    e3 = c.emit({"k": 3})[0]
    return e1, e2, e3, e4


def test_independent_streams_are_spacelike():
    a, b = agents(2)
    ea = [a.emit({"i": i})[0] for i in range(3)]
    eb = [b.emit({"i": i})[0] for i in range(3)]
    assert all(is_concurrent(x, y) for x in ea for y in eb)
    assert all(is_causally_prior(ea[i], ea[j]) for i in range(3) for j in range(i + 1, 3))
    assert not is_concurrent(ea[0], ea[0])


def test_hasse_diagram_is_transitive_reduction_of_order():
    evs = chain()
    e1, e2, e3, e4 = evs
    assert is_causally_prior(e1, e2) and is_causally_prior(e2, e3) and is_causally_prior(e1, e3)
    p = CausalPoset()
    for e in evs:
        p.insert(e)
    edges = p.hasse_edges()
    assert (e1, e3) not in edges  # implied by transitivity, not a cover
    succ = {}
    for lo, hi in edges:
        succ.setdefault(lo, []).append(hi)

    def reach(e):
        seen, stack = set(), [e]
        while stack:
            for n in succ.get(stack.pop(), []):
                if n not in seen:
                    seen.add(n)
                    stack.append(n)
        return seen

    for x in evs:  # transitive closure of Hasse edges == vector-clock order
        for y in evs:
            assert (y in reach(x)) == is_causally_prior(x, y)


def test_frontier_is_antichain_and_prune_makes_dark_matter():
    e1, e2, e3, e4 = chain()
    p = CausalPoset()
    for e in (e1, e2, e3, e4):
        assert p.insert(e)
    assert not p.insert(e1)  # duplicate
    assert set(p.frontier()) == {e3, e4} and is_concurrent(e3, e4)
    # observer has seen a's e4 after e1: dsigma = V_k[j] - V_j[j] -> e1=1, others 0
    gone = p.prune(np.array([2, 1, 1]), dmax=0)
    assert gone == [e1] and p.dark == 1 and set(p) == {e2, e3, e4}


def test_alexandrov_diamond_is_strict_open_interval():
    e1, e2, e3, e4 = chain()
    p = CausalPoset()
    for e in (e1, e2, e3, e4):
        p.insert(e)
    h = AlexandrovHorizon(p, e1.vector_clock, e3.vector_clock)
    assert h.events() == [e2]  # excludes endpoints and the concurrent e4
    assert AlexandrovHorizon(p, None, e3.vector_clock).events() == [e1, e2]
