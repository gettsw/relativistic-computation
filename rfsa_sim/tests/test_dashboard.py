from rfsa_sim.dashboard import Engine


def test_dashboard_engine_converges_after_minority_cut_and_heal():
    e = Engine(n=5, seed=7, rate=40)
    e.set_net(5, 60, 0.1)
    e.step(6000)
    e.set_cut({3, 4})
    e.step(8000)
    assert e.samples[-1]["fin"] is None  # nothing can be final while two nodes are cut off
    e.set_cut(None)
    e.set_net(5, 5, 0.0)
    e.rate = 0
    e.step(10000)
    views, raft_ok = e.convergence()
    assert views == 1 and raft_ok
    assert all(o["fin"] is not None and o["raft_ok"] is not None for o in e.ops.values())
    assert all(not nd.store and not nd.pending for nd in e.cl.nodes)
    assert len({tuple(sorted(nd.ledger.base.items())) for nd in e.cl.nodes}) == 1
    assert 0 < e.cond_final and 0 <= e.reversals <= e.cond_final
