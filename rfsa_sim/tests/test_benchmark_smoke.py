import numpy as np

from rfsa_sim.benchmarks import metadata as md
from rfsa_sim.benchmarks.content_dag import dag_parents
from rfsa_sim.benchmarks.dag_transport import run_dag


def test_bloom_filter_has_no_false_negatives():
    from rfsa_sim.benchmarks.bloom import Bloom
    b = Bloom([f"e{i}" for i in range(500)], salt=3)
    assert all(f"e{i}" in b for i in range(500))
    assert sum(f"x{i}" in b for i in range(5000)) < 100  # ~1% target


def test_sync_bloom_removes_already_held_duplicates():
    work = workload(5, 300, 2000, seed=4)
    vc = run_rfsa(5, SCENARIOS["chaos"], work, 2000, 3000, seed=4, sync_after=150.0, sync_bloom=True)
    assert vc["ok"] and vc["lost"] == 0 and vc["dup_had"] == 0  # every held event filtered
    dag = run_dag(5, SCENARIOS["chaos"], work, 2000, 3000, seed=4, fetch_after=150.0, sync_bloom=True)
    assert dag["ok"] and dag["lost"] == 0


def test_vector_clock_anti_entropy_recovers_pull_only():
    work = workload(5, 200, 2000, seed=4)
    healed = run_rfsa(5, CALM, work, 2000, 3000, seed=4, partition=(500, 1500), sync_after=150.0)
    assert healed["ok"] and healed["lost"] == 0 and healed["syncs"] > 0
    lossy = run_rfsa(5, SCENARIOS["chaos"], work, 2000, 3000, seed=4, sync_after=150.0)
    assert lossy["ok"] and lossy["lost"] == 0  # no retransmit timer: sync alone repairs losses
    assert lossy["mem"]["outbox"] == 0


def test_dag_transport_converges_and_age_pruning_blocks_stability():
    work = workload(5, 200, 2000, seed=4)
    healed = run_dag(5, CALM, work, 2000, 3000, seed=4, partition=(500, 1500), fetch_after=150.0)
    assert healed["ok"] and healed["lost"] == 0 and healed["unstable_end"] == 0  # all folded
    lossy = run_dag(5, SCENARIOS["chaos"], work, 2000, 3000, seed=4, fetch_after=150.0)
    assert lossy["ok"] and lossy["lost"] == 0
    pruned = run_dag(5, SCENARIOS["chaos"], work, 2000, 3000, seed=4, fetch_after=150.0, dmax_h=3)
    assert pruned["ok"]                                                # still converges...
    assert pruned["walk_hit_pruned"] > 0 and pruned["unstable_end"] > 0  # ...but never compacts


def test_dag_parents_are_the_frontier_tips():
    # a: e1=[1,0,0], e4=[2,0,0]; b hears e1 then e2=[1,1,0]; c hears both then e3=[1,1,1]
    clocks = {(0, 1): np.array([1, 0, 0]), (0, 2): np.array([2, 0, 0]), (1, 1): np.array([1, 1, 0])}
    assert dag_parents(np.array([1, 1, 0]), 1, clocks) == [(0, 1)]   # e2 -> e1
    assert dag_parents(np.array([1, 1, 1]), 2, clocks) == [(1, 1)]   # e3 -> e2 only (e1 is implied)
    assert dag_parents(np.array([3, 1, 0]), 0, clocks) == [(0, 2), (1, 1)]  # merge of two branches
from rfsa_sim.benchmarks.jitter_test import CALM, SCENARIOS, run_raft, run_rfsa, workload


def test_metadata_accounting_matches_formula():
    m = md.measure(5, duration=1000.0, heal=1000.0)
    model = md.rfsa_model_B_node_s(5)
    assert 0.8 * model < m["dense_B_node_s"] < 1.1 * model  # tap sees every clock the formula counts
    assert 0 < m["delta_B_node_s"] < m["dense_B_node_s"]
    assert md.SPARSE * md.DVV_ENTRIES / md.DENSE == 6        # dense clocks lose to DVV beyond n = 6


def test_partition_heal_converges_to_oracle_and_admission_bounds_memory():
    n, work = 6, workload(6, 200, 4000, seed=2)
    r = run_rfsa(n, CALM, work, 4000, 3000, seed=2, track=True, partition=(1000, 3000))
    assert r["ok"] and r["oracle_ok"] and r["lost"] == 0  # no silent divergence after the merge
    assert r["_net"].blocked > 0                          # the partition really cut links
    raft = run_raft(n, CALM, work, 4000, 3000, seed=2, retries=100, partition=(1000, 3000))
    assert raft["ok"] and raft["lost"] == 0
    flood = dict(base=5.0, jitter=50.0, loss=0.4)
    free = run_rfsa(5, flood, workload(5, 500, 3000, 1), 3000, 3000, 1)
    capped = run_rfsa(5, flood, workload(5, 500, 3000, 1), 3000, 3000, 1, admission=300)
    assert capped["rejected"] > 0 and capped["ok"]
    assert capped["mem"]["total"] < free["mem"]["total"]


def test_both_systems_stay_correct_under_chaos():
    n, work = 5, workload(5, 300, 1000, seed=3)
    rfsa = run_rfsa(n, SCENARIOS["chaos"], work, 1000, 4000, seed=3)
    raft = run_raft(n, SCENARIOS["chaos"], work, 1000, 4000, seed=3)
    assert rfsa["ok"] and rfsa["lost"] == 0   # every op on every node, identical balances
    assert raft["ok"]                         # committed log prefixes agree across nodes
    assert rfsa["peak_mem"] < 5 * len(work)   # drains, does not retain the whole history
