from rfsa_sim.benchmarks.clock_chaos import Clock, check, run_all
from rfsa_sim.core.transport import Sim


def test_clock_drifts_freezes_and_defers_while_paused():
    sim, ran = Sim(), []
    c = Clock(sim)
    c.set_rate(0.5)                        # half speed: 100 local ms take 200 real ms
    c.at(100.0, lambda: ran.append(("timer", sim.t, c.t)))
    sim.at(50.0, lambda: c.pause(100.0, frozen=True))
    sim.at(60.0, lambda: c.run(lambda: ran.append(("msg", sim.t, c.t))))  # arrives mid-pause
    sim.run(1000.0)
    assert ran == [("msg", 150.0, 25.0), ("timer", 200.0, 50.0)]  # deferred to the resume, clock frozen
    assert c.t == 0.5 * (1000 - 100)       # the frozen 100 real ms never reached the clock


def test_clock_faults_break_only_lease_reads_and_only_past_their_margin():
    faults = ["healthy", "drift 200ms/min slow", "isolated 2s, 50% slow", "paused 5s, clock frozen"]
    rows = run_all(faults, duration=6000.0)
    assert check(rows) == []
    by = {(r["net"], r["fault"], r["system"]): r for r in rows}
    assert by["calm", "isolated 2s, 50% slow", "raft-lease"]["stale"] > 0  # the hazard is visible
    assert all(r["stale"] == 0 for r in rows if r["system"] == "raft-index")
