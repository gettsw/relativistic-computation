from rfsa_sim.contract import check


def test_reference_matches_frozen_contract():
    assert check() == []  # any diff is a behaviour change: regenerate only if it was intended
