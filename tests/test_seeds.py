from mccampaign.seeds import derive_seed, first_event


def test_seeds_unique_and_stable():
    seeds = {derive_seed(7, j, s) for j in range(1, 501) for s in range(4)}
    assert len(seeds) == 2000 and derive_seed(7, 3, 1) == derive_seed(7, 3, 1)
    assert all(1 <= x <= 900_000_000 for x in seeds)


def test_first_event_ranges_do_not_overlap():
    assert first_event(1) == 1_000_001 and first_event(2) - first_event(1) == 1_000_000
