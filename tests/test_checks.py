from unittest import mock

import awkward as ak
import numpy as np
import pytest

from mccampaign import activities
from mccampaign.catalog import Catalog
from mccampaign.checks import campaign_checks, field_stats, job_checks, read_fields
from mccampaign.config import Settings, load_settings
from mccampaign.recipe import load_recipe
from mccampaign.runner import FakeRunner, StepRequest
from mccampaign.seeds import derive_seed, first_event
from mccampaign.storage import Storage

EVENTS = 200
CAMPAIGN = "c"


@pytest.fixture
def setup(tmp_path, monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "0")
    catalog = Catalog(f"sqlite:///{tmp_path}/c.db")
    storage = Storage(str(tmp_path / "data"))
    recipe = load_recipe("recipes/fake.yaml")
    catalog.create_campaign(CAMPAIGN, recipe.name, "h", recipe.image, 5, EVENTS, 7)
    return catalog, storage, recipe


def run_fake_job(catalog, storage, recipe, job, *, campaign=CAMPAIGN, events=EVENTS, seed=7):
    """Run every step of one job with the fake runner and record it as the activity does."""
    for index, step in enumerate(recipe.steps):
        req = StepRequest(
            campaign=campaign,
            job=job,
            step=step,
            image=recipe.image,
            workdir=storage.ensure_job_dir(campaign, job),
            events=events,
            seed=derive_seed(seed, job, index),
            first_event=first_event(job),
            attempt=1,
        )
        attempt_id = catalog.start_attempt(campaign, job, step.name, 1, req.seed)
        result = FakeRunner().run(req)
        for name in step.outputs:
            final = storage.path(campaign, job, name)
            storage.commit(storage.tmp_path(final, 1), final)
            catalog.record_artifact(
                campaign, job, step.name, name, final, storage.checksum(final),
                storage.size(final), result.events, attempt_id, lineage={},
            )
        catalog.finish_attempt(
            attempt_id, ok=True, wall_s=result.wall_s, cpu_s=result.cpu_s,
            error=None, log_tail="",
        )


def rewrite_final(storage, job, **arrays):
    with open(storage.path(CAMPAIGN, job, "nano.npz"), "wb") as f:
        np.savez(f, **arrays)


def load_final(storage, job) -> dict:
    with np.load(storage.path(CAMPAIGN, job, "nano.npz")) as data:
        return {k: data[k] for k in data.files}


def by_name(results) -> dict:
    return {name: (ok, detail) for name, ok, detail in results}


# field_stats


def test_field_stats_ignores_and_reports_bad_values():
    s = field_stats(np.array([1.0, 2.0, np.nan, np.inf]))
    assert s["n"] == 2 and s["mean"] == 1.5 and s["bad_fraction"] == 0.5
    assert (s["min"], s["max"], s["std"]) == (1.0, 2.0, 0.5)


def test_field_stats_empty():
    s = field_stats(np.array([]))
    assert s["n"] == 0 and s["mean"] is None and s["bad_fraction"] == 0.0


# read_fields


def test_read_fields_npz_includes_event(tmp_path):
    path = str(tmp_path / "x.npz")
    with open(path, "wb") as f:
        np.savez(f, event=np.arange(3), pt=np.ones(3), eta=np.zeros(3))
    data = read_fields(path, ("pt",))
    assert set(data) == {"event", "pt"}


def test_read_fields_root_flattens_jagged_fields():
    tree = mock.MagicMock()
    tree.arrays.return_value = ak.Array(
        {"event": [1, 2, 3], "Muon_pt": [[10.0, 20.0], [], [30.0]]}
    )
    root_file = mock.MagicMock()
    root_file.__enter__.return_value = root_file
    root_file.classnames.return_value = {"Events;1": "TTree"}
    root_file.__getitem__.return_value = tree
    with mock.patch("mccampaign.checks.uproot.open", return_value=root_file) as opened:
        data = read_fields("out.root", ("Muon_pt",))
    opened.assert_called_once_with("out.root")
    root_file.__getitem__.assert_called_once_with("Events")
    tree.arrays.assert_called_once_with(["event", "Muon_pt"], library="ak")
    assert data["event"].tolist() == [1, 2, 3]
    assert data["Muon_pt"].tolist() == [10.0, 20.0, 30.0]


def mock_root_file(classnames: dict):
    tree = mock.MagicMock()
    tree.arrays.return_value = ak.Array({"event": [1], "pt": [1.0]})
    root_file = mock.MagicMock()
    root_file.__enter__.return_value = root_file
    root_file.classnames.return_value = classnames
    root_file.__getitem__.return_value = tree
    return root_file


def test_read_fields_root_prefers_events_tree_and_lets_uproot_pick_the_cycle():
    root_file = mock_root_file({"Runs;1": "TTree", "Events;1": "TTree", "Events;2": "TTree"})
    with mock.patch("mccampaign.checks.uproot.open", return_value=root_file):
        read_fields("out.root", ("pt",))
    root_file.__getitem__.assert_called_once_with("Events")


def test_read_fields_root_falls_back_to_first_tree():
    root_file = mock_root_file({"meta;1": "TNamed", "Other;1": "TTree", "More;1": "TTree"})
    with mock.patch("mccampaign.checks.uproot.open", return_value=root_file):
        read_fields("out.root", ("pt",))
    root_file.__getitem__.assert_called_once_with("Other;1")


# job checks


def test_job_checks_pass_on_fake_output(setup):
    catalog, storage, recipe = setup
    run_fake_job(catalog, storage, recipe, 1)
    results = job_checks(catalog, storage, recipe, CAMPAIGN, 1, EVENTS)
    names = [name for name, _, _ in results]
    assert names == ["steps_ok", "event_count", "readable", "field_stats"]
    assert all(ok for _, ok, _ in results), results
    stats = by_name(results)["field_stats"][1]
    assert set(stats) == {"pt", "eta"} and stats["pt"]["n"] == EVENTS


def test_steps_ok_fails_without_successful_attempt(setup):
    catalog, storage, recipe = setup
    run_fake_job(catalog, storage, recipe, 1)
    results = by_name(job_checks(catalog, storage, recipe, CAMPAIGN, 2, EVENTS))
    assert results["steps_ok"] == (False, {"missing": ["generate", "reconstruct", "convert"]})


def test_event_count_mismatch_fails(setup):
    catalog, storage, recipe = setup
    run_fake_job(catalog, storage, recipe, 1)
    data = load_final(storage, 1)
    rewrite_final(storage, 1, **{k: v[:-1] for k, v in data.items()})
    results = by_name(job_checks(catalog, storage, recipe, CAMPAIGN, 1, EVENTS))
    assert results["event_count"] == (False, {"expected": EVENTS, "found": EVENTS - 1})
    assert results["readable"][0] and results["field_stats"][0]


def test_nan_field_fails_field_stats(setup):
    catalog, storage, recipe = setup
    run_fake_job(catalog, storage, recipe, 1)
    data = load_final(storage, 1)
    data["eta"][0] = np.nan
    rewrite_final(storage, 1, **data)
    ok, detail = by_name(job_checks(catalog, storage, recipe, CAMPAIGN, 1, EVENTS))["field_stats"]
    assert not ok and detail["eta"]["bad_fraction"] == 1 / EVENTS
    assert detail["pt"]["bad_fraction"] == 0.0


def test_unreadable_file_fails_readable_not_crash(setup):
    catalog, storage, recipe = setup
    run_fake_job(catalog, storage, recipe, 1)
    with open(storage.path(CAMPAIGN, 1, "nano.npz"), "wb") as f:
        f.write(b"\x00garbage bytes, not a zip archive")
    results = by_name(job_checks(catalog, storage, recipe, CAMPAIGN, 1, EVENTS))
    assert results["steps_ok"][0]
    assert not results["readable"][0] and "error" in results["readable"][1]
    assert not results["event_count"][0] and not results["field_stats"][0]


def test_missing_stat_field_fails_readable(setup):
    catalog, storage, recipe = setup
    run_fake_job(catalog, storage, recipe, 1)
    data = load_final(storage, 1)
    del data["eta"]
    rewrite_final(storage, 1, **data)
    results = by_name(job_checks(catalog, storage, recipe, CAMPAIGN, 1, EVENTS))
    ok, detail = results["readable"]
    assert not ok and "eta" in detail["error"]
    assert not results["field_stats"][0]


def test_empty_field_passes_field_stats(setup):
    # A job of a few events can legitimately have no entries in a collection.
    catalog, storage, recipe = setup
    run_fake_job(catalog, storage, recipe, 1)
    data = load_final(storage, 1)
    data["pt"] = np.array([], dtype=float)
    rewrite_final(storage, 1, **data)
    ok, detail = by_name(job_checks(catalog, storage, recipe, CAMPAIGN, 1, EVENTS))["field_stats"]
    assert ok
    assert detail["pt"] == {"n": 0, "mean": None, "std": None, "min": None, "max": None,
                            "bad_fraction": 0.0}


# campaign checks


def test_campaign_checks_pass_on_fake_output(setup):
    catalog, storage, recipe = setup
    for job in (1, 2, 3):
        run_fake_job(catalog, storage, recipe, job)
    results = campaign_checks(catalog, storage, recipe, CAMPAIGN)
    assert [name for name, _, _ in results] == ["unique_events", "unique_seeds", "outlier_jobs"]
    assert all(ok for _, ok, _ in results), results


def test_duplicate_events_across_jobs_detected(setup):
    catalog, storage, recipe = setup
    for job in (1, 2):
        run_fake_job(catalog, storage, recipe, job)
    data = load_final(storage, 2)
    data["event"][:3] = load_final(storage, 1)["event"][:3]
    rewrite_final(storage, 2, **data)
    ok, detail = by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["unique_events"]
    assert not ok and detail["count"] == 3
    assert detail["duplicates"][0] == {"event": first_event(1), "jobs": [1, 2]}


def test_duplicate_seeds_across_jobs_detected(setup):
    catalog, storage, recipe = setup
    run_fake_job(catalog, storage, recipe, 1)
    seed = catalog.attempts(CAMPAIGN)[0].seed  # job 1, generate
    attempt_id = catalog.start_attempt(CAMPAIGN, 2, "generate", 1, seed)
    catalog.finish_attempt(attempt_id, ok=False, wall_s=1.0, cpu_s=1.0, error="x", log_tail="")
    ok, detail = by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["unique_seeds"]
    assert not ok
    assert detail["duplicates"] == [{"step": "generate", "seed": seed, "jobs": [1, 2]}]


def test_same_seed_across_retries_of_one_job_is_fine(setup):
    catalog, storage, recipe = setup
    run_fake_job(catalog, storage, recipe, 1)
    seed = catalog.attempts(CAMPAIGN)[0].seed
    catalog.start_attempt(CAMPAIGN, 1, "generate", 2, seed)
    assert by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["unique_seeds"][0]


def test_outlier_job_flagged(setup):
    catalog, storage, recipe = setup
    for job in range(1, 6):
        run_fake_job(catalog, storage, recipe, job)
    assert by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["outlier_jobs"][0]
    data = load_final(storage, 3)
    data["pt"] = data["pt"] + 50
    rewrite_final(storage, 3, **data)
    ok, detail = by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["outlier_jobs"]
    assert not ok
    assert [(o["job"], o["field"]) for o in detail["outliers"]] == [(3, "pt")]


def test_outlier_skips_fields_with_few_values(setup):
    catalog, storage, recipe = setup
    for job in (1, 2, 3):
        run_fake_job(catalog, storage, recipe, job, events=5)
    ok, detail = by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["outlier_jobs"]
    assert ok and detail["outliers"] == []
    assert detail["skipped_fields"] == {
        "pt": "fewer than 10 values in job 1",
        "eta": "fewer than 10 values in job 1",
    }


def test_outlier_treats_empty_field_as_no_data(setup):
    catalog, storage, recipe = setup
    for job in (1, 2, 3):
        run_fake_job(catalog, storage, recipe, job)
    data = load_final(storage, 2)
    data["pt"] = np.array([], dtype=float)
    rewrite_final(storage, 2, **data)
    ok, detail = by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["outlier_jobs"]
    assert ok and detail["outliers"] == []
    assert detail["skipped_fields"] == {"pt": "fewer than 3 jobs"}


def test_outlier_identical_constant_field_not_flagged(setup):
    catalog, storage, recipe = setup
    for job in (1, 2, 3):
        run_fake_job(catalog, storage, recipe, job)
        data = load_final(storage, job)
        data["pt"] = np.full(EVENTS, 5.0)
        rewrite_final(storage, job, **data)
    ok, detail = by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["outlier_jobs"]
    assert ok and detail["outliers"] == [] and detail["skipped_fields"] == {}


def test_outlier_with_zero_standard_error_flags_a_different_constant(setup):
    catalog, storage, recipe = setup
    for job in range(1, 6):
        run_fake_job(catalog, storage, recipe, job)
        data = load_final(storage, job)
        data["pt"] = np.full(EVENTS, 6.0 if job == 5 else 5.0)
        rewrite_final(storage, job, **data)
    ok, detail = by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["outlier_jobs"]
    assert not ok
    assert [(o["job"], o["field"]) for o in detail["outliers"]] == [(5, "pt")]
    assert detail["outliers"][0]["standard_errors"] == "inf"


def test_outlier_skipped_under_three_jobs(setup):
    catalog, storage, recipe = setup
    for job in (1, 2):
        run_fake_job(catalog, storage, recipe, job)
    data = load_final(storage, 2)
    data["pt"] = data["pt"] + 50
    rewrite_final(storage, 2, **data)
    ok, detail = by_name(campaign_checks(catalog, storage, recipe, CAMPAIGN))["outlier_jobs"]
    assert ok and detail["outliers"] == [] and "skipped" in detail


# activities


async def test_check_activities_store_results(tmp_path, monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "0")
    settings = Settings(
        storage_root=str(tmp_path / "data"), catalog_url=f"sqlite:///{tmp_path}/c.db"
    )
    activities.set_settings_factory(lambda: settings)
    catalog = Catalog(settings.catalog_url)
    try:
        storage = Storage(settings.storage_root)
        recipe = load_recipe("recipes/fake.yaml")
        catalog.create_campaign(CAMPAIGN, recipe.name, "h", recipe.image, 2, EVENTS, 7)
        run_fake_job(catalog, storage, recipe, 1)
        assert await activities.run_job_checks(CAMPAIGN, "recipes/fake.yaml", 1)
        assert not await activities.run_job_checks(CAMPAIGN, "recipes/fake.yaml", 2)
        assert await activities.run_campaign_checks(CAMPAIGN, "recipes/fake.yaml")
        stored = {(c.job, c.name): c.ok for c in catalog.checks(CAMPAIGN)}
        assert len(stored) == 11
        assert stored[(1, "field_stats")] and not stored[(2, "readable")]
        assert stored[(None, "outlier_jobs")]
    finally:
        catalog.engine.dispose()
        activities.set_settings_factory(load_settings)
