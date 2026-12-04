import dataclasses
from datetime import UTC, datetime

import pytest

from mccampaign.catalog import ArtifactRow, AttemptRow
from mccampaign.cost import cost_summary
from mccampaign.recipe import load_recipe

T0 = datetime(2026, 1, 1, tzinfo=UTC)


@pytest.fixture
def recipe():
    return load_recipe("recipes/fake.yaml")


def attempt(i, step, ok, *, wall_s, cpu_s, job=1):
    return AttemptRow(
        id=i, campaign="c", job=job, step=step, attempt=1, seed=1, ok=ok,
        wall_s=wall_s, cpu_s=cpu_s, error=None, log_tail="", started_at=T0, finished_at=T0,
    )


def artifact(name, events, attempt_id, job=1, step="convert"):
    return ArtifactRow(
        campaign="c", job=job, step=step, name=name, path=f"/x/{name}", checksum="s",
        size=1, events=events, attempt_id=attempt_id, lineage={},
    )


def test_cost_summary(recipe):
    attempts = [
        attempt(1, "generate", True, wall_s=12.0, cpu_s=10.0),
        attempt(2, "convert", False, wall_s=6.0, cpu_s=5.0),
    ]
    # Only the final output's events count; gen.root's are ignored.
    artifacts = [artifact("gen.root", 5, 1, step="generate"), artifact("nano.npz", 5, 1)]
    s = cost_summary(attempts, artifacts, recipe)
    assert s["cpu_s_per_event"] == 3.0
    assert s["cpu_hours"] == 15 / 3600
    assert s["wasted_cpu_hours"] == 5 / 3600
    assert s["by_step"] == {"generate": 10 / 15, "reconstruct": 0.0, "convert": 5 / 15}
    assert s["estimated"] is False
    assert s["unfinished"] == 0


def test_cost_summary_no_events(recipe):
    attempts = [attempt(1, "generate", False, wall_s=2.0, cpu_s=1.0)]
    s = cost_summary(attempts, [], recipe)
    assert s["cpu_s_per_event"] is None
    assert s["wasted_cpu_hours"] == 1 / 3600


def test_cost_summary_estimates_missing_cpu_from_wall_time(recipe):
    steps = tuple(
        dataclasses.replace(s, cpus=2.0) if s.name == "convert" else s for s in recipe.steps
    )
    recipe = dataclasses.replace(recipe, steps=steps)
    attempts = [
        attempt(1, "generate", True, wall_s=12.0, cpu_s=10.0),
        attempt(2, "convert", False, wall_s=4.0, cpu_s=0.0),  # failed: cpu not measured
        attempt(3, "convert", None, wall_s=None, cpu_s=None),  # still running
    ]
    s = cost_summary(attempts, [artifact("nano.npz", 9, 1)], recipe)
    assert s["estimated"] is True
    assert s["cpu_hours"] == 18 / 3600
    assert s["wasted_cpu_hours"] == 8 / 3600
    assert s["cpu_s_per_event"] == 2.0
    assert s["unfinished"] == 1


def test_zero_wall_time_is_not_an_estimate(recipe):
    # An adopted output is recorded with zero wall and CPU time; nothing is estimated.
    attempts = [attempt(1, "generate", True, wall_s=0.0, cpu_s=0.0)]
    s = cost_summary(attempts, [], recipe)
    assert s["estimated"] is False and s["cpu_hours"] == 0.0
    assert s["by_step"] == {"generate": 0.0, "reconstruct": 0.0, "convert": 0.0}
