"""The run_step activity called directly (no Temporal server), with the fake runner on Ray."""

import asyncio
import sqlite3
from pathlib import Path

import pytest
import ray
from ray.exceptions import TaskCancelledError, WorkerCrashedError
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment

from mccampaign import activities
from mccampaign.config import Settings
from mccampaign.execution import submit_step
from mccampaign.recipe import load_recipe
from mccampaign.runner import RunnerUnavailable, StepRequest, StepResult
from mccampaign.status import cell_status

RECIPE = str(Path(__file__).resolve().parents[1] / "recipes" / "fake.yaml")
CAMPAIGN = "acts"
EVENTS = 5

pytestmark = pytest.mark.usefixtures("ray_cluster")


@pytest.fixture
def ctx(tmp_path, monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "0.05")
    settings = Settings(
        storage_root=str(tmp_path / "campaigns"),
        catalog_url=f"sqlite:///{tmp_path}/catalog.db",
        heartbeat_timeout_s=2,
    )
    activities.set_settings_factory(lambda: settings)
    context = activities._ctx()
    context.catalog.create_campaign(CAMPAIGN, "fake", "h", "none", 1, EVENTS, 1)
    yield context
    activities.set_settings_factory(lambda: settings)  # disposes the catalog's engine


def run_step(step: str):
    return ActivityEnvironment().run(activities.run_step, CAMPAIGN, RECIPE, 1, step, EVENTS, 1)


def step_attempts(ctx, step: str):
    return [a for a in ctx.catalog.attempts(CAMPAIGN) if (a.job, a.step) == (1, step)]


async def test_open_attempt_with_recorded_outputs_is_closed_as_good(ctx, tmp_path):
    for step in ("generate", "reconstruct", "convert"):
        await run_step(step)
    # As if the worker died after recording the outputs but before finishing the attempt.
    last = step_attempts(ctx, "reconstruct")[-1]
    with sqlite3.connect(tmp_path / "catalog.db") as db:
        db.execute("UPDATE attempts SET ok = NULL, finished_at = NULL WHERE id = ?", (last.id,))
    count = len(ctx.catalog.attempts(CAMPAIGN))
    await run_step("reconstruct")
    assert len(ctx.catalog.attempts(CAMPAIGN)) == count
    rows = step_attempts(ctx, "reconstruct")
    flag = ctx.catalog.flags(CAMPAIGN).get((1, "reconstruct"))
    assert cell_status(rows, flag, 3) == "good"


async def test_runner_unavailable_is_non_retryable(ctx, monkeypatch):
    @ray.remote(max_retries=0)
    def docker_down():
        raise RunnerUnavailable("Docker is not running: x")

    monkeypatch.setattr(activities, "submit_step", lambda req, runner: docker_down.remote())
    with pytest.raises(ApplicationError) as caught:
        await run_step("generate")
    assert caught.value.type == "RunnerUnavailable"
    assert caught.value.non_retryable
    assert caught.value.message == "Docker is not running: x"
    assert [a.error for a in step_attempts(ctx, "generate")] == ["Docker is not running: x"]


async def test_new_attempt_cancels_leftover_ray_task(ctx, monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "3")
    recipe = load_recipe(RECIPE)

    def request(attempt: int) -> StepRequest:
        return StepRequest(
            campaign=CAMPAIGN,
            job=1,
            step=recipe.steps[0],
            image=recipe.image,
            workdir=ctx.storage.ensure_job_dir(CAMPAIGN, 1),
            events=EVENTS,
            seed=1,
            first_event=1,
            attempt=attempt,
        )

    activities._prepare_attempt(ctx, request(1))
    first = submit_step(request(1), "fake")
    await asyncio.sleep(1.5)  # the first task is now sleeping
    activities._prepare_attempt(ctx, request(2))
    with pytest.raises((TaskCancelledError, WorkerCrashedError)):
        ray.get(first, timeout=10)
    await asyncio.sleep(3)  # longer than the first task would have slept
    assert not list(Path(ctx.storage.job_dir(CAMPAIGN, 1)).glob("gen.root.part*"))


def test_docker_lineage_is_recorded_with_the_output(ctx):
    recipe = load_recipe(RECIPE)
    req = StepRequest(
        campaign=CAMPAIGN,
        job=1,
        step=recipe.steps[0],
        image=recipe.image,
        workdir=ctx.storage.ensure_job_dir(CAMPAIGN, 1),
        events=EVENTS,
        seed=1,
        first_event=1,
        attempt=1,
    )
    attempt_id = activities._prepare_attempt(ctx, req)
    final = ctx.storage.path(CAMPAIGN, 1, "gen.root")
    Path(ctx.storage.tmp_path(final, 1)).write_text("gen")
    result = StepResult(
        wall_s=1.0,
        cpu_s=1.0,
        log_tail="",
        events=EVENTS,
        image_digest="img@sha256:abc",
        upstream_commit="Tool abc123",
    )
    activities._commit_outputs(ctx, recipe, req, attempt_id, result)
    lineage = ctx.catalog.get_artifact(CAMPAIGN, 1, "gen.root").lineage
    assert lineage["image_digest"] == "img@sha256:abc"
    assert lineage["upstream_commit"] == "Tool abc123"


def test_heartbeat_interval_lets_a_cancel_arrive_within_a_second():
    # The shipped heartbeat timeout is 60 s; a cancel only arrives in a heartbeat reply.
    assert activities.heartbeat_interval_s(60) <= 1
    assert activities.heartbeat_interval_s(None) <= 1
    assert activities.heartbeat_interval_s(2) == 0.5
