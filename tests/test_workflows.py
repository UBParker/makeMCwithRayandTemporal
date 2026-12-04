"""Campaign and job workflows on a local Temporal dev server, with the fake runner on Ray."""

import asyncio
import os
import shutil
import subprocess
import sys
import time
import uuid
from dataclasses import asdict, dataclass, replace
from pathlib import Path

import pytest
import pytest_asyncio
import ray
import yaml
from temporalio.client import Client, WorkflowHandle
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment

from ray.exceptions import TaskCancelledError, WorkerCrashedError

from mccampaign import activities
from mccampaign.catalog import AttemptRow, Catalog
from mccampaign.config import Settings
from mccampaign.runner import RunnerUnavailable
from mccampaign.worker import build_worker
from mccampaign.workflows import (
    CampaignInput,
    CampaignWorkflow,
    JobWorkflow,
    campaign_workflow_id,
    job_workflow_id,
)

TEMPORAL_CLI = shutil.which("temporal")
RECIPE = str(Path(__file__).resolve().parents[1] / "recipes" / "fake.yaml")
STEPS = ("generate", "reconstruct", "convert")
OUTPUTS = ("gen.root", "reco.root", "nano.npz")
EVENTS = 5

pytestmark = [
    pytest.mark.skipif(
        TEMPORAL_CLI is None, reason="install the Temporal CLI: brew install temporal"
    ),
    pytest.mark.asyncio(loop_scope="module"),
    pytest.mark.usefixtures("ray_cluster"),
]


@pytest_asyncio.fixture(scope="module", loop_scope="module")
async def temporal():
    server = await WorkflowEnvironment.start_local(
        dev_server_existing_path=TEMPORAL_CLI, dev_server_log_level="error"
    )
    yield server
    await server.shutdown()


@dataclass
class Env:
    client: Client
    settings: Settings
    catalog: Catalog
    campaign: str

    @property
    def campaign_dir(self) -> Path:
        return Path(self.settings.storage_root) / self.campaign

    def write_fail(self, text: str, campaign: str | None = None) -> None:
        d = Path(self.settings.storage_root) / (campaign or self.campaign)
        d.mkdir(parents=True, exist_ok=True)
        (d / "FAIL").write_text(text)

    def attempts(self, job: int, step: str) -> list[AttemptRow]:
        return [a for a in self.catalog.attempts(self.campaign) if (a.job, a.step) == (job, step)]

    def flags(self) -> dict[tuple[int, str], str]:
        return self.catalog.flags(self.campaign)

    def worker(self):
        return build_worker(self.client, self.settings)

    async def start(
        self, *, jobs: int = 1, seed: int = 1, name: str | None = None
    ) -> WorkflowHandle:
        inp = CampaignInput(
            name=name or self.campaign,
            recipe_path=RECIPE,
            jobs=jobs,
            events_per_job=EVENTS,
            seed=seed,
        )
        return await self.client.start_workflow(
            CampaignWorkflow.run,
            inp,
            id=campaign_workflow_id(inp.name),
            task_queue=self.settings.task_queue,
        )

    def job(self, job: int) -> WorkflowHandle:
        return self.client.get_workflow_handle(job_workflow_id(self.campaign, job))


@pytest_asyncio.fixture(loop_scope="module")
async def env(temporal, tmp_path, monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "0.05")
    name = f"t{uuid.uuid4().hex[:8]}"
    settings = Settings(
        storage_root=str(tmp_path / "campaigns"),
        catalog_url=f"sqlite:///{tmp_path}/catalog.db",
        temporal_address=temporal.client.service_client.config.target_host,
        task_queue=f"queue-{name}",
        heartbeat_timeout_s=2,
    )
    activities.set_settings_factory(lambda: settings)
    catalog = Catalog(settings.catalog_url)
    yield Env(temporal.client, settings, catalog, name)
    catalog.engine.dispose()


async def wait_until(predicate, what: str, timeout: float = 60) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        if time.monotonic() > deadline:
            raise AssertionError(f"timed out after {timeout}s waiting for {what}")
        await asyncio.sleep(0.1)


def outcomes(attempts: list[AttemptRow]) -> list[str]:
    return ["ok" if a.ok else "fail" if a.ok is False else "unfinished" for a in attempts]


def run_step_directly(env: Env, step: str):
    """Call the run_step activity outside a workflow, as Temporal would on attempt 1."""
    return ActivityEnvironment().run(activities.run_step, env.campaign, RECIPE, 1, step, EVENTS, 1)


async def test_campaign_completes(env):
    async with env.worker():
        result = await (await env.start(jobs=3)).result()
    assert result == {"good": 3, "needs_you": 0, "cancelled": 0}
    artifacts = env.catalog.artifacts(env.campaign)
    assert len(artifacts) == 9
    assert {(a.job, a.name) for a in artifacts} == {(j, n) for j in (1, 2, 3) for n in OUTPUTS}
    assert not list(env.campaign_dir.rglob("*.part*"))
    assert env.flags() == {}
    # Lineage: the reconstruct output names its input with that input's checksum.
    gen = env.catalog.get_artifact(env.campaign, 1, "gen.root")
    reco = env.catalog.get_artifact(env.campaign, 1, "reco.root")
    assert reco.lineage["inputs"] == [{"name": "gen.root", "checksum": gen.checksum}]
    assert reco.lineage["recipe"] == "fake" and reco.lineage["attempt"] == 1
    assert set(reco.lineage) >= {"recipe_hash", "image", "image_digest", "upstream_commit", "seed"}


async def test_step_retries_then_succeeds(env):
    env.write_fail("1 reconstruct 2\n")
    async with env.worker():
        result = await (await env.start(jobs=1)).result()
    assert result == {"good": 1, "needs_you": 0, "cancelled": 0}
    reco = env.attempts(1, "reconstruct")
    assert outcomes(reco) == ["fail", "fail", "ok"]
    assert [a.attempt for a in reco] == [1, 2, 3]
    assert reco[0].error == "injected"
    assert outcomes(env.attempts(1, "generate")) == ["ok"]


async def test_needs_you_then_manual_retry(env):
    env.write_fail("1 generate 3\n")
    async with env.worker():
        campaign = await env.start(jobs=1)
        await wait_until(lambda: env.flags() == {(1, "generate"): "needs_you"}, "needs_you flag")
        assert outcomes(env.attempts(1, "generate")) == ["fail", "fail", "fail"]
        assert env.attempts(1, "reconstruct") == []
        env.write_fail("")
        await env.job(1).signal(JobWorkflow.retry_step, "generate")
        assert await env.job(1).result() == "good"
        result = await campaign.result()
    assert result == {"good": 1, "needs_you": 0, "cancelled": 0}
    assert outcomes(env.attempts(1, "generate")) == ["fail", "fail", "fail", "ok"]
    assert env.flags() == {}


async def test_cancel_job(env):
    env.write_fail("1 generate 99\n")
    async with env.worker():
        campaign = await env.start(jobs=1)
        await wait_until(lambda: env.flags() == {(1, "generate"): "needs_you"}, "needs_you flag")
        await env.job(1).signal(JobWorkflow.cancel_job)
        assert await env.job(1).result() == "cancelled"
        result = await campaign.result()
    assert result == {"good": 0, "needs_you": 0, "cancelled": 1}
    assert env.flags() == {(1, s): "cancelled" for s in STEPS}
    assert len(env.attempts(1, "generate")) == 3


async def test_runner_unavailable_goes_straight_to_needs_you(env, monkeypatch):
    @ray.remote(max_retries=0)
    def docker_down():
        raise RunnerUnavailable("Docker is not running: x")

    monkeypatch.setattr(activities, "submit_step", lambda req, runner: docker_down.remote())
    async with env.worker():
        await env.start(jobs=1)
        await wait_until(lambda: env.flags() == {(1, "generate"): "needs_you"}, "needs_you flag")
        generate = env.attempts(1, "generate")
        assert [(a.attempt, a.ok, a.error) for a in generate] == [
            (1, False, "Docker is not running: x")
        ]
        await env.job(1).signal(JobWorkflow.cancel_job)
        assert await env.job(1).result() == "cancelled"


async def test_existing_output_is_reused(env):
    async with env.worker():
        await (await env.start(jobs=1)).result()
    before = env.catalog.attempts(env.campaign)
    env.write_fail("1 reconstruct 99\n")  # would raise if the step ran again
    await run_step_directly(env, "reconstruct")
    assert env.catalog.attempts(env.campaign) == before


async def test_orphan_output_is_adopted(env):
    async with env.worker():
        await (await env.start(jobs=1)).result()
    final = env.campaign_dir / "job-1" / "reco.root"
    checksum = env.catalog.get_artifact(env.campaign, 1, "reco.root").checksum
    env.catalog.delete_artifact(env.campaign, 1, "reco.root")
    env.write_fail("1 reconstruct 99\n")  # would raise if the step ran again
    await run_step_directly(env, "reconstruct")
    adopted = env.catalog.get_artifact(env.campaign, 1, "reco.root")
    assert adopted.checksum == checksum and adopted.path.endswith(str(final))
    newest = env.attempts(1, "reconstruct")[-1]
    assert adopted.attempt_id == newest.id and newest.ok is True
    assert not (env.campaign_dir / "FAIL.calls").exists()  # no runner started


async def test_double_retry_signal_runs_once(env):
    env.write_fail("1 generate 99\n")
    async with env.worker():
        await env.start(jobs=1)
        await wait_until(lambda: env.flags() == {(1, "generate"): "needs_you"}, "needs_you flag")
        await env.job(1).signal(JobWorkflow.retry_step, "generate")
        await env.job(1).signal(JobWorkflow.retry_step, "generate")
        await wait_until(
            lambda: (
                outcomes(env.attempts(1, "generate")) == ["fail"] * 6
                and env.flags() == {(1, "generate"): "needs_you"}
            ),
            "the second attempt series to run out",
        )
        await asyncio.sleep(1)
        assert [a.attempt for a in env.attempts(1, "generate")] == [1, 2, 3, 1, 2, 3]
        await env.job(1).signal(JobWorkflow.cancel_job)
        assert await env.job(1).result() == "cancelled"


async def test_resume_after_worker_restart(env, tmp_path):
    # The first worker is a separate process, killed outright mid-step: nothing it
    # was doing gets a chance to finish or report back to Temporal.
    config = tmp_path / "worker.yaml"
    worker_settings = asdict(env.settings) | {"ray_address": ray.get_runtime_context().gcs_address}
    config.write_text(yaml.safe_dump(worker_settings))
    with open(tmp_path / "worker.log", "w") as log:
        first = subprocess.Popen(
            [sys.executable, "-m", "mccampaign.worker"],
            env=os.environ | {"MCC_CONFIG": str(config), "MCC_FAKE_SLEEP": "3"},
            stdout=log,
            stderr=subprocess.STDOUT,
        )
    try:
        campaign = await env.start(jobs=1)
        await wait_until(lambda: env.attempts(1, "generate"), "the first worker to start a step")
        await asyncio.sleep(1)  # the step is now sleeping inside Ray
    finally:
        first.kill()
        first.wait()
    assert outcomes(env.attempts(1, "generate")) == ["unfinished"]
    async with env.worker():
        result = await asyncio.wait_for(campaign.result(), timeout=90)
    assert result == {"good": 1, "needs_you": 0, "cancelled": 0}
    artifacts = env.catalog.artifacts(env.campaign)
    assert sorted(a.name for a in artifacts) == sorted(OUTPUTS)
    assert not list(env.campaign_dir.rglob("*.part*"))
    generate = env.attempts(1, "generate")
    assert outcomes(generate) == ["fail", "ok"]  # killed, then rerun
    assert "abandoned" in generate[0].error


async def test_cancel_while_running_kills_step(env, monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "3")
    async with env.worker():
        campaign = await env.start(jobs=1)
        await wait_until(lambda: env.attempts(1, "generate"), "generate to start")
        await asyncio.sleep(0.5)
        signalled = time.monotonic()
        await env.job(1).signal(JobWorkflow.cancel_job)
        assert await env.job(1).result() == "cancelled"
        assert time.monotonic() - signalled < 2
        assert await campaign.result() == {"good": 0, "needs_you": 0, "cancelled": 1}
    job_dir = env.campaign_dir / "job-1"
    await asyncio.sleep(3)  # longer than the step would have slept
    assert not (job_dir / "gen.root").exists()
    assert not list(job_dir.glob("gen.root.part*"))  # the step was killed, not left running
    assert env.flags() == {(1, s): "cancelled" for s in STEPS}
    assert outcomes(env.attempts(1, "generate")) == ["fail"]
    assert env.attempts(1, "generate")[0].error == "cancelled"


async def test_second_campaign_does_not_reuse_first(env):
    second = env.campaign + "b"
    async with env.worker():
        await (await env.start(jobs=1, seed=1)).result()
        await (await env.start(jobs=1, seed=2, name=second)).result()
    assert [a.step for a in env.catalog.attempts(second)] == list(STEPS)
    for name in OUTPUTS:
        first_sum = env.catalog.get_artifact(env.campaign, 1, name).checksum
        second_sum = env.catalog.get_artifact(second, 1, name).checksum
        assert first_sum != second_sum


async def test_pause_holds_next_step(env, monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "1")
    async with env.worker():
        campaign = await env.start(jobs=1)
        await wait_until(lambda: env.attempts(1, "generate"), "generate to start")
        await campaign.signal(CampaignWorkflow.pause)
        await wait_until(
            lambda: outcomes(env.attempts(1, "generate")) == ["ok"], "generate to finish"
        )
        await asyncio.sleep(1)
        assert env.attempts(1, "reconstruct") == []
        await campaign.signal(CampaignWorkflow.resume)
        result = await campaign.result()
    assert result == {"good": 1, "needs_you": 0, "cancelled": 0}


async def test_is_paused_query_follows_pause_and_resume(env, monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "1")
    async with env.worker():
        campaign = await env.start(jobs=1)
        assert await campaign.query("is_paused") is False
        await campaign.signal(CampaignWorkflow.pause)
        assert await campaign.query("is_paused") is True
        await campaign.signal(CampaignWorkflow.resume)
        assert await campaign.query("is_paused") is False
        await campaign.result()


async def test_campaign_and_job_ids_never_collide():
    names = ["campaign", "job-1", "a-job-1", "campaign-job-1", "job", "a"]
    campaign_ids = {campaign_workflow_id(n) for n in names}
    job_ids = {job_workflow_id(n, j) for n in names for j in range(1, 30)}
    assert len(campaign_ids) == len(names)
    assert len(job_ids) == len(names) * 29
    assert not campaign_ids & job_ids


async def test_campaigns_named_like_each_others_jobs_both_finish(env):
    # Campaign "campaign" has a job 1; a campaign is named "job-1". Their IDs must differ.
    async with env.worker():
        first = await env.start(jobs=1, name="job-1")
        second = await env.start(jobs=2, name="campaign")
        results = await asyncio.wait_for(asyncio.gather(first.result(), second.result()), 60)
    assert results == [
        {"good": 1, "needs_you": 0, "cancelled": 0},
        {"good": 2, "needs_you": 0, "cancelled": 0},
    ]
    assert len(env.catalog.artifacts("job-1")) == 3
    assert len(env.catalog.artifacts("campaign")) == 6


async def test_cancel_stops_a_short_step_quickly(env, monkeypatch):
    # The shipped heartbeat timeout (60 s), and a step shorter than the old 10 s heartbeat.
    env.settings = replace(env.settings, heartbeat_timeout_s=60)
    monkeypatch.setenv("MCC_FAKE_SLEEP", "5")
    cancelled = []
    real_cancel = activities.cancel_step

    def spy_cancel(ref, req, runner):
        real_cancel(ref, req, runner)
        cancelled.append((ref, req.step.name, time.monotonic()))

    monkeypatch.setattr(activities, "cancel_step", spy_cancel)
    async with env.worker():
        campaign = await env.start(jobs=1)
        await wait_until(lambda: env.attempts(1, "generate"), "generate to start")
        await asyncio.sleep(0.5)
        signalled = time.monotonic()
        await env.job(1).signal(JobWorkflow.cancel_job)
        await wait_until(lambda: cancelled, "the step's Ray task to be cancelled", timeout=3)
        [(ref, step, at)] = cancelled
        assert step == "generate" and at - signalled < 3
        with pytest.raises((TaskCancelledError, WorkerCrashedError)):
            ray.get(ref, timeout=10)
        assert await env.job(1).result() == "cancelled"
        assert await campaign.result() == {"good": 0, "needs_you": 0, "cancelled": 1}
    job_dir = env.campaign_dir / "job-1"
    await asyncio.sleep(max(0.0, signalled + 6 - time.monotonic()))  # past the step's 5 s
    assert not (job_dir / "gen.root").exists()
    assert not list(job_dir.glob("gen.root.part*"))
    assert env.catalog.get_artifact(env.campaign, 1, "gen.root") is None
    generate = env.attempts(1, "generate")
    assert generate[-1].ok is False and generate[-1].error == "cancelled"
    assert env.flags() == {(1, s): "cancelled" for s in STEPS}
