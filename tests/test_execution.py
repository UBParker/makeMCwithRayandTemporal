import os

import pytest
import ray

from mccampaign.execution import init_ray, submit_step
from mccampaign.recipe import Step
from mccampaign.runner import StepFailed, StepRequest

DOCKER_MB = 200


@pytest.fixture(scope="session", autouse=True)
def ray_cluster():
    init_ray(None, DOCKER_MB, num_cpus=2)
    yield
    ray.shutdown()


def make_req(workdir, *, step_name="generate", memory_mb=100, job=1, attempt=1):
    step = Step(
        name=step_name,
        command="fake",
        inputs=(),
        outputs=("nano.npz",),
        cpus=1.0,
        memory_mb=memory_mb,
        timeout_s=30,
    )
    return StepRequest(
        campaign="a",
        job=job,
        step=step,
        image="none",
        workdir=str(workdir),
        events=4,
        seed=5,
        first_event=1_000_001,
        attempt=attempt,
    )


def test_submit_step_runs_on_ray(tmp_path):
    init_ray(None, 7000)  # already running: a no-op
    req = make_req(tmp_path / "a" / "job-1")
    res = ray.get(submit_step(req, "fake"))
    assert res.events == req.events
    assert (tmp_path / "a" / "job-1" / "nano.npz.part1").exists()


def _interval(req, res):
    end = os.path.getmtime(os.path.join(req.workdir, "nano.npz.part1"))
    return end - res.wall_s, end


def test_memory_resource_limits_concurrency(tmp_path):
    reqs = [make_req(tmp_path / "a" / f"job-{j}", memory_mb=150, job=j) for j in (1, 2)]
    results = ray.get([submit_step(r, "fake") for r in reqs])
    (start1, end1), (start2, end2) = sorted(_interval(r, res) for r, res in zip(reqs, results))
    assert start2 >= end1 - 0.02  # the second started only after the first finished


def test_ray_does_not_retry(tmp_path):
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "FAIL").write_text("1 generate 1\n")
    req = make_req(tmp_path / "a" / "job-1")
    with pytest.raises(StepFailed, match="injected"):
        ray.get(submit_step(req, "fake"))
    assert (tmp_path / "a" / "FAIL.calls").read_text().splitlines() == ["1 generate 1"]
