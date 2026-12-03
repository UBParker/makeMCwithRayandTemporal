import subprocess

import numpy as np
import pytest

from mccampaign.recipe import Step
from mccampaign.runner import (
    DockerRunner,
    FakeRunner,
    RunnerUnavailable,
    StepFailed,
    StepRequest,
    container_name,
)

GENERATE = Step(
    name="generate",
    command="fake-generate --events {events}",
    inputs=(),
    outputs=("nano.npz",),
    cpus=1.0,
    memory_mb=100,
    timeout_s=30,
)


def make_req(workdir, *, attempt=1, seed=11, first_event=1_000_001, job=1, campaign="a"):
    return StepRequest(
        campaign=campaign,
        job=job,
        step=GENERATE,
        image="none",
        workdir=str(workdir),
        events=5,
        seed=seed,
        first_event=first_event,
        attempt=attempt,
    )


@pytest.fixture(autouse=True)
def fast_fake(monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "0")


def test_fake_runner_writes_part_files_only(tmp_path):
    workdir = tmp_path / "a" / "job-1"
    result = FakeRunner().run(make_req(workdir))
    assert (workdir / "nano.npz.part1").exists()
    assert not (workdir / "nano.npz").exists()
    assert result.events == 5


def test_fake_runner_is_reproducible(tmp_path):
    one, two = tmp_path / "one", tmp_path / "two"
    FakeRunner().run(make_req(one))
    FakeRunner().run(make_req(two))
    with np.load(one / "nano.npz.part1") as a, np.load(two / "nano.npz.part1") as b:
        assert np.array_equal(a["pt"], b["pt"])
        assert a["event"][0] == 1_000_001
        assert list(a["event"]) == list(range(1_000_001, 1_000_006))


def test_fake_runner_injected_failure_then_success(tmp_path):
    workdir = tmp_path / "a" / "job-1"
    (tmp_path / "a").mkdir()
    (tmp_path / "a" / "FAIL").write_text("1 generate 2\n")
    for attempt in (1, 2):
        with pytest.raises(StepFailed, match="injected"):
            FakeRunner().run(make_req(workdir, attempt=attempt))
    result = FakeRunner().run(make_req(workdir, attempt=3))
    assert result.events == 5
    assert (workdir / "nano.npz.part3").exists()


def test_docker_runner_reports_docker_missing(monkeypatch, tmp_path):
    def fake_run(args, **kwargs):
        assert args[:2] == ["docker", "info"]
        return subprocess.CompletedProcess(args, 1, stdout="", stderr="Cannot connect")

    monkeypatch.setattr("mccampaign.runner.subprocess.run", fake_run)
    with pytest.raises(RunnerUnavailable, match="Docker"):
        DockerRunner().run(make_req(tmp_path))


def test_docker_run_arguments(monkeypatch, tmp_path):
    workdir = tmp_path / "a" / "job-1"
    req = make_req(workdir)
    started = []

    def fake_run(args, **kwargs):
        return subprocess.CompletedProcess(args, 0, stdout="", stderr="")

    class FakePopen:
        def __init__(self, args, **kwargs):
            started.append(args)
            # Stand in for the container: write the declared output in the scratch dir.
            scratch = workdir / ".generate-a1"
            (scratch / "nano.npz").write_bytes(b"x")
            self.returncode = 0

        def communicate(self, timeout=None):
            return "MCC_TIME real=1.00 user=0.70 sys=0.05\n", None

    monkeypatch.setattr("mccampaign.runner.subprocess.run", fake_run)
    monkeypatch.setattr("mccampaign.runner.subprocess.Popen", FakePopen)
    result = DockerRunner().run(req)

    (args,) = started
    assert args[:2] == ["docker", "run"]
    assert "--platform" in args and "linux/amd64" in args
    assert args[args.index("--name") + 1] == "mcc-a-j1-generate-a1"
    assert args[args.index("--cpus") + 1] == "1.0"
    assert args[args.index("--memory") + 1] == "100m"
    assert args[args.index("-v") + 1] == f"{workdir}:/work"
    assert result.cpu_s == pytest.approx(0.75)
    assert (workdir / "nano.npz.part1").exists()
    assert not (workdir / "nano.npz").exists()


def test_container_name_format(tmp_path):
    req = make_req(tmp_path, attempt=2, job=3)
    assert container_name(req) == "mcc-a-j3-generate-a2"
