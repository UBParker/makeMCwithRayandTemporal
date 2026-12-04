import os
import subprocess
import threading
import time
from dataclasses import replace

import numpy as np
import pytest

from mccampaign.recipe import Step
from mccampaign.runner import (
    KILL_FILE,
    UPSTREAM_COMMITS_FILE,
    DockerRunner,
    FakeRunner,
    RunnerUnavailable,
    StepFailed,
    StepRequest,
    container_name,
    request_kill,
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


RECONSTRUCT = Step(
    name="reconstruct",
    command="reco gen.root",
    inputs=("gen.root",),
    outputs=("reco.root",),
    cpus=1.0,
    memory_mb=100,
    timeout_s=30,
)


def test_fake_runner_malformed_fail_line_names_file_and_line(tmp_path):
    (tmp_path / "a").mkdir()
    fail_file = tmp_path / "a" / "FAIL"
    fail_file.write_text("1 generate 2\n1 generate\n")
    with pytest.raises(ValueError, match=rf"{fail_file} line 2"):
        FakeRunner().run(make_req(tmp_path / "a" / "job-1", attempt=5))


def test_fake_runner_stops_when_its_attempt_is_killed(tmp_path, monkeypatch):
    monkeypatch.setenv("MCC_FAKE_SLEEP", "5")
    workdir = tmp_path / "a" / "job-1"
    workdir.mkdir(parents=True)
    threading.Timer(0.3, request_kill, (str(workdir), "generate", 1)).start()
    started = time.monotonic()
    with pytest.raises(StepFailed, match="killed"):
        FakeRunner().run(make_req(workdir))
    assert time.monotonic() - started < 2
    assert not (workdir / KILL_FILE).exists()
    assert not (workdir / "nano.npz.part1").exists()


def test_fake_runner_ignores_a_kill_for_another_attempt(tmp_path):
    workdir = tmp_path / "a" / "job-1"
    request_kill(str(workdir), "generate", 1)
    FakeRunner().run(make_req(workdir, attempt=2))
    assert (workdir / "nano.npz.part2").exists()


def test_fake_runner_has_no_docker_lineage(tmp_path):
    result = FakeRunner().run(make_req(tmp_path / "a" / "job-1"))
    assert result.image_digest is None and result.upstream_commit is None


class FakeDocker:
    """Stands in for the docker CLI: `docker info`, `image inspect`, `ps -a`, `rm -f`."""

    def __init__(self, workdir, outputs=("nano.npz",), scratch=".generate-a1", listing=""):
        self.workdir, self.outputs, self.scratch, self.listing = workdir, outputs, scratch, listing
        self.calls, self.started, self.seen_inputs = [], [], {}

    def run(self, args, **kwargs):
        self.calls.append(args[1:])
        out = ""
        if args[1:3] == ["image", "inspect"]:
            out = "cmsopendata/img@sha256:abc\n"
        elif args[1:3] == ["ps", "-a"]:
            out = self.listing
        return subprocess.CompletedProcess(args, 0, stdout=out, stderr="")

    def popen(self, args, **kwargs):
        fake = self

        class _Proc:
            returncode = 0

            def __init__(self):
                fake.started.append(args)
                scratch = fake.workdir / fake.scratch
                for entry in scratch.iterdir():
                    fake.seen_inputs[entry.name] = (os.readlink(entry), entry.resolve())
                for name in fake.outputs:
                    (scratch / name).write_bytes(b"x")

            def communicate(self, timeout=None):
                return "MCC_TIME real=1.00 user=0.70 sys=0.05\n", None

        return _Proc()

    def install(self, monkeypatch):
        monkeypatch.setattr("mccampaign.runner.subprocess.run", self.run)
        monkeypatch.setattr("mccampaign.runner.subprocess.Popen", self.popen)


def test_docker_inputs_resolve_inside_the_mounted_job_folder(monkeypatch, tmp_path):
    workdir = tmp_path / "a" / "job-1"
    workdir.mkdir(parents=True)
    (workdir / "gen.root").write_bytes(b"g")
    docker = FakeDocker(workdir, outputs=("reco.root",), scratch=".reconstruct-a1")
    docker.install(monkeypatch)
    DockerRunner().run(replace(make_req(workdir), step=RECONSTRUCT))
    link, resolved = docker.seen_inputs["gen.root"]
    # Relative and inside /work, so it resolves the same way in the container.
    assert link == "../gen.root"
    assert resolved == (workdir / "gen.root").resolve()


def test_docker_mounts_extra_folders_read_only(monkeypatch, tmp_path):
    workdir = tmp_path / "a" / "job-1"
    tools = tmp_path / "upstream"
    tools.mkdir()
    (tools / UPSTREAM_COMMITS_FILE).write_text("ToolA abc123\nToolB def456\n")
    docker = FakeDocker(workdir)
    docker.install(monkeypatch)
    req = replace(make_req(workdir), mounts=((str(tools), "/upstream"),))
    result = DockerRunner().run(req)
    (args,) = docker.started
    volumes = [args[i + 1] for i, a in enumerate(args) if a == "-v"]
    assert volumes == [f"{workdir}:/work", f"{tools}:/upstream:ro"]
    assert result.image_digest == "cmsopendata/img@sha256:abc"
    assert result.upstream_commit == "ToolA abc123; ToolB def456"


def test_docker_missing_mount_folder_is_runner_unavailable(monkeypatch, tmp_path):
    FakeDocker(tmp_path).install(monkeypatch)
    req = replace(make_req(tmp_path / "job-1"), mounts=((str(tmp_path / "nope"), "/upstream"),))
    with pytest.raises(RunnerUnavailable, match="setup_cms.sh"):
        DockerRunner().run(req)


def test_docker_cleanup_removes_created_and_exited_containers(monkeypatch, tmp_path):
    listing = "mcc-a-j1-generate-a1\nmcc-a-j1-generate-a2\nmcc-a-j1-generate-ab\nmcc-a-j10-generate-a1\n"
    docker = FakeDocker(tmp_path, listing=listing)
    docker.install(monkeypatch)
    DockerRunner().cleanup("a", 1, "generate")
    assert docker.calls[0][:2] == ["ps", "-a"]
    removed = [c for c in docker.calls if c[:2] == ["rm", "-f"]]
    assert removed == [["rm", "-f", "mcc-a-j1-generate-a1"], ["rm", "-f", "mcc-a-j1-generate-a2"]]

