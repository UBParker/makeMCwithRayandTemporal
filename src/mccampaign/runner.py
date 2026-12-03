"""Runners execute one step of one job and leave its outputs as per-attempt temp files."""

import os
import re
import shlex
import shutil
import subprocess
import time
from dataclasses import dataclass

import numpy as np

from mccampaign.recipe import Step, render_command
from mccampaign.storage import Storage

LOG_TAIL_LINES = 40
_TIME_LINE = re.compile(r"MCC_TIME real=([\d.]+) user=([\d.]+) sys=([\d.]+)")


@dataclass(frozen=True)
class StepRequest:
    campaign: str
    job: int
    step: Step
    image: str
    workdir: str
    events: int
    seed: int
    first_event: int
    attempt: int


@dataclass(frozen=True)
class StepResult:
    wall_s: float
    cpu_s: float
    log_tail: str
    events: int | None


class StepFailed(Exception):
    """The step exited non-zero; the message carries the last log lines."""


class StepTimeout(StepFailed):
    """The step ran past its time limit and was killed."""


class RunnerUnavailable(Exception):
    """The runner cannot start steps at all, e.g. Docker is not running."""


def container_name(req: StepRequest) -> str:
    return f"mcc-{req.campaign}-j{req.job}-{req.step.name}-a{req.attempt}"


def container_prefix(campaign: str, job: int, step_name: str) -> str:
    """Name prefix shared by every attempt of one step; the attempt number follows it."""
    return f"mcc-{campaign}-j{job}-{step_name}-a"


def part_path(req: StepRequest, name: str) -> str:
    final = os.path.join(req.workdir, name)
    return Storage(req.workdir).tmp_path(final, req.attempt)


def _tail(text: str) -> str:
    return "\n".join(text.splitlines()[-LOG_TAIL_LINES:])


class FakeRunner:
    """Stand-in runner for tests and demos: sleeps, then writes the outputs itself."""

    def run(self, req: StepRequest) -> StepResult:
        start, cpu_start = time.monotonic(), time.process_time()
        os.makedirs(req.workdir, exist_ok=True)
        self._maybe_fail(req)
        time.sleep(float(os.environ.get("MCC_FAKE_SLEEP", "0.2")))
        for name in req.step.outputs:
            self._write_output(req, name)
        log = f"fake {req.step.name} job {req.job} attempt {req.attempt}: {req.events} events"
        return StepResult(
            wall_s=time.monotonic() - start,
            cpu_s=time.process_time() - cpu_start,
            log_tail=log,
            events=req.events,
        )

    def kill(self, req: StepRequest) -> None:
        pass

    def cleanup(self, campaign: str, job: int, step_name: str) -> None:
        pass

    def _maybe_fail(self, req: StepRequest) -> None:
        """Raise while the attempt is within the count given in {workdir}/../FAIL."""
        campaign_dir = os.path.dirname(os.path.normpath(req.workdir))
        fail_file = os.path.join(campaign_dir, "FAIL")
        if not os.path.exists(fail_file):
            return
        with open(fail_file) as f:
            rules = [line.split() for line in f if line.strip()]
        for job, step_name, attempts_to_fail in rules:
            if int(job) == req.job and step_name == req.step.name:
                if req.attempt <= int(attempts_to_fail):
                    # One line per injected failure, so tests can count calls.
                    with open(fail_file + ".calls", "a") as calls:
                        calls.write(f"{req.job} {req.step.name} {req.attempt}\n")
                    raise StepFailed("injected")

    def _write_output(self, req: StepRequest, name: str) -> None:
        path = part_path(req, name)
        if name.endswith(".npz"):
            rng = np.random.default_rng(req.seed)
            event = np.arange(req.first_event, req.first_event + req.events)
            pt = rng.exponential(scale=20.0, size=req.events)
            eta = rng.uniform(-2.5, 2.5, size=req.events)
            # A file object, because np.savez appends ".npz" to a path that lacks it.
            with open(path, "wb") as f:
                np.savez(f, event=event, pt=pt, eta=eta)
        else:
            with open(path, "w") as f:
                f.write(f"fake {name} job={req.job} seed={req.seed} events={req.events}\n")


class DockerRunner:
    """Runs the step's command in a container, with the job directory mounted at /work.

    The command runs in a per-attempt scratch directory, with the step's inputs linked in,
    so it never writes a final name; its outputs are then moved to their temp names.
    """

    def run(self, req: StepRequest) -> StepResult:
        self._check_docker()
        scratch_name = f".{req.step.name}-a{req.attempt}"
        scratch = os.path.join(req.workdir, scratch_name)
        shutil.rmtree(scratch, ignore_errors=True)
        os.makedirs(scratch)
        try:
            for name in req.step.inputs:
                os.symlink(os.path.join("..", name), os.path.join(scratch, name))
            log, wall_s = self._run_container(req, scratch_name)
            for name in req.step.outputs:
                produced = os.path.join(scratch, name)
                if not os.path.exists(produced):
                    raise StepFailed(f"{req.step.name} did not produce {name}\n{_tail(log)}")
                os.replace(produced, part_path(req, name))
        finally:
            shutil.rmtree(scratch, ignore_errors=True)
        timing = _TIME_LINE.findall(log)
        cpu_s = float(timing[-1][1]) + float(timing[-1][2]) if timing else 0.0
        return StepResult(wall_s=wall_s, cpu_s=cpu_s, log_tail=_tail(log), events=None)

    def kill(self, req: StepRequest) -> None:
        _docker("kill", container_name(req))

    def cleanup(self, campaign: str, job: int, step_name: str) -> None:
        """Kill leftover containers from any attempt of this step. Never raises."""
        prefix = container_prefix(campaign, job, step_name)
        listing = _docker("ps", "--format", "{{.Names}}", "--filter", f"name={prefix}")
        if listing is None:
            return
        for name in listing.split():
            if name.startswith(prefix) and name[len(prefix):].isdigit():
                _docker("kill", name)

    def _check_docker(self) -> None:
        try:
            info = subprocess.run(["docker", "info"], capture_output=True, text=True, timeout=30)
        except (OSError, subprocess.TimeoutExpired) as e:
            raise RunnerUnavailable(f"Docker is not running or not installed: {e}") from e
        if info.returncode != 0:
            raise RunnerUnavailable(f"Docker is not running: {info.stderr.strip()}")

    def _run_container(self, req: StepRequest, scratch_name: str) -> tuple[str, float]:
        step = req.step
        command = render_command(
            step, job=req.job, events=req.events, seed=req.seed, first_event=req.first_event
        )
        script = (
            f"cd /work/{scratch_name} && "
            "TIMEFORMAT='MCC_TIME real=%R user=%U sys=%S' && "
            f"time ( {command} )"
        )
        args = [
            "docker", "run", "--rm", "--platform", "linux/amd64",
            "--name", container_name(req),
            "--cpus", str(step.cpus),
            "--memory", f"{step.memory_mb}m",
            # Absolute, since Docker reads a relative source as a named volume.
            "-v", f"{os.path.abspath(req.workdir)}:/work",
            req.image, "/bin/bash", "-lc", script,
        ]
        start = time.monotonic()
        proc = subprocess.Popen(args, stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)
        try:
            log, _ = proc.communicate(timeout=step.timeout_s)
        except subprocess.TimeoutExpired:
            _docker("kill", container_name(req))
            proc.kill()
            log, _ = proc.communicate()
            raise StepTimeout(
                f"{step.name} ran past {step.timeout_s}s and was killed\n{_tail(log)}"
            ) from None
        if proc.returncode != 0:
            raise StepFailed(f"{step.name} exited with code {proc.returncode}\n{_tail(log)}")
        return log, time.monotonic() - start


def _docker(*args: str) -> str | None:
    """Run a docker command; return its stdout, or None if Docker could not do it."""
    try:
        done = subprocess.run(["docker", *args], capture_output=True, text=True, timeout=30)
    except (OSError, subprocess.TimeoutExpired):
        return None
    return done.stdout if done.returncode == 0 else None


def get_runner(name: str) -> FakeRunner | DockerRunner:
    if name == "fake":
        return FakeRunner()
    if name == "docker":
        return DockerRunner()
    raise ValueError(f"unknown runner {name!r}; expected 'fake' or 'docker'")
