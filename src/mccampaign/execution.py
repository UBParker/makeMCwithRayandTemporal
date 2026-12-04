"""Run steps as Ray tasks, sized by CPU and by a custom "docker_mb" memory resource."""

import os
import threading

import ray

from mccampaign.runner import StepRequest, StepResult, get_runner


def init_ray(
    address: str | None,
    docker_memory_mb: int,
    num_cpus: int | None = None,
    dashboard: bool = False,
) -> None:
    """Connect to Ray, or start a local Ray. Does nothing if Ray is already initialised.

    The custom resource stands for the memory Docker may use: Ray itself sees the
    machine's full memory, not the limit of the Docker VM. A local Ray serves its
    dashboard on http://localhost:8265 only when asked (the worker asks; tests do not).
    """
    if ray.is_initialized():
        return
    if address:
        ray.init(address=address)
    else:
        ray.init(
            num_cpus=num_cpus,
            resources={"docker_mb": docker_memory_mb},
            include_dashboard=dashboard,
        )


# Runner settings read from the environment. Ray's worker processes keep the environment
# Ray started with, so the submitting process's current values are passed with each task.
# This exists only so the fake runner's sleep can vary per test; note that each distinct
# value makes Ray start a separate pool of worker processes.
_FORWARDED_ENV = ("MCC_FAKE_SLEEP",)

# The Ray task this process last started for each (campaign, job, step), until it ends.
_running: dict[tuple[str, int, str], "ray.ObjectRef"] = {}
_running_lock = threading.Lock()


@ray.remote
def _run_step(req: StepRequest, runner_name: str) -> StepResult:
    return get_runner(runner_name).run(req)


def submit_step(req: StepRequest, runner_name: str) -> "ray.ObjectRef":
    """Start the step as a Ray task; the returned ref resolves to a StepResult."""
    env_vars = {k: os.environ[k] for k in _FORWARDED_ENV if k in os.environ}
    # Temporal is the only layer that retries, so Ray retries are off.
    ref = _run_step.options(
        num_cpus=req.step.cpus,
        resources={"docker_mb": req.step.memory_mb},
        max_retries=0,
        # Only to vary the fake runner's sleep per test (see _FORWARDED_ENV).
        runtime_env={"env_vars": env_vars} if env_vars else None,
    ).remote(req, runner_name)
    key = (req.campaign, req.job, req.step.name)
    with _running_lock:
        _running[key] = ref
    ref.future().add_done_callback(lambda _: _forget(key, ref))
    return ref


def _forget(key: tuple[str, int, str], ref: "ray.ObjectRef") -> None:
    with _running_lock:
        if _running.get(key) is ref:
            del _running[key]


def cancel_step(ref: "ray.ObjectRef", req: StepRequest, runner_name: str) -> None:
    ray.cancel(ref, force=True)
    get_runner(runner_name).kill(req)


def cleanup_step(campaign: str, job: int, step_name: str, runner_name: str) -> None:
    """Kill the Ray task and containers left running by earlier attempts of this step."""
    with _running_lock:
        leftover = _running.pop((campaign, job, step_name), None)
    if leftover is not None:
        ray.cancel(leftover, force=True)
    get_runner(runner_name).cleanup(campaign, job, step_name)
