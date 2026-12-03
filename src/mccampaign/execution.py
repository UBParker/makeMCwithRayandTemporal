"""Run steps as Ray tasks, sized by CPU and by a custom "docker_mb" memory resource."""

import os

import ray

from mccampaign.runner import StepRequest, StepResult, get_runner


def init_ray(address: str | None, docker_memory_mb: int, num_cpus: int | None = None) -> None:
    """Connect to Ray, or start a local Ray. Does nothing if Ray is already initialised.

    The custom resource stands for the memory Docker may use: Ray itself sees the
    machine's full memory, not the limit of the Docker VM.
    """
    if ray.is_initialized():
        return
    if address:
        ray.init(address=address)
    else:
        ray.init(num_cpus=num_cpus, resources={"docker_mb": docker_memory_mb})


# Runner settings read from the environment. Ray's worker processes keep the environment
# Ray started with, so the submitting process's current values are passed with each task.
_FORWARDED_ENV = ("MCC_FAKE_SLEEP",)


@ray.remote
def _run_step(req: StepRequest, runner_name: str) -> StepResult:
    return get_runner(runner_name).run(req)


def submit_step(req: StepRequest, runner_name: str) -> "ray.ObjectRef":
    """Start the step as a Ray task; the returned ref resolves to a StepResult."""
    env_vars = {k: os.environ[k] for k in _FORWARDED_ENV if k in os.environ}
    # Temporal is the only layer that retries, so Ray retries are off.
    return _run_step.options(
        num_cpus=req.step.cpus,
        resources={"docker_mb": req.step.memory_mb},
        max_retries=0,
        runtime_env={"env_vars": env_vars} if env_vars else None,
    ).remote(req, runner_name)


def cancel_step(ref: "ray.ObjectRef", req: StepRequest, runner_name: str) -> None:
    ray.cancel(ref, force=True)
    get_runner(runner_name).kill(req)


def cleanup_step(campaign: str, job: int, step_name: str, runner_name: str) -> None:
    """Kill leftover containers from earlier attempts of this step."""
    get_runner(runner_name).cleanup(campaign, job, step_name)
