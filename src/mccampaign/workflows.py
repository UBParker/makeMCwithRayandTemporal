"""Temporal workflows: a campaign starts one job workflow per job; a job runs its steps in order.

Workflow code stays deterministic: it reads no files and calls activities by name, so this
module imports nothing outside the standard library and the Temporal SDK.
"""

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, CancelledError, ChildWorkflowError, FailureError

STEP_RETRY = RetryPolicy(
    maximum_attempts=3,
    initial_interval=timedelta(seconds=5),
    backoff_coefficient=2,
    non_retryable_error_types=["RunnerUnavailable"],
)
# Step time limits are enforced by the runner: time spent queued in Ray must not count.
STEP_TIMEOUT = timedelta(days=7)
BOOKKEEPING_TIMEOUT = timedelta(minutes=1)
CHECKS_TIMEOUT = timedelta(hours=1)


# Campaign names never contain "/", so these two kinds of ID can never be equal.


def job_workflow_id(campaign: str, job: int) -> str:
    return f"job/{campaign}/{job}"


def campaign_workflow_id(campaign: str) -> str:
    return f"campaign/{campaign}"


@dataclass
class JobInput:
    campaign: str
    recipe_path: str
    job: int
    events: int
    seed: int


@dataclass
class CampaignInput:
    name: str
    recipe_path: str
    jobs: int
    events_per_job: int
    seed: int


async def _bookkeeping(name: str, *args) -> None:
    await workflow.execute_activity(
        name, args=list(args), start_to_close_timeout=BOOKKEEPING_TIMEOUT
    )


@workflow.defn
class JobWorkflow:
    def __init__(self) -> None:
        self._paused = False
        self._cancel_requested = False
        self._needs_you_step: str | None = None
        self._retry_requested = False

    @workflow.run
    async def run(self, inp: JobInput) -> str:
        steps = await workflow.execute_activity(
            "load_recipe_steps",
            inp.recipe_path,
            start_to_close_timeout=BOOKKEEPING_TIMEOUT,
            result_type=list[str],
        )
        heartbeat_s = await workflow.execute_activity(
            "step_heartbeat_timeout_s", start_to_close_timeout=BOOKKEEPING_TIMEOUT, result_type=int
        )
        for i, step in enumerate(steps):
            await workflow.wait_condition(lambda: not self._paused or self._cancel_requested)
            if self._cancel_requested or not await self._run_step(inp, step, heartbeat_s):
                for left in steps[i:]:
                    await _bookkeeping("set_flag", inp.campaign, inp.job, left, "cancelled")
                return "cancelled"
        await workflow.execute_activity(
            "run_job_checks",
            args=[inp.campaign, inp.recipe_path, inp.job],
            start_to_close_timeout=CHECKS_TIMEOUT,
            result_type=bool,
        )
        return "good"

    async def _run_step(self, inp: JobInput, step: str, heartbeat_s: int) -> bool:
        """Run the step until it succeeds (True) or the job is cancelled (False).

        When its attempts run out, the step is flagged needs_you until a person retries
        it, which starts a fresh series of attempts, or cancels the job.
        """
        while True:
            handle = workflow.start_activity(
                "run_step",
                args=[inp.campaign, inp.recipe_path, inp.job, step, inp.events, inp.seed],
                start_to_close_timeout=STEP_TIMEOUT,
                heartbeat_timeout=timedelta(seconds=heartbeat_s),
                retry_policy=STEP_RETRY,
                # Wait for the activity to kill the running step before moving on.
                cancellation_type=workflow.ActivityCancellationType.WAIT_CANCELLATION_COMPLETED,
            )
            await workflow.wait_condition(lambda: handle.done() or self._cancel_requested)
            if not handle.done():
                handle.cancel()
            try:
                await handle
                return True
            except ActivityError:
                if self._cancel_requested:
                    return False
            self._needs_you_step = step
            await _bookkeeping("set_flag", inp.campaign, inp.job, step, "needs_you")
            await workflow.wait_condition(lambda: self._retry_requested or self._cancel_requested)
            if self._cancel_requested:
                return False
            self._retry_requested = False
            await _bookkeeping("set_flag", inp.campaign, inp.job, step, None)

    @workflow.signal
    def retry_step(self, step: str) -> None:
        """Retry a step that is waiting in needs_you; ignored otherwise."""
        if step == self._needs_you_step and not self._cancel_requested:
            self._needs_you_step = None
            self._retry_requested = True

    @workflow.signal
    def cancel_job(self) -> None:
        self._cancel_requested = True

    @workflow.signal
    def pause(self) -> None:
        self._paused = True

    @workflow.signal
    def resume(self) -> None:
        self._paused = False


@workflow.defn
class CampaignWorkflow:
    def __init__(self) -> None:
        self._paused = False
        self._jobs: list[workflow.ChildWorkflowHandle] = []

    @workflow.run
    async def run(self, inp: CampaignInput) -> dict:
        await _bookkeeping(
            "record_campaign", inp.name, inp.recipe_path, inp.jobs, inp.events_per_job, inp.seed
        )
        for job in range(1, inp.jobs + 1):
            handle = await workflow.start_child_workflow(
                JobWorkflow.run,
                JobInput(inp.name, inp.recipe_path, job, inp.events_per_job, inp.seed),
                id=job_workflow_id(inp.name, job),
            )
            self._jobs.append(handle)
            if self._paused:
                await self._tell(handle, JobWorkflow.pause)
        counts = {"good": 0, "needs_you": 0, "cancelled": 0}
        for outcome in await asyncio.gather(*(self._outcome(h) for h in self._jobs)):
            counts[outcome] += 1
        await workflow.execute_activity(
            "run_campaign_checks",
            args=[inp.name, inp.recipe_path],
            start_to_close_timeout=CHECKS_TIMEOUT,
            result_type=bool,
        )
        await workflow.wait_condition(workflow.all_handlers_finished)
        return counts

    @staticmethod
    async def _outcome(handle: workflow.ChildWorkflowHandle) -> str:
        try:
            return await handle
        except ChildWorkflowError as err:
            # A job cancelled from outside counts as cancelled; any other failure needs a person.
            return "cancelled" if isinstance(err.cause, CancelledError) else "needs_you"

    @staticmethod
    async def _tell(handle: workflow.ChildWorkflowHandle, signal) -> None:
        try:
            await handle.signal(signal)
        except FailureError:
            pass  # the job has already finished

    @workflow.signal
    async def pause(self) -> None:
        self._paused = True
        await asyncio.gather(*(self._tell(h, JobWorkflow.pause) for h in self._jobs))

    @workflow.signal
    async def resume(self) -> None:
        self._paused = False
        await asyncio.gather(*(self._tell(h, JobWorkflow.resume) for h in self._jobs))

    @workflow.query
    def is_paused(self) -> bool:
        """Whether the last pause or resume signal was a pause; the web page shows it."""
        return self._paused
