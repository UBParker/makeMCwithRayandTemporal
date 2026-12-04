"""Temporal activities: record a campaign, run one step of one job, set cell flags, run checks."""

import asyncio
import time
from collections.abc import Callable
from dataclasses import dataclass

from ray.exceptions import RayTaskError
from temporalio import activity
from temporalio.exceptions import ApplicationError

from mccampaign.catalog import Catalog
from mccampaign.checks import campaign_checks, job_checks
from mccampaign.config import Settings, load_settings
from mccampaign.execution import cancel_step, cleanup_step, submit_step
from mccampaign.recipe import Recipe, load_recipe, recipe_hash
from mccampaign.runner import StepRequest, StepResult
from mccampaign.seeds import derive_seed, first_event
from mccampaign.storage import Storage

HEARTBEAT_EVERY_S = 10.0


def heartbeat_interval_s(heartbeat_timeout_s: float | None) -> float:
    """Every 10 s, or more often when the timeout is short, so one late beat is not fatal."""
    if not heartbeat_timeout_s:
        return HEARTBEAT_EVERY_S
    return min(HEARTBEAT_EVERY_S, heartbeat_timeout_s / 4)


# Settings, storage and catalog are built once per worker process, on first use.


@dataclass(frozen=True)
class _Context:
    settings: Settings
    storage: Storage
    catalog: Catalog


_settings_factory: Callable[[], Settings] = load_settings
_context: _Context | None = None


def set_settings_factory(factory: Callable[[], Settings]) -> None:
    """Choose where activities in this process get their Settings (the worker and tests)."""
    global _settings_factory, _context
    if _context is not None:
        _context.catalog.engine.dispose()
    _settings_factory = factory
    _context = None


def _ctx() -> _Context:
    global _context
    if _context is None:
        s = _settings_factory()
        _context = _Context(s, Storage(s.storage_root), Catalog(s.catalog_url))
    return _context


# Small activities used by the workflows.


@activity.defn
async def load_recipe_steps(recipe_path: str) -> list[str]:
    return [step.name for step in load_recipe(recipe_path).steps]


@activity.defn
async def step_heartbeat_timeout_s() -> int:
    """The worker's heartbeat timeout; workflows cannot read settings themselves."""
    return _ctx().settings.heartbeat_timeout_s


@activity.defn
async def record_campaign(
    name: str, recipe_path: str, jobs: int, events_per_job: int, seed: int
) -> None:
    """Create the campaign row; a retry of this activity finds it already there."""
    catalog = _ctx().catalog
    recipe = load_recipe(recipe_path)
    wanted = (recipe.name, recipe_hash(recipe), recipe.image, jobs, events_per_job, seed)
    existing = catalog.get_campaign(name)
    if existing is None:
        catalog.create_campaign(name, *wanted)
        return
    found = (
        existing.recipe_name,
        existing.recipe_hash,
        existing.image,
        existing.jobs,
        existing.events_per_job,
        existing.seed,
    )
    if found != wanted:
        raise ApplicationError(
            f"campaign {name!r} already exists with different settings", non_retryable=True
        )


@activity.defn
async def set_flag(campaign: str, job: int, step: str, flag: str | None) -> None:
    _ctx().catalog.set_flag(campaign, job, step, flag)


@activity.defn
async def run_job_checks(campaign: str, recipe_path: str, job: int) -> bool:
    """Run and store the job's checks; True if all passed."""
    ctx = _ctx()
    recipe = load_recipe(recipe_path)

    def run() -> bool:
        events = ctx.catalog.get_campaign(campaign).events_per_job
        results = job_checks(ctx.catalog, ctx.storage, recipe, campaign, job, events)
        return _store_checks(ctx, campaign, job, results)

    return await asyncio.to_thread(run)


@activity.defn
async def run_campaign_checks(campaign: str, recipe_path: str) -> bool:
    """Run and store the campaign-wide checks; True if all passed."""
    ctx = _ctx()
    recipe = load_recipe(recipe_path)

    def run() -> bool:
        results = campaign_checks(ctx.catalog, ctx.storage, recipe, campaign)
        return _store_checks(ctx, campaign, None, results)

    return await asyncio.to_thread(run)


def _store_checks(
    ctx: _Context, campaign: str, job: int | None, results: list[tuple[str, bool, dict]]
) -> bool:
    for name, ok, detail in results:
        ctx.catalog.record_check(campaign, job, name, ok, detail)
    return all(ok for _, ok, _ in results)


# Running one step.


@activity.defn
async def run_step(
    campaign: str, recipe_path: str, job: int, step_name: str, events: int, campaign_seed: int
) -> None:
    """Run one step of one job, unless its outputs are already in place.

    Raises ApplicationError, typed with the runner's exception name, when the step fails.
    """
    ctx = _ctx()
    recipe = load_recipe(recipe_path)
    index = [s.name for s in recipe.steps].index(step_name)
    step = recipe.steps[index]
    req = StepRequest(
        campaign=campaign,
        job=job,
        step=step,
        image=recipe.image,
        workdir=await asyncio.to_thread(ctx.storage.ensure_job_dir, campaign, job),
        events=events,
        seed=derive_seed(campaign_seed, job, index),
        first_event=first_event(job),
        attempt=activity.info().attempt,
    )
    if await asyncio.to_thread(_reuse_or_adopt, ctx, recipe, req):
        return
    attempt_id = await asyncio.to_thread(_prepare_attempt, ctx, req)
    await _run_attempt(ctx, recipe, req, attempt_id)


def _reuse_or_adopt(ctx: _Context, recipe: Recipe, req: StepRequest) -> bool:
    """True if every output already exists: recorded with a matching checksum, or adopted.

    A final file with no catalog record (the worker stopped between renaming it and
    recording it) is recorded now, attributed to the current attempt.
    """
    outputs = req.step.outputs
    finals = {name: ctx.storage.path(req.campaign, req.job, name) for name in outputs}
    if not outputs or not all(ctx.storage.exists(p) for p in finals.values()):
        return False
    unrecorded = []
    for name, path in finals.items():
        artifact = ctx.catalog.get_artifact(req.campaign, req.job, name)
        if artifact is None:
            unrecorded.append(name)
        elif artifact.checksum != ctx.storage.checksum(path):
            return False
    if not unrecorded:
        return True
    attempt_id = ctx.catalog.start_attempt(
        req.campaign, req.job, req.step.name, req.attempt, req.seed
    )
    for name in unrecorded:
        _record_output(ctx, recipe, req, name, attempt_id, events=None)
    ctx.catalog.finish_attempt(
        attempt_id,
        ok=True,
        wall_s=0.0,
        cpu_s=0.0,
        error=None,
        log_tail="adopted outputs left by an earlier attempt; the step did not run",
    )
    return True


def _prepare_attempt(ctx: _Context, req: StepRequest) -> int:
    """Clear what earlier attempts left behind, then record the new attempt."""
    cleanup_step(req.campaign, req.job, req.step.name, ctx.settings.runner)
    for attempt in ctx.catalog.attempts(req.campaign):
        if (attempt.job, attempt.step, attempt.ok) == (req.job, req.step.name, None):
            ctx.catalog.finish_attempt(
                attempt.id,
                ok=False,
                wall_s=0.0,
                cpu_s=0.0,
                error="abandoned: its worker stopped before the step finished",
                log_tail="",
            )
    for name in req.step.outputs:
        final = ctx.storage.path(req.campaign, req.job, name)
        for stale in ctx.storage.fs.glob(f"{final}.part*"):
            ctx.storage.fs.rm(stale)
    return ctx.catalog.start_attempt(req.campaign, req.job, req.step.name, req.attempt, req.seed)


async def _run_attempt(ctx: _Context, recipe: Recipe, req: StepRequest, attempt_id: int) -> None:
    runner = ctx.settings.runner
    started = time.monotonic()
    ref = submit_step(req, runner)
    try:
        result = await _wait_with_heartbeats(ref)
        await asyncio.to_thread(_commit_outputs, ctx, recipe, req, attempt_id, result)
    except asyncio.CancelledError:
        # Cancelled by the job, or by a worker shutting down (Temporal then retries the step).
        await asyncio.to_thread(cancel_step, ref, req, runner)
        details = activity.cancellation_details()
        reason = "worker shut down" if details and details.worker_shutdown else "cancelled"
        await asyncio.to_thread(
            ctx.catalog.finish_attempt,
            attempt_id,
            ok=False,
            wall_s=time.monotonic() - started,
            cpu_s=0.0,
            error=reason,
            log_tail="",
        )
        raise
    except Exception as e:
        cause = e.cause if isinstance(e, RayTaskError) and e.cause is not None else e
        error, _, log_tail = str(cause).partition("\n")
        await asyncio.to_thread(
            ctx.catalog.finish_attempt,
            attempt_id,
            ok=False,
            wall_s=time.monotonic() - started,
            cpu_s=0.0,
            error=error or type(cause).__name__,
            log_tail=log_tail,
        )
        # Typed with the runner's exception name, which the retry policy matches on.
        raise ApplicationError(error, type=type(cause).__name__) from None


async def _wait_with_heartbeats(ref) -> StepResult:
    timeout = activity.info().heartbeat_timeout
    interval = heartbeat_interval_s(timeout.total_seconds() if timeout else None)
    done = asyncio.wrap_future(ref.future())
    # Read the outcome even if nobody awaits it any more (after a cancel), so asyncio
    # does not log "exception never retrieved".
    done.add_done_callback(lambda f: f.cancelled() or f.exception())
    activity.heartbeat()
    while not done.done():
        await asyncio.wait({done}, timeout=interval)
        activity.heartbeat()
    return done.result()


def _commit_outputs(
    ctx: _Context, recipe: Recipe, req: StepRequest, attempt_id: int, result: StepResult
) -> None:
    for name in req.step.outputs:
        final = ctx.storage.path(req.campaign, req.job, name)
        ctx.storage.commit(ctx.storage.tmp_path(final, req.attempt), final)
        _record_output(ctx, recipe, req, name, attempt_id, events=result.events)
    ctx.catalog.finish_attempt(
        attempt_id,
        ok=True,
        wall_s=result.wall_s,
        cpu_s=result.cpu_s,
        error=None,
        log_tail=result.log_tail,
    )


def _record_output(
    ctx: _Context,
    recipe: Recipe,
    req: StepRequest,
    name: str,
    attempt_id: int,
    events: int | None,
) -> None:
    path = ctx.storage.path(req.campaign, req.job, name)
    inputs = []
    for input_name in req.step.inputs:
        artifact = ctx.catalog.get_artifact(req.campaign, req.job, input_name)
        inputs.append({"name": input_name, "checksum": artifact.checksum if artifact else None})
    ctx.catalog.record_artifact(
        req.campaign,
        req.job,
        req.step.name,
        name,
        path,
        ctx.storage.checksum(path),
        ctx.storage.size(path),
        events,
        attempt_id,
        lineage={
            "recipe": recipe.name,
            "recipe_hash": recipe_hash(recipe),
            "image": recipe.image,
            "image_digest": None,  # not looked up in this version
            "upstream_commit": None,  # not known to the recipe in this version
            "seed": req.seed,
            "inputs": inputs,
            "attempt": req.attempt,
        },
    )


ALL = [
    load_recipe_steps,
    step_heartbeat_timeout_s,
    record_campaign,
    set_flag,
    run_step,
    run_job_checks,
    run_campaign_checks,
]
