"""FastAPI routes: campaign list, job grid, cell detail, and the buttons that signal Temporal.

Grid contents come from the catalog. Pages also ask Temporal, briefly cached, whether the
campaign workflow is still running and, while it runs, whether it is paused (its is_paused
query); if Temporal cannot be reached they show the grid alone.
"""

import asyncio
import logging
import os
import re
import secrets
import time
from datetime import UTC, datetime
from pathlib import Path
from urllib.parse import quote

from fastapi import FastAPI, Form, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import HTMLResponse, RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates
from jinja2 import ChoiceLoader, DictLoader, Environment, FileSystemLoader
from starlette.exceptions import HTTPException as StarletteHTTPException
from temporalio.client import Client, WorkflowExecutionStatus
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from mccampaign.catalog import AttemptRow, Catalog
from mccampaign.config import DEFAULT_CONFIG, Settings, load_settings
from mccampaign.cost import cost_summary
from mccampaign.recipe import Recipe, load_recipe
from mccampaign.seeds import SEED_MAX
from mccampaign.status import cell_status
from mccampaign.workflows import (
    CampaignInput,
    CampaignWorkflow,
    campaign_workflow_id,
    job_workflow_id,
)

HERE = Path(__file__).parent
log = logging.getLogger(__name__)


def _repo_root() -> Path:
    """The folder holding pyproject.toml, above this file."""
    for folder in Path(__file__).resolve().parents:
        if (folder / "pyproject.toml").is_file():
            return folder
    raise RuntimeError("cannot find the repository root (no pyproject.toml above the package)")


REPO_ROOT = _repo_root()
RECIPES_DIR = REPO_ROOT / "recipes"
TEMPORAL_UI = "http://localhost:8233"
RAY_UI = "http://localhost:8265"
GRID_POLL = "every 3s"
STARTING_REFRESH_S = 2
STARTING_TIMEOUT_S = 60
# How long a campaign workflow's status from Temporal is reused, so polling does not ask
# Temporal every few seconds per open page; and how long one status request may take.
STATUS_TTL_S = 5
STATUS_TIMEOUT_S = 2
# How long the is_paused query may take; with no worker running, Temporal holds it until then.
QUERY_TIMEOUT_S = 1

NAME_PATTERN = re.compile(r"[a-z0-9-]{1,40}")
NAME_MAX = 40
# ASCII digits only: str.isdigit() also accepts "²", which int() refuses.
NUMBER = re.compile(r"[0-9]{1,7}")
MAX_JOBS = 500
MAX_EVENTS = 100_000

STATUSES = ("good", "running", "retrying", "needs_you", "cancelled", "waiting")
NOTICES = {
    "pause": "Pause sent: no new step starts; running steps finish.",
    "resume": "Resume sent.",
    "retry": "Retry sent.",
    "cancel": "Cancel sent: the job's running step is stopped.",
}


# Seconds on a monotonic clock; tests replace it to age a start request.
_clock = time.monotonic


def load_default_settings() -> Settings:
    """Settings from $MCC_CONFIG, else the repository's config/laptop.yaml."""
    return load_settings(os.environ.get("MCC_CONFIG") or str(REPO_ROOT / DEFAULT_CONFIG))


def app_from_env() -> FastAPI:
    """Factory for `uvicorn --factory mccampaign.web.app:app_from_env`."""
    return create_app(load_default_settings())


# Recipes.


def recipe_files() -> dict[str, Path]:
    """Recipe choices for the form: file stem to path, from recipes/*.yaml."""
    return {p.stem: p for p in sorted(RECIPES_DIR.glob("*.yaml"))}


def _recipe_named(name: str) -> Recipe | None:
    """The recipe whose `name` field matches a campaign's recipe_name, if one is on disk."""
    for path in recipe_files().values():
        try:
            recipe = load_recipe(str(path))
        except Exception:  # a broken recipe file must not take the grid down
            continue
        if recipe.name == name:
            return recipe
    return None


# Turning catalog rows into what the templates show.


def _duration(seconds: float | None) -> str:
    seconds = seconds or 0.0
    if seconds < 59.5:
        return f"{round(seconds)} s"
    return f"{round(seconds / 60)} min"


def _cell_text(status: str, attempts: list[AttemptRow], max_attempts: int) -> str:
    last = attempts[-1] if attempts else None
    if status == "good":
        return f"✓ {_duration(last.wall_s)}"
    if status == "running":
        return "▶ running"
    if status == "retrying":
        # A finished failure means the next attempt is the one waiting to run.
        n = last.attempt if last.ok is None else last.attempt + 1
        return f"↻ retry {min(n, max_attempts)} of {max_attempts}"
    if status == "needs_you":
        return f"✕ failed {last.attempt if last else max_attempts} of {max_attempts}"
    if status == "cancelled":
        return "– cancelled"
    return "waiting"


def _cell_title(status: str, attempts: list[AttemptRow], now: datetime) -> str:
    if status == "running" or (status == "retrying" and attempts[-1].ok is None):
        minutes = int((now - attempts[-1].started_at).total_seconds() // 60)
        return f"running for {minutes} min"
    return {
        "good": "good",
        "retrying": "retrying by itself",
        "needs_you": "gave up, needs you",
        "cancelled": "cancelled",
        "waiting": "waiting",
    }[status]


def _percent(fraction: float) -> str:
    if 0 < fraction < 0.01:
        return "under 1%"
    return f"{round(fraction * 100)}%"


def _per_event(value: float) -> str:
    if value >= 100:
        return f"{value:.0f}"
    if value >= 1:
        return f"{value:.1f}"
    return f"{value:.2g}"


ESTIMATE_NOTE = ("Estimated figures include failed attempts and use wall time where CPU time "
                 "was not recorded.")


def _cost_line(summary: dict | None, closed: bool) -> dict:
    """The cost line; "so far" unless the workflow is known closed and no step is open."""
    if summary is None:
        return {"label": "Cost:", "text": "recipe file not found", "parts": [], "note": None}
    if summary["cpu_s_per_event"] is None:
        return {"label": "Cost:", "text": "no events yet", "parts": [], "note": None}
    label = "Cost" if closed and not summary["unfinished"] else "Cost so far"
    if summary["estimated"]:
        label += " (estimated)"
    parts = [f"{step} {_percent(f)}" for step, f in summary["by_step"].items()]
    return {
        "label": label + ":",
        "text": f"{_per_event(summary['cpu_s_per_event'])} CPU-seconds per event",
        "parts": parts,
        "note": ESTIMATE_NOTE if summary["estimated"] else None,
    }


def _checks_mark(results: list[bool]) -> str:
    if not results:
        return "none"
    return "pass" if all(results) else "look"


def campaign_view(
    catalog: Catalog, settings: Settings, name: str, closed: bool = False
) -> dict | None:
    """Everything the grid fragment shows for one campaign, or None if it is not recorded.

    closed: Temporal says the campaign workflow has finished, so the cost is final once
    no attempt is open.
    """
    campaign = catalog.get_campaign(name)
    if campaign is None:
        return None
    recipe = _recipe_named(campaign.recipe_name)
    attempts = catalog.attempts(name)
    flags = catalog.flags(name)
    checks = catalog.checks(name)
    artifacts = catalog.artifacts(name)

    by_cell: dict[tuple[int, str], list[AttemptRow]] = {}
    for a in attempts:
        by_cell.setdefault((a.job, a.step), []).append(a)
    if recipe is not None:
        steps = [s.name for s in recipe.steps]
    else:  # no recipe file: show the steps the catalog knows, in the order they first ran
        steps = list(dict.fromkeys([a.step for a in attempts] + [s for _, s in flags]))

    job_checks: dict[int, list[bool]] = {}
    for c in checks:
        if c.job is not None:
            job_checks.setdefault(c.job, []).append(c.ok)

    now = datetime.now(UTC)
    rows = []
    finished = needs_you = 0
    for job in range(1, campaign.jobs + 1):
        cells = []
        for step in steps:
            cell_attempts = by_cell.get((job, step), [])
            status = cell_status(cell_attempts, flags.get((job, step)), settings.max_attempts)
            cells.append({
                "step": step,
                "status": status,
                "text": _cell_text(status, cell_attempts, settings.max_attempts),
                "title": _cell_title(status, cell_attempts, now),
            })
            needs_you += status == "needs_you"
        finished += bool(cells) and all(c["status"] == "good" for c in cells)
        rows.append({"job": job, "cells": cells, "checks": _checks_mark(job_checks.get(job, []))})

    final = recipe.final_output if recipe else None
    validated = sum(
        a.events or 0
        for a in artifacts
        if a.name == final and _checks_mark(job_checks.get(a.job, [])) == "pass"
    )
    summary = cost_summary(attempts, artifacts, recipe) if recipe else None
    retries = sum(a.attempt > 1 for a in attempts)
    return {
        "campaign": campaign,
        "steps": steps,
        "rows": rows,
        "tiles": {
            "finished": f"{finished} / {campaign.jobs}",
            "validated": validated,
                "retries": retries,
            "retries_label": "automatic retry" if retries == 1 else "automatic retries",
            "needs_you": needs_you,
        },
        "campaign_checks": [
            {"name": c.name, "mark": "pass" if c.ok else "look"} for c in checks if c.job is None
        ],
        "cost": _cost_line(summary, closed),
    }


def cell_view(
    catalog: Catalog, settings: Settings, name: str, job: int, step: str
) -> dict | None:
    """Attempt history, error, log tail, seed and outputs of one cell, or None if no such cell."""
    view = campaign_view(catalog, settings, name)
    if view is None or not 1 <= job <= view["campaign"].jobs or step not in view["steps"]:
        return None
    row = view["rows"][job - 1]
    cell = next(c for c in row["cells"] if c["step"] == step)
    attempts = [a for a in catalog.attempts(name) if (a.job, a.step) == (job, step)]
    errors = [a.error for a in attempts if a.error]
    logs = [a.log_tail for a in attempts if a.log_tail]
    statuses = {c["status"] for c in row["cells"]}
    return {
        "campaign": view["campaign"],
        "job": job,
        "step": step,
        "cell": cell,
        "attempts": attempts,
        "error": errors[-1] if errors else None,
        "log_tail": logs[-1] if logs else None,
        "seed": attempts[-1].seed if attempts else None,
        "outputs": [a for a in catalog.artifacts(name) if (a.job, a.step) == (job, step)],
        "can_retry": cell["status"] == "needs_you",
        "can_cancel": not statuses <= {"good", "cancelled"},
    }


def _number(text: str, low: int, high: int) -> bool:
    return bool(NUMBER.fullmatch(text)) and low <= int(text) <= high


def temporal_workflow_url(workflow_id: str) -> str:
    """Temporal UI page of a workflow; the ID may contain "/", so it is encoded."""
    return f"{TEMPORAL_UI}/namespaces/default/workflows/{quote(workflow_id, safe='')}"


# Temporal.

# Campaign workflow status as the page shows it. None: unknown (Temporal unreachable).
_STATES = {
    WorkflowExecutionStatus.RUNNING: "running",
    WorkflowExecutionStatus.CONTINUED_AS_NEW: "running",
    WorkflowExecutionStatus.COMPLETED: "completed",
    WorkflowExecutionStatus.CANCELED: "cancelled",
    WorkflowExecutionStatus.FAILED: "failed",
    WorkflowExecutionStatus.TERMINATED: "failed",
    WorkflowExecutionStatus.TIMED_OUT: "failed",
}
FINISHED_STATES = {"completed", "cancelled", "failed", "missing"}
# States in which Temporal says the workflow has closed; "missing" is not known to be.
CLOSED_STATES = {"completed", "cancelled", "failed"}


class TemporalUnavailable(Exception):
    pass


class _Temporal:
    """The Temporal client, connected on first use so pages work without Temporal."""

    def __init__(self, address: str, client=None):
        self.address = address
        self._client = client
        self._lock = asyncio.Lock()

    async def client(self, timeout: float | None = None):
        async with self._lock:
            if self._client is None:
                try:
                    self._client = await asyncio.wait_for(Client.connect(self.address), timeout)
                except Exception as e:
                    raise TemporalUnavailable from e
        return self._client

    async def call(self, action, timeout: float | None = None):
        """Run action(client); TemporalUnavailable if the server cannot be reached."""
        client = await self.client(timeout)
        try:
            return await asyncio.wait_for(action(client), timeout)
        except RPCError as e:
            if e.status == RPCStatusCode.UNAVAILABLE:
                raise TemporalUnavailable from e
            raise


# The app.


def _templates() -> Jinja2Templates:
    loader = ChoiceLoader([
        FileSystemLoader(HERE / "templates"),
        # Layout for fragments: a page template extending it renders its content block alone.
        DictLoader({"_content_only.html": "{% block content %}{% endblock %}"}),
    ])
    env = Environment(loader=loader, autoescape=True)
    env.globals.update(TEMPORAL_UI=TEMPORAL_UI, RAY_UI=RAY_UI, GRID_POLL=GRID_POLL,
                       campaign_url=lambda name: temporal_workflow_url(campaign_workflow_id(name)))
    return Jinja2Templates(env=env)


def create_app(settings: Settings, temporal_client=None) -> FastAPI:
    app = FastAPI(title="mccampaign")
    app.mount("/static", StaticFiles(directory=HERE / "static"), name="static")
    templates = _templates()
    catalog = Catalog(settings.catalog_url)
    temporal = _Temporal(settings.temporal_address, temporal_client)
    # Campaigns this process started whose workflow has not written the catalog row yet,
    # with the clock time of the start request.
    starting: dict[str, float] = {}
    # Campaign workflow status from Temporal, with the clock time it was asked.
    states: dict[str, tuple[float, str | None]] = {}
    # Answers of the campaign workflow's is_paused query, with the clock time it was asked;
    # None when it was not answered.
    paused: dict[str, tuple[float, bool | None]] = {}
    unreachable = f"Cannot reach Temporal at {settings.temporal_address}"

    def render(request, template, context, status_code=200):
        return templates.TemplateResponse(request, template, context, status_code=status_code)

    async def workflow_state(name: str) -> str | None:
        """running, completed, cancelled, failed or missing; None if Temporal is unreachable."""
        cached = states.get(name)
        if cached is not None and _clock() - cached[0] < STATUS_TTL_S:
            return cached[1]

        async def describe(client):
            return await client.get_workflow_handle(campaign_workflow_id(name)).describe()

        try:
            state = _STATES.get((await temporal.call(describe, STATUS_TIMEOUT_S)).status)
        except RPCError as e:
            state = "missing" if e.status == RPCStatusCode.NOT_FOUND else None
        except Exception as e:  # unreachable or slow: show the grid without a state
            log.debug("no status for campaign %s: %r", name, e)
            state = None
        states[name] = (_clock(), state)
        return state

    async def is_paused(name: str) -> bool | None:
        """The campaign workflow's is_paused query; None if it is not answered in time."""
        cached = paused.get(name)
        if cached is not None and _clock() - cached[0] < STATUS_TTL_S:
            return cached[1]

        async def query(client):
            handle = client.get_workflow_handle(campaign_workflow_id(name))
            return await handle.query(CampaignWorkflow.is_paused)

        try:
            answer = await temporal.call(query, QUERY_TIMEOUT_S) is True
        except Exception as e:  # no worker, unreachable, slow or just finished: unknown
            log.debug("no paused state for campaign %s: %r", name, e)
            answer = None
        paused[name] = (_clock(), answer)
        return answer

    async def campaign_context(name: str) -> dict:
        """What the header buttons and the state banner need."""
        state = await workflow_state(name)
        finished = state in FINISHED_STATES
        return {
            "state": state,
            "finished": finished,
            # Asked only of a running workflow: a closed one cannot be paused, and when the
            # status is unknown, Temporal would not answer the query in time either.
            # True, False, or None when a running workflow does not answer.
            "paused": await is_paused(name) if state == "running" else False,
        }

    def home(request, *, form=None, error=None, status_code=200):
        context = {
            "campaigns": catalog.list_campaigns(),
            "recipes": list(recipe_files()),
            "form": form or {"name": "", "recipe": "fake", "jobs": "10", "events_per_job": "100"},
            "error": error,
        }
        return render(request, "campaigns.html", context, status_code)

    async def campaign_page(request, name, *, error=None, notice=None, status_code=200):
        if catalog.get_campaign(name) is None:
            if name not in starting:
                raise HTTPException(404, f"No campaign named {name}.")
            stalled = _clock() - starting[name] > STARTING_TIMEOUT_S
            return render(request, "campaign.html", {
                "name": name, "starting": True, "stalled": stalled,
                "state": await workflow_state(name),
                "refresh_s": STARTING_REFRESH_S, "timeout_s": STARTING_TIMEOUT_S,
            })
        starting.pop(name, None)
        state_context = await campaign_context(name)
        view = campaign_view(catalog, settings, name,
                             closed=state_context["state"] in CLOSED_STATES)
        context = {"name": name, "starting": False, "view": view, "error": error,
                   "notice": NOTICES.get(notice), **state_context}
        return render(request, "campaign.html", context, status_code)

    def check_name(name: str) -> None:
        """404 for a name no campaign could have, before the catalog or Temporal is asked."""
        if not NAME_PATTERN.fullmatch(name):
            raise HTTPException(404, "No such page.")

    def require_campaign(name: str) -> None:
        if catalog.get_campaign(name) is None:
            raise HTTPException(404, f"No campaign named {name}.")

    async def signal(request, name: str, workflow_id: str, signal_name: str, *args, notice: str):
        async def send(client):
            await client.get_workflow_handle(workflow_id).signal(signal_name, *args)

        try:
            await temporal.call(send)
        except TemporalUnavailable:
            return await campaign_page(request, name, error=unreachable, status_code=503)
        except RPCError as e:
            states.pop(name, None)  # the workflow may have just finished: ask again
            return await campaign_page(request, name, error=f"Temporal refused: {e.message}",
                                       status_code=409)
        paused.pop(name, None)  # show the workflow's answer to this signal at once
        return RedirectResponse(f"/campaigns/{name}?notice={notice}", status_code=303)

    @app.exception_handler(StarletteHTTPException)
    async def http_error(request: Request, exc: StarletteHTTPException):
        message = exc.detail if exc.status_code != 404 or exc.detail != "Not Found" else None
        return render(request, "error.html", {
            "status": exc.status_code, "message": message or "No such page.",
        }, exc.status_code)

    @app.exception_handler(RequestValidationError)
    async def bad_address(request: Request, exc: RequestValidationError):
        # Only path parameters are typed (a job number), so a bad value is an unknown page.
        return render(request, "error.html", {"status": 404, "message": "No such page."}, 404)

    @app.get("/", response_class=HTMLResponse)
    def index(request: Request):
        return home(request)

    @app.post("/campaigns", response_class=HTMLResponse)
    async def create_campaign(
        request: Request,
        name: str = Form(""),
        recipe: str = Form(""),
        jobs: str = Form(""),
        events_per_job: str = Form(""),
    ):
        form = {"name": name, "recipe": recipe, "jobs": jobs, "events_per_job": events_per_job}
        recipes = recipe_files()
        problems = []
        if len(name) > NAME_MAX:
            problems.append(f"Name: at most {NAME_MAX} characters (this one has {len(name)}).")
        elif not NAME_PATTERN.fullmatch(name):
            problems.append("Name: 1 to 40 characters, lowercase letters, digits and dashes.")
        if recipe not in recipes:
            problems.append("Recipe: choose one of the listed recipes.")
        if not _number(jobs, 1, MAX_JOBS):
            problems.append(f"Jobs: a whole number from 1 to {MAX_JOBS}.")
        if not _number(events_per_job, 1, MAX_EVENTS):
            problems.append(f"Events per job: a whole number from 1 to {MAX_EVENTS}.")
        if problems:
            return home(request, form=form, error=" ".join(problems), status_code=422)

        taken = f"A campaign named {name} already exists"
        if name in starting or catalog.get_campaign(name) is not None:
            return home(request, form=form, error=taken, status_code=409)
        inp = CampaignInput(
            name=name,
            recipe_path=str(recipes[recipe]),
            jobs=int(jobs),
            events_per_job=int(events_per_job),
            seed=secrets.randbelow(SEED_MAX) + 1,
        )

        async def start(client):
            await client.start_workflow(
                CampaignWorkflow.run, inp, id=campaign_workflow_id(name),
                task_queue=settings.task_queue,
            )

        try:
            await temporal.call(start)
        except WorkflowAlreadyStartedError:
            return home(request, form=form, error=taken, status_code=409)
        except TemporalUnavailable:
            return home(request, form=form, error=unreachable, status_code=503)
        except RPCError as e:
            return home(request, form=form, error=f"Temporal refused: {e.message}",
                        status_code=409)
        starting[name] = _clock()
        states.pop(name, None)
        paused.pop(name, None)
        return RedirectResponse(f"/campaigns/{name}", status_code=303)

    @app.get("/campaigns/{name}", response_class=HTMLResponse)
    async def show_campaign(request: Request, name: str, notice: str | None = None):
        check_name(name)
        return await campaign_page(request, name, notice=notice)

    @app.get("/campaigns/{name}/grid", response_class=HTMLResponse)
    async def grid(request: Request, name: str):
        check_name(name)
        if catalog.get_campaign(name) is None:
            if name not in starting:
                raise HTTPException(404, f"No campaign named {name}.")
            return HTMLResponse("<p>Starting…</p>")
        state_context = await campaign_context(name)
        view = campaign_view(catalog, settings, name,
                             closed=state_context["state"] in CLOSED_STATES)
        return render(request, "_grid.html", {"name": name, "view": view, "oob": True,
                                              **state_context})

    @app.get("/campaigns/{name}/jobs/{job}/steps/{step}", response_class=HTMLResponse)
    async def cell_detail(request: Request, name: str, job: int, step: str):
        check_name(name)
        detail = cell_view(catalog, settings, name, job, step)
        if detail is None:
            raise HTTPException(404, "No such cell.")
        if (await campaign_context(name))["finished"]:
            detail["can_retry"] = detail["can_cancel"] = False
        partial = request.headers.get("HX-Request") == "true"
        return render(request, "_cell_detail.html", {"name": name, "d": detail,
                                                     "partial": partial})

    @app.post("/campaigns/{name}/jobs/{job}/steps/{step}/retry", response_class=HTMLResponse)
    async def retry(request: Request, name: str, job: int, step: str):
        check_name(name)
        if cell_view(catalog, settings, name, job, step) is None:
            raise HTTPException(404, "No such cell.")
        return await signal(request, name, job_workflow_id(name, job), "retry_step", step,
                            notice="retry")

    @app.post("/campaigns/{name}/jobs/{job}/cancel", response_class=HTMLResponse)
    async def cancel(request: Request, name: str, job: int):
        check_name(name)
        campaign = catalog.get_campaign(name)
        if campaign is None or not 1 <= job <= campaign.jobs:
            raise HTTPException(404, "No such job.")
        return await signal(request, name, job_workflow_id(name, job), "cancel_job",
                            notice="cancel")

    @app.post("/campaigns/{name}/pause", response_class=HTMLResponse)
    async def pause(request: Request, name: str):
        check_name(name)
        require_campaign(name)
        return await signal(request, name, campaign_workflow_id(name), "pause", notice="pause")

    @app.post("/campaigns/{name}/resume", response_class=HTMLResponse)
    async def resume(request: Request, name: str):
        check_name(name)
        require_campaign(name)
        return await signal(request, name, campaign_workflow_id(name), "resume", notice="resume")

    return app
