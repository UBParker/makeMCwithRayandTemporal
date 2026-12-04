import asyncio
import re
import time
from types import SimpleNamespace
from urllib.parse import quote

import pytest
from fastapi.testclient import TestClient
from temporalio.client import WorkflowExecutionStatus, WorkflowQueryFailedError
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from mccampaign.catalog import Catalog
from mccampaign.config import Settings
from mccampaign.web import app as web_app
from mccampaign.web.app import create_app
from mccampaign.workflows import CampaignWorkflow, campaign_workflow_id, job_workflow_id


class StubHandle:
    def __init__(self, client, workflow_id):
        self.client = client
        self.id = workflow_id

    async def signal(self, name, *args):
        self.client.signals.append((self.id, name, args))
        if name in ("pause", "resume"):  # as the campaign workflow does
            self.client.paused[self.id] = name == "pause"

    async def query(self, query, *args):
        name = getattr(query, "__name__", query)
        self.client.queries.append((self.id, name))
        if self.client.query_error is not None:
            raise self.client.query_error
        return self.client.paused.get(self.id, False)

    async def describe(self):
        self.client.describes.append(self.id)
        status = self.client.statuses.get(self.id, WorkflowExecutionStatus.RUNNING)
        if status == "missing":
            raise RPCError("workflow not found", RPCStatusCode.NOT_FOUND, b"")
        return SimpleNamespace(status=status)


class StubTemporal:
    """Records workflow starts and signals instead of talking to Temporal.

    statuses maps a workflow ID to the status describe() reports (default RUNNING),
    or to "missing" for a workflow Temporal does not know. paused maps a workflow ID to
    what its is_paused query answers (default False); query_error, if set, is raised by
    every query instead.
    """

    def __init__(self, already_started=(), statuses=None):
        self.starts = []
        self.signals = []
        self.describes = []
        self.queries = []
        self.paused = {}
        self.query_error = None
        self.already_started = set(already_started)
        self.statuses = dict(statuses or {})

    async def start_workflow(self, workflow, arg, *, id, task_queue):
        if id in self.already_started:
            raise WorkflowAlreadyStartedError(id, "CampaignWorkflow")
        self.starts.append((workflow, arg, id, task_queue))

    def get_workflow_handle(self, workflow_id):
        return StubHandle(self, workflow_id)


@pytest.fixture
def settings(tmp_path):
    return Settings(
        storage_root=str(tmp_path / "campaigns"),
        catalog_url=f"sqlite:///{tmp_path}/catalog.db",
        temporal_address="localhost:7233",
    )


@pytest.fixture
def catalog(settings):
    return Catalog(settings.catalog_url)


@pytest.fixture
def temporal():
    return StubTemporal()


@pytest.fixture
def client(settings, temporal):
    return TestClient(create_app(settings, temporal_client=temporal))


def _attempt(catalog, job, step, attempt, *, ok, wall_s=60.0, error=None, log_tail="", cpu_s=None):
    attempt_id = catalog.start_attempt("demo", job, step, attempt, seed=1000 + job)
    if ok is not None:
        catalog.finish_attempt(
            attempt_id,
            ok=ok,
            wall_s=wall_s,
            cpu_s=wall_s if cpu_s is None else cpu_s,
            error=error,
            log_tail=log_tail,
        )
    return attempt_id


def _good_job(catalog, job, events=10, wall_s=41 * 60):
    for step in ("generate", "reconstruct", "convert"):
        attempt_id = _attempt(catalog, job, step, 1, ok=True, wall_s=wall_s)
    catalog.record_artifact(
        "demo", job, "convert", "nano.npz", f"/data/demo/job-{job}/nano.npz", "abc123",
        100, events, attempt_id, {"seed": 1000 + job, "inputs": [{"name": "reco.root",
                                                                 "checksum": "def456"}]},
    )


@pytest.fixture
def seeded(catalog):
    """Campaign "demo" with one job in each of the six cell statuses."""
    catalog.create_campaign("demo", "fake", "hash", "none", jobs=5, events_per_job=10, seed=7)
    _good_job(catalog, 1)  # good everywhere, checks pass
    for name in ("steps_ok", "event_count", "readable", "field_stats"):
        catalog.record_check("demo", 1, name, True, {})
    _attempt(catalog, 2, "generate", 1, ok=True)  # reconstruct retrying, convert waiting
    _attempt(catalog, 2, "reconstruct", 1, ok=False, error="boom")
    _attempt(catalog, 2, "reconstruct", 2, ok=None)
    _attempt(catalog, 3, "generate", 1, ok=None)  # running
    for n in (1, 2, 3):  # generate gave up: needs you
        _attempt(catalog, 4, "generate", n, ok=False, error="injected",
                 log_tail="<script>alert(1)</script>")
    catalog.set_flag("demo", 4, "generate", "needs_you")
    catalog.record_check("demo", 4, "steps_ok", False, {"missing": ["generate"]})
    for step in ("generate", "reconstruct", "convert"):  # cancelled
        catalog.set_flag("demo", 5, step, "cancelled")
    catalog.record_check("demo", None, "unique_seeds", True, {})
    catalog.record_check("demo", None, "unique_events", False, {})
    return catalog


def _row(html, job):
    """The HTML of one job's grid row."""
    match = re.search(rf'<tr[^>]*id="job-{job}".*?</tr>', html, re.S)
    assert match, f"no row for job {job}"
    return match.group(0)


def _text(html):
    """Visible text: tags removed, whitespace collapsed."""
    return " ".join(re.sub(r"<[^>]+>", " ", html).replace("&nbsp;", " ").split())


def _plain(html):
    """Visible text with tags removed in place, so "page</a>." reads "page."."""
    return " ".join(re.sub(r"<[^>]+>", "", html).split())


def _temporal_link(name):
    """Temporal UI address of a campaign's workflow; the ID is encoded as one path segment."""
    workflow_id = quote(campaign_workflow_id(name), safe="")
    return f"http://localhost:8233/namespaces/default/workflows/{workflow_id}"


def _tile(html, label):
    match = re.search(rf"<b>([^<]*)</b>\s*<span>{label}</span>", html)
    assert match, f"no tile {label!r}"
    return match.group(1).strip()


def test_home_lists_campaigns_and_form(client, seeded):
    html = client.get("/").text
    assert 'href="/campaigns/demo"' in html
    assert '<form method="post" action="/campaigns"' in html
    assert '<option value="fake"' in html  # from recipes/*.yaml at the repo root
    assert 'name="jobs"' in html and 'name="events_per_job"' in html


def test_campaign_page_shows_all_six_statuses(client, seeded):
    r = client.get("/campaigns/demo")
    assert r.status_code == 200
    for status in ("good", "running", "retrying", "needs_you", "cancelled", "waiting"):
        assert f"cell-{status}" in r.text
    assert "http://localhost:8233" in r.text and "http://localhost:8265" in r.text
    assert 'hx-get="/campaigns/demo/grid"' in r.text and 'hx-trigger="every 3s"' in r.text
    assert "/static/htmx-" in r.text


def test_cell_text(client, seeded):
    html = client.get("/campaigns/demo/grid").text
    assert "✓ 41 min" in _row(html, 1)
    assert "↻ retry 2 of 3" in _row(html, 2)
    assert "waiting" in _row(html, 2)
    assert "▶ running" in _row(html, 3)
    assert "✕ failed 3 of 3" in _row(html, 4)
    assert "– cancelled" in _row(html, 5)


def test_good_cell_under_a_minute_shows_seconds(client, catalog):
    catalog.create_campaign("demo", "fake", "hash", "none", jobs=1, events_per_job=10, seed=7)
    _attempt(catalog, 1, "generate", 1, ok=True, wall_s=12.4)
    assert "✓ 12 s" in client.get("/campaigns/demo/grid").text


def test_checks_column(client, seeded):
    html = client.get("/campaigns/demo/grid").text
    assert "checks-pass" in _row(html, 1) and ">pass<" in _row(html, 1)
    assert "checks-look" in _row(html, 4) and ">look<" in _row(html, 4)
    assert "checks-none" in _row(html, 2)
    # Campaign-level checks are listed under the grid.
    assert re.search(r"unique_seeds.*?pass", html, re.S)
    assert re.search(r"unique_events.*?look", html, re.S)


def test_tiles_count_retries_and_needs_you(client, seeded):
    html = client.get("/campaigns/demo").text
    assert _tile(html, "jobs finished") == "1 / 5"
    assert _tile(html, "events validated") == "10"
    assert _tile(html, "automatic retries") == "3"  # job 2 attempt 2, job 4 attempts 2 and 3
    assert _tile(html, "needs you") == "1"


def test_cost_line(client, seeded):
    text = _text(client.get("/campaigns/demo").text)
    # Job 1: 3 steps x 41 min of CPU each over 10 events; failures and running steps add more.
    assert re.search(r"Cost so far: [\d.]+ CPU-seconds per event · generate \d+% · "
                     r"reconstruct \d+% · convert \d+%", text)
    assert "estimated" not in text


ESTIMATE_NOTE = ("Estimated figures include failed attempts and use wall time where CPU time "
                 "was not recorded.")


def test_cost_line_estimated_and_no_events(client, catalog):
    catalog.create_campaign("demo", "fake", "hash", "none", jobs=1, events_per_job=10, seed=7)
    _attempt(catalog, 1, "generate", 1, ok=False, wall_s=30.0, cpu_s=0.0)
    assert "Cost: no events yet" in _text(client.get("/campaigns/demo").text)
    _good_job(catalog, 1)
    text = _text(client.get("/campaigns/demo").text)
    assert "Cost so far (estimated):" in text
    assert ESTIMATE_NOTE in text


def test_cost_line_without_estimates_has_no_note(client, seeded):
    assert "Estimated figures" not in _text(client.get("/campaigns/demo").text)


def test_create_campaign_starts_workflow(client, temporal):
    r = client.post(
        "/campaigns",
        data={"name": "demo", "recipe": "fake", "jobs": "3", "events_per_job": "20"},
        follow_redirects=False,
    )
    assert r.status_code == 303 and r.headers["location"] == "/campaigns/demo"
    [(workflow, inp, workflow_id, task_queue)] = temporal.starts
    assert workflow is CampaignWorkflow.run
    assert workflow_id == campaign_workflow_id("demo") and task_queue == "mc-campaign"
    assert (inp.name, inp.jobs, inp.events_per_job) == ("demo", 3, 20)
    assert inp.recipe_path == str(web_app.REPO_ROOT / "recipes" / "fake.yaml")
    assert 1 <= inp.seed


def test_just_started_campaign_shows_starting_page(client):
    client.post(
        "/campaigns", data={"name": "fresh", "recipe": "fake", "jobs": "1", "events_per_job": "5"}
    )
    r = client.get("/campaigns/fresh")
    assert r.status_code == 200
    assert "starting" in r.text.lower() and 'http-equiv="refresh"' in r.text


@pytest.mark.parametrize(
    "form",
    [
        {"name": "ok-name", "recipe": "fake", "jobs": "0", "events_per_job": "10"},
        {"name": "ok-name", "recipe": "fake", "jobs": "501", "events_per_job": "10"},
        {"name": "ok-name", "recipe": "fake", "jobs": "2", "events_per_job": "100001"},
        {"name": "ok-name", "recipe": "fake", "jobs": "two", "events_per_job": "10"},
        {"name": "Bad Name", "recipe": "fake", "jobs": "2", "events_per_job": "10"},
        {"name": "x" * 41, "recipe": "fake", "jobs": "2", "events_per_job": "10"},
        {"name": "ok-name", "recipe": "nope", "jobs": "2", "events_per_job": "10"},
    ],
)
def test_create_campaign_rejects_bad_input(client, temporal, form):
    r = client.post("/campaigns", data=form, follow_redirects=False)
    assert r.status_code == 422
    assert '<form method="post" action="/campaigns"' in r.text
    assert temporal.starts == []


def test_duplicate_name_message(client, temporal, seeded):
    form = {"name": "demo", "recipe": "fake", "jobs": "1", "events_per_job": "5"}
    r = client.post("/campaigns", data=form, follow_redirects=False)
    assert "A campaign named demo already exists" in r.text
    assert temporal.starts == []


def test_duplicate_name_reported_by_temporal(settings):
    temporal = StubTemporal(already_started={campaign_workflow_id("other")})
    client = TestClient(create_app(settings, temporal_client=temporal))
    form = {"name": "other", "recipe": "fake", "jobs": "1", "events_per_job": "5"}
    r = client.post("/campaigns", data=form, follow_redirects=False)
    assert "A campaign named other already exists" in r.text


def test_retry_button_signals_job_workflow(client, temporal, seeded):
    html = client.get("/campaigns/demo/jobs/4/steps/generate").text
    assert 'action="/campaigns/demo/jobs/4/steps/generate/retry"' in html
    r = client.post("/campaigns/demo/jobs/4/steps/generate/retry", follow_redirects=False)
    assert r.status_code == 303
    assert temporal.signals == [(job_workflow_id("demo", 4), "retry_step", ("generate",))]


def test_cancel_pause_resume_signal(client, temporal, seeded):
    client.post("/campaigns/demo/jobs/2/cancel", follow_redirects=False)
    client.post("/campaigns/demo/pause", follow_redirects=False)
    client.post("/campaigns/demo/resume", follow_redirects=False)
    assert temporal.signals == [
        (job_workflow_id("demo", 2), "cancel_job", ()),
        (campaign_workflow_id("demo"), "pause", ()),
        (campaign_workflow_id("demo"), "resume", ()),
    ]


def test_actions_on_unknown_cells_are_404(client, temporal, seeded):
    assert client.post("/campaigns/demo/jobs/9/cancel").status_code == 404
    assert client.post("/campaigns/demo/jobs/4/steps/nope/retry").status_code == 404
    assert client.post("/campaigns/nope/pause").status_code == 404
    assert temporal.signals == []


def test_unreachable_temporal_shows_message(settings, seeded, monkeypatch):
    async def refuse(address, **kwargs):
        raise RuntimeError("Failed client connect")

    monkeypatch.setattr(web_app.Client, "connect", refuse)
    client = TestClient(create_app(settings))  # connects lazily, on first use
    r = client.get("/campaigns/demo")
    assert r.status_code == 200  # read-only pages still work, with no error banner
    assert "stopped with an error" not in r.text and 'class="message' not in r.text
    assert 'action="/campaigns/demo/pause"' in r.text
    r = client.post("/campaigns/demo/pause", follow_redirects=False)
    assert "Cannot reach Temporal at localhost:7233" in r.text
    form = {"name": "new-one", "recipe": "fake", "jobs": "1", "events_per_job": "5"}
    r = client.post("/campaigns", data=form, follow_redirects=False)
    assert "Cannot reach Temporal at localhost:7233" in r.text


def test_unknown_campaign_is_404(client):
    assert client.get("/campaigns/nope").status_code == 404
    assert client.get("/campaigns/nope/grid").status_code == 404


def test_cell_detail_escapes_log_text(client, seeded):
    r = client.get("/campaigns/demo/jobs/4/steps/generate")
    assert r.status_code == 200
    assert "<script>alert(1)</script>" not in r.text
    assert "&lt;script&gt;alert(1)&lt;/script&gt;" in r.text
    assert "injected" in r.text and "1004" in r.text  # error and seed


def test_cell_detail_shows_inputs_and_checksum(client, seeded):
    html = client.get(
        "/campaigns/demo/jobs/1/steps/convert", headers={"HX-Request": "true"}
    ).text
    assert "<html" not in html  # an htmx request gets the fragment alone
    assert "abc123" in html and "reco.root" in html and "def456" in html


def test_running_cell_shows_elapsed_minutes(client, catalog):
    catalog.create_campaign("demo", "fake", "hash", "none", jobs=1, events_per_job=10, seed=7)
    _attempt(catalog, 1, "generate", 1, ok=None)
    html = client.get("/campaigns/demo/grid").text
    assert "▶ running" in html
    assert "running for 0 min" in html


class UnreachableTemporal(StubTemporal):
    """Temporal that cannot be reached: every call fails as UNAVAILABLE."""

    def get_workflow_handle(self, workflow_id):
        class Handle:
            async def describe(self):
                raise RPCError("connection refused", RPCStatusCode.UNAVAILABLE, b"")

        return Handle()


class RefusingTemporal(StubTemporal):
    """Temporal that answers every call with a non-retryable RPC error."""

    async def start_workflow(self, workflow, arg, *, id, task_queue):
        raise RPCError("namespace not found", RPCStatusCode.NOT_FOUND, b"")

    def get_workflow_handle(self, workflow_id):
        class Handle:
            async def signal(self, name, *args):
                raise RPCError("workflow execution already completed", RPCStatusCode.NOT_FOUND,
                               b"")

        return Handle()


def test_create_campaign_shows_temporal_refusal(settings):
    client = TestClient(create_app(settings, temporal_client=RefusingTemporal()))
    form = {"name": "new-one", "recipe": "fake", "jobs": "1", "events_per_job": "5"}
    r = client.post("/campaigns", data=form, follow_redirects=False)
    assert r.status_code == 409
    assert "Temporal refused: namespace not found" in r.text
    assert '<form method="post" action="/campaigns"' in r.text


def test_signal_shows_temporal_refusal(settings, seeded):
    client = TestClient(create_app(settings, temporal_client=RefusingTemporal()))
    r = client.post("/campaigns/demo/pause", follow_redirects=False)
    assert r.status_code == 409
    assert "Temporal refused: workflow execution already completed" in r.text


def test_starting_page_stops_polling_after_60_seconds(client, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(web_app, "_clock", lambda: now[0])
    client.post(
        "/campaigns", data={"name": "slow", "recipe": "fake", "jobs": "1", "events_per_job": "5"}
    )
    now[0] += 59
    assert 'http-equiv="refresh"' in client.get("/campaigns/slow").text
    now[0] += 2
    r = client.get("/campaigns/slow")
    assert r.status_code == 200
    assert 'http-equiv="refresh"' not in r.text
    assert ("This campaign has not appeared after 60 seconds. Check the Temporal page."
            in re.sub(r"<[^>]+>", "", r.text))
    assert f'href="{_temporal_link("slow")}"' in r.text


class ForbiddenCatalog:
    def __getattr__(self, attr):
        raise AssertionError(f"catalog.{attr} used for an invalid name")


def test_invalid_names_are_404_before_catalog_or_temporal(settings, temporal, monkeypatch):
    monkeypatch.setattr(web_app, "Catalog", lambda url: ForbiddenCatalog())
    client = TestClient(create_app(settings, temporal_client=temporal))
    assert client.get("/campaigns/Bad_Name").status_code == 404
    assert client.get("/campaigns/Bad_Name/jobs/1/steps/generate").status_code == 404
    assert client.post("/campaigns/Bad_Name/pause").status_code == 404
    assert client.post("/campaigns/Bad_Name/jobs/1/steps/generate/retry").status_code == 404
    assert temporal.signals == []


# Campaign workflow state from Temporal.

S = WorkflowExecutionStatus
STOPPED = "This campaign stopped with an error. See the Temporal page."


def _client_with(settings, status):
    temporal = StubTemporal(statuses={campaign_workflow_id("demo"): status})
    return TestClient(create_app(settings, temporal_client=temporal)), temporal


def _buttons(html):
    """Which campaign and cell buttons a page shows."""
    found = re.findall(r'action="/campaigns/demo/(pause|resume|jobs/\d+/cancel|'
                       r'jobs/\d+/steps/\w+/retry)"', html)
    return {b.split("/")[-1] for b in found}


@pytest.mark.parametrize("status", [S.FAILED, S.TERMINATED, S.TIMED_OUT])
def test_failed_campaign_workflow_shows_error_banner(settings, seeded, status):
    client, _ = _client_with(settings, status)
    r = client.get("/campaigns/demo")
    assert r.status_code == 200
    assert STOPPED in _plain(r.text)
    assert f'href="{_temporal_link("demo")}"' in r.text
    assert _buttons(r.text) == set()
    assert STOPPED in _plain(client.get("/campaigns/demo/grid").text)  # also while polling


@pytest.mark.parametrize("status, words", [
    (S.COMPLETED, "This campaign has finished."),
    (S.CANCELED, "This campaign was cancelled."),
])
def test_finished_campaign_shows_state_and_no_buttons(settings, seeded, status, words):
    client, _ = _client_with(settings, status)
    html = client.get("/campaigns/demo").text
    assert words in _text(html) and STOPPED not in _text(html)
    assert _buttons(html) == set()
    # Job 4 needs you and job 2 is unfinished, but the campaign is over: no Retry or Cancel.
    assert _buttons(client.get("/campaigns/demo/jobs/4/steps/generate").text) == set()
    assert _buttons(client.get("/campaigns/demo/jobs/2/steps/generate").text) == set()


def test_missing_campaign_workflow_is_said_and_has_no_buttons(settings, seeded):
    client, _ = _client_with(settings, "missing")
    html = client.get("/campaigns/demo").text
    assert "Temporal has no workflow for this campaign" in _text(html)
    assert _buttons(html) == set()


def test_running_campaign_shows_pause_only(client, seeded):
    html = client.get("/campaigns/demo").text
    assert _buttons(html) == {"pause"}
    assert STOPPED not in _text(html) and "Paused" not in html
    assert "Pause state unknown" not in html


def test_finished_job_has_no_cancel(client, seeded):
    assert _buttons(client.get("/campaigns/demo/jobs/1/steps/generate").text) == set()
    assert _buttons(client.get("/campaigns/demo/jobs/5/steps/generate").text) == set()
    assert _buttons(client.get("/campaigns/demo/jobs/4/steps/generate").text) == {
        "retry", "cancel"}


def test_workflow_status_is_cached_for_a_few_seconds(settings, seeded, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(web_app, "_clock", lambda: now[0])
    client, temporal = _client_with(settings, S.RUNNING)
    client.get("/campaigns/demo")
    client.get("/campaigns/demo/grid")
    client.get("/campaigns/demo/grid")
    assert temporal.describes == [campaign_workflow_id("demo")]
    now[0] += 10
    client.get("/campaigns/demo/grid")
    assert len(temporal.describes) == 2


def test_starting_campaign_whose_workflow_failed_shows_banner(settings):
    temporal = StubTemporal(statuses={campaign_workflow_id("fresh"): S.FAILED})
    client = TestClient(create_app(settings, temporal_client=temporal))
    client.post(
        "/campaigns", data={"name": "fresh", "recipe": "fake", "jobs": "1", "events_per_job": "5"}
    )
    r = client.get("/campaigns/fresh")
    assert STOPPED in _plain(r.text)
    assert 'http-equiv="refresh"' not in r.text


def test_paused_badge_and_matching_button(client, seeded):
    client.post("/campaigns/demo/pause")
    html = client.get("/campaigns/demo").text
    assert re.search(r'class="badge paused"[^>]*>Paused<', html)
    assert _buttons(html) == {"resume"}
    assert re.search(r'class="badge paused"', client.get("/campaigns/demo/grid").text)
    client.post("/campaigns/demo/resume")
    html = client.get("/campaigns/demo").text
    assert "Paused" not in html and _buttons(html) == {"pause"}


UNKNOWN = "Pause state unknown: the worker is not answering."


def _has_badge(html):
    return bool(re.search(r'class="badge paused"', html))


def test_paused_badge_follows_the_workflow_query(client, temporal, seeded, monkeypatch):
    now = [1000.0]
    monkeypatch.setattr(web_app, "_clock", lambda: now[0])
    # Paused by a signal sent some other way (the CLI, the Temporal UI): the app sent none.
    temporal.paused[campaign_workflow_id("demo")] = True
    html = client.get("/campaigns/demo").text
    assert _has_badge(html) and _buttons(html) == {"resume"}
    assert _has_badge(client.get("/campaigns/demo/grid").text)
    assert (campaign_workflow_id("demo"), "is_paused") in temporal.queries
    temporal.paused[campaign_workflow_id("demo")] = False
    now[0] += 10
    html = client.get("/campaigns/demo/grid").text
    assert not _has_badge(html) and _buttons(html) == {"pause"}
    assert temporal.signals == []


def test_paused_badge_survives_a_web_restart(settings, temporal, seeded):
    TestClient(create_app(settings, temporal_client=temporal)).post("/campaigns/demo/pause")
    fresh = TestClient(create_app(settings, temporal_client=temporal))
    html = fresh.get("/campaigns/demo").text
    assert _has_badge(html) and _buttons(html) == {"resume"}
    assert _has_badge(fresh.get("/campaigns/demo/grid").text)


@pytest.mark.parametrize("error", [
    RPCError("workflow not found", RPCStatusCode.NOT_FOUND, b""),
    RPCError("connection refused", RPCStatusCode.UNAVAILABLE, b""),
    RPCError("deadline exceeded", RPCStatusCode.DEADLINE_EXCEEDED, b""),
    WorkflowQueryFailedError("Query handler for 'is_paused' expected but not found"),
    TimeoutError(),
    RuntimeError("anything else"),
])
@pytest.mark.parametrize("paused", [True, False])
def test_unanswered_query_shows_unknown_and_both_buttons(client, temporal, seeded, error, paused):
    temporal.paused[campaign_workflow_id("demo")] = paused
    temporal.query_error = error
    r = client.get("/campaigns/demo")
    assert r.status_code == 200
    assert not _has_badge(r.text) and _buttons(r.text) == {"pause", "resume"}
    assert UNKNOWN in _text(r.text)
    assert 'class="message' not in r.text
    r = client.get("/campaigns/demo/grid")
    assert r.status_code == 200 and not _has_badge(r.text)
    assert _buttons(r.text) == {"pause", "resume"} and UNKNOWN in _text(r.text)


class SlowQueryHandle(StubHandle):
    async def query(self, query, *args):
        await asyncio.sleep(30)


class SlowQueryTemporal(StubTemporal):
    def get_workflow_handle(self, workflow_id):
        return SlowQueryHandle(self, workflow_id)


def test_slow_query_does_not_hold_the_page(settings, seeded, monkeypatch):
    monkeypatch.setattr(web_app, "QUERY_TIMEOUT_S", 0.2)
    client = TestClient(create_app(settings, temporal_client=SlowQueryTemporal()))
    start = time.monotonic()
    r = client.get("/campaigns/demo")
    assert time.monotonic() - start < 5
    assert r.status_code == 200 and not _has_badge(r.text)
    assert UNKNOWN in _text(r.text) and _buttons(r.text) == {"pause", "resume"}


@pytest.mark.parametrize("status", [S.COMPLETED, S.CANCELED, S.FAILED, "missing"])
def test_closed_workflow_is_not_queried(settings, seeded, status):
    client, temporal = _client_with(settings, status)
    temporal.paused[campaign_workflow_id("demo")] = True
    html = client.get("/campaigns/demo").text
    client.get("/campaigns/demo/grid")
    assert temporal.queries == []
    assert not _has_badge(html) and "Pause state unknown" not in html


def test_actions_are_refreshed_while_polling(client, seeded):
    html = client.get("/campaigns/demo/grid").text
    assert re.search(r'id="campaign-actions"[^>]*hx-swap-oob="true"', html)


def _finished_one_job(catalog, *, failed_first=False):
    catalog.create_campaign("demo", "fake", "hash", "none", jobs=1, events_per_job=10, seed=7)
    if failed_first:
        _attempt(catalog, 1, "generate", 1, ok=False, wall_s=30.0, cpu_s=0.0)
    _good_job(catalog, 1)


@pytest.mark.parametrize("status", [S.COMPLETED, S.CANCELED, S.FAILED, S.TERMINATED])
def test_cost_line_of_a_closed_campaign_is_not_so_far(settings, catalog, status):
    _finished_one_job(catalog)
    client, _ = _client_with(settings, status)
    for path in ("/campaigns/demo", "/campaigns/demo/grid"):
        text = _text(client.get(path).text)
        assert re.search(r"Cost: [\d.]+ CPU-seconds per event", text)
        assert "so far" not in text


def test_cost_line_of_a_closed_campaign_keeps_estimated(settings, catalog):
    _finished_one_job(catalog, failed_first=True)
    client, _ = _client_with(settings, S.COMPLETED)
    text = _text(client.get("/campaigns/demo").text)
    assert "Cost (estimated):" in text and "so far" not in text
    assert ESTIMATE_NOTE in text


@pytest.mark.parametrize("status", [S.RUNNING, "missing", None])
def test_cost_line_is_so_far_unless_the_workflow_is_known_closed(settings, catalog, status):
    _finished_one_job(catalog)
    if status is None:  # Temporal unreachable: the state is unknown
        client = TestClient(create_app(settings, temporal_client=UnreachableTemporal()))
    else:
        client, _ = _client_with(settings, status)
    assert "Cost so far:" in _text(client.get("/campaigns/demo").text)


def test_cost_line_is_so_far_while_a_step_still_runs(settings, catalog):
    _finished_one_job(catalog)
    _attempt(catalog, 1, "convert", 2, ok=None)  # an open attempt row
    client, _ = _client_with(settings, S.COMPLETED)
    assert "Cost so far:" in _text(client.get("/campaigns/demo").text)


# Form.


def test_name_field_pattern_is_valid_with_the_v_flag(client):
    html = client.get("/").text
    field = re.search(r'<input name="name"[^>]*>', html, re.S).group(0)
    # Chromium compiles pattern with the v flag, where a bare "-" in a class is an error.
    assert 'pattern="[a-z0-9\\-]{1,40}"' in field
    assert "maxlength" not in field  # a long name is refused with a message, not cut


def test_long_name_gets_a_message(client, temporal):
    form = {"name": "x" * 41, "recipe": "fake", "jobs": "2", "events_per_job": "10"}
    r = client.post("/campaigns", data=form)
    assert r.status_code == 422
    assert "Name: at most 40 characters (this one has 41)." in _text(r.text)
    assert "x" * 41 in r.text  # kept in the field as typed
    assert temporal.starts == []


@pytest.mark.parametrize("field, words", [
    ("jobs", "Jobs: a whole number from 1 to 500."),
    ("events_per_job", "Events per job: a whole number from 1 to 100000."),
])
@pytest.mark.parametrize("value", ["²", "٣", "1" * 5000])
def test_non_ascii_digits_get_a_message(client, temporal, field, words, value):
    form = {"name": "ok-name", "recipe": "fake", "jobs": "2", "events_per_job": "10"}
    form[field] = value
    r = client.post("/campaigns", data=form)
    assert r.status_code == 422
    assert words in _text(r.text)
    assert temporal.starts == []


# Error pages.


@pytest.mark.parametrize("path, words", [
    ("/campaigns/nope", "No campaign named nope."),
    ("/campaigns/demo/jobs/7/steps/generate", "No such cell."),
    ("/campaigns/demo/jobs/abc/steps/generate", "No such page."),
    ("/no/such/page", "No such page."),
])
def test_errors_are_html_pages(client, seeded, path, words):
    r = client.get(path)
    assert r.status_code == 404
    assert r.headers["content-type"].startswith("text/html")
    assert "<html" in r.text and 'href="/static/style.css"' in r.text
    assert words in _text(r.text)
    assert 'href="/"' in r.text


def test_error_page_escapes_the_message(client):
    r = client.post("/campaigns/nope/pause")
    assert r.status_code == 404 and "<html" in r.text


# Wording and layout.


def test_retries_tile_singular_and_plural(client, catalog):
    catalog.create_campaign("demo", "fake", "hash", "none", jobs=1, events_per_job=10, seed=7)
    _attempt(catalog, 1, "generate", 1, ok=False, error="boom")
    _attempt(catalog, 1, "generate", 2, ok=None)
    assert _tile(client.get("/campaigns/demo").text, "automatic retry") == "1"
    _attempt(catalog, 1, "generate", 3, ok=None)
    assert _tile(client.get("/campaigns/demo").text, "automatic retries") == "2"


def test_grid_layout_order_and_columns(client, seeded):
    html = client.get("/campaigns/demo").text
    table = html.index('<table class="grid"')
    end = html.index("</table>", table)
    legend, cost = html.index('class="legend"'), html.index('class="cost"')
    assert end < legend < cost
    assert html.count('class="legend"') == 1
    assert re.search(r'<div class="grid-wrap">\s*<table class="grid"', html)  # scrolls alone
    assert re.search(r'<col class="col-job">', html)
