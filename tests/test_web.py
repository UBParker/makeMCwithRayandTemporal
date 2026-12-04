import re

import pytest
from fastapi.testclient import TestClient
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode

from mccampaign.catalog import Catalog
from mccampaign.config import Settings
from mccampaign.web import app as web_app
from mccampaign.web.app import create_app
from mccampaign.workflows import CampaignWorkflow


class StubHandle:
    def __init__(self, client, workflow_id):
        self.client = client
        self.id = workflow_id

    async def signal(self, name, *args):
        self.client.signals.append((self.id, name, args))


class StubTemporal:
    """Records workflow starts and signals instead of talking to Temporal."""

    def __init__(self, already_started=()):
        self.starts = []
        self.signals = []
        self.already_started = set(already_started)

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


def test_cost_line_estimated_and_no_events(client, catalog):
    catalog.create_campaign("demo", "fake", "hash", "none", jobs=1, events_per_job=10, seed=7)
    _attempt(catalog, 1, "generate", 1, ok=False, wall_s=30.0, cpu_s=0.0)
    assert "Cost: no events yet" in _text(client.get("/campaigns/demo").text)
    _good_job(catalog, 1)
    assert "Cost so far (estimated):" in _text(client.get("/campaigns/demo").text)


def test_create_campaign_starts_workflow(client, temporal):
    r = client.post(
        "/campaigns",
        data={"name": "demo", "recipe": "fake", "jobs": "3", "events_per_job": "20"},
        follow_redirects=False,
    )
    assert r.status_code == 303 and r.headers["location"] == "/campaigns/demo"
    [(workflow, inp, workflow_id, task_queue)] = temporal.starts
    assert workflow is CampaignWorkflow.run
    assert workflow_id == "campaign-demo" and task_queue == "mc-campaign"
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
    temporal = StubTemporal(already_started={"campaign-other"})
    client = TestClient(create_app(settings, temporal_client=temporal))
    form = {"name": "other", "recipe": "fake", "jobs": "1", "events_per_job": "5"}
    r = client.post("/campaigns", data=form, follow_redirects=False)
    assert "A campaign named other already exists" in r.text


def test_retry_button_signals_job_workflow(client, temporal, seeded):
    html = client.get("/campaigns/demo/jobs/4/steps/generate").text
    assert 'action="/campaigns/demo/jobs/4/steps/generate/retry"' in html
    r = client.post("/campaigns/demo/jobs/4/steps/generate/retry", follow_redirects=False)
    assert r.status_code == 303
    assert temporal.signals == [("demo-job-4", "retry_step", ("generate",))]


def test_cancel_pause_resume_signal(client, temporal, seeded):
    client.post("/campaigns/demo/jobs/2/cancel", follow_redirects=False)
    client.post("/campaigns/demo/pause", follow_redirects=False)
    client.post("/campaigns/demo/resume", follow_redirects=False)
    assert temporal.signals == [
        ("demo-job-2", "cancel_job", ()),
        ("campaign-demo", "pause", ()),
        ("campaign-demo", "resume", ()),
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
    assert client.get("/campaigns/demo").status_code == 200  # read-only pages still work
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
    assert 'href="http://localhost:8233/namespaces/default/workflows/campaign-slow"' in r.text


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
