"""The mcc command: help, paths, `up` without Temporal, and demo-kill on the fake runner."""

import asyncio
from dataclasses import asdict
from pathlib import Path

import pytest
import yaml

# The Temporal fixtures and helpers of the workflow tests; pytest finds imported fixtures.
from test_workflows import TEMPORAL_CLI, env, outcomes, temporal, wait_until  # noqa: F401

from mccampaign import cli
from mccampaign.catalog import Catalog
from mccampaign.config import Settings
from mccampaign.runner import KILL_FILE

ROOT = Path(__file__).resolve().parents[1]


def write_config(tmp_path: Path, settings: Settings) -> str:
    path = tmp_path / "mcc.yaml"
    path.write_text(yaml.safe_dump(asdict(settings)))
    return str(path)


def test_cli_help_lists_commands(capsys):
    with pytest.raises(SystemExit) as done:
        cli.main(["--help"])
    assert done.value.code == 0
    out = capsys.readouterr().out
    for command in ("up", "worker", "web", "demo-kill"):
        assert command in out


def test_relative_paths_resolve_against_the_repository(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    s = cli.resolve_paths(
        Settings(storage_root="data/campaigns", catalog_url="sqlite:///data/catalog.db")
    )
    assert s.storage_root == str(ROOT / "data" / "campaigns")
    assert s.catalog_url == f"sqlite:///{ROOT / 'data' / 'catalog.db'}"


def test_absolute_and_remote_paths_are_kept():
    s = Settings(storage_root="gs://bucket/runs", catalog_url="sqlite:////tmp/x/catalog.db")
    assert cli.resolve_paths(s) == s
    pg = Settings(catalog_url="postgresql+psycopg://u@h/db")
    assert cli.resolve_paths(pg).catalog_url == pg.catalog_url


def test_default_config_is_found_from_any_folder(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    monkeypatch.delenv("MCC_CONFIG", raising=False)
    assert cli.config_path(None) == str(ROOT / "config" / "laptop.yaml")
    assert cli.load(None).storage_root == str(ROOT / "data" / "campaigns")


def test_up_without_temporal_cli_exits_with_install_hint(monkeypatch):
    monkeypatch.setattr(cli.shutil, "which", lambda name: None)
    with pytest.raises(SystemExit) as done:
        cli.main(["up"])
    assert "brew install temporal" in str(done.value.code)


def test_demo_kill_nothing_running(tmp_path, capsys):
    settings = Settings(
        storage_root=str(tmp_path / "campaigns"), catalog_url=f"sqlite:///{tmp_path}/c.db"
    )
    Catalog(settings.catalog_url).create_campaign("quiet", "fake", "h", "none", 1, 5, 1)
    cli.main(["demo-kill", "--campaign", "quiet", "--config", write_config(tmp_path, settings)])
    assert "nothing is running" in capsys.readouterr().out


def test_demo_kill_unknown_campaign(tmp_path):
    settings = Settings(
        storage_root=str(tmp_path / "campaigns"), catalog_url=f"sqlite:///{tmp_path}/c.db"
    )
    with pytest.raises(SystemExit, match="no campaign named nope"):
        cli.main(["demo-kill", "--campaign", "nope", "--config", write_config(tmp_path, settings)])


def test_demo_kill_docker_runner_kills_the_container(tmp_path, monkeypatch, capsys):
    settings = Settings(
        storage_root=str(tmp_path / "campaigns"),
        catalog_url=f"sqlite:///{tmp_path}/c.db",
        runner="docker",
    )
    catalog = Catalog(settings.catalog_url)
    catalog.create_campaign("real", "qcd-2012", "h", "img", 2, 2, 1)
    catalog.start_attempt("real", 2, "trigger", 1, 7)
    killed = []
    monkeypatch.setattr(cli, "_docker", lambda *args: killed.append(args) or "")
    cli.main(["demo-kill", "--campaign", "real", "--config", write_config(tmp_path, settings)])
    assert killed == [("kill", "mcc-real-j2-trigger-a1")]
    assert "job 2" in capsys.readouterr().out


@pytest.mark.skipif(TEMPORAL_CLI is None, reason="install the Temporal CLI: brew install temporal")
@pytest.mark.usefixtures("ray_cluster")
@pytest.mark.asyncio(loop_scope="module")
async def test_demo_kill_fake_runner_triggers_retry(env, tmp_path, monkeypatch, capsys):  # noqa: F811
    monkeypatch.setenv("MCC_FAKE_SLEEP", "3")
    config = write_config(tmp_path, env.settings)
    async with env.worker():
        campaign = await env.start(jobs=1)
        await wait_until(lambda: env.attempts(1, "generate"), "generate to start")
        await asyncio.sleep(0.5)
        await asyncio.to_thread(
            cli.main, ["demo-kill", "--campaign", env.campaign, "--config", config]
        )
        out = capsys.readouterr().out
        assert "job 1" in out and "generate" in out
        monkeypatch.setenv("MCC_FAKE_SLEEP", "0.05")
        result = await campaign.result()
    assert result == {"good": 1, "needs_you": 0, "cancelled": 0}
    generate = env.attempts(1, "generate")
    assert outcomes(generate) == ["fail", "ok"]
    assert generate[0].error == "killed"
    assert not (env.campaign_dir / "job-1" / KILL_FILE).exists()

