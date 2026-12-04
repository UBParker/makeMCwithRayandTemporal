"""The mcc command: help, paths, `up` without Temporal, and demo-kill on the fake runner."""

import asyncio
import os
import signal
import socket
import subprocess
import sys
import time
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



def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def test_taken_web_port_is_reported(capsys):
    with socket.socket() as held:
        held.bind(("127.0.0.1", 0))
        held.listen()
        port = held.getsockname()[1]
        with pytest.raises(SystemExit) as done:
            cli.check_ports_free([(free_port(), "the Temporal UI"), (port, None)])
    assert done.value.code == (
        f"port {port} is already in use; pass --port or stop the process using it"
    )  # a string exit code means exit status 1


def test_taken_temporal_port_names_it():
    with socket.socket() as held:
        held.bind(("127.0.0.1", 0))  # bound, not listening: still taken
        port = held.getsockname()[1]
        with pytest.raises(SystemExit) as done:
            cli.check_ports_free([(port, "the Temporal server")])
    assert done.value.code == (
        f"port {port} (the Temporal server) is already in use "
        "(a previous mcc up may still be running); stop the process using it"
    )


def test_up_starts_nothing_when_a_port_is_taken(tmp_path, monkeypatch):
    monkeypatch.setattr(cli.shutil, "which", lambda name: "/usr/bin/true")
    monkeypatch.setattr(cli, "TEMPORAL_UI_PORT", free_port())  # 8233 may be in use here
    monkeypatch.setattr(
        cli.subprocess, "Popen", lambda *a, **k: pytest.fail("started a process")
    )
    with socket.socket() as held:
        held.bind(("127.0.0.1", 0))
        held.listen()
        port = held.getsockname()[1]
        settings = Settings(
            storage_root=str(tmp_path / "campaigns"),
            catalog_url=f"sqlite:///{tmp_path}/c.db",
            temporal_address=f"localhost:{free_port()}",
        )
        config = write_config(tmp_path, settings)
        with pytest.raises(SystemExit, match=f"port {port} is already in use"):
            cli.main(["up", "--port", str(port), "--config", config])


def test_stop_kills_the_whole_process_group(monkeypatch):
    monkeypatch.setattr(cli, "STOP_TIMEOUT_S", 0.5)
    # A child that ignores Ctrl-C and has a child of its own.
    proc = subprocess.Popen(
        ["/bin/bash", "-c", 'trap "" INT; sleep 60 & echo $!; wait'],
        stdout=subprocess.PIPE,
        text=True,
        start_new_session=True,
    )
    grandchild = int(proc.stdout.readline())
    cli._stop([("stubborn", proc)])
    assert proc.poll() is not None
    deadline = time.monotonic() + 5
    while time.monotonic() < deadline:
        try:
            os.kill(grandchild, 0)
        except ProcessLookupError:
            break
        time.sleep(0.05)
    else:
        pytest.fail("the grandchild survived")
    proc.stdout.close()


def test_demo_kill_docker_failure_exits_nonzero(tmp_path, monkeypatch):
    settings = Settings(
        storage_root=str(tmp_path / "campaigns"),
        catalog_url=f"sqlite:///{tmp_path}/c.db",
        runner="docker",
    )
    catalog = Catalog(settings.catalog_url)
    catalog.create_campaign("real", "qcd-2012", "h", "img", 1, 2, 1)
    catalog.start_attempt("real", 1, "generate", 1, 7)
    monkeypatch.setattr(cli, "_docker", lambda *args: None)
    with pytest.raises(SystemExit, match="docker kill mcc-real-j1-generate-a1 failed"):
        cli.main(["demo-kill", "--campaign", "real", "--config", write_config(tmp_path, settings)])


# Runs `mcc up` with stand-in children: each listens on the ports its real counterpart
# would open, writes its pid into a folder, and then waits.
STAND_IN = """
import os, socket, sys, time
for port in sys.argv[2:]:
    s = socket.socket(); s.bind(("127.0.0.1", int(port))); s.listen(); globals()[port] = s
open(os.path.join(sys.argv[1], str(os.getpid())), "w").close()
time.sleep(600)
"""

DRIVER = """
import subprocess, sys
from mccampaign import cli
pids, stand_in, ui_port, config, web_port = sys.argv[1:6]
cli.TEMPORAL_UI_PORT = int(ui_port)
cli.STOP_TIMEOUT_S = 3
cli.shutil.which = lambda name: "temporal"
real_popen = subprocess.Popen

def popen(args, **kwargs):
    ports = [args[i + 1] for i, a in enumerate(args) if a in ("--port", "--ui-port")]
    return real_popen([sys.executable, stand_in, pids, *ports], **kwargs)

cli.subprocess.Popen = popen
cli.up(config, int(web_port))
"""


@pytest.mark.parametrize("sig", [signal.SIGTERM, signal.SIGHUP])
def test_up_stops_its_children_on_sigterm_and_sighup(tmp_path, sig):
    pids = tmp_path / "pids"
    pids.mkdir()
    (tmp_path / "stand_in.py").write_text(STAND_IN)
    (tmp_path / "driver.py").write_text(DRIVER)
    settings = Settings(
        storage_root=str(tmp_path / "campaigns"),
        catalog_url=f"sqlite:///{tmp_path}/c.db",
        temporal_address=f"localhost:{free_port()}",
    )
    up = subprocess.Popen(
        [sys.executable, str(tmp_path / "driver.py"), str(pids), str(tmp_path / "stand_in.py"),
         str(free_port()), write_config(tmp_path, settings), str(free_port())],
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    lines = []
    for line in up.stdout:
        lines.append(line)
        if "mcc is up" in line:
            break
    else:
        pytest.fail("mcc up did not start:\n" + "".join(lines))
    children = [int(p.name) for p in pids.iterdir()]
    assert len(children) == 3  # temporal, worker, web
    up.send_signal(sig)
    assert up.wait(timeout=15) == 0
    up.stdout.close()
    deadline = time.monotonic() + 5
    alive = children
    while alive and time.monotonic() < deadline:
        alive = [pid for pid in children if _alive(pid)]
        time.sleep(0.05)
    assert alive == []


def _alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    return True
