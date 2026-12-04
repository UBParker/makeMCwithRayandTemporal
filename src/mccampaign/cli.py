"""The `mcc` command: start everything, or one piece, and kill a running step for the demo.

Relative paths in the config file (the storage root, a SQLite catalog) are taken from the
repository root, so `mcc` behaves the same from any folder.
"""

import os

# Set before Ray is imported (through the worker), since Ray reads them at import time.
# Under `uv run`, Ray would otherwise package the repo and build a fresh venv for its workers.
os.environ.setdefault("RAY_ENABLE_UV_RUN_RUNTIME_ENV", "0")
os.environ.setdefault("RAY_USAGE_STATS_ENABLED", "0")

import argparse
import asyncio
import dataclasses
import logging
import shutil
import signal
import socket
import subprocess
import sys
import time
from pathlib import Path

from mccampaign.catalog import Catalog
from mccampaign.config import DEFAULT_CONFIG, Settings, load_settings
from mccampaign.runner import _docker, container_prefix, request_kill
from mccampaign.storage import Storage
from mccampaign.web.app import REPO_ROOT

WEB_HOST, WEB_PORT = "127.0.0.1", 8000
TEMPORAL_UI_PORT = 8233
TEMPORAL_DB_NAME = "temporal.db"
RAY_DASHBOARD = "http://localhost:8265"
SQLITE_PREFIX = "sqlite:///"
STARTUP_TIMEOUT_S = 60
STOP_TIMEOUT_S = 15
# `mcc up` restarts a worker or web app that dies, unless it died this often this recently.
RESTART_LIMIT = 3
RESTART_WINDOW_S = 60


# Settings and paths.


def config_path(given: str | None) -> str:
    """The --config value, else $MCC_CONFIG, else the repository's config/laptop.yaml."""
    return given or os.environ.get("MCC_CONFIG") or str(REPO_ROOT / DEFAULT_CONFIG)


def resolve_paths(settings: Settings) -> Settings:
    """Make a relative storage root or SQLite file relative to the repository root."""
    storage_root = settings.storage_root
    if "://" not in storage_root and not os.path.isabs(storage_root):
        storage_root = str(REPO_ROOT / storage_root)
    catalog_url = settings.catalog_url
    if catalog_url.startswith(SQLITE_PREFIX):
        db = catalog_url[len(SQLITE_PREFIX):]
        if not os.path.isabs(db):
            catalog_url = SQLITE_PREFIX + str(REPO_ROOT / db)
    return dataclasses.replace(settings, storage_root=storage_root, catalog_url=catalog_url)


def load(given: str | None) -> Settings:
    settings = resolve_paths(load_settings(config_path(given)))
    if settings.catalog_url.startswith(SQLITE_PREFIX):
        Path(settings.catalog_url[len(SQLITE_PREFIX):]).parent.mkdir(parents=True, exist_ok=True)
    return settings


# mcc worker / mcc web.


def run_worker(settings: Settings) -> None:
    from mccampaign.worker import run_worker as worker_main

    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    asyncio.run(worker_main(settings))


def run_web(settings: Settings, port: int) -> None:
    import uvicorn

    from mccampaign.web.app import create_app

    uvicorn.run(create_app(settings), host=WEB_HOST, port=port)


# mcc up.


def temporal_db(settings: Settings) -> Path:
    """Where the Temporal dev server keeps its state: next to a SQLite catalog, else next
    to a local storage root, else in the repository's data folder."""
    if settings.catalog_url.startswith(SQLITE_PREFIX):
        return Path(settings.catalog_url[len(SQLITE_PREFIX):]).parent / TEMPORAL_DB_NAME
    if "://" not in settings.storage_root:
        return Path(settings.storage_root).parent / TEMPORAL_DB_NAME
    return REPO_ROOT / "data" / TEMPORAL_DB_NAME


def temporal_command(temporal: str, settings: Settings, port: int) -> list[str]:
    return [
        temporal, "server", "start-dev", "--port", str(port),
        "--ui-port", str(TEMPORAL_UI_PORT), "--db-filename", str(temporal_db(settings)),
        "--log-level", "error",
    ]


def ray_dashboard_line(env) -> str:
    """The banner line for the Ray dashboard. Ray 2.59 and later start a local Ray with
    token authentication unless RAY_AUTH_MODE says otherwise, so the dashboard asks for
    the token that Ray keeps in ~/.ray/auth_token."""
    line = f"  Ray:         {RAY_DASHBOARD} (once the worker has started Ray)"
    if env.get("RAY_AUTH_MODE", "").lower() != "disabled":
        line += "\n               it asks for a token: run `uv run ray get-auth-token`"
    return line


def port_in_use(port: int) -> bool:
    """True if something listens on 127.0.0.1:port or the port cannot be bound there."""
    try:
        socket.create_connection(("127.0.0.1", port), timeout=1).close()
        return True
    except OSError:
        pass
    with socket.socket() as s:
        try:
            s.bind(("127.0.0.1", port))
        except OSError:
            return True
    return False


def check_ports_free(ports: list[tuple[int, str | None]]) -> None:
    """Exit with a message naming the first port, (port, what) pairs, that is taken.

    `what` names a Temporal port; None means the web app's port, which --port changes.
    """
    for port, what in ports:
        if not port_in_use(port):
            continue
        if what is None:
            sys.exit(f"port {port} is already in use; pass --port or stop the process using it")
        sys.exit(
            f"port {port} ({what}) is already in use (a previous mcc up may still be running); "
            "stop the process using it"
        )


def _wait_for_port(port: int, proc: subprocess.Popen, what: str) -> None:
    deadline = time.monotonic() + STARTUP_TIMEOUT_S
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            sys.exit(f"{what} exited with code {proc.returncode} while starting")
        try:
            socket.create_connection(("127.0.0.1", port), timeout=1).close()
            return
        except OSError:
            time.sleep(0.5)
    sys.exit(f"{what} did not open port {port} within {STARTUP_TIMEOUT_S}s")


def _kill_group(proc: subprocess.Popen, sig: int) -> None:
    """Signal the child's whole process group (each child leads its own session)."""
    try:
        os.killpg(proc.pid, sig)
    except (ProcessLookupError, PermissionError):
        pass


def _stop(procs: list[tuple[str, subprocess.Popen]]) -> None:
    """Ask each child to stop (as Ctrl-C would), newest first; after the grace period,
    kill its whole process group, so helpers such as Ray's are not left behind."""
    for _, proc in reversed(procs):
        if proc.poll() is None:
            proc.send_signal(signal.SIGINT)
    deadline = time.monotonic() + STOP_TIMEOUT_S
    for _, proc in reversed(procs):
        try:
            proc.wait(timeout=max(0.1, deadline - time.monotonic()))
        except subprocess.TimeoutExpired:
            _kill_group(proc, signal.SIGKILL)
            proc.wait()


def _supervise(procs: list[tuple[str, subprocess.Popen]], restart: dict) -> None:
    """Watch the children until one cannot be kept running, then exit with a message.

    A child named in `restart` (name to a function that starts it again) is restarted
    when it exits, unless it has exited RESTART_LIMIT times within RESTART_WINDOW_S.
    Any other child exiting stops everything.
    """
    deaths: dict[str, list[float]] = {}
    while True:
        for i, (name, proc) in enumerate(procs):
            code = proc.poll()
            if code is None:
                continue
            if name not in restart:
                sys.exit(f"{name} exited with code {code}; stopping the rest")
            now = time.monotonic()
            recent = [t for t in deaths.get(name, []) if now - t < RESTART_WINDOW_S] + [now]
            deaths[name] = recent
            if len(recent) >= RESTART_LIMIT:
                sys.exit(
                    f"{name} exited {RESTART_LIMIT} times within {RESTART_WINDOW_S} s "
                    f"(last code {code}); stopping everything"
                )
            # Helpers it started (Ray's, for the worker) may outlive it; clear them first.
            _kill_group(proc, signal.SIGKILL)
            print(f"{name} exited with code {code}; restarting it", flush=True)
            procs[i] = (name, restart[name]())
        time.sleep(1)


def up(config: str | None, web_port: int) -> None:
    temporal = shutil.which("temporal")
    if temporal is None:
        sys.exit("The Temporal CLI is not installed. Install it with: brew install temporal")
    settings = load(config)
    port = int(settings.temporal_address.rsplit(":", 1)[1])
    # Checked first, so a port answered by some other program is never taken for ours.
    check_ports_free([
        (port, "the Temporal server"),
        (TEMPORAL_UI_PORT, "the Temporal UI"),
        (web_port, None),
    ])
    temporal_db(settings).parent.mkdir(parents=True, exist_ok=True)
    env = {**os.environ, "MCC_CONFIG": os.path.abspath(config_path(config))}
    me = [sys.executable, "-m", "mccampaign.cli"]
    procs: list[tuple[str, subprocess.Popen]] = []

    def launch(args: list[str], **kwargs) -> subprocess.Popen:
        # A session of its own: a terminal Ctrl-C reaches only mcc, which stops the children.
        return subprocess.Popen(args, cwd=REPO_ROOT, start_new_session=True, **kwargs)

    def start(name: str, args: list[str], **kwargs) -> subprocess.Popen:
        proc = launch(args, **kwargs)
        procs.append((name, proc))
        return proc

    worker_args = [*me, "worker"]
    web_args = [*me, "web", "--port", str(web_port)]

    # The children have sessions of their own, so a closed terminal (SIGHUP) or a plain
    # `kill` (SIGTERM) reaches only mcc; both stop everything, as Ctrl-C does.
    def interrupt(signum, frame):
        raise KeyboardInterrupt

    previous = {sig: signal.signal(sig, interrupt) for sig in (signal.SIGTERM, signal.SIGHUP)}
    try:
        temporal_proc = start("temporal", temporal_command(temporal, settings, port))
        _wait_for_port(port, temporal_proc, "temporal")
        _wait_for_port(TEMPORAL_UI_PORT, temporal_proc, "the Temporal UI")
        start("worker", worker_args, env=env)
        web = start("web", web_args, env=env)
        _wait_for_port(web_port, web, "web app")
        for name, proc in procs:
            if proc.poll() is not None:
                sys.exit(f"{name} exited with code {proc.returncode} while starting")
        print(
            f"\nmcc is up (runner: {settings.runner}).\n"
            f"  Campaigns:   http://localhost:{web_port}\n"
            f"  Temporal UI: http://localhost:{TEMPORAL_UI_PORT}\n"
            f"{ray_dashboard_line(env)}\n"
            "Press Ctrl-C to stop everything.\n",
            flush=True,
        )
        _supervise(procs, {
            "worker": lambda: launch(worker_args, env=env),
            "web": lambda: launch(web_args, env=env),
        })
    except KeyboardInterrupt:
        print("\nStopping...", flush=True)
    finally:
        # Ignore further signals while stopping, so a second one cannot cut the cleanup short.
        for sig in (signal.SIGINT, signal.SIGTERM, signal.SIGHUP):
            signal.signal(sig, signal.SIG_IGN)
        _stop(procs)
        signal.signal(signal.SIGINT, signal.default_int_handler)
        for sig, handler in previous.items():
            signal.signal(sig, handler)


# mcc demo-kill.


def demo_kill(config: str | None, campaign: str) -> None:
    """Kill one running step of the campaign, so the grid shows a retry."""
    settings = load(config)
    catalog = Catalog(settings.catalog_url)
    try:
        if catalog.get_campaign(campaign) is None:
            sys.exit(f"no campaign named {campaign}")
        running = [a for a in catalog.attempts(campaign) if a.ok is None]
    finally:
        catalog.engine.dispose()
    if not running:
        print(f"nothing is running in campaign {campaign}")
        return
    target = running[-1]
    if settings.runner == "docker":
        name = container_prefix(campaign, target.job, target.step) + str(target.attempt)
        if _docker("kill", name) is None:
            sys.exit(f"docker kill {name} failed; the container may have just finished")
    else:
        workdir = Storage(settings.storage_root).job_dir(campaign, target.job)
        request_kill(workdir, target.step, target.attempt)
    print(
        f"killed job {target.job}, step {target.step} (attempt {target.attempt}) "
        f"of campaign {campaign}; Temporal will retry it"
    )


# Entry point.


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="mcc", description="Run Monte Carlo campaigns with Temporal and Ray."
    )
    parser.add_argument(
        "--config", help=f"settings file (default: $MCC_CONFIG or {DEFAULT_CONFIG})"
    )
    commands = parser.add_subparsers(dest="command", required=True, metavar="command")
    commands.add_parser("up", help="start Temporal, the worker (with Ray) and the web app")
    commands.add_parser("worker", help="start only the Temporal worker, with a local Ray")
    commands.add_parser("web", help=f"start only the web app on http://localhost:{WEB_PORT}")
    for sub in ("up", "web"):
        commands.choices[sub].add_argument(
            "--port", type=int, default=WEB_PORT, help=f"web app port (default {WEB_PORT})"
        )
    kill = commands.add_parser("demo-kill", help="kill one running step to show a retry")
    kill.add_argument("--campaign", required=True)
    kill.add_argument("--config", dest="sub_config", help=argparse.SUPPRESS)
    for sub in ("up", "worker", "web"):
        commands.choices[sub].add_argument("--config", dest="sub_config", help=argparse.SUPPRESS)
    args = parser.parse_args(argv)
    config = getattr(args, "sub_config", None) or args.config

    if args.command == "up":
        up(config, args.port)
    elif args.command == "demo-kill":
        demo_kill(config, args.campaign)
    else:
        try:
            if args.command == "worker":
                run_worker(load(config))
            else:
                run_web(load(config), args.port)
        except KeyboardInterrupt:
            pass  # Ctrl-C, or `mcc up` stopping it: no traceback


if __name__ == "__main__":
    main()
