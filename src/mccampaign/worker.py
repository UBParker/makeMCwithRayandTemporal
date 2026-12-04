"""The Temporal worker: runs both workflows and every activity on one task queue.

Run it with `python -m mccampaign.worker`; settings come from $MCC_CONFIG or config/laptop.yaml.
"""

import os

# Set before Ray is imported, since Ray reads them at import time.
# Under `uv run`, Ray would otherwise package the repo and build a fresh venv for its workers.
os.environ.setdefault("RAY_ENABLE_UV_RUN_RUNTIME_ENV", "0")
os.environ.setdefault("RAY_USAGE_STATS_ENABLED", "0")

import asyncio
import logging
from datetime import timedelta

from temporalio.client import Client
from temporalio.worker import Worker

from mccampaign import activities
from mccampaign.config import Settings, load_settings
from mccampaign.execution import init_ray
from mccampaign.workflows import CampaignWorkflow, JobWorkflow

# Temporal may hand out this many steps at once; Ray decides how many actually run.
MAX_CONCURRENT_ACTIVITIES = 200


def build_worker(client: Client, settings: Settings) -> Worker:
    """A worker for settings.task_queue; its activities use these settings."""
    activities.set_settings_factory(lambda: settings)
    heartbeat_s = activities.heartbeat_interval_s(settings.heartbeat_timeout_s)
    return Worker(
        client,
        task_queue=settings.task_queue,
        workflows=[CampaignWorkflow, JobWorkflow],
        activities=activities.ALL,
        max_concurrent_activities=MAX_CONCURRENT_ACTIVITIES,
        # Send each heartbeat promptly: a cancel only reaches a step in a heartbeat reply.
        # Left at their defaults (60 s and 30 s), these would hold back the step's beats.
        max_heartbeat_throttle_interval=timedelta(seconds=heartbeat_s),
        default_heartbeat_throttle_interval=timedelta(seconds=heartbeat_s),
    )


async def run_worker(settings: Settings) -> None:
    init_ray(settings.ray_address, settings.docker_memory_mb, dashboard=True)
    client = await Client.connect(settings.temporal_address)
    await build_worker(client, settings).run()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(name)s: %(message)s"
    )
    asyncio.run(run_worker(load_settings()))


if __name__ == "__main__":
    main()
