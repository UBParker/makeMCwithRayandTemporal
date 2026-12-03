import os

# Set before Ray is imported, since Ray reads them at import time.
# Under `uv run`, Ray would otherwise package the repo and build a fresh venv for its workers.
os.environ.setdefault("RAY_ENABLE_UV_RUN_RUNTIME_ENV", "0")
os.environ.setdefault("RAY_USAGE_STATS_ENABLED", "0")
# Choosing token auth explicitly keeps it on and stops Ray warning that it chose it by default.
os.environ.setdefault("RAY_AUTH_MODE", "token")

import pytest
import ray

from mccampaign.execution import init_ray

RAY_DOCKER_MB = 200
RAY_CPUS = 2


@pytest.fixture(scope="session")
def ray_cluster():
    """One local Ray for the whole test session: 2 CPUs and 200 MB of "docker_mb"."""
    init_ray(None, RAY_DOCKER_MB, num_cpus=RAY_CPUS)
    yield
    ray.shutdown()
