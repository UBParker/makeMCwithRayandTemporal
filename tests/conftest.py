import os

# Set before Ray is imported, since Ray reads them at import time.
# Under `uv run`, Ray would otherwise package the repo and build a fresh venv for its workers.
os.environ.setdefault("RAY_ENABLE_UV_RUN_RUNTIME_ENV", "0")
os.environ.setdefault("RAY_USAGE_STATS_ENABLED", "0")
# Choosing token auth explicitly keeps it on and stops Ray warning that it chose it by default.
os.environ.setdefault("RAY_AUTH_MODE", "token")
