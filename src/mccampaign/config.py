"""Deployment settings, read from a YAML file."""

import os
from dataclasses import dataclass, fields

import yaml

DEFAULT_CONFIG = "config/laptop.yaml"


@dataclass(frozen=True)
class Settings:
    storage_root: str = "data/campaigns"  # local folder or "gs://bucket/prefix"
    catalog_url: str = "sqlite:///data/catalog.db"
    ray_address: str | None = None  # None starts a local Ray
    temporal_address: str = "localhost:7233"
    task_queue: str = "mc-campaign"
    runner: str = "fake"  # "fake" or "docker"
    max_attempts: int = 3
    heartbeat_timeout_s: int = 60
    docker_memory_mb: int = 7000  # total memory Ray may hand to containers at once


def load_settings(path: str | None = None) -> Settings:
    """Load settings from path, else $MCC_CONFIG, else config/laptop.yaml."""
    path = path or os.environ.get("MCC_CONFIG") or DEFAULT_CONFIG
    with open(path) as f:
        data = yaml.safe_load(f) or {}
    known = {f.name for f in fields(Settings)}
    unknown = set(data) - known
    if unknown:
        raise ValueError(f"unknown settings in {path}: {', '.join(sorted(unknown))}")
    return Settings(**data)
