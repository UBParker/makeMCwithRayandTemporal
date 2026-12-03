"""Deterministic random seeds and event-number ranges per job and step."""

import hashlib

SEED_MAX = 900_000_000
EVENTS_PER_JOB_RANGE = 1_000_000


def derive_seed(campaign_seed: int, job: int, step_index: int) -> int:
    """Return a stable seed in [1, SEED_MAX] for one step of one job."""
    key = f"{campaign_seed}:{job}:{step_index}".encode()
    digest = hashlib.sha256(key).digest()
    return int.from_bytes(digest[:8], "big") % SEED_MAX + 1


def first_event(job: int) -> int:
    """First event number of a job; each job owns a disjoint block of event numbers."""
    return job * EVENTS_PER_JOB_RANGE + 1
