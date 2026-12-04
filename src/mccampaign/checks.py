"""Quality checks on a campaign's output: per job, then across all jobs of the campaign."""

import math

import awkward as ak
import numpy as np
import uproot

from mccampaign.catalog import Catalog
from mccampaign.recipe import Recipe
from mccampaign.storage import Storage

OUTLIER_STANDARD_ERRORS = 5.0
OUTLIER_MIN_JOBS = 3
OUTLIER_MIN_VALUES = 10  # per job, for a field to be tested
MAX_LISTED = 20  # duplicates listed in a check's detail; the count covers all of them

Check = tuple[str, bool, dict]


def read_fields(path: str, fields: tuple[str, ...]) -> dict[str, np.ndarray]:
    """Read "event" and the given fields from a .npz or .root file, as flat arrays.

    Raises if the file cannot be read or lacks a field.
    """
    names = ["event", *(f for f in fields if f != "event")]
    if path.endswith(".npz"):
        with np.load(path, allow_pickle=False) as data:
            missing = [n for n in names if n not in data.files]
            if missing:
                raise KeyError(f"missing fields: {', '.join(missing)}")
            return {n: data[n] for n in names}
    if path.endswith(".root"):
        with uproot.open(path) as f:
            arrays = f[_tree_name(f)].arrays(names, library="ak")
            return {n: ak.to_numpy(ak.flatten(arrays[n], axis=None)) for n in names}
    raise ValueError(f"cannot read {path}: expected a .npz or .root file")


def _tree_name(root_file) -> str:
    """ "Events" if the file has that tree, else the first tree in the file.

    "Events" is returned without a cycle number so that uproot picks the highest cycle.
    """
    trees = [k for k, cls in root_file.classnames().items() if cls == "TTree"]
    if not trees:
        raise ValueError("no tree in the file")
    if any(k.split(";")[0] == "Events" for k in trees):
        return "Events"
    return trees[0]


def field_stats(values: np.ndarray) -> dict:
    """Summary of one field; NaN and inf count as bad and are left out of the other numbers."""
    values = np.asarray(values, dtype=float).ravel()
    good = values[np.isfinite(values)]
    n = int(good.size)
    bad_fraction = float((values.size - n) / values.size) if values.size else 0.0
    if n == 0:
        return {"n": 0, "mean": None, "std": None, "min": None, "max": None,
                "bad_fraction": bad_fraction}
    return {
        "n": n,
        "mean": float(good.mean()),
        "std": float(good.std()),
        "min": float(good.min()),
        "max": float(good.max()),
        "bad_fraction": bad_fraction,
    }


# Job checks.


def job_checks(
    catalog: Catalog, storage: Storage, recipe: Recipe, campaign: str, job: int, events: int
) -> list[Check]:
    """steps_ok, event_count, readable and field_stats for one job's final output."""
    succeeded = {a.step for a in catalog.attempts(campaign) if a.job == job and a.ok}
    missing = [s.name for s in recipe.steps if s.name not in succeeded]
    results: list[Check] = [("steps_ok", not missing, {"missing": missing})]

    path = storage.path(campaign, job, recipe.final_output)
    try:
        data = read_fields(path, recipe.stat_fields)
    except Exception as e:  # any failure to read is the finding, not a crash
        error = f"{type(e).__name__}: {e}"
        unreadable = {"error": "final output is not readable"}
        return results + [
            ("event_count", False, {"expected": events, "found": None, **unreadable}),
            ("readable", False, {"path": path, "error": error}),
            ("field_stats", False, unreadable),
        ]

    found = int(len(data["event"]))
    stats = {name: field_stats(data[name]) for name in recipe.stat_fields}
    # An empty field (n == 0) passes: a job of a few events can have an empty collection.
    stats_ok = all(s["bad_fraction"] == 0 for s in stats.values())
    return results + [
        ("event_count", found == events, {"expected": events, "found": found}),
        ("readable", True, {"path": path, "fields": list(recipe.stat_fields)}),
        ("field_stats", stats_ok, stats),
    ]


# Campaign checks.


def campaign_checks(
    catalog: Catalog, storage: Storage, recipe: Recipe, campaign: str
) -> list[Check]:
    """unique_events, unique_seeds and outlier_jobs across the jobs with a final output."""
    outputs: dict[int, dict[str, np.ndarray]] = {}
    unreadable: list[int] = []
    finals = [a for a in catalog.artifacts(campaign) if a.name == recipe.final_output]
    for artifact in sorted(finals, key=lambda a: a.job):
        try:
            outputs[artifact.job] = read_fields(artifact.path, recipe.stat_fields)
        except Exception:  # reported by the job's own "readable" check
            unreadable.append(artifact.job)
    extra = {"unreadable_jobs": unreadable} if unreadable else {}
    return [
        _unique_events(outputs, extra),
        _unique_seeds(catalog, campaign),
        _outlier_jobs(outputs, recipe.stat_fields, extra),
    ]


def _unique_events(outputs: dict[int, dict[str, np.ndarray]], extra: dict) -> Check:
    per_job = {job: np.unique(data["event"]) for job, data in outputs.items()}
    if per_job:
        values, counts = np.unique(np.concatenate(list(per_job.values())), return_counts=True)
        repeated = values[counts > 1]
    else:
        repeated = np.array([], dtype=int)
    duplicates = [
        {"event": int(e), "jobs": [job for job, ev in per_job.items() if np.isin(e, ev)]}
        for e in repeated[:MAX_LISTED]
    ]
    detail = {"count": int(repeated.size), "duplicates": duplicates, **extra}
    return ("unique_events", repeated.size == 0, detail)


def _unique_seeds(catalog: Catalog, campaign: str) -> Check:
    jobs_by_seed: dict[tuple[str, int], set[int]] = {}
    for a in catalog.attempts(campaign):
        jobs_by_seed.setdefault((a.step, a.seed), set()).add(a.job)
    duplicates = [
        {"step": step, "seed": seed, "jobs": sorted(jobs)}
        for (step, seed), jobs in jobs_by_seed.items()
        if len(jobs) > 1
    ]
    return ("unique_seeds", not duplicates, {"duplicates": duplicates})


def _outlier_jobs(
    outputs: dict[int, dict[str, np.ndarray]], fields: tuple[str, ...], extra: dict
) -> Check:
    """Flag a job whose mean is more than 5 standard errors from the other jobs' mean.

    The standard error of the difference combines the job's own (sample std / sqrt(n))
    with that of the other jobs' mean, taken from the spread of their per-job means.
    Using that spread keeps one far-off job from making every other job look like an
    outlier. A job with no values for a field has no data for it. A field is skipped
    when a job with data has fewer than 10 values or fewer than 3 jobs have data.
    """
    if len(outputs) < OUTLIER_MIN_JOBS:
        skipped = f"needs at least {OUTLIER_MIN_JOBS} jobs with output, found {len(outputs)}"
        return ("outlier_jobs", True, {"outliers": [], "skipped": skipped, **extra})
    outliers = []
    skipped_fields: dict[str, str] = {}
    for field in fields:
        values = {job: _finite(data[field]) for job, data in outputs.items()}
        values = {job: v for job, v in values.items() if v.size > 0}
        few = next((job for job, v in values.items() if v.size < OUTLIER_MIN_VALUES), None)
        if few is not None:
            skipped_fields[field] = f"fewer than {OUTLIER_MIN_VALUES} values in job {few}"
            continue
        if len(values) < OUTLIER_MIN_JOBS:
            skipped_fields[field] = f"fewer than {OUTLIER_MIN_JOBS} jobs"
            continue
        means = {job: float(v.mean()) for job, v in values.items()}
        for job, v in values.items():
            others = np.array([m for j, m in means.items() if j != job])
            others_mean = float(others.mean())
            se_job = float(v.std(ddof=1)) / math.sqrt(v.size)
            se_others = float(others.std(ddof=1)) / math.sqrt(others.size)
            se = math.hypot(se_job, se_others)
            diff = abs(means[job] - others_mean)
            flagged = diff > OUTLIER_STANDARD_ERRORS * se if se > 0 else diff > 0
            if flagged:
                outliers.append({
                    "job": job,
                    "field": field,
                    "mean": means[job],
                    "others_mean": others_mean,
                    # A string, so the detail stores as JSON.
                    "standard_errors": diff / se if se > 0 else "inf",
                })
    detail = {"outliers": outliers, "skipped_fields": skipped_fields, **extra}
    return ("outlier_jobs", not outliers, detail)


def _finite(values: np.ndarray) -> np.ndarray:
    values = np.asarray(values, dtype=float).ravel()
    return values[np.isfinite(values)]
