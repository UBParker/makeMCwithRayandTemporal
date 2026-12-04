"""Recipe files: the ordered steps that turn a job number into its final output."""

import hashlib
import json
import os
import re
from dataclasses import asdict, dataclass

import yaml


@dataclass(frozen=True)
class Step:
    name: str
    command: str
    inputs: tuple[str, ...]
    outputs: tuple[str, ...]
    cpus: float
    memory_mb: int
    timeout_s: int


@dataclass(frozen=True)
class Recipe:
    name: str
    image: str
    steps: tuple[Step, ...]
    final_output: str
    stat_fields: tuple[str, ...]
    # Extra folders for the container, "host:container"; a relative host path is relative
    # to the recipe file. The Docker runner mounts them read-only.
    mounts: tuple[str, ...] = ()


# Step names go into container names, folder names and URLs.
STEP_NAME = re.compile(r"[a-z0-9_-]+")


def _step_from_dict(d: dict) -> Step:
    if not isinstance(d["name"], str) or not STEP_NAME.fullmatch(d["name"]):
        raise ValueError(f"step name {d['name']!r} must match [a-z0-9_-]+")
    return Step(
        name=d["name"],
        command=d["command"],
        inputs=tuple(d.get("inputs", ())),
        outputs=tuple(d.get("outputs", ())),
        cpus=float(d["cpus"]),
        memory_mb=int(d["memory_mb"]),
        timeout_s=int(d["timeout_s"]),
    )


def _check_inputs_produced(steps: tuple[Step, ...]) -> None:
    produced: set[str] = set()
    for step in steps:
        for name in step.inputs:
            if name not in produced:
                raise ValueError(
                    f"step {step.name!r} needs input {name!r}, which no earlier step produces"
                )
        produced.update(step.outputs)


def _check_mounts(mounts: tuple[str, ...]) -> None:
    for mount in mounts:
        source, sep, target = mount.rpartition(":")
        if not sep or not source or not target.startswith("/"):
            raise ValueError(f"mount {mount!r} must be 'host-folder:/container-folder'")


def load_recipe(path: str) -> Recipe:
    """Read and check a recipe file; any problem is a ValueError naming the file."""
    with open(path) as f:
        data = yaml.safe_load(f)
    try:
        steps = tuple(_step_from_dict(s) for s in data["steps"])
        _check_inputs_produced(steps)
        final_output = data["final_output"]
        if not any(final_output in step.outputs for step in steps):
            raise ValueError(f"final_output {final_output!r} is not produced by any step")
        mounts = tuple(data.get("mounts", ()))
        _check_mounts(mounts)
        return Recipe(
            name=data["name"],
            image=data["image"],
            steps=steps,
            final_output=final_output,
            stat_fields=tuple(data.get("stat_fields", ())),
            mounts=mounts,
        )
    except KeyError as e:
        raise ValueError(f"{path}: missing field {e.args[0]!r}") from None
    except (TypeError, ValueError) as e:
        raise ValueError(f"{path}: {e}") from None


def resolve_mounts(recipe: Recipe, recipe_path: str) -> tuple[tuple[str, str], ...]:
    """The recipe's mounts as (absolute host folder, container folder) pairs."""
    base = os.path.dirname(os.path.abspath(recipe_path))
    pairs = []
    for mount in recipe.mounts:
        source, _, target = mount.rpartition(":")
        pairs.append((os.path.normpath(os.path.join(base, source)), target))
    return tuple(pairs)


def recipe_hash(recipe: Recipe) -> str:
    """sha256 hex digest of the recipe's canonical JSON form."""
    canonical = json.dumps(asdict(recipe), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def render_command(step: Step, *, job: int, events: int, seed: int, first_event: int) -> str:
    return step.command.format(job=job, events=events, seed=seed, first_event=first_event)
