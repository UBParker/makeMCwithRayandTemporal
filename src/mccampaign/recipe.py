"""Recipe files: the ordered steps that turn a job number into its final output."""

import hashlib
import json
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


def _step_from_dict(d: dict) -> Step:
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


def load_recipe(path: str) -> Recipe:
    with open(path) as f:
        data = yaml.safe_load(f)
    steps = tuple(_step_from_dict(s) for s in data["steps"])
    _check_inputs_produced(steps)
    final_output = data["final_output"]
    if not any(final_output in step.outputs for step in steps):
        raise ValueError(f"final_output {final_output!r} is not produced by any step")
    return Recipe(
        name=data["name"],
        image=data["image"],
        steps=steps,
        final_output=final_output,
        stat_fields=tuple(data.get("stat_fields", ())),
    )


def recipe_hash(recipe: Recipe) -> str:
    """sha256 hex digest of the recipe's canonical JSON form."""
    canonical = json.dumps(asdict(recipe), sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def render_command(step: Step, *, job: int, events: int, seed: int, first_event: int) -> str:
    return step.command.format(job=job, events=events, seed=seed, first_event=first_event)
