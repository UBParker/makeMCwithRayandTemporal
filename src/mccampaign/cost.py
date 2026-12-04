"""What a campaign cost in CPU time, per event and per step."""

from mccampaign.catalog import ArtifactRow, AttemptRow
from mccampaign.recipe import Recipe


def _cpu_s(attempt: AttemptRow, cpus: float) -> tuple[float, bool]:
    """CPU seconds of an attempt, and whether they are estimated.

    Failed attempts are recorded without CPU time; for those, wall time times the
    step's CPU request stands in.
    """
    if attempt.cpu_s:
        return attempt.cpu_s, False
    estimate = (attempt.wall_s or 0.0) * cpus
    return estimate, estimate > 0


def cost_summary(attempts: list[AttemptRow], artifacts: list[ArtifactRow], recipe: Recipe) -> dict:
    cpus = {step.name: step.cpus for step in recipe.steps}
    by_step = dict.fromkeys(cpus, 0.0)
    wasted = 0.0
    estimated = False
    unfinished = 0
    for attempt in attempts:
        if attempt.wall_s is None:  # no finish time yet: counted, contributes nothing
            unfinished += 1
            continue
        cpu_s, was_estimated = _cpu_s(attempt, cpus[attempt.step])
        estimated = estimated or was_estimated
        by_step[attempt.step] += cpu_s
        if attempt.ok is False:
            wasted += cpu_s
    total = sum(by_step.values())
    events = sum(a.events or 0 for a in artifacts if a.name == recipe.final_output)
    return {
        "cpu_s_per_event": total / events if events else None,
        "by_step": {step: (s / total if total else 0.0) for step, s in by_step.items()},
        "cpu_hours": total / 3600,
        "wasted_cpu_hours": wasted / 3600,
        "estimated": estimated,
        "unfinished": unfinished,
    }
