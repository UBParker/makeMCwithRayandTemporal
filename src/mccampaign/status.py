"""Status of one (job, step) cell in the campaign grid."""

from mccampaign.catalog import AttemptRow


def cell_status(attempts: list[AttemptRow], flag: str | None, max_attempts: int) -> str:
    """Status from the cell's attempts (ordered by id) and its flag.

    The rules do not consult max_attempts: a cell that has used every attempt
    shows needs_you only once its flag is set.
    """
    if flag == "cancelled":
        return "cancelled"
    if flag == "needs_you":
        return "needs_you"
    if not attempts:
        return "waiting"
    last = attempts[-1]
    if last.ok:
        return "good"
    if last.ok is None and last.attempt == 1:
        return "running"
    return "retrying"
