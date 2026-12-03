from datetime import datetime, timezone

import pytest

from mccampaign.catalog import AttemptRow
from mccampaign.status import cell_status

T = datetime(2026, 12, 3, tzinfo=timezone.utc)


def att(attempt: int, ok: bool | None, id: int | None = None) -> AttemptRow:
    return AttemptRow(
        id=id if id is not None else attempt,
        campaign="a",
        job=1,
        step="generate",
        attempt=attempt,
        seed=123,
        ok=ok,
        wall_s=None if ok is None else 1.0,
        cpu_s=None if ok is None else 1.0,
        error=None if ok is not False else "boom",
        log_tail=None if ok is None else "",
        started_at=T,
        finished_at=None if ok is None else T,
    )


@pytest.mark.parametrize(
    "attempts, flag, expected",
    [
        ([], None, "waiting"),
        ([att(1, None)], None, "running"),
        ([att(1, True)], None, "good"),
        ([att(1, False)], None, "retrying"),  # failed attempt 1, attempt 2 not started yet
        ([att(1, False), att(2, None)], None, "retrying"),
        ([att(1, False), att(2, True)], None, "good"),
        ([att(1, False), att(2, False), att(3, False)], "needs_you", "needs_you"),
        ([att(1, None)], "cancelled", "cancelled"),
        ([], "cancelled", "cancelled"),
        ([att(1, True)], "needs_you", "needs_you"),
        # manual retry after needs_you: new series starts again at attempt 1
        ([att(1, False, 1), att(2, False, 2), att(3, False, 3), att(1, None, 4)], None, "running"),
    ],
)
def test_cell_status_table(attempts, flag, expected):
    assert cell_status(attempts, flag, max_attempts=3) == expected
