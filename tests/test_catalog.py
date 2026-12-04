import sqlite3
from contextlib import closing
from datetime import timedelta

import pytest
from sqlalchemy.exc import IntegrityError

from mccampaign.catalog import Catalog


def cat(tmp_path) -> Catalog:
    return Catalog(f"sqlite:///{tmp_path}/c.db")


def lineage(checksum: str = "c1") -> dict:
    return {
        "recipe": "fake",
        "recipe_hash": "h",
        "image": "none",
        "image_digest": None,
        "upstream_commit": None,
        "seed": 123,
        "inputs": [{"name": "gen.root", "checksum": checksum}],
        "attempt": 1,
    }


def test_create_and_get_campaign(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    row = c.get_campaign("a")
    assert (row.name, row.recipe_name, row.recipe_hash, row.image) == ("a", "fake", "h", "none")
    assert (row.jobs, row.events_per_job, row.seed) == (2, 5, 7)
    assert row.created_at is not None
    assert c.get_campaign("missing") is None
    assert [r.name for r in c.list_campaigns()] == ["a"]


def test_duplicate_campaign_name_raises(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    with pytest.raises(ValueError, match="a"):
        c.create_campaign("a", "fake", "h", "none", 2, 5, 7)


def test_attempt_round_trip(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    i = c.start_attempt("a", 1, "generate", 1, 123)
    c.finish_attempt(i, ok=False, wall_s=2.0, cpu_s=1.5, error="boom", log_tail="x")
    (row,) = c.attempts("a")
    assert row.ok is False and row.error == "boom" and row.attempt == 1
    assert (row.id, row.job, row.step, row.seed) == (i, 1, "generate", 123)
    assert (row.wall_s, row.cpu_s, row.log_tail) == (2.0, 1.5, "x")
    assert row.started_at is not None and row.finished_at is not None


def test_unfinished_attempt_has_no_result(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    c.start_attempt("a", 1, "generate", 1, 123)
    (row,) = c.attempts("a")
    assert row.ok is None and row.finished_at is None


def test_attempt_numbers_may_repeat_after_manual_retry(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    first = c.start_attempt("a", 1, "generate", 1, 123)
    second = c.start_attempt("a", 1, "generate", 1, 123)
    assert [r.id for r in c.attempts("a")] == [first, second]


def test_attempts_are_scoped_to_campaign(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    c.create_campaign("b", "fake", "h", "none", 2, 5, 7)
    c.start_attempt("a", 1, "generate", 1, 123)
    assert c.attempts("b") == []


def test_record_artifact_upserts(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    i1 = c.start_attempt("a", 1, "reconstruct", 1, 123)
    c.record_artifact("a", 1, "reconstruct", "reco.root", "/p/reco.root", "c1", 10, 5, i1, lineage("c1"))
    i2 = c.start_attempt("a", 1, "reconstruct", 2, 123)
    c.record_artifact("a", 1, "reconstruct", "reco.root", "/p/reco.root", "c2", 11, 5, i2, lineage("c2"))

    (row,) = c.artifacts("a")
    assert row.checksum == "c2" and row.size == 11 and row.attempt_id == i2
    assert row.lineage == lineage("c2")
    assert c.get_artifact("a", 1, "reco.root") == row
    assert c.get_artifact("a", 2, "reco.root") is None


def test_delete_artifact(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    i = c.start_attempt("a", 1, "generate", 1, 123)
    c.record_artifact("a", 1, "generate", "gen.root", "/p/gen.root", "c1", 10, 5, i, lineage())
    c.delete_artifact("a", 1, "gen.root")
    assert c.get_artifact("a", 1, "gen.root") is None


def test_flags_set_replace_and_clear(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    c.set_flag("a", 1, "generate", "needs_you")
    c.set_flag("a", 2, "convert", "cancelled")
    c.set_flag("a", 1, "generate", "cancelled")
    assert c.flags("a") == {(1, "generate"): "cancelled", (2, "convert"): "cancelled"}
    c.set_flag("a", 1, "generate", None)
    assert c.flags("a") == {(2, "convert"): "cancelled"}


def test_set_flag_rejects_unknown_flag(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    with pytest.raises(ValueError):
        c.set_flag("a", 1, "generate", "bogus")


def test_record_checks(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    c.record_check("a", 1, "events_match", True, {"expected": 5, "found": 5})
    c.record_check("a", None, "no_duplicate_events", False, {"duplicates": [3]})
    rows = c.checks("a")
    assert [(r.job, r.name, r.ok, r.detail) for r in rows] == [
        (1, "events_match", True, {"expected": 5, "found": 5}),
        (None, "no_duplicate_events", False, {"duplicates": [3]}),
    ]


def test_record_check_again_replaces_earlier_result(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    c.record_check("a", 1, "event_count", False, {"found": 4})
    c.record_check("a", 2, "event_count", True, {"found": 5})
    c.record_check("a", None, "unique_events", False, {"count": 1})
    c.record_check("a", 1, "event_count", True, {"found": 5})
    c.record_check("a", None, "unique_events", True, {"count": 0})
    rows = c.checks("a")
    assert [(r.job, r.name, r.ok, r.detail) for r in rows] == [
        (1, "event_count", True, {"found": 5}),
        (2, "event_count", True, {"found": 5}),
        (None, "unique_events", True, {"count": 0}),
    ]


def test_sqlite_file_uses_wal_and_busy_timeout(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    with closing(sqlite3.connect(f"{tmp_path}/c.db")) as conn:
        assert conn.execute("PRAGMA journal_mode").fetchone()[0] == "wal"
    with c.engine.connect() as conn:
        assert conn.exec_driver_sql("PRAGMA busy_timeout").scalar() > 0


def test_times_come_back_with_timezone(tmp_path):
    c = cat(tmp_path)
    c.create_campaign("a", "fake", "h", "none", 2, 5, 7)
    i = c.start_attempt("a", 1, "generate", 1, 123)
    c.finish_attempt(i, ok=True, wall_s=1.0, cpu_s=1.0, error=None, log_tail="")
    (row,) = c.attempts("a")
    assert c.get_campaign("a").created_at.tzinfo is not None
    assert c.list_campaigns()[0].created_at.tzinfo is not None
    assert row.started_at.tzinfo is not None
    assert row.finished_at.tzinfo is not None
    assert row.finished_at - row.started_at >= timedelta(0)


def test_start_attempt_for_unknown_campaign_raises(tmp_path):
    c = cat(tmp_path)
    with pytest.raises(IntegrityError):
        c.start_attempt("missing", 1, "generate", 1, 123)
