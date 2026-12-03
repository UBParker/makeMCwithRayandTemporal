import hashlib
import os

import pytest

from mccampaign.storage import Storage


def test_paths_are_keyed_by_campaign_and_job(tmp_path):
    s = Storage(str(tmp_path))
    final = s.path("a", 3, "gen.root")
    assert final.startswith(s.job_dir("a", 3))
    assert final.endswith("gen.root")
    assert s.path("b", 3, "gen.root") != final
    assert s.tmp_path(final, 2) == final + ".part2"


def test_commit_is_atomic_rename(tmp_path):
    s = Storage(str(tmp_path))
    final = s.path("a", 1, "gen.root")
    tmp = s.tmp_path(final, 1)
    os.makedirs(os.path.dirname(tmp), exist_ok=True)
    data = b"some event bytes"
    with open(tmp, "wb") as f:
        f.write(data)

    s.commit(tmp, final)

    assert not s.exists(tmp)
    assert s.exists(final)
    assert s.checksum(final) == hashlib.sha256(data).hexdigest()
    assert s.size(final) == len(data)


def test_commit_without_tmp_raises(tmp_path):
    s = Storage(str(tmp_path))
    final = s.path("a", 1, "gen.root")
    with pytest.raises(FileNotFoundError):
        s.commit(s.tmp_path(final, 1), final)
    assert not s.exists(final)


def test_ensure_job_dir_creates_folder(tmp_path):
    s = Storage(str(tmp_path))
    d = s.ensure_job_dir("a", 2)
    assert d == s.job_dir("a", 2)
    assert os.path.isdir(d)
    assert s.ensure_job_dir("a", 2) == d  # idempotent
