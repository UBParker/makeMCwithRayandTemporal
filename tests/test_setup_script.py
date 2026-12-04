"""scripts/setup_cms.sh: syntax, and its pileup download run against a local file.

The script is sourced (which only defines its functions) by macOS's stock /bin/bash when
present, so bash 3.2 behaviour is what gets tested there; curl fetches a file:// URL.
"""

import os
import shutil
import subprocess
import zlib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]
SCRIPT = ROOT / "scripts" / "setup_cms.sh"
BASH = "/bin/bash" if os.path.exists("/bin/bash") else shutil.which("bash")
SIZE = 100_003  # not a multiple of the piece count, so the last piece is short

pytestmark = pytest.mark.skipif(shutil.which("curl") is None, reason="needs curl")


@pytest.fixture
def source(tmp_path):
    data = os.urandom(SIZE)
    path = tmp_path / "source.root"
    path.write_bytes(data)
    return path, data, f"{zlib.adler32(data):08x}"


def download(target, url, size, adler, pieces, prelude=""):
    command = f'source "{SCRIPT}"; {prelude} download_pileup "$@"'
    args = [str(target), url, str(size), adler, str(pieces)]
    return subprocess.run(
        [BASH, "-c", command, "test", *args], capture_output=True, text=True, check=False
    )


def test_setup_script_is_valid_bash_32():
    done = subprocess.run([BASH, "-n", str(SCRIPT)], check=False)
    assert done.returncode == 0


def test_setup_script_is_executable():
    assert os.access(SCRIPT, os.X_OK)


def test_fresh_download_is_joined_and_verified(source, tmp_path):
    path, data, adler = source
    target = tmp_path / "pileup.root"
    done = download(target, path.as_uri(), SIZE, adler, 4)
    assert done.returncode == 0, done.stderr
    assert target.read_bytes() == data
    assert not list(tmp_path.glob("pileup.root.part*"))


def test_resume_with_every_piece_complete(source, tmp_path):
    # No curl is started, so the list of background jobs is empty (bash 3.2 + set -u).
    path, data, adler = source
    target = tmp_path / "pileup.root"
    piece = -(-SIZE // 4)
    for i in range(4):
        (tmp_path / f"pileup.root.part{i}").write_bytes(data[i * piece : (i + 1) * piece])
    done = download(target, path.as_uri(), SIZE, adler, 4)
    assert done.returncode == 0, done.stderr
    assert target.read_bytes() == data


def test_oversized_piece_is_fetched_again(source, tmp_path):
    path, data, adler = source
    target = tmp_path / "pileup.root"
    (tmp_path / "pileup.root.part1").write_bytes(b"x" * SIZE)
    done = download(target, path.as_uri(), SIZE, adler, 4)
    assert done.returncode == 0, done.stderr
    assert "piece 1 is larger" in done.stdout
    assert target.read_bytes() == data


def test_checksum_mismatch_deletes_the_pieces(source, tmp_path):
    path, _, _ = source
    target = tmp_path / "pileup.root"
    done = download(target, path.as_uri(), SIZE, "00000000", 4)
    assert done.returncode != 0
    assert "checksum does not match" in done.stderr
    assert not target.exists()
    assert not list(tmp_path.glob("pileup.root.*"))


def test_existing_file_is_verified_not_refetched(source, tmp_path):
    _, data, adler = source
    target = tmp_path / "pileup.root"
    target.write_bytes(data)
    done = download(target, (tmp_path / "missing").as_uri(), SIZE, adler, 4)
    assert done.returncode == 0, done.stderr
    assert "already downloaded" in done.stdout


@pytest.mark.parametrize("pieces", ["0", "-2", "abc", "4x", "00", "08", "010"])
def test_pieces_must_be_a_positive_integer(source, tmp_path, pieces):
    path, _, adler = source
    done = download(tmp_path / "p.root", path.as_uri(), SIZE, adler, pieces)
    assert done.returncode == 2
    assert "PILEUP_PIECES must be a positive integer" in done.stderr


BROKEN_CHECKSUM = "adler32_of() { return 1; };"


def test_checksum_tool_failure_keeps_an_existing_file(source, tmp_path):
    _, data, adler = source
    target = tmp_path / "pileup.root"
    target.write_bytes(data)
    done = download(target, (tmp_path / "missing").as_uri(), SIZE, adler, 4, BROKEN_CHECKSUM)
    assert done.returncode == 3
    assert "could not compute the adler32 checksum" in done.stderr
    assert target.read_bytes() == data


def test_checksum_tool_failure_keeps_the_pieces(source, tmp_path):
    path, _, adler = source
    target = tmp_path / "pileup.root"
    done = download(target, path.as_uri(), SIZE, adler, 4, BROKEN_CHECKSUM)
    assert done.returncode == 3
    assert "could not compute the adler32 checksum" in done.stderr
    assert not target.exists()
    assert len(list(tmp_path.glob("pileup.root.part*"))) == 4
