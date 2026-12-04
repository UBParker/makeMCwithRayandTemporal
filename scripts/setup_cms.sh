#!/usr/bin/env bash
# Fetch what recipes/qcd-2012.yaml needs, into the git-ignored data/ folder:
#   - the CMS open data container image;
#   - both upstream tools at pinned commits, in data/upstream/ (never committed here);
#   - the START53_V27 conditions (about 240 MB), in data/conddb/, copied over HTTP from
#     CERN's public CVMFS server, where the upstream README reads them from /cvmfs;
#   - the pileup input (one MinBias file, about 4.3 GB) in data/pileup/.
# Then print the pinned commits and the image digest. Safe to run again: it skips what is
# already in place and resumes a partial pileup download.
#
# Integrity:
#   - Conditions: the CVMFS server offers plain HTTP only, and this script does not verify
#     the repository manifest's signature. Instead it pins the file catalog's content hash
#     (CONDDB_CATALOG); the catalog and every file object are checked against SHA-1 hashes
#     that follow from that pin.
#   - Pileup: checked against the size and adler32 checksum that the CERN Open Data record
#     publishes for the file (https://opendata.cern.ch/record/37, file index 0002).
#
# Usage: scripts/setup_cms.sh [--no-pileup]
#   --no-pileup  skip the pileup download; the trigger step then streams the same file
#                over XRootD from eospublic.cern.ch, as the upstream README does.
# Environment: PILEUP_PIECES (default 16) sets how many byte ranges are fetched at once.
#
# Upstream tools (both GPL-3.0):
#   https://github.com/cms-opendata-analyses/EventProductionExamplesTool  (branch 2012)
#   https://github.com/cms-opendata-analyses/AOD2NanoAODOutreachTool      (tag v1.2)
set -euo pipefail

IMAGE=cmsopendata/cmssw_5_3_32-slc6_amd64_gcc472
PRODUCTION_REPO=https://github.com/cms-opendata-analyses/EventProductionExamplesTool.git
PRODUCTION_COMMIT=f78f12a38a77784400f974a983f258b567fd9322  # branch 2012
CONVERTER_REPO=https://github.com/cms-opendata-analyses/AOD2NanoAODOutreachTool.git
CONVERTER_COMMIT=db2f2789baba1954d522afe8b80885b648e3b90b  # tag v1.2
CONDDB_URL=http://cvmfs-stratum-one.cern.ch/cvmfs/cms-opendata-conddb.cern.ch
CONDDB_CATALOG=bf862de7b927d9960811cadc895288e62db648a6  # root catalog, revision 39
PILEUP_NAME=FEF2F4CC-0E6A-E111-96F6-0030487F1C57.root
PILEUP_URL=https://opendata.cern.ch/eos/opendata/cms/MonteCarlo2012/Summer12/MinBias_TuneZ2star_8TeV-pythia6/GEN-SIM/START50_V13-v3/0002/$PILEUP_NAME
PILEUP_BYTES=4255127008
PILEUP_ADLER32=ba5a192f

file_size() {
  wc -c < "$1" | tr -d ' '
}

adler32_of() {
  python3 -I -c '
import sys, zlib
value = 1
with open(sys.argv[1], "rb") as f:
    while chunk := f.read(1 << 22):
        value = zlib.adler32(chunk, value)
print(f"{value:08x}")
' "$1"
}

# Print the file's adler32, or fail with a message (and delete nothing) if it cannot be
# computed, so a tool problem is never mistaken for a corrupt download.
checksum_of() {
  local value
  value=$(adler32_of "$1") || value=""
  if [ -z "$value" ]; then
    echo "could not compute the adler32 checksum of $1 (is python3 working?); nothing deleted" >&2
    return 3
  fi
  echo "$value"
}

# Fetch url into target in `pieces` byte ranges at once, then check size and adler32.
# One connection from opendata.cern.ch can be slow, hence the ranges. Each piece resumes
# when the script runs again; a piece larger than its range is corrupt and fetched again.
# The pieces are joined and checked before the file gets its final name, and all of them
# are deleted if the joined file fails the checksum.
download_pileup() {
  local target=$1 url=$2 bytes=$3 adler=$4 pieces=$5
  case "$pieces" in
    # Leading zeros are refused too: shell arithmetic would read 010 as octal.
    '' | *[!0-9]* | 0*) echo "PILEUP_PIECES must be a positive integer, got '$pieces'" >&2; return 2 ;;
  esac
  local sum
  if [ -f "$target" ]; then
    if [ "$(file_size "$target")" = "$bytes" ]; then
      sum=$(checksum_of "$target") || return 3
      if [ "$sum" = "$adler" ]; then
        echo "already downloaded; size and adler32 $adler match"
        return 0
      fi
    fi
    echo "$target does not match the published size and checksum; fetching it again"
    rm -f "$target"
  fi
  local piece_bytes=$(( (bytes + pieces - 1) / pieces ))
  local pids=() i first last want have part failed=0
  for i in $(seq 0 $((pieces - 1))); do
    first=$(( i * piece_bytes ))
    [ "$first" -ge "$bytes" ] && break
    last=$(( first + piece_bytes - 1 ))
    [ "$last" -ge "$bytes" ] && last=$(( bytes - 1 ))
    want=$(( last - first + 1 ))
    part="$target.part$i"
    have=0
    [ -f "$part" ] && have=$(file_size "$part")
    if [ "$have" -gt "$want" ]; then
      echo "piece $i is larger than its range; fetching it again"
      rm -f "$part"
      have=0
    fi
    if [ "$have" -lt "$want" ]; then
      curl --fail --silent --show-error --location --range "$(( first + have ))-$last" \
        "$url" >> "$part" &
      pids+=($!)
    fi
  done
  # Guarded: bash 3.2 (macOS) treats "${pids[@]}" of an empty array as unbound under set -u.
  if [ "${#pids[@]}" -gt 0 ]; then
    for i in "${pids[@]}"; do wait "$i" || failed=1; done
  fi
  if [ "$failed" = 1 ]; then
    echo "pileup download failed for some pieces; run the script again to resume" >&2
    return 1
  fi
  for i in $(seq 0 $((pieces - 1))); do
    [ -f "$target.part$i" ] && cat "$target.part$i"
  done > "$target.joining"
  if [ "$(file_size "$target.joining")" != "$bytes" ]; then
    echo "pileup download incomplete; run the script again to resume" >&2
    rm -f "$target.joining"
    return 1
  fi
  sum=$(checksum_of "$target.joining") || { rm -f "$target.joining"; return 3; }
  if [ "$sum" != "$adler" ]; then
    echo "pileup checksum does not match adler32 $adler; deleted the pieces, run again" >&2
    rm -f "$target.joining" "$target".part*
    return 1
  fi
  mv "$target.joining" "$target"
  rm -f "$target".part*
  echo "downloaded; size and adler32 $adler match"
}

# Clone repo into folder at commit, or move an existing clone to that commit.
checkout() {
  local repo=$1 folder=$2 commit=$3
  if [ ! -d "$folder/.git" ]; then
    git clone --quiet "$repo" "$folder"
  fi
  if ! git -C "$folder" cat-file -e "$commit^{commit}" 2>/dev/null; then
    git -C "$folder" fetch --quiet --tags origin
  fi
  git -C "$folder" -c advice.detachedHead=false checkout --quiet "$commit"
}

main() {
  local fetch_pileup=1 arg
  for arg in "$@"; do
    case "$arg" in
      --no-pileup) fetch_pileup=0 ;;
      *) echo "unknown option: $arg" >&2; exit 2 ;;
    esac
  done

  local repo_root data upstream conddb pileup
  repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
  data="$repo_root/data"
  upstream="$data/upstream"
  conddb="$data/conddb"
  pileup="$data/pileup"
  mkdir -p "$upstream" "$conddb" "$pileup"

  echo "== image $IMAGE"
  if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
    docker pull --platform linux/amd64 "$IMAGE"
  fi

  echo "== upstream code in $upstream"
  checkout "$PRODUCTION_REPO" "$upstream/EventProductionExamplesTool" "$PRODUCTION_COMMIT"
  checkout "$CONVERTER_REPO" "$upstream/AOD2NanoAODOutreachTool" "$CONVERTER_COMMIT"
  # Read by the Docker runner into each output's lineage.
  {
    echo "EventProductionExamplesTool $(git -C "$upstream/EventProductionExamplesTool" rev-parse HEAD)"
    echo "AOD2NanoAODOutreachTool $(git -C "$upstream/AOD2NanoAODOutreachTool" rev-parse HEAD)"
  } > "$upstream/commits.txt"

  echo "== conditions in $conddb"
  # Reads the pinned file catalog, then fetches each file of START53_V27.db and the
  # START53_V27 folder, checking every object against its content hash. Skips files already
  # present with the size the catalog gives.
  python3 -I - "$CONDDB_URL" "$conddb" "$CONDDB_CATALOG" START53_V27.db START53_V27 <<'PY'
import hashlib
import os
import sqlite3
import struct
import sys
import tempfile
import urllib.request
import zlib


def get(url: str) -> bytes:
    with urllib.request.urlopen(url, timeout=120) as r:
        return r.read()


def obj(base: str, digest: str, suffix: str = "") -> bytes:
    raw = get(f"{base}/data/{digest[:2]}/{digest[2:]}{suffix}")
    if hashlib.sha1(raw).hexdigest() != digest:
        raise SystemExit(f"checksum mismatch for object {digest}")
    return zlib.decompress(raw)


def md5pair(path: str) -> tuple[int, int]:
    return struct.unpack("<qq", hashlib.md5(path.encode()).digest())


def main() -> None:
    base, target, root_hash, names = sys.argv[1], sys.argv[2], sys.argv[3], sys.argv[4:]
    # The catalog is pinned, so every byte below is checked against a hash fixed in this
    # script. The repository's current manifest is only compared, to report a change.
    published = get(f"{base}/.cvmfspublished").split(b"--\n")[0].decode().splitlines()
    current = next(line[1:] for line in published if line.startswith("C"))
    if current != root_hash:
        print(f"note: the repository has been republished (catalog {current}); "
              f"using the pinned catalog {root_hash}")
    with tempfile.NamedTemporaryFile(suffix=".db") as f:
        f.write(obj(base, root_hash, "C"))
        f.flush()
        db = sqlite3.connect(f.name)
        entries = []
        for name in names:
            p1, p2 = md5pair(f"/{name}")
            row = db.execute(
                "SELECT flags FROM catalog WHERE md5path_1=? AND md5path_2=?", (p1, p2)
            ).fetchone()
            if row is None:
                raise SystemExit(f"{name} is not in the repository")
            if row[0] & 1:  # a folder: take the files directly inside it
                children = db.execute(
                    "SELECT name FROM catalog WHERE parent_1=? AND parent_2=?", (p1, p2)
                )
                entries += [f"{name}/{child}" for (child,) in children]
            else:
                entries.append(name)
        total = 0
        for rel in entries:
            p1, p2 = md5pair(f"/{rel}")
            digest, size, flags = db.execute(
                "SELECT lower(hex(hash)), size, flags FROM catalog"
                " WHERE md5path_1=? AND md5path_2=?",
                (p1, p2),
            ).fetchone()
            out = os.path.join(target, rel)
            total += size
            if os.path.exists(out) and os.path.getsize(out) == size:
                continue
            os.makedirs(os.path.dirname(out), exist_ok=True)
            with open(out + ".part", "wb") as w:
                if flags & 64:  # stored in chunks
                    chunks = db.execute(
                        "SELECT lower(hex(hash)) FROM chunks"
                        " WHERE md5path_1=? AND md5path_2=? ORDER BY offset",
                        (p1, p2),
                    )
                    for (chunk,) in chunks:
                        w.write(obj(base, chunk, "P"))
                else:
                    w.write(obj(base, digest))
            if os.path.getsize(out + ".part") != size:
                raise SystemExit(f"{rel}: size differs from the catalog")
            os.replace(out + ".part", out)
        print(f"{len(entries)} files, {total / 1e6:.0f} MB in {target}")


if __name__ == "__main__":
    main()
PY

  echo "== pileup input in $pileup"
  if [ "$fetch_pileup" = 0 ]; then
    echo "skipped (--no-pileup); the trigger step will stream it over XRootD"
  else
    download_pileup "$pileup/$PILEUP_NAME" "$PILEUP_URL" "$PILEUP_BYTES" "$PILEUP_ADLER32" \
      "${PILEUP_PIECES:-16}"
  fi

  echo
  echo "Pinned upstream commits:"
  sed 's/^/  /' "$upstream/commits.txt"
  echo "Image digest:"
  echo "  $(docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{else}}{{.Id}}{{end}}' "$IMAGE")"
}

# Run when executed; when sourced (as the tests do), only define the functions.
if [ "${BASH_SOURCE[0]}" = "$0" ]; then
  main "$@"
fi
