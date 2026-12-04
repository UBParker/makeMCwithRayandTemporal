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
# Usage: scripts/setup_cms.sh [--no-pileup]
#   --no-pileup  skip the pileup download; the trigger step then streams the same file
#                over XRootD from eospublic.cern.ch, as the upstream README does.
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
PILEUP_NAME=FEF2F4CC-0E6A-E111-96F6-0030487F1C57.root
PILEUP_URL=https://opendata.cern.ch/eos/opendata/cms/MonteCarlo2012/Summer12/MinBias_TuneZ2star_8TeV-pythia6/GEN-SIM/START50_V13-v3/0002/$PILEUP_NAME
PILEUP_BYTES=4255127008

fetch_pileup=1
for arg in "$@"; do
  case "$arg" in
    --no-pileup) fetch_pileup=0 ;;
    *) echo "unknown option: $arg" >&2; exit 2 ;;
  esac
done

repo_root=$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)
data="$repo_root/data"
upstream="$data/upstream"
conddb="$data/conddb"
pileup="$data/pileup"
mkdir -p "$upstream" "$conddb" "$pileup"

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

echo "== image $IMAGE"
if ! docker image inspect "$IMAGE" >/dev/null 2>&1; then
  docker pull --platform linux/amd64 "$IMAGE"
fi

echo "== upstream code in $upstream"
checkout "$PRODUCTION_REPO" "$upstream/EventProductionExamplesTool" "$PRODUCTION_COMMIT"
checkout "$CONVERTER_REPO" "$upstream/AOD2NanoAODOutreachTool" "$CONVERTER_COMMIT"
# Read by the Docker runner into each output's lineage.
cat > "$upstream/commits.txt" <<EOF
EventProductionExamplesTool $(git -C "$upstream/EventProductionExamplesTool" rev-parse HEAD)
AOD2NanoAODOutreachTool $(git -C "$upstream/AOD2NanoAODOutreachTool" rev-parse HEAD)
EOF

echo "== conditions in $conddb"
# Reads the repository's file catalog, then fetches each file of START53_V27.db and the
# START53_V27 folder, checking every object against its content hash. Skips files already
# present with the size the catalog gives.
python3 -I - "$CONDDB_URL" "$conddb" START53_V27.db START53_V27 <<'PY'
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
    base, target, names = sys.argv[1], sys.argv[2], sys.argv[3:]
    published = get(f"{base}/.cvmfspublished").split(b"--\n")[0].decode().splitlines()
    root_hash = next(line[1:] for line in published if line.startswith("C"))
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
target="$pileup/$PILEUP_NAME"
if [ "$fetch_pileup" = 0 ]; then
  echo "skipped (--no-pileup); the trigger step will stream it over XRootD"
elif [ -f "$target" ] && [ "$(wc -c < "$target" | tr -d ' ')" = "$PILEUP_BYTES" ]; then
  echo "already downloaded"
else
  # One connection from opendata.cern.ch can be slow, so the file is fetched in
  # PILEUP_PIECES byte ranges at once. Each piece resumes if the script is run again; the
  # pieces are joined only when every one is complete, so a partial file is never taken
  # for the input.
  pieces=${PILEUP_PIECES:-16}
  piece_bytes=$(( (PILEUP_BYTES + pieces - 1) / pieces ))
  pids=()
  for i in $(seq 0 $((pieces - 1))); do
    first=$(( i * piece_bytes ))
    last=$(( first + piece_bytes - 1 ))
    [ "$last" -ge "$PILEUP_BYTES" ] && last=$(( PILEUP_BYTES - 1 ))
    part="$target.part$i"
    have=0
    [ -f "$part" ] && have=$(wc -c < "$part" | tr -d ' ')
    if [ "$have" -lt $(( last - first + 1 )) ]; then
      curl --fail --silent --show-error --location --range "$(( first + have ))-$last" \
        "$PILEUP_URL" >> "$part" &
      pids+=($!)
    fi
  done
  for pid in "${pids[@]}"; do wait "$pid"; done
  for i in $(seq 0 $((pieces - 1))); do cat "$target.part$i"; done > "$target.joining"
  if [ "$(wc -c < "$target.joining" | tr -d ' ')" != "$PILEUP_BYTES" ]; then
    echo "pileup download incomplete; run the script again to resume" >&2
    rm -f "$target.joining"
    exit 1
  fi
  mv "$target.joining" "$target"
  rm -f "$target".part*
fi

echo
echo "Pinned upstream commits:"
sed 's/^/  /' "$upstream/commits.txt"
echo "Image digest:"
echo "  $(docker image inspect --format '{{if .RepoDigests}}{{index .RepoDigests 0}}{{else}}{{.Id}}{{end}}' "$IMAGE")"
