"""The CMS recipe, the setup script and the cloud files: checked as files, without Docker."""

import subprocess
from pathlib import Path

from mccampaign.config import load_settings
from mccampaign.recipe import load_recipe, render_command, resolve_mounts

ROOT = Path(__file__).resolve().parents[1]
RECIPE = ROOT / "recipes" / "qcd-2012.yaml"
NOT_YET_RUN = "# Not yet run. Provided so the move to Google Cloud is a configuration change."


def test_real_recipe_loads():
    r = load_recipe(str(RECIPE))
    assert r.image.startswith("cmsopendata/cmssw_5_3_32")
    assert [s.name for s in r.steps] == ["generate", "trigger", "reconstruct", "convert"]
    for s in r.steps:
        assert "{seed}" in s.command or s.name == "convert"
        assert "{events}" in s.command
    assert "{first_event}" in r.steps[0].command


def test_real_recipe_renders_without_leftover_placeholders():
    for s in load_recipe(str(RECIPE)).steps:
        out = render_command(s, job=2, events=2, seed=987, first_event=2_000_001)
        assert "{" not in out and "}" not in out


def test_real_recipe_mounts_resolve_into_the_ignored_data_folder():
    r = load_recipe(str(RECIPE))
    mounts = dict(resolve_mounts(r, str(RECIPE)))
    assert mounts == {
        str(ROOT / "data" / "conddb"): "/cvmfs/cms-opendata-conddb.cern.ch",
        str(ROOT / "data" / "upstream"): "/upstream",
        str(ROOT / "data" / "pileup"): "/pileup",
    }


def test_cloud_files_are_labeled_not_yet_run():
    for name in ("config/gcp.yaml", "cluster/gcp-ray.yaml"):
        first_line = (ROOT / name).read_text().splitlines()[0]
        assert first_line == NOT_YET_RUN, name


def test_cluster_file_declares_docker_mb():
    text = (ROOT / "cluster" / "gcp-ray.yaml").read_text()
    assert "docker_mb" in text


def test_setup_script_is_valid_bash():
    done = subprocess.run(["bash", "-n", str(ROOT / "scripts" / "setup_cms.sh")])
    assert done.returncode == 0


def test_cloud_settings_load():
    s = load_settings(str(ROOT / "config" / "gcp.yaml"))
    assert s.runner == "docker"
    assert s.storage_root.startswith("gs://")
    assert s.ray_address
