from dataclasses import replace

import pytest

from mccampaign.recipe import load_recipe, recipe_hash, render_command, resolve_mounts


def test_load_fake_recipe():
    r = load_recipe("recipes/fake.yaml")
    assert [s.name for s in r.steps] == ["generate", "reconstruct", "convert"]
    assert r.final_output == "nano.npz"


def test_recipe_hash_changes_with_command():
    r = load_recipe("recipes/fake.yaml")
    r2 = replace(r, steps=(replace(r.steps[0], command="x"),) + r.steps[1:])
    assert recipe_hash(r) != recipe_hash(r2) and len(recipe_hash(r)) == 64


def test_recipe_rejects_step_input_no_earlier_step_produces(tmp_path):
    path = tmp_path / "bad.yaml"
    path.write_text(
        """
name: bad
image: none
final_output: out.npz
stat_fields: [pt]
steps:
  - name: first
    command: "make out.npz from missing.root"
    inputs: [missing.root]
    outputs: [out.npz]
    cpus: 1
    memory_mb: 100
    timeout_s: 30
"""
    )
    with pytest.raises(ValueError, match="missing.root"):
        load_recipe(str(path))


def test_recipe_rejects_final_output_no_step_produces(tmp_path):
    path = tmp_path / "bad.yaml"
    path.write_text(
        """
name: bad
image: none
final_output: nano.npz
stat_fields: [pt]
steps:
  - name: first
    command: "make out.npz"
    inputs: []
    outputs: [out.npz]
    cpus: 1
    memory_mb: 100
    timeout_s: 30
"""
    )
    with pytest.raises(ValueError, match="nano.npz"):
        load_recipe(str(path))


def test_render_command_fills_placeholders():
    step = load_recipe("recipes/fake.yaml").steps[0]
    out = render_command(step, job=3, events=5, seed=42, first_event=3_000_001)
    assert out == "fake-generate --job 3 --events 5 --seed 42 --first-event 3000001"


def test_recipe_errors_name_the_file(tmp_path):
    path = tmp_path / "broken.yaml"
    path.write_text("name: broken\nimage: none\nfinal_output: x\nsteps:\n  - name: only\n")
    with pytest.raises(ValueError, match=str(path)):
        load_recipe(str(path))


def test_recipe_mounts_resolve_against_the_recipe_folder(tmp_path):
    path = tmp_path / "recipes" / "m.yaml"
    path.parent.mkdir()
    path.write_text(
        """
name: m
image: none
final_output: out.npz
mounts: ["../data/tools:/tools", "/abs/pileup:/pileup"]
steps:
  - name: first
    command: "make out.npz"
    outputs: [out.npz]
    cpus: 1
    memory_mb: 100
    timeout_s: 30
"""
    )
    r = load_recipe(str(path))
    assert r.mounts == ("../data/tools:/tools", "/abs/pileup:/pileup")
    assert resolve_mounts(r, str(path)) == (
        (str(tmp_path / "data" / "tools"), "/tools"),
        ("/abs/pileup", "/pileup"),
    )


def test_recipe_rejects_a_mount_without_absolute_target(tmp_path):
    path = tmp_path / "bad.yaml"
    path.write_text(
        """
name: bad
image: none
final_output: out.npz
mounts: ["../data/tools"]
steps:
  - name: first
    command: "make out.npz"
    outputs: [out.npz]
    cpus: 1
    memory_mb: 100
    timeout_s: 30
"""
    )
    with pytest.raises(ValueError, match="mount"):
        load_recipe(str(path))


@pytest.mark.parametrize("name", ["Generate", "gen step", "../x", "gen.1", ""])
def test_recipe_rejects_a_bad_step_name(tmp_path, name):
    path = tmp_path / "bad.yaml"
    path.write_text(
        f"""
name: bad
image: none
final_output: out.npz
steps:
  - name: "{name}"
    command: "make out.npz"
    outputs: [out.npz]
    cpus: 1
    memory_mb: 100
    timeout_s: 30
"""
    )
    with pytest.raises(ValueError, match=r"step name .* must match"):
        load_recipe(str(path))
