from mccampaign.config import load_settings


def test_settings_defaults():
    s = load_settings("config/laptop.yaml")
    assert s.max_attempts == 3 and s.runner in ("fake", "docker") and s.task_queue == "mc-campaign"
    assert s.heartbeat_timeout_s == 60 and s.docker_memory_mb == 7000


def test_settings_path_from_env(tmp_path, monkeypatch):
    path = tmp_path / "other.yaml"
    path.write_text("runner: docker\nmax_attempts: 5\n")
    monkeypatch.setenv("MCC_CONFIG", str(path))
    s = load_settings()
    assert s.runner == "docker" and s.max_attempts == 5 and s.task_queue == "mc-campaign"
