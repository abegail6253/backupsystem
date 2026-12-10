"""Regression tests for the October-2026 review pass (see CHANGELOG)."""
import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config_manager as cm  # noqa: E402


@pytest.fixture
def cfg_env(tmp_path, monkeypatch):
    monkeypatch.setattr(cm, "CONFIG_PATH", tmp_path / "config.json", raising=False)
    monkeypatch.setattr(cm, "HISTORY_PATH", tmp_path / "history.json", raising=False)
    monkeypatch.setattr(cm, "QUEUE_PATH", tmp_path / "backup_queue.json", raising=False)
    monkeypatch.setattr(cm, "SNAPSHOTS_DIR", tmp_path / "snapshots", raising=False)
    cm._config_cache["cfg"], cm._config_cache["mtime"] = None, 0.0
    yield tmp_path
    cm._config_cache["cfg"], cm._config_cache["mtime"] = None, 0.0


def test_config_with_utf8_bom_loads(cfg_env):
    (cfg_env / "config.json").write_bytes(
        b"\xef\xbb\xbf" + json.dumps({"retention_days": 77, "watches": []}).encode())
    assert cm.load()["retention_days"] == 77


def test_config_truncated_mid_character_does_not_raise(cfg_env):
    raw = json.dumps({"note": "\u3042\u3044"}, ensure_ascii=False).encode("utf-8")
    (cfg_env / "config.json").write_bytes(raw[:-3])      # cut inside a character
    assert isinstance(cm.load(), dict)                    # falls back, never raises


def test_env_secret_is_not_written_to_config_json(cfg_env, monkeypatch):
    monkeypatch.setenv("BACKUPSYS_EMAIL_PASSWORD", "env-secret-pw")
    cfg = cm.load()
    cfg["retention_days"] = 12
    cm.save(cfg)
    assert "env-secret-pw" not in (cfg_env / "config.json").read_text(encoding="utf-8")


def test_safe_eq_handles_non_ascii(monkeypatch):
    monkeypatch.setenv("BACKUPSYS_API_KEY", "x" * 32)
    monkeypatch.setenv("BACKUPSYS_SESSION_SECRET", "y" * 32)
    api = pytest.importorskip("backupsys_api")
    assert api._safe_eq("パスワード", "パスワード") is True
    assert api._safe_eq("パスワード", "password") is False
    assert api._safe_eq("é", b"\xc3\xa9") is True
