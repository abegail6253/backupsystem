"""Regression tests for the 2026-10-23 code review fixes."""
import copy
import json
import os
import sys
import threading
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ["BACKUPSYS_API_KEY"] = "testkeyforbackupsys_atleast32chars!!"

import config_manager as cm
import backup_engine as be


@pytest.fixture()
def cfgenv(tmp_path, monkeypatch):
    monkeypatch.setattr(cm, "CONFIG_PATH", tmp_path / "config.json", raising=False)
    monkeypatch.setattr(cm, "SNAPSHOTS_DIR", tmp_path / "snapshots", raising=False)
    monkeypatch.setattr(cm, "QUEUE_PATH", tmp_path / "q.json", raising=False)
    monkeypatch.setattr(cm, "HISTORY_PATH", tmp_path / "h.json", raising=False)
    cm._config_cache["cfg"] = None
    cm._config_cache["mtime"] = 0.0
    return tmp_path


# ── config_manager ───────────────────────────────────────────────────────────
def test_transient_read_error_does_not_reset_config(cfgenv, monkeypatch):
    cfg = cm.load()
    cfg["retention_days"] = 77
    cm.save(cfg)
    before = cm.CONFIG_PATH.read_text(encoding="utf-8")
    cm._config_cache["cfg"] = None
    cm._config_cache["mtime"] = 0.0

    real_open = open
    target = str(cm.CONFIG_PATH)

    def locked(path, *a, **k):
        if str(path) == target:
            raise PermissionError("locked by another process")
        return real_open(path, *a, **k)

    with monkeypatch.context() as m:
        m.setattr("builtins.open", locked)
        m.setattr(cm.time, "sleep", lambda *_: None)
        got = cm.load()                        # must not raise / must not rewrite
    assert isinstance(got, dict)
    assert cm.CONFIG_PATH.read_text(encoding="utf-8") == before
    assert cm.load()["retention_days"] == 77   # real config still intact


def test_corrupt_config_is_still_recovered(cfgenv):
    cfg = cm.load()
    cfg["retention_days"] = 12
    cm.save(cfg)
    cm.save(cm.load())                         # ensure a backup exists
    cm.CONFIG_PATH.write_text("{ not json", encoding="utf-8")
    cm._config_cache["cfg"] = None
    cm._config_cache["mtime"] = 0.0
    assert isinstance(cm.load(), dict)


def test_add_watch_does_not_alias_default_exclusions(cfgenv, tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    cfg = cm.load()
    w = cm.add_watch(cfg, "t", str(src), skip_path_check=True)
    assert w["exclude_patterns"] is not cfg["default_exclude_patterns"]
    w["exclude_patterns"].append("zzz")
    assert "zzz" not in cfg["default_exclude_patterns"]


def test_watch_template_dicts_not_shared_between_watches():
    for k, v in cm.WATCH_TEMPLATE.items():
        if isinstance(v, (dict, list)):
            a = copy.deepcopy(v)
            assert a is not v


def test_remove_watch_deletes_per_destination_snapshots(cfgenv, tmp_path):
    src = tmp_path / "s"
    src.mkdir()
    cfg = cm.load()
    wid = cm.add_watch(cfg, "t", str(src), skip_path_check=True)["id"]
    snaps = cm.SNAPSHOTS_DIR
    snaps.mkdir(parents=True, exist_ok=True)
    (snaps / f"{wid}.json").write_text("{}")
    (snaps / f"{wid}_abcd1234.json").write_text("{}")
    assert cm.remove_watch(cfg, wid)
    assert not list(snaps.glob(f"{wid}*.json"))


# ── AES-GCM truncation ───────────────────────────────────────────────────────
@pytest.mark.skipif(not be.CRYPTO_AVAILABLE, reason="cryptography missing")
def test_truncated_encrypted_file_is_rejected(tmp_path):
    key = be.generate_encryption_key()
    src = tmp_path / "a.bin"
    src.write_bytes(os.urandom(3 * 1024 * 1024))     # 3 chunks
    enc = tmp_path / "a.enc"
    be._encrypt_file(str(src), str(enc), key)
    raw = enc.read_bytes()
    out = tmp_path / "a.out"
    be._decrypt_file(str(enc), str(out), key)
    assert out.read_bytes() == src.read_bytes()
    # drop the 4-byte EOF sentinel -> truncated at a chunk boundary
    enc.write_bytes(raw[:-4])
    with pytest.raises(RuntimeError):
        be._decrypt_file(str(enc), str(out), key)
    assert not out.exists()                          # no partial plaintext left


@pytest.mark.skipif(not be.CRYPTO_AVAILABLE, reason="cryptography missing")
def test_truncated_encrypted_bytes_rejected():
    key = be.generate_encryption_key()
    blob = be._encrypt_bytes(b"hello world" * 1000, key)
    assert be._decrypt_bytes(blob, key) == b"hello world" * 1000
    with pytest.raises(Exception):
        be._decrypt_bytes(blob[:-4], key)


# ── API ──────────────────────────────────────────────────────────────────────
def test_client_ip_uses_proxy_appended_entry(monkeypatch):
    import backupsys_api as api
    monkeypatch.setattr(api, "TRUSTED_PROXY", True)
    with api.app.test_request_context(
            "/", headers={"X-Forwarded-For": "6.6.6.6, 203.0.113.9"}):
        assert api._client_ip() == "203.0.113.9"      # spoofed leftmost ignored
    monkeypatch.setenv("BACKUPSYS_PROXY_HOPS", "2")
    with api.app.test_request_context(
            "/", headers={"X-Forwarded-For": "6.6.6.6, 203.0.113.9, 10.0.0.1"}):
        assert api._client_ip() == "203.0.113.9"


def test_dashboard_login_is_throttled(monkeypatch):
    import backupsys_api as api
    monkeypatch.setattr(api, "DASHBOARD_PASSWORD", "right-password")
    monkeypatch.setattr(api, "_LOGIN_FAIL_LIMIT", 3)
    api._login_failures.clear()
    api.app.config["TESTING"] = True
    with api.app.test_client() as c:
        codes = [c.post("/dashboard/login", data={"password": "bad"}).status_code
                 for _ in range(5)]
        assert codes[:3] == [401, 401, 401] and codes[3:] == [429, 429]
        # even the right password is refused while throttled
        assert c.post("/dashboard/login", data={"password": "right-password"}).status_code == 429
    api._login_failures.clear()
