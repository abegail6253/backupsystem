"""config_manager.update_config / update_watch_fields: locked fresh read-modify-write.

load() -> change -> save() was only locked around the file write, so two writers
that each loaded before either saved (the integrity worker stamping
``last_integrity_check`` while a backup finished and bumped ``backup_count``)
could overwrite each other.  These helpers hold one lock across the whole
read-modify-write and change only the fields they are given.  The concurrency
tests widen the load->save window with a slow save so a missing lock fails.
"""
import json
import sys
import threading
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import config_manager as cm  # noqa: E402


@pytest.fixture(autouse=True)
def _isolated(tmp_path, monkeypatch):
    monkeypatch.setattr(cm, "CONFIG_PATH", tmp_path / "config.json", raising=False)
    monkeypatch.setattr(cm, "QUEUE_PATH", tmp_path / "backup_queue.json", raising=False)
    monkeypatch.setattr(cm, "HISTORY_PATH", tmp_path / "history.json", raising=False)
    monkeypatch.setattr(cm, "SNAPSHOTS_DIR", tmp_path / "snapshots", raising=False)
    monkeypatch.setattr(cm, "_auto_backup_config", lambda: None)
    cm._config_cache["cfg"] = None
    cm._config_cache["mtime"] = 0.0
    n = 8
    (tmp_path / "config.json").write_text(json.dumps({
        "destination": "./backups", "dest_type": "local",
        "watches": [{"id": f"w{i}", "name": f"Watch {i}", "path": f"/p{i}",
                     "backup_count": 0} for i in range(n)],
    }))
    yield
    cm._config_cache["cfg"] = None
    cm._config_cache["mtime"] = 0.0


def _disk():
    cm._config_cache["cfg"] = None
    return cm.load()


def _watch(cfg, wid):
    return next(w for w in cfg["watches"] if w["id"] == wid)


def test_sets_only_the_given_field():
    assert cm.update_watch_fields("w1", last_integrity_check="2026-10-28T10:00:00")
    cfg = _disk()
    assert _watch(cfg, "w1")["last_integrity_check"] == "2026-10-28T10:00:00"
    assert _watch(cfg, "w1")["name"] == "Watch 1"
    assert _watch(cfg, "w2").get("last_integrity_check") is None   # untouched


def test_does_not_revert_settings_saved_while_the_caller_was_busy():
    """A caller that loaded the config early must not push that old copy back:
    the helper reloads inside the lock and changes only the named field."""
    stale = cm.load()                       # what the worker used to keep around
    user = cm.load()
    user["destination"] = "D:/new-destination"
    _watch(user, "w3")["name"] = "Renamed by user"
    cm.save(user)

    cm.update_watch_fields("w3", last_integrity_check="T")

    cfg = _disk()
    assert cfg["destination"] == "D:/new-destination"
    assert _watch(cfg, "w3")["name"] == "Renamed by user"
    assert _watch(cfg, "w3")["last_integrity_check"] == "T"
    assert stale["destination"] == "./backups"      # (the old pattern would have saved this)


def test_unknown_watch_returns_false_and_writes_nothing():
    cm.load()                      # load() normalises/migrates a bare file once
    before = cm.CONFIG_PATH.read_bytes()
    assert cm.update_watch_fields("deleted-meanwhile", last_integrity_check="T") is False
    assert cm.CONFIG_PATH.read_bytes() == before


def test_mutator_returning_false_skips_the_save(monkeypatch):
    cm.load()                      # let the one-off migration save happen first
    saved = []
    monkeypatch.setattr(cm, "save", lambda c: saved.append(c))
    cm.update_config(lambda cfg: False)
    assert saved == []
    cm.update_config(lambda cfg: cfg.__setitem__("x", 1))
    assert len(saved) == 1


def _slow_save(monkeypatch, delay=0.02):
    """Widen the window between load and save so an unlocked RMW would lose updates."""
    real = cm.save

    def slow(cfg):
        time.sleep(delay)
        real(cfg)

    monkeypatch.setattr(cm, "save", slow)


def _run(threads):
    for t in threads:
        t.start()
    for t in threads:
        t.join(30)
    assert not any(t.is_alive() for t in threads)


def test_concurrent_updates_are_all_kept(monkeypatch):
    _slow_save(monkeypatch)
    _run([threading.Thread(target=cm.update_watch_fields, args=(f"w{i}",),
                           kwargs={"last_integrity_check": f"T{i}"}) for i in range(8)])
    cfg = _disk()
    assert [_watch(cfg, f"w{i}")["last_integrity_check"] for i in range(8)] == \
        [f"T{i}" for i in range(8)]


def test_snapshot_bookkeeping_and_field_updates_do_not_clobber_each_other(monkeypatch):
    """update_watch_snapshot (backup_count++) races with integrity stamps."""
    _slow_save(monkeypatch)
    caller_cfg = cm.load()
    ts = []
    for i in range(4):
        ts.append(threading.Thread(target=cm.update_watch_snapshot,
                                   args=(caller_cfg, f"w{i}", {}, "2026-10-28T09:00:00", 5)))
        ts.append(threading.Thread(target=cm.update_watch_fields, args=(f"w{i}",),
                                   kwargs={"last_integrity_check": f"T{i}"}))
    _run(ts)
    cfg = _disk()
    for i in range(4):
        w = _watch(cfg, f"w{i}")
        assert w["backup_count"] == 1, w
        assert w["last_integrity_check"] == f"T{i}", w
