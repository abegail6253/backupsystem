"""Regression tests for bugs fixed in the bug-hunt pass."""
import os
import sys
import time
import threading
import importlib
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


@pytest.fixture
def cm(tmp_path, monkeypatch):
    import config_manager as m
    monkeypatch.setattr(m, "CONFIG_PATH", tmp_path / "config.json")
    monkeypatch.setattr(m, "SNAPSHOTS_DIR", tmp_path / "snaps")
    monkeypatch.setitem(m._config_cache, "cfg", None)
    monkeypatch.setitem(m._config_cache, "mtime", 0.0)
    return m


def test_load_does_not_share_state_with_defaults(cm):
    cfg = cm.load()
    cfg["watches"].append({"id": "ghost"})
    cfg["email_config"]["smtp_host"] = "x"
    assert cm.DEFAULT_CONFIG["watches"] == []
    assert cm.DEFAULT_CONFIG["email_config"]["smtp_host"] == ""


def test_load_survives_bad_interval(cm):
    import json
    cm.CONFIG_PATH.write_text(json.dumps({"interval_min": "abc", "watches": []}))
    assert cm.load()["interval_min"] == 30


def test_update_watch_meta_accepts_sftp_ftp_cfg(cm):
    cfg = {"watches": [{"id": "w1"}]}
    cm.update_watch_meta(cfg, "w1", sftp_cfg={"host": "h"}, ftp_cfg={"host": "f"})
    assert cfg["watches"][0]["sftp_cfg"] == {"host": "h"}
    assert cfg["watches"][0]["ftp_cfg"] == {"host": "f"}


@pytest.mark.skipif(os.name == "nt", reason="posix paths")
def test_protected_path_check_respects_boundaries(cm, tmp_path):
    # "/dev-projects"-style sibling names must not be treated as /dev
    d = tmp_path / "dev-projects"
    d.mkdir()
    w = cm.add_watch({"watches": []}, "n", str(d))
    assert w["path"] == str(d)
    with pytest.raises(ValueError):
        cm.add_watch({"watches": []}, "n", "/etc")


def test_stop_cancels_debounce_timers():
    import watcher
    mgr = watcher.WatcherManager()
    mgr.DEBOUNCE_DELAY = 0.2
    fired = []
    cb = mgr._make_debounced_callback("w1", lambda wid, e: fired.append(e))
    cb("w1", {"path": "/x/a", "type": "added"})
    mgr.stop("w1")
    time.sleep(0.5)
    assert fired == []


def test_check_and_restart_dead_passes_full_settings():
    import watcher
    mgr = watcher.WatcherManager()

    class Dead:
        def is_alive(self): return False
        def stop(self): pass
    mgr._observers["w1"] = Dead()
    seen = {}
    mgr.start = lambda *a, **k: seen.update(args=a, kwargs=k) or True
    assert mgr.check_and_restart_dead("w1", "/p", None, ["x"], 5,
                                      smb_audit_cfg={"username": "u"})
    assert seen["kwargs"]["smb_audit_cfg"] == {"username": "u"}


def _backup(src, dst, prev):
    import backup_engine as be
    return be.run_backup(str(src), str(dst), "w1", "W1", "local",
                         previous_snapshot=prev, incremental=bool(prev), sync_mode=True)


def test_sync_mode_copies_same_size_edit(tmp_path):
    src, dst = tmp_path / "s", tmp_path / "d"
    src.mkdir(); dst.mkdir()
    (src / "a.txt").write_text("flag=true\n")
    r1 = _backup(src, dst, None)
    (src / "a.txt").write_text("flag=fals\n")
    t = time.time() + 30
    os.utime(src / "a.txt", (t, t))
    r2 = _backup(src, dst, r1["snapshot"])
    assert (dst / "a.txt").read_text() == "flag=fals\n"


def test_pre_backup_failure_returns_status_dict(tmp_path):
    import backup_engine as be
    src, dst = tmp_path / "s", tmp_path / "d"
    src.mkdir(); dst.mkdir()
    r = be.run_backup(str(src), str(dst), "w1", "W1", "local",
                      pre_backup_cmd="exit 3")
    assert r["status"] == "failed" and "Pre-backup" in r["error"]


@pytest.mark.skipif(os.name == "nt", reason="posix nested dest check")
def test_nested_destination_excluded_on_posix(tmp_path):
    src = tmp_path / "s"; dst = src / "backup"
    src.mkdir(); (src / "a.txt").write_text("x")
    import backup_engine as be
    be.run_backup(str(src), str(dst), "w1", "W1", "local", sync_mode=True)
    r = be.run_backup(str(src), str(dst), "w1", "W1", "local", sync_mode=True)
    assert not (dst / "backup").exists()
