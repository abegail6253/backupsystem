"""Regression tests: temp-file cleanup in config_manager, add-folder errors."""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import config_manager as cm  # noqa: E402


def test_failed_history_save_leaves_no_tmp_file(tmp_path, monkeypatch):
    monkeypatch.setattr(cm, "HISTORY_PATH", tmp_path / "history.json")
    cm.save_history([{"bad": object()}])          # not JSON-serialisable
    assert list(tmp_path.glob("*.tmp")) == []
    assert not (tmp_path / "history.json").exists()


def test_failed_backup_history_and_snapshot_leave_no_tmp(tmp_path, monkeypatch):
    monkeypatch.setattr(cm, "BACKUP_HISTORY_PATH", tmp_path / "bh.json")
    monkeypatch.setattr(cm, "SNAPSHOTS_DIR", tmp_path / "snaps")
    cm.save_backup_history([{"bad": object()}])
    cm.save_snapshot("w1", {"bad": object()}, "sftp")
    assert list(tmp_path.rglob("*.tmp")) == []


def test_good_history_save_roundtrips(tmp_path, monkeypatch):
    monkeypatch.setattr(cm, "HISTORY_PATH", tmp_path / "history.json")
    cm.save_history([{"a": 1}])
    assert cm.load_history() == [{"a": 1}]
    assert list(tmp_path.glob("*.tmp")) == []


def test_add_handler_expand_error_is_logged_not_raised(caplog):
    from handlers.add_handler import AddEventHandler
    h = AddEventHandler("w", None, [], {}, root=None)
    h._expand_added_directory = lambda p: (_ for _ in ()).throw(RuntimeError("boom"))
    with caplog.at_level("ERROR"):
        h._safe_expand("/x")
    assert "failed to expand new folder" in caplog.text
