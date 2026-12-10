"""Regression tests: changed-files fast path must not corrupt snapshots;
restarted watches must force a full scan."""
import shutil

import backup_engine as be
import watcher


def _src(tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    (src / "a.txt").write_text("1")
    return src


def test_remote_path_in_changed_paths_falls_back_to_full_scan(tmp_path):
    src = _src(tmp_path)
    prev = be.build_snapshot(str(src))
    (src / "new.txt").write_text("2")
    snap = be.build_snapshot(str(src), previous=prev, changed_paths=["/remote/data"])
    assert set(snap) == {"a.txt", "new.txt"}


def test_path_outside_root_never_becomes_a_snapshot_key(tmp_path):
    src = _src(tmp_path)
    prev = be.build_snapshot(str(src))
    other = tmp_path / "other.txt"
    other.write_text("x")
    snap = be.build_snapshot(str(src), previous=prev, changed_paths=[str(other)])
    assert set(snap) == {"a.txt"}


def test_recreated_folder_is_rescanned(tmp_path):
    src = _src(tmp_path)
    (src / "sub").mkdir()
    (src / "sub" / "f.txt").write_text("f")
    prev = be.build_snapshot(str(src))
    shutil.rmtree(src / "sub")
    (src / "sub").mkdir()
    snap = be.build_snapshot(str(src), previous=prev, changed_paths=["sub"])
    assert set(snap) == {"a.txt"}


def test_fast_path_still_used_for_files_below_root(tmp_path):
    src = _src(tmp_path)
    prev = be.build_snapshot(str(src))
    (src / "b.txt").write_text("22")
    snap = be.build_snapshot(str(src), previous=prev, changed_paths=[str(src / "b.txt")])
    assert set(snap) == {"a.txt", "b.txt"}
    assert be._fast_path_changes(src, [str(src / "b.txt")]) == {"b.txt"}


def test_restart_flags_queue_incomplete(tmp_path):
    mgr = watcher.WatcherManager()
    try:
        assert mgr.restart("w_restart_flag", str(tmp_path), on_change=None)
        assert mgr.pending_overflowed("w_restart_flag")
        mgr.clear_pending("w_restart_flag")
        assert not mgr.pending_overflowed("w_restart_flag")
    finally:
        mgr.stop_all()


def test_safe_eq_fails_closed_on_empty_values(monkeypatch):
    import pytest
    monkeypatch.setenv("BACKUPSYS_API_KEY", "x" * 32)
    monkeypatch.setenv("BACKUPSYS_SESSION_SECRET", "y" * 32)
    api = pytest.importorskip("backupsys_api")
    assert api._safe_eq("", "") is False
    assert api._safe_eq(None, None) is False
    assert api._safe_eq("", "secret") is False
    assert api._safe_eq("secret", b"") is False
    assert api._safe_eq("secret", "secret") is True
