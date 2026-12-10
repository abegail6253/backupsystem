"""Slow-link fixes: robocopy per-folder copies, scan abandonment, backup-running flag.

robocopy is Windows-only, so _robocopy_dir is driven through a fake `os` module
(name == "nt") and a fake subprocess.Popen that records every command line.
"""
import io
import os as _real_os
import threading
import time
from pathlib import Path, PureWindowsPath

import pytest

import backup_engine as be


class _NtOs:
    """Delegates to the real os but reports name == 'nt' and can spy on scandir."""

    def __init__(self, scandir_spy=None, scandir_delay=0.0):
        self._spy = scandir_spy
        self._delay = scandir_delay

    def __getattr__(self, item):
        return getattr(_real_os, item)

    name = "nt"

    def scandir(self, path="."):
        if self._spy is not None:
            self._spy.append(str(path))
        if self._delay:
            time.sleep(self._delay)
        return _real_os.scandir(path)


class _WPath(PureWindowsPath):
    """Windows path semantics on any OS (backslash separators) without touching disk."""

    def mkdir(self, *a, **k):
        pass

    def exists(self):
        return False


SRC, DST = "C:\\s", "C:\\d"


class _FakeProc:
    def __init__(self, rc):
        self.stdout = io.StringIO("")
        self.returncode = rc

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        return self.returncode

    def terminate(self):
        pass


def _entries(*rels, size=10):
    return [{"path": r, "size": size} for r in rels]


def _install_fake_robocopy(monkeypatch, fail_if=lambda cmd: False, os_obj=None):
    calls = []

    def fake_popen(cmd, **kw):
        calls.append(list(cmd))
        return _FakeProc(8 if fail_if(cmd) else 1)

    monkeypatch.setattr(be, "os", os_obj or _NtOs())
    monkeypatch.setattr(be, "Path", _WPath)
    monkeypatch.setattr(be.subprocess, "Popen", fake_popen)
    return calls


# ── splitting long file lists ────────────────────────────────────────────────
def test_split_rc_items_respects_limits_and_keeps_everything():
    items = [(("f" * 120) + str(i), {"i": i}) for i in range(1000)]
    chunks = list(be._split_rc_items(items))
    assert len(chunks) > 1
    assert [x for c in chunks for x in c] == items
    for c in chunks:
        assert len(c) <= be._RC_MAX_FILES_PER_CALL
        assert sum(len(n) + 3 for n, _ in c) <= be._RC_MAX_CMD_CHARS + 130


def test_long_file_list_is_split_over_several_robocopy_calls(monkeypatch, tmp_path):
    calls = _install_fake_robocopy(monkeypatch)
    files = _entries(*[f"d/{'x' * 100}{i}.dat" for i in range(300)])
    ok, n, _ = be._robocopy_dir(SRC, DST, files_to_copy=files)
    assert ok
    assert len(calls) > 1
    names = [a for c in calls for a in c[3:] if not a.startswith("/")]
    assert len(names) == 300
    assert all(sum(len(a) + 3 for a in c) < 12000 for c in calls)
    assert all(c[1] == SRC + "\\d" for c in calls)


# ── keep going after one folder fails ────────────────────────────────────────
def test_one_failed_folder_does_not_stop_the_others(monkeypatch, tmp_path):
    calls = _install_fake_robocopy(monkeypatch, fail_if=lambda c: c[1].endswith("bad"))
    files = _entries("a/1.txt", "bad/2.txt", "bad/3.txt", "c/4.txt", "d/5.txt")
    failed = []
    ok, _, _ = be._robocopy_dir(SRC, DST,
                                files_to_copy=files, failed_entries=failed)
    assert ok is False
    assert sorted(e["path"] for e in failed) == ["bad/2.txt", "bad/3.txt"]
    # folders after the failing one were still copied
    assert any(c[1].endswith("c") for c in calls)
    assert any(c[1].endswith("d") for c in calls)


def test_failed_folder_counters_are_rolled_back(monkeypatch, tmp_path):
    _install_fake_robocopy(monkeypatch, fail_if=lambda c: True)
    failed = []
    ok, files_n, bytes_n = be._robocopy_dir(
        SRC, DST,
        files_to_copy=_entries("a/1.txt"), failed_entries=failed)
    assert (ok, files_n, bytes_n) == (False, 0, 0)
    assert len(failed) == 1


def test_gives_up_on_robocopy_after_consecutive_failures(monkeypatch, tmp_path):
    calls = _install_fake_robocopy(monkeypatch, fail_if=lambda c: True)
    files = _entries(*[f"dir{i}/f.txt" for i in range(20)])
    failed = []
    ok, _, _ = be._robocopy_dir(SRC, DST,
                                files_to_copy=files, failed_entries=failed)
    assert not ok
    assert len(calls) == be._RC_MAX_CONSECUTIVE_FAILURES   # no more attempts after that
    assert len(failed) == 20                                # but nothing is lost


def test_cancel_during_failure_returns_without_failed_list(monkeypatch, tmp_path):
    _install_fake_robocopy(monkeypatch, fail_if=lambda c: True)
    ev = threading.Event()
    ev.set()
    ok, _, _ = be._robocopy_dir(SRC, DST,
                                files_to_copy=_entries("a/1.txt"), cancel_event=ev)
    assert ok is False


# ── no destination walk for per-folder copies ────────────────────────────────
def test_per_folder_copy_never_walks_the_destination(monkeypatch, tmp_path):
    spy = []
    _install_fake_robocopy(monkeypatch, os_obj=_NtOs(scandir_spy=spy))
    be._robocopy_dir(SRC, DST,
                     files_to_copy=_entries("a/1.txt", "b/2.txt"),
                     progress_cb=lambda *a: None, total_bytes=1000)
    assert spy == [], f"destination was walked: {spy}"


# ── abandoned scan stops ─────────────────────────────────────────────────────
def test_timed_out_scan_thread_is_stopped(monkeypatch, tmp_path):
    d = tmp_path / "root"
    p = d
    for i in range(30):                      # deep tree: many scandir calls
        p = p / f"l{i}"
        p.mkdir(parents=True)
        (p / "f.txt").write_text("x")
    spy = []
    monkeypatch.setattr(be, "os", _NtOs(scandir_spy=spy, scandir_delay=0.15))
    snap = be.build_snapshot(str(d), timeout_sec=1)
    assert isinstance(snap, dict)
    time.sleep(0.5)                          # let the stopped thread wind down
    n1 = len(spy)
    time.sleep(1.0)
    assert len(spy) == n1, "scan thread kept walking after the timeout"
    assert n1 < 30, "scan should have been cut off, not finished"


# ── "backup is running" flag ─────────────────────────────────────────────────
def test_is_backup_running_wraps_run_backup(monkeypatch):
    seen = {}

    def fake_impl(*a, **k):
        seen["during"] = be.is_backup_running()
        return {"status": "success"}

    monkeypatch.setattr(be, "_run_backup_impl", fake_impl)
    assert be.is_backup_running() is False
    assert be.run_backup("s", "d", "w") == {"status": "success"}
    assert seen["during"] is True
    assert be.is_backup_running() is False


def test_is_backup_running_cleared_after_exception(monkeypatch):
    def boom(*a, **k):
        raise RuntimeError("x")

    monkeypatch.setattr(be, "_run_backup_impl", boom)
    with pytest.raises(RuntimeError):
        be.run_backup("s", "d", "w")
    assert be.is_backup_running() is False


def test_run_backup_signature_is_preserved():
    import inspect
    params = inspect.signature(be.run_backup).parameters
    assert "source" in params and "progress_cb" in params and "scan_cb" in params


def test_stale_running_flag_expires(monkeypatch):
    with be.backup_running():
        assert be.is_backup_running() is True
        monkeypatch.setattr(be, "_BACKUP_FLAG_MAX_AGE_S", -1)   # everything is "old"
        assert be.is_backup_running() is False                   # hung run cannot pause polling forever
    assert be.is_backup_running() is False


def test_two_overlapping_backups_keep_flag_until_both_end():
    with be.backup_running():
        with be.backup_running():
            assert be.is_backup_running()
        assert be.is_backup_running()
    assert not be.is_backup_running()


# ── size estimate (manual backups) ───────────────────────────────────────────
def _make_tree(root):
    (root / "a").mkdir(parents=True)
    (root / "a" / "b").mkdir()
    (root / "top.txt").write_bytes(b"x" * 10)
    (root / "a" / "one.dat").write_bytes(b"x" * 100)
    (root / "a" / "b" / "two.dat").write_bytes(b"x" * 1000)
    (root / "a" / "b" / "skip.tmp").write_bytes(b"x" * 5)


def test_estimate_counts_files_and_honours_excludes(tmp_path):
    _make_tree(tmp_path)
    est = be.estimate_backup_size(str(tmp_path), exclude_patterns=["*.tmp"])
    assert est["error"] is None
    assert est["total_files"] == 3
    assert est["total_bytes"] == 1110
    assert est["skipped_files"] == 1


def test_estimate_honours_max_file_size(tmp_path):
    _make_tree(tmp_path)
    big = tmp_path / "big.bin"
    big.write_bytes(b"x" * (2 * 1024 * 1024))
    est = be.estimate_backup_size(str(tmp_path), max_file_size_mb=1)
    assert est["total_files"] == 4          # everything except big.bin
    assert est["skipped_files"] == 1


def test_estimate_incremental_new_changed_deleted(tmp_path):
    _make_tree(tmp_path)
    full = be.build_snapshot(str(tmp_path))
    prev = {k: dict(v) for k, v in full.items()}
    prev.pop(_real_os.path.join("a", "one.dat"))                       # -> counted as new
    prev[_real_os.path.join("a", "b", "two.dat")]["size"] = 1          # -> counted as changed
    prev["gone.txt"] = {"size": 1, "mtime": 1.0, "hash": ""}     # -> counted as deleted
    est = be.estimate_backup_size(str(tmp_path), previous_snapshot=prev)
    assert (est["new_files"], est["changed_files"], est["deleted_files"]) == (1, 1, 1)


def test_estimate_stops_when_cancelled(tmp_path):
    _make_tree(tmp_path)
    ev = threading.Event()
    ev.set()
    est = be.estimate_backup_size(str(tmp_path), cancel_event=ev)
    assert est["error"] == "Cancelled"


def test_estimate_walks_one_scandir_per_folder_not_per_file(monkeypatch, tmp_path):
    _make_tree(tmp_path)
    calls = []
    real = _real_os.scandir

    def spy(path="."):
        calls.append(str(path))
        return real(path)

    monkeypatch.setattr(be.os, "scandir", spy)
    be.estimate_backup_size(str(tmp_path))
    assert len(calls) == 3                   # root, a, a/b


def test_desktop_app_skips_estimate_for_network_sources():
    src = (Path(__file__).resolve().parent.parent / "desktop_app.py").read_text(encoding="utf-8")
    i = src.index("Background size estimate")
    block = src[i:i + 2500]
    assert '_src_is_network' in block and 'startswith("\\\\\\\\")' in block
    assert "not _src_is_network" in block
    assert "cancel_event      = _est_cancel" in block


# ── poll watcher: initial baseline waits for a running backup ────────────────
def test_initial_poll_snapshot_waits_for_running_backup(monkeypatch, tmp_path):
    import watcher as w
    # other tests may re-import backup_engine; the watcher uses sys.modules' copy
    import backup_engine as be

    monkeypatch.setattr(w, "_BASELINE_DEFER_POLL_S", 0.05)
    scans = []

    def fake_build_snapshot(path, *a, **k):
        scans.append(path)
        return {}

    monkeypatch.setattr(be, "build_snapshot", fake_build_snapshot)
    monkeypatch.setattr(be, "flush_smb_dir_cache", lambda *a, **k: None)
    mgr = w.WatcherManager()
    try:
        with be.backup_running():
            mgr._start_polling("w_test", str(tmp_path), None)
            time.sleep(0.4)
            assert scans == [], "baseline scan started while a backup was running"
        deadline = time.time() + 5
        while not scans and time.time() < deadline:
            time.sleep(0.05)
        assert scans == [str(tmp_path)]
    finally:
        mgr.stop_all()


def test_initial_poll_snapshot_wait_ends_when_watch_is_stopped(monkeypatch, tmp_path):
    import watcher as w
    # other tests may re-import backup_engine; the watcher uses sys.modules' copy
    import backup_engine as be

    monkeypatch.setattr(w, "_BASELINE_DEFER_POLL_S", 0.05)
    scans = []
    monkeypatch.setattr(be, "build_snapshot", lambda p, *a, **k: scans.append(p) or {})
    monkeypatch.setattr(be, "flush_smb_dir_cache", lambda *a, **k: None)
    mgr = w.WatcherManager()
    with be.backup_running():
        mgr._start_polling("w_test2", str(tmp_path), None)
        time.sleep(0.2)
        mgr.stop_all()
        time.sleep(0.4)
        assert scans == []
