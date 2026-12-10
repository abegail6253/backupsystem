"""Slow-link follow-up: destination index by directory listing, buffered same-host
copies, robocopy heartbeat, adaptive poll-scan time limit."""
import os as _real_os
import threading
import time

import pytest

import backup_engine as be
from tests.test_slow_link_2026_10_27 import (
    DST, SRC, _NtOs, _entries, _install_fake_robocopy,
)


def _tree(root):
    (root / "a" / "b").mkdir(parents=True)
    (root / ".backupsys_meta" / "x").mkdir(parents=True)
    (root / "top.txt").write_bytes(b"x" * 10)
    (root / "a" / "one.dat").write_bytes(b"x" * 100)
    (root / "a" / "b" / "two.dat").write_bytes(b"x" * 1000)
    (root / ".backupsys_meta" / "x" / "MANIFEST.json").write_text("{}")


# ── _index_dest_tree ─────────────────────────────────────────────────────────
def test_index_lists_files_with_sizes_and_skips_meta_folder(tmp_path):
    _tree(tmp_path)
    idx = be._index_dest_tree(tmp_path)
    sep = _real_os.sep
    assert idx == {"top.txt": 10, f"a{sep}one.dat": 100, f"a{sep}b{sep}two.dat": 1000}


def test_index_with_mtime_returns_size_and_mtime(tmp_path):
    _tree(tmp_path)
    idx = be._index_dest_tree(tmp_path, with_mtime=True)
    size, mtime = idx["top.txt"]
    assert size == 10 and abs(mtime - (tmp_path / "top.txt").stat().st_mtime) < 1


def test_index_uses_one_scandir_per_folder_not_one_stat_per_file(monkeypatch, tmp_path):
    _tree(tmp_path)
    scans, stats = [], []
    real_scandir, real_stat = _real_os.scandir, _real_os.stat
    monkeypatch.setattr(_real_os, "scandir", lambda p=".": scans.append(str(p)) or real_scandir(p))
    monkeypatch.setattr(_real_os, "stat", lambda *a, **k: stats.append(a) or real_stat(*a, **k))
    be._index_dest_tree(tmp_path)
    assert len(scans) == 3           # root, a, a/b  (.backupsys_meta is not entered)
    # Only stat() calls on the indexed tree count: after desktop_app has been
    # imported (full test run) its log handler stat()s logs/backupsys.log too.
    tree = str(tmp_path)
    own = [a for a in stats if a and str(a[0]).startswith(tree)]
    assert own == []                 # sizes come with the listing


def test_index_missing_root_is_empty(tmp_path):
    assert be._index_dest_tree(tmp_path / "nope") == {}


def test_index_ignores_symlinks(tmp_path):
    _tree(tmp_path)
    try:
        (tmp_path / "link.txt").symlink_to(tmp_path / "top.txt")
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not available")
    assert "link.txt" not in be._index_dest_tree(tmp_path)


def test_index_stops_when_cancelled(tmp_path):
    _tree(tmp_path)
    ev = threading.Event()
    ev.set()
    with pytest.raises(InterruptedError):
        be._index_dest_tree(tmp_path, cancel_event=ev)


def test_index_is_case_insensitive_on_windows(monkeypatch, tmp_path):
    (tmp_path / "Dir").mkdir()
    (tmp_path / "Dir" / "Report.XLSX").write_bytes(b"x" * 7)
    monkeypatch.setattr(be, "os", _NtOs())
    idx = be._index_dest_tree(tmp_path)
    key = _real_os.sep.join(["dir", "report.xlsx"])
    assert key in idx and idx.get(key) == 7 and idx[key] == 7
    assert idx.get("missing") is None


def test_casefold_dict_basics():
    d = be._CaseFoldDict()
    d["A\\B.txt"] = 1
    assert "a\\b.TXT" in d and d.get("A\\b.txt") == 1 and d["a\\B.TXT"] == 1
    assert len(d) == 1 and bool(d)


# ── end to end: sync backup into a half-filled destination ───────────────────
def test_sync_backup_only_copies_files_missing_from_destination(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    for rel, n in (("keep.txt", 5), ("sub/also.txt", 6), ("sub/new.txt", 7)):
        (src / rel).parent.mkdir(parents=True, exist_ok=True)
        (src / rel).write_bytes(b"x" * n)
    (dst / "sub").mkdir(parents=True)
    (dst / "keep.txt").write_bytes(b"x" * 5)          # already there, same size
    (dst / "sub" / "also.txt").write_bytes(b"x" * 6)  # already there, same size
    res = be.run_backup(str(src), str(dst), "w1", "W", "local", sync_mode=True)
    assert res["status"] == "success"
    assert (dst / "sub" / "new.txt").read_bytes() == b"x" * 7
    assert res["files_copied"] == 1                    # only the missing one


def test_sync_incremental_recopies_file_deleted_from_destination(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "d").mkdir(parents=True)
    (src / "d" / "f.txt").write_bytes(b"x" * 9)
    (src / "g.txt").write_bytes(b"x" * 3)
    first = be.run_backup(str(src), str(dst), "w1", "W", "local", sync_mode=True)
    (dst / "d" / "f.txt").unlink()
    again = be.run_backup(str(src), str(dst), "w1", "W", "local", sync_mode=True,
                          previous_snapshot=first["snapshot"], incremental=True)
    assert (dst / "d" / "f.txt").read_bytes() == b"x" * 9
    assert again["files_copied"] == 1


# ── robocopy: buffered same-host copies, heartbeat ───────────────────────────
def test_robocopy_default_keeps_unbuffered_flag(monkeypatch):
    calls = _install_fake_robocopy(monkeypatch)
    be._robocopy_dir(SRC, DST, files_to_copy=_entries("a/1.txt"))
    be._robocopy_dir(SRC, DST)                       # full-tree
    assert len(calls) >= 2 and all("/J" in c for c in calls)


def test_robocopy_buffered_mode_drops_j_for_both_command_shapes(monkeypatch):
    calls = _install_fake_robocopy(monkeypatch)
    be._robocopy_dir(SRC, DST, files_to_copy=_entries("a/1.txt"), unbuffered=False)
    be._robocopy_dir(SRC, DST, unbuffered=False)
    assert len(calls) >= 2
    assert all("/J" not in c for c in calls)
    assert all("/COPY:DAT" in c for c in calls)


def test_run_backup_passes_buffered_for_same_host_only():
    import inspect
    src = inspect.getsource(be._run_backup_impl)
    assert "unbuffered=(not _is_same_host) or _RC_UNBUFFERED_SAME_HOST" in src
    assert be._RC_UNBUFFERED_SAME_HOST is False


def test_robocopy_progress_heartbeat_is_logged(monkeypatch, caplog):
    import logging
    _install_fake_robocopy(monkeypatch)
    t = [1000.0]
    monkeypatch.setattr(be.time, "time", lambda: t.__setitem__(0, t[0] + 61) or t[0])
    with caplog.at_level(logging.INFO, logger=be.logger.name):
        be._robocopy_dir(SRC, DST, files_to_copy=_entries("a/1.txt", "b/2.txt", "c/3.txt"))
    assert any("[robocopy-dir] progress: folder" in r.getMessage() for r in caplog.records)


# ── poll watcher: scan time limit follows the share size ─────────────────────
def test_poll_scan_limit_constants_are_sane():
    import watcher as w
    assert 30 <= w._POLL_SCAN_TIMEOUT_MIN_S < w._POLL_SCAN_TIMEOUT_MAX_S <= 3600


def test_poll_scan_longer_than_60s_is_waited_for(monkeypatch, tmp_path):
    """A scan that needs more than the old fixed 60 s limit must still finish."""
    import watcher as w
    import backup_engine as bem

    monkeypatch.setattr(w, "_BASELINE_DEFER_POLL_S", 0.05)
    monkeypatch.setattr(w, "_POLL_SCAN_TIMEOUT_MIN_S", 0.3)   # scale 60 s -> 0.3 s
    monkeypatch.setattr(w, "_POLL_SCAN_TIMEOUT_MAX_S", 5)
    monkeypatch.setattr(bem, "flush_smb_dir_cache", lambda *a, **k: None)
    finished = []

    def slow_snapshot(path, previous=None, **k):
        if previous is None:
            return {}                                      # initial baseline
        time.sleep(0.8)                                    # > the (scaled) first limit
        finished.append(path)
        return {}

    monkeypatch.setattr(bem, "build_snapshot", slow_snapshot)
    # make the poll cycle fast
    real_wait = threading.Event.wait
    monkeypatch.setattr(threading.Event, "wait",
                        lambda self, timeout=None: real_wait(self, min(timeout or 0.05, 0.05)))
    mgr = w.WatcherManager()
    try:
        mgr._start_polling("w_slow__unc_poll", str(tmp_path), None)
        deadline = time.time() + 20
        while not finished and time.time() < deadline:
            time.sleep(0.05)
        assert finished, "scan was never allowed to finish"
    finally:
        mgr.stop_all()
