"""Slow-link third pass: robocopy per-call wait, file-index scan, UI-thread history rows."""
import os
import threading
import time
from pathlib import Path

import pytest

import backup_engine as be
from handlers import base
from handlers.base import FileIndex, BaseEventHandler
from tests.test_slow_link_2026_10_27 import DST, SRC, _NtOs, _WPath, _entries

ROOT = Path(__file__).resolve().parent.parent


# ── robocopy: no fixed sleep after every call ────────────────────────────────
class _RunningProc:
    """poll() stays None until wait() is called, like a process that ends 'now'."""

    def __init__(self):
        import io
        self.stdout = io.StringIO("")
        self.returncode = None
        self.waits = []

    def poll(self):
        return self.returncode

    def wait(self, timeout=None):
        self.waits.append(timeout)
        self.returncode = 1
        return 1

    def terminate(self):
        pass


def test_robocopy_waits_on_the_process_instead_of_sleeping(monkeypatch):
    procs = []

    def fake_popen(cmd, **kw):
        procs.append(_RunningProc())
        return procs[-1]

    def no_sleep(_s):
        raise AssertionError("time.sleep() must not be used to wait for robocopy")

    monkeypatch.setattr(be, "os", _NtOs())
    monkeypatch.setattr(be, "Path", _WPath)
    monkeypatch.setattr(be.subprocess, "Popen", fake_popen)
    monkeypatch.setattr(be.time, "sleep", no_sleep)
    ok, _n, _b = be._robocopy_dir(SRC, DST, files_to_copy=_entries("a/1.txt", "b/2.txt"))
    assert ok
    assert len(procs) == 2
    assert all(p.waits and p.waits[0] <= 0.25 for p in procs)


def test_robocopy_wait_timeout_keeps_looping_until_process_ends(monkeypatch):
    class _Slow(_RunningProc):
        def wait(self, timeout=None):
            self.waits.append(timeout)
            if len(self.waits) < 3:
                raise be.subprocess.TimeoutExpired("robocopy", timeout)
            self.returncode = 1
            return 1

    procs = []
    monkeypatch.setattr(be, "os", _NtOs())
    monkeypatch.setattr(be, "Path", _WPath)
    monkeypatch.setattr(be.subprocess, "Popen",
                        lambda cmd, **kw: procs.append(_Slow()) or procs[-1])
    ok, _n, _b = be._robocopy_dir(SRC, DST, files_to_copy=_entries("a/1.txt"))
    assert ok and len(procs[0].waits) == 3


def test_robocopy_cancel_still_stops_the_process(monkeypatch):
    class _Never(_RunningProc):
        def wait(self, timeout=None):
            self.waits.append(timeout)
            if self.returncode is None and len(self.waits) < 50:
                raise be.subprocess.TimeoutExpired("robocopy", timeout)
            return 1

    ev = threading.Event()
    ev.set()
    monkeypatch.setattr(be, "os", _NtOs())
    monkeypatch.setattr(be, "Path", _WPath)
    monkeypatch.setattr(be.subprocess, "Popen", lambda cmd, **kw: _Never())
    ok, _n, _b = be._robocopy_dir(SRC, DST, files_to_copy=_entries("a/1.txt"), cancel_event=ev)
    assert ok is False


# ── FileIndex.has_under is O(1) and stays exact ──────────────────────────────
def _p(*parts):
    return os.path.join(os.sep, "r", *parts)


def test_has_under_tracks_add_discard_and_remove_under():
    idx = FileIndex()
    idx.add(_p("a", "b", "f1.txt"))
    idx.add(_p("a", "f2.txt"))
    assert idx.has_under(_p("a")) and idx.has_under(_p("a", "b")) and idx.has_under(_p())
    assert not idx.has_under(_p("a", "b", "f1.txt"))       # a file is not a folder
    assert not idx.has_under(_p("zzz"))
    assert not idx.has_under(_p("a", "bb"))                # prefix of a name is not a parent
    idx.discard(_p("a", "b", "f1.txt"))
    assert not idx.has_under(_p("a", "b")) and idx.has_under(_p("a"))
    idx.remove_under(_p("a"))
    assert not idx.has_under(_p("a")) and not idx.has_under(_p())
    assert idx._dir_counts == {} and len(idx) == 0


def test_adding_the_same_file_twice_does_not_double_count():
    idx = FileIndex()
    idx.add(_p("a", "f.txt"))
    idx.add(_p("a", "f.txt"))
    idx.discard(_p("a", "f.txt"))
    assert not idx.has_under(_p("a")) and idx._dir_counts == {}
    idx.discard(_p("a", "f.txt"))                          # discarding an unknown file is a no-op
    assert idx._dir_counts == {}


def test_has_under_does_not_scan_all_files():
    idx = FileIndex()
    for i in range(2000):
        idx.add(_p("d%d" % (i % 20), "f%d.txt" % i))

    class _Boom(dict):
        def __iter__(self):
            raise AssertionError("has_under must not iterate the file table")

    idx._files = _Boom(idx._files)
    assert idx.has_under(_p("d3")) and not idx.has_under(_p("nope"))


def test_close_clears_counts_and_sets_stop():
    idx = FileIndex()
    idx.add(_p("a", "f.txt"))
    idx.close()
    assert idx._dir_counts == {} and idx.stop.is_set()
    idx.add(_p("a", "g.txt"))                              # ignored after close
    assert len(idx) == 0 and idx._dir_counts == {}


# ── file-index build: scandir walk, pauses while a backup runs ───────────────
def _make_tree(root):
    (root / "a" / "b").mkdir(parents=True)
    (root / "skip").mkdir()
    (root / "top.txt").write_bytes(b"1")
    (root / "a" / "one.txt").write_bytes(b"1")
    (root / "a" / "b" / "two.txt").write_bytes(b"1")
    (root / "skip" / "no.txt").write_bytes(b"1")
    (root / "x.crdownload").write_bytes(b"1")


def test_index_build_matches_exclusions(tmp_path):
    _make_tree(tmp_path)
    h = BaseEventHandler("w1", None, ["skip"], None, root=str(tmp_path))
    assert h.index.ready.wait(5)
    got = sorted(os.path.relpath(p, tmp_path) for p in h.index.under(str(tmp_path)))
    assert got == sorted(["top.txt", os.path.join("a", "one.txt"),
                          os.path.join("a", "b", "two.txt")])
    assert h.index.complete and h.index.has_under(str(tmp_path / "a"))
    h.close()


def test_index_build_does_not_follow_directory_symlinks(tmp_path):
    _make_tree(tmp_path)
    try:
        (tmp_path / "link").symlink_to(tmp_path / "a", target_is_directory=True)
    except (OSError, NotImplementedError):
        pytest.skip("symlinks not available")
    h = BaseEventHandler("w1", None, [], None, root=str(tmp_path))
    assert h.index.ready.wait(5)
    assert not any(os.sep + "link" + os.sep in p for p in h.index.under(str(tmp_path)))
    h.close()


def test_index_build_waits_for_a_running_backup(monkeypatch, tmp_path):
    _make_tree(tmp_path)
    busy = {"v": True}
    scans = []
    real_scandir = os.scandir
    monkeypatch.setattr(base, "_backup_busy", lambda: busy["v"])
    monkeypatch.setattr(base, "_INDEX_DEFER_POLL_S", 0.02)
    monkeypatch.setattr(base.os, "scandir", lambda p=".": scans.append(p) or real_scandir(p))
    h = BaseEventHandler("w1", None, [], None, root=str(tmp_path))
    time.sleep(0.3)
    assert scans == [] and not h.index.ready.is_set()      # no network walk during the backup
    busy["v"] = False
    assert h.index.ready.wait(5)
    assert len(scans) >= 3 and len(h.index) == 4   # .crdownload is never indexed
    h.close()


def test_closing_the_handler_stops_a_waiting_index_build(monkeypatch, tmp_path):
    _make_tree(tmp_path)
    monkeypatch.setattr(base, "_backup_busy", lambda: True)
    monkeypatch.setattr(base, "_INDEX_DEFER_POLL_S", 30.0)   # would block 30 s if close() did not wake it
    h = BaseEventHandler("w1", None, [], None, root=str(tmp_path))
    time.sleep(0.1)
    t0 = time.monotonic()
    h.close()
    assert h.index.ready.wait(3)
    assert time.monotonic() - t0 < 3
    assert len(h.index) == 0


def test_backup_busy_follows_backup_engine_flag():
    import backup_engine as cur      # other tests may swap the module in sys.modules
    assert base._backup_busy() is False
    with cur.backup_running():
        assert base._backup_busy() is True
    assert base._backup_busy() is False


# ── UI thread: post-backup history rows are capped ───────────────────────────
def test_post_backup_history_rows_are_capped_on_the_ui_thread():
    src = (ROOT / "desktop_app.py").read_text(encoding="utf-8-sig")
    assert "_HISTORY_INJECT_MAX = 5000" in src and "_HISTORY_WINDOW_LIVE_MAX = 200" in src
    start = src.index("def _on_backup_done")
    body = src[start:start + 20000]
    assert "diff_changes = diff_changes[-_HISTORY_INJECT_MAX:]" in body
    assert "_cloud_names = _cloud_names[-_HISTORY_INJECT_MAX:]" in body
    assert body.count("_injected[-_HISTORY_WINDOW_LIVE_MAX:]") == 2
    assert "for _he in _injected:" not in body
