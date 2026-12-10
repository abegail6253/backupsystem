"""Network shares are listed several folders at a time (2026-11-09).

A 58 000-file share over SMB took minutes just to LIST, one folder after the
other, and the UI sat on "Scanning 58657 files".  These tests pin the new
parallel listing (backup_engine._walk_tree) without needing a network share:
latency is simulated by slowing os.scandir down.
"""
import logging
import os
import threading
import time

import pytest

import backup_engine as be


def _make_tree(root, dirs=40, files=5):
    for d in range(dirs):
        p = root / f"a{d % 4}" / f"b{d % 7}" / f"c{d}"
        p.mkdir(parents=True)
        for f in range(files):
            (p / f"f{f}.docx").write_bytes(b"x" * (f + d + 1))
    (root / "top.txt").write_text("t")
    return root


def _slow_scandir(delay):
    real = os.scandir

    def slow(path):
        time.sleep(delay)
        return real(path)
    return slow


@pytest.fixture
def force_parallel(monkeypatch):
    monkeypatch.setattr(be, "_list_workers", lambda p: 8)


def test_local_paths_are_listed_one_at_a_time():
    assert be._list_workers("C:\\data") == 1
    assert be._list_workers("/tmp/x") == 1


def test_network_paths_are_listed_in_parallel():
    assert be._list_workers("\\\\svr\\C\\share") == be.NET_LIST_WORKERS > 1
    assert be._list_workers("//svr/C/share") == be.NET_LIST_WORKERS


def test_parallel_snapshot_equals_sequential_snapshot(tmp_path, monkeypatch):
    _make_tree(tmp_path)
    monkeypatch.setattr(be, "_list_workers", lambda p: 1)
    seq = be.build_snapshot(str(tmp_path))
    monkeypatch.setattr(be, "_list_workers", lambda p: 8)
    par = be.build_snapshot(str(tmp_path))
    assert len(seq) == 40 * 5 + 1
    assert par == seq


def test_parallel_index_equals_sequential_index(tmp_path, monkeypatch):
    _make_tree(tmp_path)
    monkeypatch.setattr(be, "_list_workers", lambda p: 1)
    seq = be._index_dest_tree(tmp_path, with_mtime=True)
    monkeypatch.setattr(be, "_list_workers", lambda p: 8)
    par = be._index_dest_tree(tmp_path, with_mtime=True)
    assert dict(par) == dict(seq) and len(seq) == 201


def test_parallel_listing_is_much_faster_when_each_request_is_slow(tmp_path, monkeypatch):
    _make_tree(tmp_path)                       # ~ 100 folders incl. parents
    monkeypatch.setattr(be.os, "scandir", _slow_scandir(0.03))
    monkeypatch.setattr(be, "_list_workers", lambda p: 1)
    t0 = time.time(); seq = be.build_snapshot(str(tmp_path)); t_seq = time.time() - t0
    monkeypatch.setattr(be, "_list_workers", lambda p: 8)
    t0 = time.time(); par = be.build_snapshot(str(tmp_path)); t_par = time.time() - t0
    assert par == seq
    assert t_par < t_seq * 0.4, (t_seq, t_par)


def test_callbacks_run_on_the_calling_thread_only(tmp_path, force_parallel):
    """scan_cb / counters are not thread-safe in the app: they must never be
    called from a listing helper thread."""
    _make_tree(tmp_path)
    caller = threading.get_ident()
    seen = set()
    be.build_snapshot(str(tmp_path), scan_cb=lambda rel: seen.add(threading.get_ident()))
    assert seen == {caller}


def test_exclusions_symlinks_and_meta_folder_still_apply(tmp_path, force_parallel):
    _make_tree(tmp_path, dirs=6, files=2)
    (tmp_path / ".backupsys_meta").mkdir()
    (tmp_path / ".backupsys_meta" / "MANIFEST.json").write_text("{}")
    (tmp_path / "skip.tmp").write_text("x")
    stats = {}
    snap = be.build_snapshot(str(tmp_path), exclude_patterns=["*.tmp"], excluded_stats=stats)
    assert "skip.tmp" not in snap
    assert not any(".backupsys_meta" in k for k in snap)
    assert stats["files"] == 1
    assert len(snap) == 6 * 2 + 1


def test_unreadable_folder_is_skipped_not_fatal(tmp_path, monkeypatch, force_parallel):
    _make_tree(tmp_path, dirs=6, files=2)
    real = os.scandir
    bad = str(tmp_path / "a0")

    def flaky(path):
        if str(path) == bad:
            raise PermissionError("denied")
        return real(path)
    monkeypatch.setattr(be.os, "scandir", flaky)
    snap = be.build_snapshot(str(tmp_path))
    assert snap and not any(k.startswith("a0" + os.sep) for k in snap)


def test_cancel_works_while_a_listing_is_stuck(tmp_path, monkeypatch, force_parallel):
    """A listing that never returns (dead SMB connection) must not make Cancel
    wait forever."""
    _make_tree(tmp_path, dirs=4, files=1)
    release = threading.Event()
    real = os.scandir

    def stuck(path):
        if str(path) != str(tmp_path):
            release.wait(30)
        return real(path)
    monkeypatch.setattr(be.os, "scandir", stuck)
    cancel = threading.Event()
    threading.Timer(0.3, cancel.set).start()
    t0 = time.time()
    try:
        with pytest.raises(InterruptedError):
            be._index_dest_tree(tmp_path, cancel_event=cancel)
        assert time.time() - t0 < 5
    finally:
        release.set()


def test_listing_error_that_is_a_timeout_is_not_mistaken_for_waiting(tmp_path, monkeypatch, force_parallel):
    """ETIMEDOUT is a TimeoutError (an OSError): the folder is skipped, the
    walk does not spin."""
    _make_tree(tmp_path, dirs=3, files=1)
    real = os.scandir
    bad = str(tmp_path / "a1")

    def timing_out(path):
        if str(path) == bad:
            raise TimeoutError("smb timed out")
        return real(path)
    monkeypatch.setattr(be.os, "scandir", timing_out)
    t0 = time.time()
    idx = be._index_dest_tree(tmp_path)
    assert time.time() - t0 < 3
    assert idx


def test_helper_threads_are_daemons_and_end_after_the_walk(tmp_path, force_parallel):
    _make_tree(tmp_path, dirs=8, files=1)
    be._index_dest_tree(tmp_path)
    time.sleep(0.3)
    left = [t for t in threading.enumerate() if t.name.startswith("dir-lister-")]
    assert not left
    # and they are daemons while they run
    lister = be._DirLister(2)
    try:
        assert all(t.daemon for t in threading.enumerate() if t.name.startswith("dir-lister-"))
    finally:
        lister.close()


def test_long_scan_logs_a_heartbeat(tmp_path, monkeypatch, caplog):
    _make_tree(tmp_path, dirs=6, files=2)
    monkeypatch.setattr(be, "SCAN_HEARTBEAT_SEC", 0)
    with caplog.at_level(logging.INFO, logger=be.logger.name):
        be.build_snapshot(str(tmp_path))
        be._index_dest_tree(tmp_path, label="dest")
    msgs = [r.getMessage() for r in caplog.records]
    assert any("still scanning" in m for m in msgs)
    assert any("still indexing" in m for m in msgs)


def test_cancel_during_last_listing_is_not_swallowed(tmp_path, monkeypatch):
    """Cancel arriving while the final folder is listed must abort the walk,
    not return a half-finished tree as if it were complete."""
    monkeypatch.setattr(be.os, "scandir", _slow_scandir(0.3))
    monkeypatch.setattr(be, "_list_workers", lambda p: 4)
    ev = threading.Event()
    threading.Timer(0.1, ev.set).start()
    with pytest.raises(InterruptedError):
        be.build_snapshot(str(tmp_path), cancel_event=ev)
