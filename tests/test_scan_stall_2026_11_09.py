"""A network listing that never answers must fail the run, not hang it (2026-11-09).

Field report: a backup of a 58 000-file SMB share sat on "Scanning 58657 files"
for 3+ days.  A folder listing stuck on a dead SMB connection was waited for
forever (only Cancel could end it).  _walk_tree now gives up after
NET_LIST_STALL_SEC and raises ScanStalledError, which is NOT an OSError so it
is never mistaken for "unreadable folder" (that would make files look deleted).
"""
import os
import threading
import time

import pytest

import backup_engine as be


def _tree(root):
    for d in ("a", "b", "c"):
        (root / d).mkdir()
        (root / d / "f.txt").write_text(d)
    return root


def _hang_on(real, name, release):
    def scandir(path):
        if os.path.basename(str(path)) == name:
            release.wait(30)            # "dead SMB connection"
        return real(path)
    return scandir


def test_stalled_listing_raises_instead_of_hanging(tmp_path, monkeypatch):
    _tree(tmp_path)
    release = threading.Event()
    monkeypatch.setattr(be, "_list_workers", lambda p: 4)
    monkeypatch.setattr(be, "NET_LIST_STALL_SEC", 2)
    monkeypatch.setattr(be.os, "scandir", _hang_on(os.scandir, "b", release))
    t0 = time.monotonic()
    try:
        with pytest.raises(be.ScanStalledError):
            be.build_snapshot(str(tmp_path))
    finally:
        release.set()
    assert time.monotonic() - t0 < 15


def test_stall_error_is_not_an_oserror():
    assert not issubclass(be.ScanStalledError, OSError)


def test_destination_index_also_gives_up(tmp_path, monkeypatch):
    _tree(tmp_path)
    release = threading.Event()
    monkeypatch.setattr(be, "_list_workers", lambda p: 4)
    monkeypatch.setattr(be, "NET_LIST_STALL_SEC", 2)
    monkeypatch.setattr(be.os, "scandir", _hang_on(os.scandir, "c", release))
    try:
        with pytest.raises(be.ScanStalledError):
            be._index_dest_tree(str(tmp_path))
    finally:
        release.set()


def test_slow_but_answering_listing_is_not_a_stall(tmp_path, monkeypatch):
    _tree(tmp_path)
    real = os.scandir

    def slow(path):
        time.sleep(0.3)
        return real(path)
    monkeypatch.setattr(be, "_list_workers", lambda p: 4)
    monkeypatch.setattr(be, "NET_LIST_STALL_SEC", 5)
    monkeypatch.setattr(be.os, "scandir", slow)
    assert len(be.build_snapshot(str(tmp_path))) == 3


def test_cancel_still_wins_over_stall(tmp_path, monkeypatch):
    _tree(tmp_path)
    release = threading.Event()
    cancel = threading.Event()
    monkeypatch.setattr(be, "_list_workers", lambda p: 4)
    monkeypatch.setattr(be, "NET_LIST_STALL_SEC", 60)
    monkeypatch.setattr(be.os, "scandir", _hang_on(os.scandir, "a", release))
    threading.Timer(0.5, cancel.set).start()
    try:
        with pytest.raises(InterruptedError):
            be.build_snapshot(str(tmp_path), cancel_event=cancel)
    finally:
        release.set()


@pytest.mark.skipif(os.name != "nt", reason="the thread-timeout branch exists on Windows only")
def test_backup_scan_timeout_fails_instead_of_returning_partial(tmp_path, monkeypatch):
    """partial_ok=False (used by backups): a timed-out scan raises, never a partial list."""
    _tree(tmp_path)
    release = threading.Event()
    monkeypatch.setattr(be.os, "scandir", _hang_on(os.scandir, "b", release))
    monkeypatch.setattr(be, "NET_LIST_STALL_SEC", 0)       # disable stall detection
    try:
        with pytest.raises(be.ScanStalledError):
            be.build_snapshot(str(tmp_path), timeout_sec=1, partial_ok=False)
    finally:
        release.set()
