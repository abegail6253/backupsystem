"""A folder listing that FAILS must not leave a silent hole in the watcher.

handlers/base.py used to ignore listing errors in three places:
  * the background file-index walk (FileIndex stayed ``complete`` although a
    sub-folder was never listed, so a later folder delete under-reported it);
  * the walk that expands a newly created folder;
  * the walk that expands a moved folder.
A vanished or unreadable folder is benign; any other OSError (network / I/O
error on a share) now marks the index incomplete / forces the next full scan.
"""
import errno
import os
import sys
import time
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402
from handlers import (AddEventHandler, DeleteEventHandler,  # noqa: E402
                      RenameEventHandler)
from handlers.base import listing_error_is_benign  # noqa: E402


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_pending_overflow", set())
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)


def _fail_listing(monkeypatch, folder_name, exc):
    real = os.scandir

    def scandir(p="."):
        if os.path.basename(str(p)) == folder_name:
            raise exc
        return real(p)
    monkeypatch.setattr(os, "scandir", scandir)
    return real


def _tree(root):
    (root / "keep" / "sub").mkdir(parents=True)
    (root / "keep" / "2.txt").write_text("x")
    (root / "keep" / "sub" / "1.txt").write_text("x")


def test_benign_classification():
    assert listing_error_is_benign(FileNotFoundError())
    assert listing_error_is_benign(NotADirectoryError())
    assert listing_error_is_benign(PermissionError())
    assert not listing_error_is_benign(OSError(errno.EIO, "network error"))


def test_failed_listing_makes_index_incomplete_and_folder_delete_visible(
        tmp_path, monkeypatch):
    _tree(tmp_path)
    real = _fail_listing(monkeypatch, "sub", OSError(errno.EIO, "network error"))
    add = AddEventHandler("w", None, [], None, root=str(tmp_path))
    assert add.index.ready.wait(5)
    monkeypatch.setattr(os, "scandir", real)
    assert add.index.complete is False
    add.index.ready_at = time.monotonic() - 3600     # not "fresh" any more
    import shutil
    shutil.rmtree(tmp_path / "keep")
    dele = DeleteEventHandler("w", None, [], None, root=str(tmp_path),
                              index=add.index)
    dele.handle(NS(is_directory=False, src_path=str(tmp_path / "keep")))
    rows = {(e["type"], e["path"]) for e in watcher._pending.get("w", [])}
    # the known file AND one row for the folder, which covers the unlisted file
    assert ("deleted", str(tmp_path / "keep")) in rows
    assert ("deleted", str(tmp_path / "keep" / "2.txt")) in rows


@pytest.mark.parametrize("exc", [PermissionError(errno.EACCES, "denied"),
                                 FileNotFoundError(errno.ENOENT, "gone")])
def test_unreadable_or_vanished_subfolder_keeps_index_complete(
        tmp_path, monkeypatch, exc):
    _tree(tmp_path)
    _fail_listing(monkeypatch, "sub", exc)
    add = AddEventHandler("w", None, [], None, root=str(tmp_path))
    assert add.index.ready.wait(5)
    assert add.index.complete is True


def test_unreadable_watch_root_is_never_complete(tmp_path, monkeypatch):
    _tree(tmp_path)
    _fail_listing(monkeypatch, tmp_path.name, PermissionError(errno.EACCES, "x"))
    add = AddEventHandler("w", None, [], None, root=str(tmp_path))
    assert add.index.ready.wait(5)
    assert add.index.complete is False


def test_failed_listing_inside_new_folder_forces_full_scan(tmp_path, monkeypatch):
    add = AddEventHandler("w", None, [], None, root=str(tmp_path))
    add.DIR_EXPAND_DELAY = 0
    assert add.index.ready.wait(5)
    _tree(tmp_path)
    _fail_listing(monkeypatch, "sub", OSError(errno.EIO, "network error"))
    add.handle(NS(is_directory=True, src_path=str(tmp_path / "keep")))
    assert "w" in watcher._pending_overflow
    # the files that COULD be listed are still recorded
    assert [e["path"] for e in watcher._pending["w"]] == [str(tmp_path / "keep" / "2.txt")]


def test_unreadable_folder_inside_new_folder_does_not_force_full_scan(
        tmp_path, monkeypatch):
    add = AddEventHandler("w", None, [], None, root=str(tmp_path))
    add.DIR_EXPAND_DELAY = 0
    assert add.index.ready.wait(5)
    _tree(tmp_path)
    _fail_listing(monkeypatch, "sub", PermissionError(errno.EACCES, "denied"))
    add.handle(NS(is_directory=True, src_path=str(tmp_path / "keep")))
    assert "w" not in watcher._pending_overflow


def test_failed_listing_inside_moved_folder_forces_full_scan(tmp_path, monkeypatch):
    _tree(tmp_path)
    ren = RenameEventHandler("w", None, [], None, root=str(tmp_path))
    assert ren.index.ready.wait(5)
    os.rename(tmp_path / "keep", tmp_path / "moved")
    _fail_listing(monkeypatch, "sub", OSError(errno.EIO, "network error"))
    ren.handle(NS(is_directory=True, src_path=str(tmp_path / "keep"),
                  dest_path=str(tmp_path / "moved")))
    assert "w" in watcher._pending_overflow


def _win_error(cls, winerror, err):
    exc = cls(err, "x")
    exc.winerror = winerror          # only Windows sets this attribute
    return exc


@pytest.mark.parametrize("cls,winerror,err", [
    (PermissionError, 32, errno.EACCES),     # ERROR_SHARING_VIOLATION
    (PermissionError, 33, errno.EACCES),     # ERROR_LOCK_VIOLATION
    (FileNotFoundError, 53, errno.ENOENT),   # ERROR_BAD_NETPATH (share offline)
    (FileNotFoundError, 67, errno.ENOENT),   # ERROR_BAD_NET_NAME
])
def test_windows_share_failures_are_not_benign(cls, winerror, err):
    """Python reports these Windows errors as PermissionError / FileNotFoundError,
    but they mean the listing FAILED (files below are unknown), not "gone"."""
    assert not listing_error_is_benign(_win_error(cls, winerror, err))


@pytest.mark.parametrize("cls,winerror,err", [
    (PermissionError, 5, errno.EACCES),      # ERROR_ACCESS_DENIED: unreadable
    (FileNotFoundError, 3, errno.ENOENT),    # ERROR_PATH_NOT_FOUND: vanished
    (FileNotFoundError, 2, errno.ENOENT),    # ERROR_FILE_NOT_FOUND: vanished
])
def test_windows_gone_or_denied_stay_benign(cls, winerror, err):
    assert listing_error_is_benign(_win_error(cls, winerror, err))
