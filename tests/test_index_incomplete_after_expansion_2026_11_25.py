"""A folder copy / move expansion that skips files must mark the file index incomplete.

``_expand_added_directory`` and ``RenameEventHandler._handle_directory_move``
stop at MAX_DIR_EXPANSION rows (or skip a sub-folder that could not be listed)
and flag the QUEUE incomplete, so the next backup scans everything.  That flag
is cleared by that backup.  The skipped files were never added to the known-file
index either, and the index stayed ``complete``: when the folder was deleted
later, only the few known files got a "deleted" row and the incremental backup
kept the rest.  ``_build_index`` already treats its own cap / listing errors this
way; the expansions now do too (``_flag_index_incomplete``).
"""
import errno
import os
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402
import handlers.base as hbase  # noqa: E402
import handlers.rename_handler as hren  # noqa: E402
from handlers import (AddEventHandler, DeleteEventHandler,  # noqa: E402
                      RenameEventHandler)


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_pending_overflow", set())
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)
    monkeypatch.setattr(watcher, "_defer_history_to_app", True)
    monkeypatch.setattr(hbase, "MAX_DIR_EXPANSION", 3)
    monkeypatch.setattr(hren, "MAX_DIR_EXPANSION", 3)


def _files(folder, n):
    folder.mkdir(parents=True, exist_ok=True)
    for i in range(n):
        (folder / f"f{i}.txt").write_text("x")


def _rows(wid="w"):
    return {(e["type"], e["path"]) for e in watcher._pending.get(wid, [])}


def _handlers(root):
    add = AddEventHandler("w", None, [], None, root=str(root))
    add.DIR_EXPAND_DELAY = 0
    assert add.index.ready.wait(5)
    dele = DeleteEventHandler("w", None, [], None, root=str(root), index=add.index)
    ren = RenameEventHandler("w", None, [], None, root=str(root), index=add.index)
    return add, dele, ren


def test_folder_copy_over_cap_marks_index_incomplete(tmp_path):
    add, _d, _r = _handlers(tmp_path)
    _files(tmp_path / "A", 6)
    add.handle(NS(is_directory=True, src_path=str(tmp_path / "A")))
    assert "w" in watcher._pending_overflow
    assert add.index.complete is False


def test_folder_copy_within_cap_keeps_index_complete(tmp_path):
    add, _d, _r = _handlers(tmp_path)
    _files(tmp_path / "A", 3)
    add.handle(NS(is_directory=True, src_path=str(tmp_path / "A")))
    assert add.index.complete is True


def test_delete_after_over_cap_copy_also_records_the_folder(tmp_path):
    """The scenario of the bug: full scan done (queue flag cleared), folder deleted."""
    add, dele, _r = _handlers(tmp_path)
    _files(tmp_path / "A", 6)
    add.handle(NS(is_directory=True, src_path=str(tmp_path / "A")))
    watcher._pending.clear()
    watcher._pending_overflow.clear()          # what the next backup does
    add.index.ready_at = 0                      # not "fresh" any more
    shutil.rmtree(tmp_path / "A")
    dele.handle(NS(is_directory=False, src_path=str(tmp_path / "A")))
    # three known files AND one row for the folder, which covers the other three
    assert ("deleted", str(tmp_path / "A")) in _rows()
    assert len([r for r in _rows() if r[0] == "deleted"]) == 4


def test_folder_move_over_cap_marks_index_incomplete(tmp_path):
    _files(tmp_path / "A", 6)
    add, _d, ren = _handlers(tmp_path)
    os.rename(tmp_path / "A", tmp_path / "B")
    ren.handle(NS(is_directory=True, src_path=str(tmp_path / "A"),
                  dest_path=str(tmp_path / "B")))
    assert "w" in watcher._pending_overflow
    assert add.index.complete is False


def test_failed_listing_in_new_folder_marks_index_incomplete(tmp_path, monkeypatch):
    add, _d, _r = _handlers(tmp_path)
    _files(tmp_path / "A" / "sub", 1)
    real = os.scandir

    def scandir(p="."):
        if os.path.basename(str(p)) == "sub":
            raise OSError(errno.EIO, "network error")
        return real(p)
    monkeypatch.setattr(os, "scandir", scandir)
    add.handle(NS(is_directory=True, src_path=str(tmp_path / "A")))
    assert add.index.complete is False


def test_failed_listing_in_moved_folder_marks_index_incomplete(tmp_path, monkeypatch):
    _files(tmp_path / "A" / "sub", 1)
    add, _d, ren = _handlers(tmp_path)
    os.rename(tmp_path / "A", tmp_path / "B")
    real = os.scandir

    def scandir(p="."):
        if os.path.basename(str(p)) == "sub":
            raise OSError(errno.EIO, "network error")
        return real(p)
    monkeypatch.setattr(os, "scandir", scandir)
    ren.handle(NS(is_directory=True, src_path=str(tmp_path / "A"),
                  dest_path=str(tmp_path / "B")))
    assert add.index.complete is False


def test_closed_handler_does_not_touch_the_index(tmp_path):
    add, _d, _r = _handlers(tmp_path)
    add.close()
    add._flag_index_incomplete("late event")
    assert add.index.complete is True
