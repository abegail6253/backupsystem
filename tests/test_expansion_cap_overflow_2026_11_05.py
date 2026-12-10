"""Rows lost to a folder-expansion cap / error must force a full scan.

The backup's changed-files fast path is built ONLY from the pending queue.  The
one thing that makes it fall back to a full scan is ``watcher._pending_overflow``.
Every place that silently drops rows has to set that flag, otherwise the files
whose rows were dropped are never snapshotted and never backed up:

  * a new / moved / deleted folder with more than MAX_DIR_EXPANSION files,
  * a folder expansion that raised (it runs on a Timer thread, nobody sees it).
"""
import os
import types

import pytest

import watcher
from handlers import base
from handlers import rename_handler
from handlers.add_handler import AddEventHandler
from handlers.delete_handler import DeleteEventHandler
from handlers.rename_handler import RenameEventHandler


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    watcher._pending.clear()
    watcher._pending_overflow.clear()
    # Tiny cap so the tests need only a handful of files.  The handlers import
    # the constant by name, so patch every module that holds a copy.
    for mod in (base, rename_handler):
        monkeypatch.setattr(mod, "MAX_DIR_EXPANSION", 3)
    yield
    watcher._pending.clear()
    watcher._pending_overflow.clear()


def _make(cls, root):
    h = cls("w1", None, [], {}, str(root))
    assert h.index.ready.wait(5)
    return h


def _files(folder, n):
    folder.mkdir(parents=True, exist_ok=True)
    for i in range(n):
        (folder / f"f{i}.txt").write_text("x")


def test_new_folder_over_cap_flags_full_scan(tmp_path):
    h = _make(AddEventHandler, tmp_path)
    _files(tmp_path / "big", 6)
    h._expand_added_directory(str(tmp_path / "big"))
    assert len(watcher._pending["w1"]) == 3          # capped ...
    assert "w1" in watcher._pending_overflow         # ... so the scan must be full
    h.close()


def test_new_folder_under_cap_does_not_flag(tmp_path):
    h = _make(AddEventHandler, tmp_path)
    _files(tmp_path / "small", 3)                    # exactly the cap: nothing lost
    h._expand_added_directory(str(tmp_path / "small"))
    assert len(watcher._pending["w1"]) == 3
    assert "w1" not in watcher._pending_overflow
    h.close()


def test_failed_expansion_flags_full_scan(tmp_path, monkeypatch):
    h = _make(AddEventHandler, tmp_path)
    _files(tmp_path / "d", 2)

    def boom(_p):
        raise RuntimeError("disk error")
    monkeypatch.setattr(h, "_expand_added_directory", boom)
    h._safe_expand(str(tmp_path / "d"))              # must not raise
    assert "w1" in watcher._pending_overflow
    h.close()


def test_moved_folder_over_cap_flags_full_scan(tmp_path):
    h = _make(RenameEventHandler, tmp_path)
    src, dest = tmp_path / "old", tmp_path / "new"
    _files(dest, 6)                                  # already at the new name
    ev = types.SimpleNamespace(is_directory=True, src_path=str(src),
                               dest_path=str(dest))
    h.handle(ev)
    assert len(watcher._pending["w1"]) == 3
    assert "w1" in watcher._pending_overflow
    h.close()


def test_deleted_folder_over_cap_flags_full_scan(tmp_path):
    h = _make(DeleteEventHandler, tmp_path)
    folder = tmp_path / "gone"
    for i in range(6):
        h.index.add(str(folder / f"f{i}.txt"))       # known files, folder is gone
    ev = types.SimpleNamespace(is_directory=True, src_path=str(folder))
    h.handle(ev)
    assert len(watcher._pending["w1"]) == 3
    assert "w1" in watcher._pending_overflow
    h.close()


def test_closed_handler_does_not_flag_a_stopped_watch(tmp_path):
    """stop() clears the flag together with the queue; a late event of the old
    handler must not set it again for a watch that no longer exists."""
    h = _make(DeleteEventHandler, tmp_path)
    h.index.ready.clear()                            # index "still building"
    h.close()
    h._flag_ambiguous_drop(str(tmp_path / "Reports"))
    assert "w1" not in watcher._pending_overflow
    h._flag_queue_incomplete("test")
    assert "w1" not in watcher._pending_overflow
