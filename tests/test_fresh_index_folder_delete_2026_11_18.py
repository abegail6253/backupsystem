"""A folder delete the index knows nothing about, right after the index was built.

If a folder is removed before the background walk lists it, its files existed at
the last backup but are unknown to the index, so the delete expands to no rows
and the incremental backup keeps them.  Rows must not be invented; instead the
queue is flagged so the next backup scans everything.  A folder deleted long
after the index was built (or one whose files are known) behaves as before.
"""
import time
import types

import pytest

import watcher
from handlers.delete_handler import DeleteEventHandler

WID = "w_fresh"


@pytest.fixture(autouse=True)
def _clean():
    watcher._pending.clear()
    watcher._pending_overflow.discard(WID)
    yield
    watcher._pending.clear()
    watcher._pending_overflow.discard(WID)


def _ev(path):
    return types.SimpleNamespace(is_directory=True, src_path=str(path), dest_path="")


def _handler(root):
    h = DeleteEventHandler(WID, None, [], {}, str(root))
    assert h.index.ready.wait(5)
    return h


def test_unknown_folder_delete_right_after_index_ready_forces_full_scan(tmp_path):
    root = tmp_path / "w"
    (root / "gone").mkdir(parents=True)
    h = _handler(root)
    try:
        (root / "gone").rmdir()
        h.handle(_ev(root / "gone"))
        assert WID in watcher._pending_overflow
        assert watcher._pending.get(WID, []) == []      # no invented rows
    finally:
        h.close()


def test_unknown_folder_delete_long_after_index_ready_is_not_flagged(tmp_path):
    root = tmp_path / "w"
    (root / "gone").mkdir(parents=True)
    h = _handler(root)
    try:
        h.index.ready_at = time.monotonic() - 3600
        (root / "gone").rmdir()
        h.handle(_ev(root / "gone"))
        assert WID not in watcher._pending_overflow
    finally:
        h.close()


def test_folder_with_known_files_is_expanded_without_flag(tmp_path):
    root = tmp_path / "w"
    (root / "d").mkdir(parents=True)
    (root / "d" / "a.txt").write_text("x")
    h = _handler(root)
    try:
        assert h.index.has_under(str(root / "d"))
        (root / "d" / "a.txt").unlink()
        (root / "d").rmdir()
        h.handle(_ev(root / "d"))
        assert [e["type"] for e in watcher._pending[WID]] == ["deleted"]
        assert WID not in watcher._pending_overflow
    finally:
        h.close()


def test_index_records_when_it_became_ready(tmp_path):
    root = tmp_path / "w"
    root.mkdir()
    h = _handler(root)
    try:
        assert h.index.ready_at is not None
        assert h.index.freshly_ready()
        assert not h.index.freshly_ready(within=0)
    finally:
        h.close()
