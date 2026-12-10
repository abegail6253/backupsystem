"""Regression tests: a folder-move "claim" must not swallow a later, genuine event.

``RenameEventHandler`` walks a moved folder and *claims* the OLD path of every
item it recorded, so that watchdog's own per-item (synthetic) moved events for
the same move are not recorded a second time.  A claim was matched on the old
path alone and lived for 60 seconds, so after ``A`` -> ``B`` a file that was
re-created under ``A`` and then renamed (or a folder that was re-created at an
old sub-folder path and then moved) within that minute had the same old path as
a claimed item and was dropped as a "duplicate": the change never reached the
pending queue and the incremental backup missed it.

The claim now remembers where the item went; an event is only treated as
already covered when its destination is that same place.
"""
import os
import types

import pytest

import watcher
from handlers.rename_handler import RenameEventHandler


@pytest.fixture(autouse=True)
def _clean_pending():
    watcher._pending.clear()
    yield
    watcher._pending.clear()


def _ev(src, dest, is_dir):
    return types.SimpleNamespace(is_directory=is_dir, src_path=str(src),
                                 dest_path=str(dest))


def _handler(root, got):
    h = RenameEventHandler("w1", lambda wid, e: got.append(e), [], {}, str(root))
    assert h.index.ready.wait(5)
    return h


def _rows(got, root):
    return sorted((e["type"], os.path.relpath(e["path"], str(root)),
                   os.path.relpath(e["dest"], str(root)) if e.get("dest") else None)
                  for e in got)


def _moved_tree(tmp_path):
    root = tmp_path / "w"
    (root / "A" / "sub").mkdir(parents=True)
    (root / "A" / "f.txt").write_text("x")
    (root / "A" / "sub" / "g.txt").write_text("x")
    return root


def test_watchdogs_own_per_item_events_are_still_swallowed(tmp_path):
    root = _moved_tree(tmp_path)
    got = []
    h = _handler(root, got)
    try:
        os.rename(root / "A", root / "B")
        h.handle(_ev(root / "A", root / "B", True))
        assert len(got) == 2                      # f.txt and sub/g.txt
        # watchdog's synthetic events for the same move: silent
        h.handle(_ev(root / "A" / "sub", root / "B" / "sub", True))
        h.handle(_ev(root / "A" / "f.txt", root / "B" / "f.txt", False))
        h.handle(_ev(root / "A" / "sub" / "g.txt", root / "B" / "sub" / "g.txt", False))
        assert len(got) == 2
    finally:
        h.close()


def test_file_recreated_at_old_path_and_renamed_is_recorded(tmp_path):
    root = _moved_tree(tmp_path)
    got = []
    h = _handler(root, got)
    try:
        os.rename(root / "A", root / "B")
        h.handle(_ev(root / "A", root / "B", True))
        got.clear()
        # the user re-creates A/f.txt and renames it a moment later
        (root / "A").mkdir()
        (root / "A" / "f.txt").write_text("new")
        os.rename(root / "A" / "f.txt", root / "A" / "f2.txt")
        h.handle(_ev(root / "A" / "f.txt", root / "A" / "f2.txt", False))
        assert _rows(got, root) == [("renamed", os.path.join("A", "f.txt"),
                                     os.path.join("A", "f2.txt"))]
    finally:
        h.close()


def test_folder_recreated_at_old_subfolder_path_and_moved_is_recorded(tmp_path):
    root = _moved_tree(tmp_path)
    got = []
    h = _handler(root, got)
    try:
        os.rename(root / "A", root / "B")
        h.handle(_ev(root / "A", root / "B", True))
        got.clear()
        # A/sub comes back with a file and is moved elsewhere
        (root / "A" / "sub").mkdir(parents=True)
        (root / "A" / "sub" / "h.txt").write_text("new")
        os.rename(root / "A" / "sub", root / "C")
        h.handle(_ev(root / "A" / "sub", root / "C", True))
        assert _rows(got, root) == [("renamed", os.path.join("A", "sub", "h.txt"),
                                     os.path.join("C", "h.txt"))]
    finally:
        h.close()


def test_claim_without_a_destination_still_matches_on_the_old_path(tmp_path):
    """Bare old paths (no new path known) keep the previous behaviour."""
    root = tmp_path / "w"
    root.mkdir()
    got = []
    h = _handler(root, got)
    try:
        h._claim([str(root / "a" / "b")])
        assert h._take_claim(str(root / "a" / "b"), str(root / "z"))
        assert not h._take_claim(str(root / "a" / "b"), str(root / "z"))   # once only
    finally:
        h.close()


def test_mismatched_destination_does_not_consume_the_claim(tmp_path):
    root = tmp_path / "w"
    root.mkdir()
    got = []
    h = _handler(root, got)
    try:
        h._claim([(str(root / "a" / "f"), str(root / "b" / "f"))])
        assert not h._take_claim(str(root / "a" / "f"), str(root / "elsewhere"))
        # the claim is still there for the event it really belongs to
        assert h._take_claim(str(root / "a" / "f"), str(root / "b" / "f"))
    finally:
        h.close()
