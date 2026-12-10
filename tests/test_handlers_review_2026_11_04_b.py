"""Regression tests for lost folder-move changes found in the 2026-11-04 review (b).

A folder move is reported as ONE event.  ``RenameEventHandler`` handled it by
walking the destination, but

1. when the destination was already gone by the time the event was handled
   (renamed again, moved out of the watched tree, deleted) it returned without
   recording anything, so the files under the OLD name were never reported as
   gone: the later event only knows the intermediate name, and the incremental
   backup kept the files; and
2. files the index still listed under the OLD name after a complete walk (they
   vanished while the walk ran, or sit in a sub-folder / match a rule that
   excludes them only at the new location) were dropped from the index without
   being reported.
"""
import os
import types

import pytest

import watcher
from handlers import base, rename_handler
from handlers.rename_handler import RenameEventHandler


@pytest.fixture(autouse=True)
def _clean_pending():
    watcher._pending.clear()
    yield
    watcher._pending.clear()


def _move_event(src, dest):
    return types.SimpleNamespace(is_directory=True, src_path=str(src),
                                 dest_path=str(dest))


def _handler(root, patterns=None, got=None):
    cb = (lambda wid, e: got.append(e)) if got is not None else None
    h = RenameEventHandler("w1", cb, patterns or [], {}, str(root))
    assert h.index.ready.wait(5)
    return h


def _tree(root, *files):
    for rel in files:
        p = root / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_text("x")


def _rows(got, root):
    return sorted((e["type"], os.path.relpath(e["path"], str(root))) for e in got)


# ── 1. destination already gone ──────────────────────────────────────────────

@pytest.mark.parametrize("what", ["deleted", "moved_out"])
def test_folder_move_whose_destination_vanished_reports_old_files_deleted(tmp_path, what):
    root = tmp_path / "w"
    _tree(root, "a/x.txt", "a/b/y.txt")
    got = []
    h = _handler(root, got=got)
    try:
        # The folder was renamed a -> z and then z vanished before we looked.
        if what == "moved_out":
            os.rename(root / "a", tmp_path / "outside")
        else:
            import shutil
            shutil.rmtree(root / "a")
        h.handle(_move_event(root / "a", root / "z"))
        assert _rows(got, root) == [("deleted", os.path.join("a", "b", "y.txt")),
                              ("deleted", os.path.join("a", "x.txt"))]
        assert len(h.index) == 0
        queued = {(e["type"], os.path.relpath(e["path"], root))
                  for e in watcher._pending["w1"]}
        assert ("deleted", os.path.join("a", "x.txt")) in queued
    finally:
        h.close()


def test_vanished_destination_with_unknown_index_records_the_folder_itself(tmp_path):
    root = tmp_path / "w"
    root.mkdir()
    got = []
    h = _handler(root, got=got)
    try:
        h.index.complete = False        # e.g. the index build hit its cap
        h.handle(_move_event(root / "a", root / "z"))
        assert _rows(got, root) == [("deleted", "a")]
    finally:
        h.close()


def test_vanished_destination_of_excluded_folder_records_nothing(tmp_path):
    root = tmp_path / "w"
    root.mkdir()
    got = []
    h = _handler(root, ["cache"], got)
    try:
        h.handle(_move_event(root / "cache", root / "z"))
        assert got == []
    finally:
        h.close()


def test_claimed_subfolder_event_is_not_recorded_again(tmp_path):
    """A sub-folder event the parent walk already covered stays silent even
    when its destination does not exist."""
    root = tmp_path / "w"
    root.mkdir()
    got = []
    h = _handler(root, got=got)
    try:
        h.index.complete = False
        h._claim([str(root / "a" / "b")])
        h.handle(_move_event(root / "a" / "b", root / "z" / "b"))
        assert got == []
    finally:
        h.close()


# ── 2. files left under the old name after a complete walk ───────────────────

def test_files_that_vanish_during_the_walk_are_reported_under_the_old_name(tmp_path):
    root = tmp_path / "w"
    _tree(root, "a/x.txt", "a/y.txt")
    got = []
    h = _handler(root, got=got)
    try:
        assert len(h.index) == 2
        os.rename(root / "a", root / "z")
        os.remove(root / "z" / "y.txt")         # gone before the walk gets there
        h.handle(_move_event(root / "a", root / "z"))
        assert _rows(got, root) == [("deleted", os.path.join("a", "y.txt")),
                              ("renamed", os.path.join("a", "x.txt"))]
        assert len(h.index) == 1
        assert h.index.contains(str(root / "z" / "x.txt"))
    finally:
        h.close()


def test_subfolder_excluded_only_at_the_new_location_is_reported_deleted(tmp_path):
    root = tmp_path / "w"
    _tree(root, "a/keep.txt", "a/sub/f.txt")
    got = []
    h = _handler(root, ["new/sub"], got)
    try:
        assert len(h.index) == 2
        os.rename(root / "a", root / "new")
        h.handle(_move_event(root / "a", root / "new"))
        assert _rows(got, root) == [("deleted", os.path.join("a", "sub", "f.txt")),
                              ("renamed", os.path.join("a", "keep.txt"))]
        assert len(h.index) == 1
    finally:
        h.close()


def test_normal_folder_move_reports_no_extra_deleted_rows(tmp_path):
    root = tmp_path / "w"
    _tree(root, "a/x.txt", "a/b/y.txt")
    got = []
    h = _handler(root, got=got)
    try:
        os.rename(root / "a", root / "z")
        h.handle(_move_event(root / "a", root / "z"))
        assert {e["type"] for e in got} == {"renamed"}
        assert len(got) == 2
    finally:
        h.close()


def test_case_only_rename_does_not_report_the_new_entries_as_deleted(tmp_path, monkeypatch):
    key = lambda p: os.path.normpath(p).lower()          # noqa: E731
    monkeypatch.setattr(base, "_index_key", key)
    monkeypatch.setattr(rename_handler, "_index_key", key)
    root = tmp_path / "w"
    _tree(root, "docs/a.txt")
    got = []
    h = _handler(root, got=got)
    try:
        h.handle(_move_event(root / "Docs", root / "docs"))
        assert "deleted" not in {e["type"] for e in got}
        assert len(h.index) == 1
    finally:
        h.close()
