"""Regression tests (2026-11-16 review) for handlers/base.py.

1. Deleting the WATCHED folder itself recorded nothing when the folder's own
   name matched an exclude rule, or when an include-only rule ("!*.docx") was
   active: the root was judged as an excluded folder with no path components.
2. FileIndex: a folder that was deleted, re-created and deleted AGAIN while the
   background index build was still running let a stale directory listing put
   its files back into the index (the "revived" exemption outlived the second
   removal).
"""
import os
import shutil
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402
from handlers.base import BaseEventHandler, FileIndex  # noqa: E402
from handlers.delete_handler import DeleteEventHandler  # noqa: E402


@pytest.fixture
def clean_watcher(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)
    return watcher


def _delete_root_rows(root, patterns):
    got = []
    h = DeleteEventHandler("w1", lambda wid, e: got.append(e), patterns, None,
                           root=str(root))
    assert h.index.ready.wait(5)
    shutil.rmtree(root)
    h.handle(SimpleNamespace(is_directory=True, src_path=str(root)))
    return h, sorted((e["type"], os.path.relpath(e["path"], root)) for e in got)


def test_watch_root_is_never_an_excluded_folder(tmp_path):
    root = tmp_path / "logs"
    root.mkdir()
    h = BaseEventHandler("w1", None, ["logs"], None, root=str(root))
    assert not h._is_excluded(str(root), is_dir=True)
    # ... while everything below it still follows the rules
    assert h._is_excluded(str(root / "logs"), is_dir=True)
    assert not h._is_excluded(str(root / "a.txt"))


def test_deleting_watched_folder_named_like_an_exclude_rule(tmp_path, clean_watcher):
    root = tmp_path / "logs"
    (root / "sub").mkdir(parents=True)
    (root / "sub" / "a.txt").write_text("x")
    (root / "b.txt").write_text("x")
    _h, rows = _delete_root_rows(root, ["logs"])
    assert rows == [("deleted", "b.txt"), ("deleted", os.path.join("sub", "a.txt"))]


def test_deleting_watched_folder_with_include_only_rule(tmp_path, clean_watcher):
    root = tmp_path / "docs"
    root.mkdir()
    (root / "a.docx").write_text("x")
    (root / "note.txt").write_text("x")
    _h, rows = _delete_root_rows(root, ["!*.docx"])
    assert rows == [("deleted", "a.docx")]


def test_index_revived_files_forgotten_by_second_folder_removal(tmp_path):
    idx = FileIndex()                       # build still running (not ready)
    d = os.path.normpath(str(tmp_path / "dir"))
    f = os.path.join(d, "a.txt")
    idx.remove_under(d)                     # folder deleted
    idx.add(f)                              # re-created by an event
    idx.remove_under(d)                     # deleted again
    assert not idx.contains(f)
    # a stale listing from the walk must not bring the file back
    assert idx.add_from_walk(f) is False
    assert not idx.contains(f)


def test_index_revived_file_outside_removed_folder_is_kept(tmp_path):
    idx = FileIndex()
    d1 = os.path.normpath(str(tmp_path / "d1"))
    d2 = os.path.normpath(str(tmp_path / "d2"))
    f1, f2 = os.path.join(d1, "a.txt"), os.path.join(d2, "b.txt")
    idx.remove_under(d1)
    idx.remove_under(d2)
    idx.add(f1)
    idx.add(f2)
    idx.remove_under(d1)                    # only d1 goes away again
    assert not idx.contains(f1)
    assert idx.add_from_walk(f2) is True    # d2's revived file is still exempt
