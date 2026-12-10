"""Regression tests for two handler bugs found in the 2026-11-03 review.

1. A case-only folder rename (Docs -> docs) emptied the known-file index on
   case-insensitive systems (Windows), because the cleanup of the "old" folder
   name removed the entries that had just been re-added under the new name.
2. A deleted folder recorded as ONE row (index not ready) was judged as a
   *file* by the include-only rules, so ``!*.docx`` dropped the row and the
   deletion was invisible to the changed-files fast path.
"""
import os
import types

import pytest

import watcher
from handlers import base, rename_handler
from handlers.delete_handler import DeleteEventHandler
from handlers.rename_handler import RenameEventHandler


@pytest.fixture(autouse=True)
def _clean_pending():
    watcher._pending.clear()
    yield
    watcher._pending.clear()


@pytest.fixture
def case_insensitive_keys(monkeypatch):
    """Make index keys case-insensitive, as os.path.normcase does on Windows."""
    key = lambda p: os.path.normpath(p).lower()          # noqa: E731
    monkeypatch.setattr(base, "_index_key", key)
    monkeypatch.setattr(rename_handler, "_index_key", key)


def test_case_only_folder_rename_keeps_index(tmp_path, case_insensitive_keys):
    root = tmp_path / "w"
    (root / "docs" / "sub").mkdir(parents=True)
    (root / "docs" / "a.txt").write_text("a")
    (root / "docs" / "sub" / "b.txt").write_text("b")
    h = RenameEventHandler("w1", None, [], {}, str(root))
    try:
        assert h.index.ready.wait(5)
        assert len(h.index) == 2
        h.handle(types.SimpleNamespace(is_directory=True,
                                       src_path=str(root / "Docs"),
                                       dest_path=str(root / "docs")))
        assert len(h.index) == 2, "index was emptied by the case-only rename"
        assert h.index.has_under(str(root / "docs"))
    finally:
        h.close()


def test_normal_folder_rename_still_drops_old_paths(tmp_path):
    root = tmp_path / "w"
    (root / "A").mkdir(parents=True)
    (root / "A" / "a.txt").write_text("a")
    h = RenameEventHandler("w1", None, [], {}, str(root))
    try:
        assert h.index.ready.wait(5)
        os.rename(root / "A", root / "B")
        h.handle(types.SimpleNamespace(is_directory=True,
                                       src_path=str(root / "A"),
                                       dest_path=str(root / "B")))
        assert [os.path.basename(p) for p in h.index.under(str(root / "B"))] == ["a.txt"]
        assert not h.index.has_under(str(root / "A"))
    finally:
        h.close()


@pytest.mark.parametrize("rules", [["!*.docx"], ["*.tmp"], []])
def test_deleted_folder_row_recorded_when_index_not_ready(tmp_path, rules):
    root = tmp_path / "w"
    root.mkdir()
    h = DeleteEventHandler("w1", None, rules, {}, str(root))
    try:
        h.index.ready.clear()           # index still being built (e.g. backup running)
        h.index.complete = False
        h.handle(types.SimpleNamespace(is_directory=True,
                                       src_path=str(root / "Projects")))
        rows = watcher._pending.get("w1", [])
        assert [(r["type"], os.path.basename(r["path"])) for r in rows] == \
            [("deleted", "Projects")]
    finally:
        h.close()


def test_file_rows_still_use_file_rules_for_include_only(tmp_path):
    """is_dir defaults to False: a non-matching FILE is still excluded."""
    root = tmp_path / "w"
    root.mkdir()
    h = DeleteEventHandler("w1", None, ["!*.docx"], {}, str(root))
    try:
        assert h._record("deleted", str(root / "x.txt")) is None
        assert h._record("deleted", str(root / "x.docx")) is not None
    finally:
        h.close()


@pytest.mark.skipif(os.name != "nt", reason="case-insensitive file system only")
def test_case_only_folder_rename_on_real_windows_fs(tmp_path):
    """Same as above but with the real file system and the real index keys."""
    root = tmp_path / "w"
    (root / "Docs").mkdir(parents=True)
    (root / "Docs" / "a.txt").write_text("a")
    h = RenameEventHandler("w1", None, [], {}, str(root))
    try:
        assert h.index.ready.wait(5)
        os.rename(root / "Docs", root / "docs")
        h.handle(types.SimpleNamespace(is_directory=True,
                                       src_path=str(root / "Docs"),
                                       dest_path=str(root / "docs")))
        assert len(h.index) == 1
    finally:
        h.close()
