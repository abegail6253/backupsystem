"""Source watcher skips the folders the backup skips (.backupsys_meta, stale output folders)."""
import os
import re
import logging

import pytest

import backup_engine as be
from handlers import base
from handlers.base import BaseEventHandler, is_app_owned, is_dest_watch_id


def test_is_app_owned_rules():
    assert is_app_owned((".backupsys_meta",), True)
    assert is_app_owned(("a", "b", ".backupsys_meta", "x.json"))
    assert is_app_owned(("20261028_082739_074180__proj", "f.txt"))
    assert is_app_owned(("20261028_082739__proj",), True)
    assert not is_app_owned(("20261028_082739__proj",), False)    # a plain file
    assert not is_app_owned(("sub", "20261028_082739", "f.txt"))  # only directly in the root
    assert not is_app_owned(("docs", "f.txt"))
    assert not is_app_owned(())


def test_user_folders_that_merely_start_with_a_date_are_not_app_owned():
    # Not backup output (no "__<name>" tail): they are the user's data.
    for name in ("20240315_142530_Photos", "20240315_142530 trip", "20240315_142530"):
        assert not is_app_owned((name,), True), name
        assert not is_app_owned((name, "f.txt")), name
    # run_backup's real formats, with and without microseconds
    assert is_app_owned(("20261028_082739_074180__proj",), True)
    assert is_app_owned(("20261028_082739__proj",), True)


def test_constants_agree_with_engine():
    src = open(be.__file__, encoding="utf-8-sig").read()
    assert base.APP_META_DIR in src
    # one shared rule object: the engine imports it instead of keeping a copy
    assert "from handlers.base import STALE_BACKUP_DIR_RE" in src
    assert not re.search(r're\.compile\(r"\^\\d\{8\}_\\d\{6\}"\)', src)


def test_source_index_keeps_user_folder_named_like_a_date(tmp_path):
    (tmp_path / "20240315_142530_Photos").mkdir()
    (tmp_path / "20240315_142530_Photos" / "a.jpg").write_bytes(b"1")
    h = BaseEventHandler("w1", None, [], None, root=str(tmp_path))
    assert h.index.ready.wait(5)
    assert len(h.index) == 1
    h.close()


def test_dest_watch_id():
    assert is_dest_watch_id("w1__dest") and not is_dest_watch_id("w1")


def _tree(root):
    for d in (".backupsys_meta", "20261028_082739__x", "real", "real/.backupsys_meta"):
        (root / d).mkdir(parents=True, exist_ok=True)
    for f in ("keep.txt", "real/a.txt", ".backupsys_meta/m.json",
              "20261028_082739__x/old.txt", "real/.backupsys_meta/n.json"):
        (root / f).write_bytes(b"1")


def test_source_index_skips_app_folders_and_logs_it(tmp_path, caplog):
    _tree(tmp_path)
    with caplog.at_level(logging.INFO):
        h = BaseEventHandler("w1", None, [], None, root=str(tmp_path))
        assert h.index.ready.wait(5)
    got = sorted(os.path.relpath(p, tmp_path) for p in h.index.under(str(tmp_path)))
    assert got == sorted(["keep.txt", os.path.join("real", "a.txt")])
    assert any("left out" in r.getMessage() and "BackupSys folder" in r.getMessage()
               for r in caplog.records)
    assert h._is_excluded(str(tmp_path / ".backupsys_meta" / "m.json"))
    h.close()


def test_dest_index_keeps_app_folders(tmp_path):
    _tree(tmp_path)
    h = BaseEventHandler("w1__dest", None, [], None, root=str(tmp_path))
    assert h.index.ready.wait(5)
    assert len(h.index) == 5
    h.close()


def test_rule_exclusions_are_counted_separately(tmp_path, caplog):
    _tree(tmp_path)
    (tmp_path / "skip").mkdir()
    (tmp_path / "skip" / "s.txt").write_bytes(b"1")
    with caplog.at_level(logging.INFO):
        h = BaseEventHandler("w1", None, ["skip"], None, root=str(tmp_path))
        assert h.index.ready.wait(5)
    assert any("by exclusion rules" in r.getMessage() for r in caplog.records)
    h.close()
