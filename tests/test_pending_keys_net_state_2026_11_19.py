"""_pending_keys must describe the NET state of the pending queue.

The destination of a rename that was renamed away again (A -> B -> C) is not
present any more; files of a folder created at B afterwards must be recorded
(and indexed), not skipped as "already recorded".
"""
import os
import sys
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import watcher  # noqa: E402
from handlers import AddEventHandler, RenameEventHandler  # noqa: E402


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_pending_overflow", set())
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)
    monkeypatch.setattr(watcher, "_defer_history_to_app", True)


def _handlers(root):
    add = AddEventHandler("w", None, [], None, root=str(root))
    add.DIR_EXPAND_DELAY = 0
    assert add.index.ready.wait(5)
    ren = RenameEventHandler("w", None, [], None, root=str(root), index=add.index)
    return add, ren


def test_folder_created_at_a_vacated_rename_destination_is_recorded(tmp_path):
    (tmp_path / "src").mkdir()
    (tmp_path / "src" / "x.txt").write_text("1")
    add, ren = _handlers(tmp_path)
    os.rename(tmp_path / "src", tmp_path / "B")
    ren.handle(NS(is_directory=True, src_path=str(tmp_path / "src"), dest_path=str(tmp_path / "B")))
    os.rename(tmp_path / "B", tmp_path / "C")
    ren.handle(NS(is_directory=True, src_path=str(tmp_path / "B"), dest_path=str(tmp_path / "C")))
    (tmp_path / "B").mkdir()
    (tmp_path / "B" / "x.txt").write_text("22")
    add.handle(NS(is_directory=True, src_path=str(tmp_path / "B")))
    rows = [(e["type"], e["path"]) for e in watcher._pending["w"]]
    assert ("added", str(tmp_path / "B" / "x.txt")) in rows
    assert add.index.contains(str(tmp_path / "B" / "x.txt"))


def test_file_already_reported_during_a_slow_copy_is_still_skipped(tmp_path):
    add, _ren = _handlers(tmp_path)
    (tmp_path / "new").mkdir()
    (tmp_path / "new" / "a.txt").write_text("1")
    add.handle(NS(is_directory=False, src_path=str(tmp_path / "new" / "a.txt")))
    add.handle(NS(is_directory=True, src_path=str(tmp_path / "new")))
    assert [e["path"] for e in watcher._pending["w"]].count(str(tmp_path / "new" / "a.txt")) == 1
