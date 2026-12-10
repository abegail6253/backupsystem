"""A file removed by an event while the index walk runs must not be re-added."""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

from handlers.base import FileIndex  # noqa: E402


def test_file_discarded_during_build_is_not_readded(tmp_path):
    idx = FileIndex()
    f = str(tmp_path / "a.txt")
    idx.discard(f)                      # delete event after the walk listed it
    assert idx.add_from_walk(f) is False
    assert not idx.contains(f)


def test_event_add_after_delete_during_build_is_kept(tmp_path):
    idx = FileIndex()
    f = str(tmp_path / "a.txt")
    idx.discard(f)
    idx.add(f)                          # re-created by an event
    assert idx.contains(f)
    assert idx.add_from_walk(f) is True


def test_folder_removed_during_build_blocks_walk_below_it(tmp_path):
    idx = FileIndex()
    d = str(tmp_path / "X")
    idx.remove_under(d)
    assert idx.add_from_walk(str(tmp_path / "X" / "b.txt")) is False
    assert idx.add_from_walk(str(tmp_path / "Xother.txt")) is True
    idx.add(str(tmp_path / "X" / "new.txt"))        # revived by an event
    assert idx.add_from_walk(str(tmp_path / "X" / "new.txt")) is True


def test_removals_are_forgotten_once_ready(tmp_path):
    idx = FileIndex()
    f = str(tmp_path / "a.txt")
    idx.discard(f)
    idx.remove_under(str(tmp_path / "X"))
    idx.mark_ready()
    assert not (idx._tombstones or idx._tomb_prefixes or idx._revived)
    idx.discard(str(tmp_path / "b.txt"))            # after the build: no memory
    assert not idx._tombstones


def test_folder_delete_after_racing_walk_reports_each_file_once(tmp_path):
    import os
    from types import SimpleNamespace
    import watcher
    from handlers.delete_handler import DeleteEventHandler
    watcher._pending = {}
    watcher._history_persist_suppressor = None
    watcher.config_manager = None
    d = tmp_path / "X"
    d.mkdir()
    (d / "a.txt").write_text("1")
    (d / "b.txt").write_text("2")
    got = []
    h = DeleteEventHandler("w", lambda w, e: got.append(e), [], None, root=str(tmp_path))
    assert h.index.ready.wait(5)
    # Simulate the race: a.txt was deleted (event) but the walk re-adds it.
    h.index = FileIndex()
    h.index.discard(str(d / "a.txt"))
    h.index.add_from_walk(str(d / "a.txt"))
    h.index.add_from_walk(str(d / "b.txt"))
    h.index.mark_ready()
    assert [os.path.basename(p) for p in h.index.under(str(d))] == ["b.txt"]
