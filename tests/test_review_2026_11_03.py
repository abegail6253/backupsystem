"""Regression tests for the 2026-11-03 review (handlers)."""
import os
import sys
from pathlib import Path
from unittest import mock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

from handlers.base import FileIndex, is_dest_watch_id
from handlers.rename_handler import RenameEventHandler


def test_dest_watch_id_detection_is_consistent():
    assert is_dest_watch_id("w1__dest")
    assert is_dest_watch_id("w1__dest__unc_poll")
    assert not is_dest_watch_id("w1")


def test_folder_move_drops_stale_index_entries(tmp_path):
    src = tmp_path / "A"
    dest = tmp_path / "B"
    dest.mkdir()
    (dest / "keep.txt").write_text("x")
    idx = FileIndex()
    idx.add(str(src / "keep.txt"))
    idx.add(str(src / "gone.txt"))      # not present at the destination
    h = RenameEventHandler("w", None, [], {}, root=str(tmp_path), index=idx)
    ev = mock.Mock(is_directory=True, src_path=str(src), dest_path=str(dest))
    with mock.patch.object(RenameEventHandler, "_record", return_value=None):
        h.handle(ev)
    assert not idx.has_under(str(src))
