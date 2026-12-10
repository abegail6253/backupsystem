"""A folder delete dropped while the file index is not ready must force a full scan."""
import types

import pytest

import watcher
from handlers.delete_handler import DeleteEventHandler


@pytest.fixture(autouse=True)
def _clean():
    watcher._pending.clear()
    watcher._pending_overflow.clear()
    yield
    watcher._pending.clear()
    watcher._pending_overflow.clear()


def _handler(root, patterns, ready):
    h = DeleteEventHandler("w1", None, patterns, {}, str(root))
    assert h.index.ready.wait(5)
    if not ready:
        h.index.ready.clear()          # simulate "still being built"
    return h


def _ev(path):
    # Windows reports a removed folder as a FILE deletion
    return types.SimpleNamespace(is_directory=False, src_path=str(path))


def test_dropped_delete_while_index_not_ready_flags_full_scan(tmp_path):
    h = _handler(tmp_path, ["!*.docx"], ready=False)
    h.handle(_ev(tmp_path / "Reports"))
    assert "w1" in watcher._pending_overflow
    h.close()


def test_no_flag_once_the_index_is_ready(tmp_path):
    h = _handler(tmp_path, ["!*.docx"], ready=True)
    h.handle(_ev(tmp_path / "Reports"))
    assert "w1" not in watcher._pending_overflow
    h.close()


def test_no_flag_for_a_normal_recorded_delete(tmp_path):
    h = _handler(tmp_path, ["!*.docx"], ready=False)
    h.handle(_ev(tmp_path / "a.docx"))
    assert "w1" not in watcher._pending_overflow
    assert [e["path"] for e in watcher._pending["w1"]] == [str(tmp_path / "a.docx")]
    h.close()


def test_no_flag_when_the_path_is_excluded_for_good(tmp_path):
    h = _handler(tmp_path, ["node_modules"], ready=False)
    h.handle(_ev(tmp_path / "node_modules"))   # excluded as file AND as folder
    assert "w1" not in watcher._pending_overflow
    h.close()
