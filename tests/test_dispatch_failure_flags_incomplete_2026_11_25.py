"""A handler that raises must not silently lose the change.

``_Handler._dispatch`` keeps the watchdog observer alive when a handler raises,
but the event is then NOT in the pending queue.  The changed-files fast path is
built only from that queue, so the file would never be backed up (until the
periodic full scan).  Every other place that loses rows flags the queue as
incomplete; ``_dispatch`` and ``AddEventHandler._safe_expand`` now do too, and
both also mark the known-file index incomplete.
"""
import sys
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402

pytestmark = pytest.mark.skipif(not watcher.WATCHDOG_AVAILABLE,
                                reason="watchdog not installed")


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_pending_overflow", set())
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)
    monkeypatch.setattr(watcher, "_defer_history_to_app", True)


def _boom(*_a, **_k):
    raise RuntimeError("boom")


def _handler(root):
    h = watcher._Handler("w", None, [], None, root=str(root))
    assert h._add_handler.index.ready.wait(5)
    return h


@pytest.mark.parametrize("attr,method,event", [
    ("_mod_handler", "on_modified", NS(is_directory=False, event_type="modified")),
    ("_add_handler", "on_created", NS(is_directory=False, event_type="created")),
    ("_del_handler", "on_deleted", NS(is_directory=False, event_type="deleted")),
])
def test_failed_handler_flags_queue_and_index_incomplete(tmp_path, attr, method, event):
    h = _handler(tmp_path)
    try:
        getattr(h, attr)._record = _boom
        event.src_path = str(tmp_path / "f.txt")
        getattr(h, method)(event)          # must not raise
        assert "w" in watcher._pending_overflow
        assert h._add_handler.index.complete is False
    finally:
        h.close()


def test_failed_rename_handler_flags_incomplete(tmp_path):
    h = _handler(tmp_path)
    try:
        h._ren_handler._record = _boom
        h.on_moved(NS(is_directory=False, event_type="moved",
                      src_path=str(tmp_path / "a.txt"),
                      dest_path=str(tmp_path / "b.txt")))
        assert "w" in watcher._pending_overflow
    finally:
        h.close()


def test_successful_event_does_not_flag(tmp_path):
    h = _handler(tmp_path)
    try:
        f = tmp_path / "ok.txt"
        f.write_text("x")
        h.on_modified(NS(is_directory=False, event_type="modified", src_path=str(f)))
        assert "w" not in watcher._pending_overflow
        assert h._add_handler.index.complete is True
    finally:
        h.close()


def test_closed_handler_does_not_flag_after_stop(tmp_path):
    """stop() cleared the flag with the queue; a late failure must not re-set it."""
    h = _handler(tmp_path)
    h._mod_handler._record = _boom
    h.close()
    h.on_modified(NS(is_directory=False, event_type="modified",
                     src_path=str(tmp_path / "f.txt")))
    assert "w" not in watcher._pending_overflow


def test_failed_folder_expansion_marks_index_incomplete(tmp_path):
    h = _handler(tmp_path)
    try:
        add = h._add_handler
        (tmp_path / "A").mkdir()
        (tmp_path / "A" / "x.txt").write_text("1")
        add._expand_added_directory = _boom
        add._safe_expand(str(tmp_path / "A"))
        assert "w" in watcher._pending_overflow
        assert add.index.complete is False
    finally:
        h.close()
