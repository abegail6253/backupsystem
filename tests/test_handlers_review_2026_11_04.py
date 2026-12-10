"""Regression tests for three watcher-handler bugs found in the 2026-11-04 review.

1. An exception inside ANY handler escaped into watchdog's dispatcher thread and
   ended it: the watch silently stopped reporting every later event.
   ``watcher._Handler`` now guards every callback.
2. ``AddEventHandler`` started one timer THREAD per created folder before it
   checked the exclusion rules, so an npm install / git checkout inside an
   excluded folder (or a big nested copy) started thousands of threads.  Excluded
   folders get no timer, a folder covered by a pending parent/duplicate is
   coalesced, and a failing ``Timer.start()`` falls back to expanding inline.
3. A non-string entry (``null``, a number) in a hand-edited exclude list made the
   rule matchers raise on every event - which, with 1., killed the observer on
   each restart.
"""
import os
import threading
import time
import types

import pytest

import watcher
from handlers import base
from handlers.add_handler import AddEventHandler


@pytest.fixture(autouse=True)
def _clean_pending():
    watcher._pending.clear()
    yield
    watcher._pending.clear()


def _dir_event(path):
    return types.SimpleNamespace(is_directory=True, src_path=str(path))


def _wait(cond, timeout=10.0):
    end = time.time() + timeout
    while time.time() < end:
        if cond():
            return True
        time.sleep(0.02)
    return False


# ── 1. a failing handler must not kill the observer ─────────────────────────

pytestmark_watchdog = pytest.mark.skipif(
    not watcher.WATCHDOG_AVAILABLE, reason="watchdog not installed")


@pytestmark_watchdog
@pytest.mark.parametrize("cb, attr", [
    ("on_modified", "_mod_handler"), ("on_created", "_add_handler"),
    ("on_deleted", "_del_handler"), ("on_moved", "_ren_handler"),
])
def test_callbacks_swallow_handler_errors(tmp_path, cb, attr):
    h = watcher._Handler("w1", None, [], {}, str(tmp_path), False)
    try:
        def boom(_event):
            raise RuntimeError("unexpected")
        getattr(h, attr).handle = boom
        ev = types.SimpleNamespace(is_directory=False, event_type="x",
                                   src_path=str(tmp_path / "a"), dest_path=str(tmp_path / "b"))
        getattr(h, cb)(ev)          # must not raise
    finally:
        h.close()


@pytestmark_watchdog
def test_observer_keeps_running_after_a_failing_event(tmp_path):
    from watchdog.observers import Observer
    h = watcher._Handler("w1", None, [], {}, str(tmp_path), False)
    h._add_handler.index.ready.wait(5)
    real_record = h._mod_handler._record
    calls = {"n": 0}

    def flaky(*a, **k):
        calls["n"] += 1
        if calls["n"] == 1:
            raise RuntimeError("one bad event")
        return real_record(*a, **k)

    h._mod_handler._record = flaky
    obs = Observer()
    obs.schedule(h, str(tmp_path), recursive=True)
    obs.start()
    try:
        time.sleep(0.3)
        (tmp_path / "one.txt").write_text("1")      # first modified event raises
        assert _wait(lambda: calls["n"] >= 1)
        time.sleep(0.3)
        assert obs.is_alive(), "observer thread died after a handler error"
        (tmp_path / "two.txt").write_text("2")      # later events still arrive
        assert _wait(lambda: any(
            os.path.basename(e["path"]) == "two.txt"
            for e in watcher._pending.get("w1", [])))
    finally:
        obs.stop()
        obs.join(5)
        h.close()


# ── 2. folder-expansion timers ──────────────────────────────────────────────

def test_excluded_folder_gets_no_timer_thread(tmp_path):
    h = AddEventHandler("w1", None, ["node_modules"], {}, str(tmp_path))
    try:
        before = threading.active_count()
        for i in range(300):
            h.handle(_dir_event(tmp_path / "node_modules" / f"pkg{i}"))
        assert not h._timers and not h._scheduled
        assert threading.active_count() <= before + 1   # (index builder may still be exiting)
    finally:
        h.close()


def test_app_owned_folder_gets_no_timer_thread(tmp_path):
    h = AddEventHandler("w1", None, [], {}, str(tmp_path))
    try:
        h.handle(_dir_event(tmp_path / ".backupsys_meta" / "x"))
        assert not h._timers
    finally:
        h.close()


def test_duplicate_and_child_folders_are_coalesced(tmp_path):
    deep = tmp_path / "A" / "B" / "C"
    deep.mkdir(parents=True)
    h = AddEventHandler("w1", None, [], {}, str(tmp_path))
    h.DIR_EXPAND_DELAY = 30            # keep the timers pending
    try:
        for p in (tmp_path / "A", tmp_path / "A", tmp_path / "A" / "B", deep):
            h.handle(_dir_event(p))
        assert len(h._timers) == 1, "only the outermost folder needs a timer"
        h.handle(_dir_event(tmp_path / "Z"))        # unrelated folder still gets one
        assert len(h._timers) == 2
        # a folder whose name merely STARTS with a pending one is not covered by it
        h.handle(_dir_event(tmp_path / "A2"))
        assert len(h._timers) == 3
    finally:
        h.close()
    assert not h._scheduled


def test_nested_copy_still_records_every_file_once(tmp_path):
    expected = set()
    cur = tmp_path / "P"
    for depth in range(6):
        cur = cur / f"d{depth}"
        cur.mkdir(parents=True)
        f = cur / "f.txt"
        f.write_text("x")
        expected.add(os.path.normcase(str(f)))
    got = []
    h = AddEventHandler("w1", lambda w, e: got.append(os.path.normcase(e["path"])),
                        [], {}, str(tmp_path))
    h.DIR_EXPAND_DELAY = 0.05
    try:
        walk = tmp_path / "P"
        h.handle(_dir_event(walk))
        for depth in range(6):
            walk = walk / f"d{depth}"
            h.handle(_dir_event(walk))
        assert _wait(lambda: len(got) >= len(expected))
        time.sleep(0.3)                  # a (wrong) duplicate would arrive now
    finally:
        h.close()
    assert sorted(got) == sorted(expected)


def test_folder_created_after_the_walk_started_gets_its_own_timer(tmp_path):
    (tmp_path / "A" / "late").mkdir(parents=True)
    (tmp_path / "A" / "late" / "x.txt").write_text("x")
    h = AddEventHandler("w1", None, [], {}, str(tmp_path))
    h.DIR_EXPAND_DELAY = 30
    try:
        h.handle(_dir_event(tmp_path / "A"))
        assert len(h._timers) == 1
        # simulate the moment the pending expansion of "A" starts walking
        with h._timers_lock:
            h._scheduled.discard(base._index_key(str(tmp_path / "A")))
        h.handle(_dir_event(tmp_path / "A" / "late"))
        assert len(h._timers) == 2
    finally:
        h.close()


def test_timer_start_failure_expands_inline_instead_of_raising(tmp_path, monkeypatch):
    d = tmp_path / "A"
    d.mkdir()
    (d / "x.txt").write_text("x")
    got = []
    h = AddEventHandler("w1", lambda w, e: got.append(e["path"]), [], {}, str(tmp_path))
    h.DIR_EXPAND_DELAY = 0.05

    def no_thread(self):
        raise RuntimeError("can't start new thread")

    monkeypatch.setattr(threading.Timer, "start", no_thread)
    try:
        h.handle(_dir_event(d))          # must not raise
    finally:
        h.close()
    assert [os.path.basename(p) for p in got] == ["x.txt"]
    assert not h._timers and not h._scheduled


def test_close_clears_scheduled(tmp_path):
    (tmp_path / "A").mkdir()
    h = AddEventHandler("w1", None, [], {}, str(tmp_path))
    h.DIR_EXPAND_DELAY = 30
    h.handle(_dir_event(tmp_path / "A"))
    assert h._scheduled
    h.close()
    assert not h._scheduled


# ── 3. non-string rules must not raise ──────────────────────────────────────

@pytest.mark.parametrize("junk", [None, 123, 1.5, ["x"], {"a": 1}])
def test_matchers_ignore_non_string_rules(junk):
    assert base.include_only_patterns([junk, "!*.docx"]) == ["*.docx"]
    assert base.blacklist_excluded("a.tmp", ("a.tmp",), [junk, "*.tmp"]) is True
    assert base.blacklist_excluded("a.txt", ("a.txt",), [junk, "*.tmp"]) is False


def test_handler_with_junk_rules_still_filters(tmp_path):
    h = base.BaseEventHandler("w1", None, [None, 5, "*.tmp"], {}, str(tmp_path))
    try:
        assert h._is_excluded(str(tmp_path / "a.tmp"))
        assert not h._is_excluded(str(tmp_path / "a.txt"))
    finally:
        h.close()


# ── 4. pending-row labels: added / modified / atomic save ───────────────────
#
# Every write is reported as "created" + "modified"; the later row used to
# replace the earlier one, so a NEW file was queued as "modified".  The queue
# now keeps "added".  Only the queue changes: history and on_change still get
# the original entry (the app dedups those itself), and the backup reads only
# path/dest from the queue.

from types import SimpleNamespace  # noqa: E402
from handlers.rename_handler import RenameEventHandler  # noqa: E402


def _base(tmp_path, rules=None, **kw):
    return base.BaseEventHandler("w1", kw.pop("on_change", None), rules or [], {},
                                 str(tmp_path), **kw)


def _rows():
    return [(e["type"], os.path.basename(e["path"]))
            for e in watcher._pending.get("w1", [])]


def test_new_file_stays_added_after_modified_events(tmp_path):
    h = _base(tmp_path)
    try:
        p = str(tmp_path / "a.txt")
        h._record("added", p)
        h._record("modified", p)
        h._record("modified", p)
        assert _rows() == [("added", "a.txt")]
    finally:
        h.close()


def test_added_row_keeps_latest_size_and_original_object(tmp_path):
    h = _base(tmp_path)
    try:
        p = tmp_path / "a.txt"
        p.write_text("1")
        first = h._record("added", str(p))
        p.write_text("12345")
        h._record("modified", str(p))
        (row,) = watcher._pending["w1"]
        assert row is first                  # same object the app already holds
        assert row["size"] == 5
    finally:
        h.close()


def test_history_and_on_change_still_receive_the_modified_entry(tmp_path):
    seen = []
    h = _base(tmp_path, on_change=lambda wid, e: seen.append(e["type"]))
    try:
        p = str(tmp_path / "a.txt")
        h._record("added", p)
        entry = h._record("modified", p)
        assert entry["type"] == "modified"
        assert seen == ["added", "modified"]
    finally:
        h.close()


def test_modified_of_existing_file_stays_modified(tmp_path):
    h = _base(tmp_path)
    try:
        p = str(tmp_path / "a.txt")
        h._record("modified", p)
        h._record("modified", p)
        assert _rows() == [("modified", "a.txt")]
    finally:
        h.close()


def test_deleted_then_recreated_is_queued_as_modified(tmp_path):
    seen = []
    h = _base(tmp_path, on_change=lambda wid, e: seen.append(e["type"]))
    try:
        p = str(tmp_path / "a.txt")
        h._record("deleted", p)
        entry = h._record("added", p)
        assert entry["type"] == "added" and seen[-1] == "added"   # history keeps the action
        assert _rows() == [("modified", "a.txt")]
        h._record("modified", p)                                  # the write burst
        assert _rows() == [("modified", "a.txt")]
    finally:
        h.close()


def test_created_then_deleted_is_just_deleted(tmp_path):
    h = _base(tmp_path)
    try:
        p = str(tmp_path / "a.txt")
        h._record("added", p)
        h._record("deleted", p)
        assert _rows() == [("deleted", "a.txt")]
    finally:
        h.close()


def test_rename_row_is_not_touched_by_added_carry(tmp_path):
    h = _base(tmp_path)
    try:
        a, b = str(tmp_path / "a.txt"), str(tmp_path / "b.txt")
        h._record("renamed", a, b)
        h._record("added", a)
        h._record("modified", a)
        rows = [(e["type"], os.path.basename(e["path"]), e.get("dest") and os.path.basename(e["dest"]))
                for e in watcher._pending["w1"]]
        assert ("renamed", "a.txt", "b.txt") in rows
        assert ("added", "a.txt", None) in rows
    finally:
        h.close()


def test_backup_fast_path_still_sees_every_path(tmp_path):
    h = _base(tmp_path)
    try:
        new, old = str(tmp_path / "new.txt"), str(tmp_path / "old.txt")
        h._record("added", new)
        h._record("modified", new)
        h._record("modified", old)
        paths = sorted(os.path.basename(e["path"]) for e in watcher._pending["w1"])
        assert paths == ["new.txt", "old.txt"]
    finally:
        h.close()


# -- rename from an excluded name: overwrite (modified) vs new file (added) --

def _rename(h, src, dest):
    h.handle(SimpleNamespace(is_directory=False, src_path=str(src), dest_path=str(dest)))


def _ren(tmp_path, rules):
    h = RenameEventHandler("w1", None, rules, {}, str(tmp_path))
    assert h.index.ready.wait(5)
    return h


def test_atomic_save_over_tracked_file_is_modified(tmp_path):
    (tmp_path / "doc.txt").write_text("v1")
    h = _ren(tmp_path, ["*.tmp"])
    try:
        (tmp_path / "doc.txt.tmp").write_text("v2")
        _rename(h, tmp_path / "doc.txt.tmp", tmp_path / "doc.txt")
        assert _rows() == [("modified", "doc.txt")]
    finally:
        h.close()


def test_rename_from_excluded_to_new_tracked_name_is_added(tmp_path):
    h = _ren(tmp_path, ["*.tmp"])
    try:
        (tmp_path / "fresh.tmp").write_text("x")
        _rename(h, tmp_path / "fresh.tmp", tmp_path / "fresh.txt")
        assert _rows() == [("added", "fresh.txt")]
    finally:
        h.close()


def test_move_out_of_excluded_folder_is_added(tmp_path):
    (tmp_path / "cache").mkdir()
    (tmp_path / "cache" / "g.txt").write_text("x")
    h = _ren(tmp_path, ["cache"])
    try:
        _rename(h, tmp_path / "cache" / "g.txt", tmp_path / "g.txt")
        assert _rows() == [("added", "g.txt")]
    finally:
        h.close()


def test_download_temp_rename_is_added_even_over_existing_name(tmp_path):
    (tmp_path / "f.zip").write_text("old")
    h = _ren(tmp_path, [])
    try:
        _rename(h, tmp_path / "f.zip.crdownload", tmp_path / "f.zip")
        assert _rows() == [("added", "f.zip")]
    finally:
        h.close()


def test_unknown_index_falls_back_to_modified(tmp_path):
    h = RenameEventHandler("w1", None, ["*.tmp"], {}, str(tmp_path))
    try:
        h.index.ready.wait(5)
        h.index.ready.clear()                      # "still being built"
        _rename(h, tmp_path / "x.tmp", tmp_path / "x.txt")
        assert _rows() == [("modified", "x.txt")]
        h.index.ready.set()
        h.index.complete = False                   # cap hit: cannot say it is new
        watcher._pending.clear()
        _rename(h, tmp_path / "y.tmp", tmp_path / "y.txt")
        assert _rows() == [("modified", "y.txt")]
    finally:
        h.close()


@pytestmark_watchdog
def test_real_new_file_is_queued_as_added(tmp_path):
    from watchdog.observers import Observer
    h = watcher._Handler("w1", None, [], {}, str(tmp_path), False)
    h._add_handler.index.ready.wait(5)
    obs = Observer()
    obs.schedule(h, str(tmp_path), recursive=True)
    obs.start()
    try:
        time.sleep(0.3)
        (tmp_path / "new.txt").write_text("hello")
        assert _wait(lambda: _rows() != [])
        time.sleep(0.6)                            # let the trailing modified events land
        assert _rows() == [("added", "new.txt")]
    finally:
        obs.stop()
        obs.join(5)
        h.close()
