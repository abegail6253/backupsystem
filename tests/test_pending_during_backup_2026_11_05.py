"""Changes made WHILE a backup runs must survive its completion.

The app used to call clear_pending() when a backup finished, which threw away
every row queued during the (possibly hours-long) backup.  Those files were not
in the backup's snapshot either, so once any later change put rows in the queue
the changed-files fast path never looked at them again.

New contract (WatcherManager):
  begin_backup(wid)         -> (token, rows, overflowed); empties the live queue
  commit_backup(wid, token) -> forget only what that backup was given
  failed / cancelled backup -> do nothing; the rows stay pending and are given
                               to the next backup again
"""
import threading
import types

import pytest

import watcher
from handlers import base
from handlers.modify_handler import ModifyEventHandler


def _row(path, kind="modified"):
    return {"type": kind, "path": path}


@pytest.fixture
def mgr():
    watcher._pending.clear()
    watcher._pending_overflow.clear()
    watcher._inflight.clear()
    m = watcher.WatcherManager()
    yield m
    watcher._pending.clear()
    watcher._pending_overflow.clear()
    watcher._inflight.clear()


def _queue(wid, *paths):
    with watcher._lock:
        watcher._pending.setdefault(wid, []).extend(_row(p) for p in paths)


def _paths(rows):
    return [r["path"] for r in rows]


def test_begin_backup_returns_rows_and_empties_live_queue(mgr):
    _queue("w", "a", "b")
    token, rows, over = mgr.begin_backup("w")
    assert _paths(rows) == ["a", "b"] and over is False
    assert watcher._pending.get("w", []) == []
    # still pending until the backup is confirmed
    assert _paths(mgr.get_pending("w")) == ["a", "b"]
    assert mgr.pending_count("w") == 2


def test_rows_queued_during_the_backup_survive_a_successful_commit(mgr):
    _queue("w", "before1", "before2")
    token, rows, _ = mgr.begin_backup("w")
    _queue("w", "during")                       # change made while backing up
    mgr.commit_backup("w", token)
    assert _paths(mgr.get_pending("w")) == ["during"]
    assert mgr.pending_count("w") == 1
    # ... and the NEXT backup is handed exactly that row
    _t2, rows2, _ = mgr.begin_backup("w")
    assert _paths(rows2) == ["during"]


def test_old_clear_pending_semantics_are_unchanged(mgr):
    _queue("w", "a")
    mgr.begin_backup("w")
    _queue("w", "b")
    mgr.clear_pending("w")
    assert mgr.get_pending("w") == []
    assert mgr.pending_count("w") == 0


def test_commit_without_token_is_the_old_clear(mgr):
    _queue("w", "a")
    mgr.commit_backup("w", None)
    assert mgr.get_pending("w") == []


def test_failed_backup_keeps_its_rows_for_the_next_one(mgr):
    _queue("w", "a", "b")
    mgr.begin_backup("w")                       # backup fails: no commit
    _queue("w", "c")
    assert sorted(_paths(mgr.get_pending("w"))) == ["a", "b", "c"]
    _t, rows, _ = mgr.begin_backup("w")         # retry gets old + new rows
    assert sorted(_paths(rows)) == ["a", "b", "c"]


def test_successful_backup_also_forgets_earlier_failed_batches(mgr):
    _queue("w", "a")
    mgr.begin_backup("w")                       # failed
    _queue("w", "b")
    t2, rows, _ = mgr.begin_backup("w")         # covers a and b
    assert sorted(_paths(rows)) == ["a", "b"]
    _queue("w", "late")
    mgr.commit_backup("w", t2)
    assert _paths(mgr.get_pending("w")) == ["late"]


def test_commit_of_an_older_token_keeps_newer_batches(mgr):
    _queue("w", "a")
    t1, _, _ = mgr.begin_backup("w")
    _queue("w", "b")
    t2, _, _ = mgr.begin_backup("w")
    mgr.commit_backup("w", t1)                  # only batch 1 is confirmed
    assert _paths(mgr.get_pending("w")) == ["b"]
    mgr.commit_backup("w", t2)
    assert mgr.get_pending("w") == []


def test_overflow_before_begin_is_cleared_by_commit(mgr):
    _queue("w", "a")
    with watcher._lock:
        watcher._pending_overflow.add("w")
    token, rows, over = mgr.begin_backup("w")
    assert over is True                          # backup must do a full scan
    assert mgr.pending_overflowed("w") is True   # still visible until confirmed
    mgr.commit_backup("w", token)
    assert mgr.pending_overflowed("w") is False


def test_overflow_flagged_during_the_backup_survives_commit(mgr):
    _queue("w", "a")
    token, _, _ = mgr.begin_backup("w")
    with watcher._lock:
        watcher._pending_overflow.add("w")       # rows dropped mid-backup
    mgr.commit_backup("w", token)
    assert mgr.pending_overflowed("w") is True


def test_failed_backup_keeps_its_overflow_flag(mgr):
    with watcher._lock:
        watcher._pending_overflow.add("w")
    mgr.begin_backup("w")                        # fails
    assert mgr.pending_overflowed("w") is True
    _t, _rows, over = mgr.begin_backup("w")
    assert over is True


def test_repeated_failures_stay_bounded_and_force_a_full_scan(mgr, monkeypatch):
    monkeypatch.setattr(base, "MAX_PENDING_PER_WATCH", 5)
    for i in range(10):
        _queue("w", f"x{i}a", f"x{i}b")
        mgr.begin_backup("w")                    # every backup fails
    assert mgr.pending_count("w") <= 5
    assert mgr.pending_overflowed("w") is True


def test_stop_forgets_inflight_rows(mgr):
    _queue("w", "a")
    mgr.begin_backup("w")
    mgr.stop("w")
    assert mgr.get_pending("w") == []
    assert watcher._inflight.get("w") is None


def test_get_all_pending_includes_inflight_and_live(mgr):
    _queue("w", "a")
    mgr.begin_backup("w")
    _queue("w", "b")
    _queue("other", "z")
    got = mgr.get_all_pending()
    assert sorted(_paths(got["w"])) == ["a", "b"]
    assert _paths(got["other"]) == ["z"]


def test_commit_still_resets_the_poll_snapshot(mgr):
    evt = threading.Event()
    mgr._snap_reset_events["w"] = evt
    _queue("w", "a")
    token, _, _ = mgr.begin_backup("w")
    assert not evt.is_set()
    mgr.commit_backup("w", token)
    assert evt.is_set()


def test_begin_with_nothing_pending(mgr):
    token, rows, over = mgr.begin_backup("nothing")
    assert rows == [] and over is False
    mgr.commit_backup("nothing", token)
    assert watcher._inflight.get("nothing") is None


def test_concurrent_events_and_begin_lose_nothing(mgr):
    """Hammer begin/commit while another thread queues rows: every row must end
    up either handed to some backup or still pending - never silently gone."""
    N = 2000
    seen, stop = [], threading.Event()

    def producer():
        for i in range(N):
            _queue("w", f"p{i}")
        stop.set()

    t = threading.Thread(target=producer)
    t.start()
    while not stop.is_set():
        token, rows, _ = mgr.begin_backup("w")
        seen.extend(_paths(rows))
        mgr.commit_backup("w", token)
    t.join()
    token, rows, _ = mgr.begin_backup("w")
    seen.extend(_paths(rows))
    assert set(seen) == {f"p{i}" for i in range(N)}


def test_real_handler_event_during_backup_is_not_lost(mgr, tmp_path):
    """End to end with the real event pipeline instead of hand-made rows."""
    h = ModifyEventHandler("w", None, [], {}, str(tmp_path))
    assert h.index.ready.wait(5)
    f1, f2 = tmp_path / "before.txt", tmp_path / "during.txt"
    f1.write_text("1"); f2.write_text("2")
    ev = lambda p: types.SimpleNamespace(is_directory=False, src_path=str(p))

    h.handle(ev(f1))
    token, rows, _ = mgr.begin_backup("w")      # backup starts, sees only f1
    assert _paths(rows) == [str(f1)]
    h.handle(ev(f2))                            # f2 changes while it runs
    mgr.commit_backup("w", token)               # backup succeeds
    assert _paths(mgr.get_pending("w")) == [str(f2)]
    h.close()


def test_desktop_app_is_wired_to_the_new_api():
    """Guard the GUI wiring (the Qt class is too big to drive from a unit test):
    the start-of-backup code must take its rows with begin_backup(), and the
    completion handler must commit - not wipe the whole queue."""
    import ast
    from pathlib import Path
    src = (Path(__file__).resolve().parent.parent / "desktop_app.py").read_text(encoding="utf-8-sig")
    tree = ast.parse(src)

    def calls_in(funcname):
        for n in ast.walk(tree):
            if isinstance(n, ast.FunctionDef) and n.name == funcname:
                return {c.func.attr for c in ast.walk(n)
                        if isinstance(c, ast.Call) and isinstance(c.func, ast.Attribute)}
        raise AssertionError(f"{funcname} not found")

    done = calls_in("_on_backup_done")
    assert "commit_backup" in done
    assert "clear_pending" not in done
    starts = [n.name for n in ast.walk(tree) if isinstance(n, ast.FunctionDef)
              and any(isinstance(c, ast.Call) and isinstance(c.func, ast.Attribute)
                      and c.func.attr == "begin_backup" for c in ast.walk(n))]
    assert len(starts) == 1
    assert "get_pending" not in calls_in(starts[0]), \
        "reading get_pending() separately from begin_backup() reopens the race"
