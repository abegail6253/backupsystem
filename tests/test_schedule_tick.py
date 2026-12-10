"""Regression tests for the time-of-day schedule in MainWindow._auto_backup_tick.

Bugs covered (all in the old _sched_due_for):
  * a GLOBAL "Run at times" schedule never started any backup, because the early
    pre-check consumed the trigger before the per-watch loop could use it;
  * with several watches on the same time only the first one fired;
  * a tick delayed by more than 5 s (busy UI thread) lost the whole day's backup.
"""
import datetime as D
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
pytest.importorskip("PyQt6")
import desktop_app as da  # noqa: E402


def _watch(wid, **kw):
    return {"id": wid, "name": wid, "path": "C:/x", "active": True, **kw}


def _cfg(global_times, watches, catchup=False):
    return {
        "auto_backup": True, "interval_min": 30, "interval_unit": "minutes",
        "backup_schedule_times": global_times,
        "backup_window_start": "", "backup_window_end": "", "schedule_catchup": catchup,
        "watches": watches,
    }


def _run(ticks, cfg):
    """Call the real _auto_backup_tick once per datetime in *ticks*; return fired watches."""
    class FakeDT(D.datetime):
        cur = None

        @classmethod
        def now(cls, tz=None):
            return cls.cur

    fired = []
    stub = SimpleNamespace(
        cfg=cfg, _watcher_mgr=None, _workers={}, _user_cancelled_watches=set(),
        _skipped_notified={}, tray_icon=MagicMock(), _backup_pending=[], _cards={},
        _load_sched_fire_markers=lambda: {}, _save_sched_fire_markers=lambda: None,
        _backup_single=lambda w, triggered_by="manual", **k: fired.append((w["id"], triggered_by)),
    )
    with patch.object(da, "BACKEND_AVAILABLE", True), \
         patch.object(da, "datetime", FakeDT), \
         patch.object(da.config_manager, "load", lambda: cfg):
        for dt in ticks:
            FakeDT.cur = dt
            da.MainWindow._auto_backup_tick(stub)
    return fired


T = D.datetime(2026, 10, 21, 17, 0, 3)   # a Wednesday


def test_global_schedule_fires_a_single_watch():
    assert _run([T], _cfg(["17:00"], [_watch("A")])) == [("A", "scheduled")]


def test_global_schedule_fires_every_watch():
    got = _run([T], _cfg(["17:00"], [_watch("A"), _watch("B")]))
    assert got == [("A", "scheduled"), ("B", "scheduled")]


def test_per_watch_schedule_fires_every_watch():
    cfg = _cfg([], [_watch("A", schedule_times=["17:00"]), _watch("B", schedule_times=["17:00"])])
    assert _run([T], cfg) == [("A", "scheduled"), ("B", "scheduled")]


def test_fires_only_once_across_ticks_in_the_same_window():
    ticks = [T.replace(second=3), T.replace(second=8), T.replace(minute=1, second=0)]
    assert _run(ticks, _cfg(["17:00"], [_watch("A")])) == [("A", "scheduled")]


def test_delayed_tick_still_fires():
    assert _run([T.replace(second=45)], _cfg(["17:00"], [_watch("A")])) == [("A", "scheduled")]


def test_before_and_long_after_the_time_does_not_fire():
    cfg = _cfg(["17:00"], [_watch("A")])
    assert _run([D.datetime(2026, 10, 21, 16, 30)], cfg) == []
    assert _run([D.datetime(2026, 10, 21, 17, 10)], cfg) == []


def test_weekday_mask_is_respected():
    not_today = 127 & ~(1 << T.weekday())
    assert _run([T], _cfg([{"time": "17:00", "days": not_today}], [_watch("A")])) == []


def test_fires_again_the_next_day():
    got = _run([T, T + D.timedelta(days=1)], _cfg(["17:00"], [_watch("A")]))
    assert got == [("A", "scheduled"), ("A", "scheduled")]


# ---- catch-up of slots missed earlier today (schedule_catchup, default on) ----
def test_catchup_fires_missed_slot_for_watch_with_baseline():
    w = _watch("A", last_backup="2026-10-21T17:00:01", backup_count=3)
    late = D.datetime(2026, 10, 22, 17, 10, 0)
    assert _run([late], _cfg(["17:00"], [w], catchup=True)) == [("A", "scheduled")]


def test_catchup_skips_slot_already_backed_up_today():
    w = _watch("A", last_backup="2026-10-22T17:01:00", backup_count=3)
    assert _run([D.datetime(2026, 10, 22, 17, 10, 0)], _cfg(["17:00"], [w], catchup=True)) == []


def test_catchup_never_fires_for_a_watch_without_baseline():
    assert _run([D.datetime(2026, 10, 22, 17, 10, 0)], _cfg(["17:00"], [_watch("A")], catchup=True)) == []
