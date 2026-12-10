"""Admin 'Watches' table values, next-run computation and Dashboard aggregation."""
import datetime as D
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
pytest.importorskip("PyQt6")
import desktop_app as da  # noqa: E402
import i18n  # noqa: E402


@pytest.fixture(autouse=True)
def _english():
    i18n.set_language("en")
    yield
    i18n.set_language(i18n.DEFAULT_LANGUAGE)


def test_status_kind_normalisation():
    k = da._history_status_kind
    assert k("success") == "success" and k("SUCCESS") == "success"
    for s in ("failed", "failure", "partial_failure", "error"):
        assert k(s) == "failure"
    assert k("cancelled") == "other" and k("") == "other" and k(None) == "other"


def test_watch_history_stats():
    hist = [
        {"watch_id": "A", "status": "success", "bytes_copied": 1024},
        {"watch_id": "A", "status": "failed", "size_bytes": 100},
        {"watch_id": "B", "status": "partial_failure"},
    ]
    s = da._watch_history_stats(hist)
    assert s["A"] == {"failed": 1, "bytes": 1124} and s["B"]["failed"] == 1


@pytest.mark.parametrize("n,expected", [(0, "0 B"), (512, "512 B"), (5026, "4.9 KB"), (3 * 1024 ** 3, "3.0 GB")])
def test_fmt_size(n, expected):
    assert da._fmt_size(n) == expected


def test_row_values_use_real_config_keys():
    w = {"id": "A", "last_backup_status": "success", "last_backup_duration": 8.24, "backup_count": 2}
    v = da._watch_row_values(w, {"A": {"failed": 0, "bytes": 5026}})
    assert v == {"status": "Success", "duration": "8.2s", "runs": "2", "failed": "0", "size": "4.9 KB"}
    assert da._watch_row_values({"id": "B", "paused": True}, {})["status"] == "Paused"
    assert da._watch_row_values({"id": "C", "last_backup_status": "failed"}, {})["status"] == "Failed"
    assert da._watch_row_values({"id": "D"}, {}) == {"status": "", "duration": "", "runs": "0", "failed": "0", "size": ""}


NOW = D.datetime(2026, 10, 22, 13, 5, 0).astimezone()      # a Thursday


def test_next_run_scheduled_today_and_tomorrow():
    cfg = {"auto_backup": True, "backup_schedule_times": ["13:09"]}
    nxt = D.datetime.fromisoformat(da._next_run_iso(cfg, {"id": "A"}, NOW))
    assert (nxt.hour, nxt.minute, nxt.date()) == (13, 9, NOW.date())
    late = NOW.replace(hour=14)
    nxt2 = D.datetime.fromisoformat(da._next_run_iso(cfg, {"id": "A"}, late))
    assert nxt2.date() == NOW.date() + D.timedelta(days=1)


def test_next_run_respects_per_watch_times_and_days_mask():
    cfg = {"auto_backup": True, "backup_schedule_times": ["13:09"]}
    w = {"id": "A", "schedule_times": [{"time": "13:19", "days": 127 & ~(1 << NOW.weekday())}]}
    nxt = D.datetime.fromisoformat(da._next_run_iso(cfg, w, NOW))
    assert (nxt.hour, nxt.minute) == (13, 19) and nxt.date() == NOW.date() + D.timedelta(days=1)


def test_next_run_empty_when_auto_off_paused_or_opted_out():
    cfg = {"auto_backup": False, "backup_schedule_times": ["13:09"]}
    assert da._next_run_iso(cfg, {"id": "A"}, NOW) == ""
    on = {"auto_backup": True, "backup_schedule_times": ["13:09"]}
    assert da._next_run_iso(on, {"id": "A", "paused": True}, NOW) == ""
    assert da._next_run_iso(on, {"id": "A", "skip_auto_backup": True}, NOW) == ""


def test_next_run_interval_mode():
    cfg = {"auto_backup": True, "interval_min": 30}
    # config stores naive LOCAL time (datetime.now().isoformat())
    last = (NOW - D.timedelta(minutes=10)).replace(tzinfo=None).isoformat()
    nxt = D.datetime.fromisoformat(da._next_run_iso(cfg, {"id": "A", "last_backup": last}, NOW))
    assert abs((nxt - NOW).total_seconds() - 20 * 60) < 2


def test_dashboard_aggregate_uses_started_at_and_counts_failures():
    hist = [
        {"watch_name": "t1", "status": "success", "started_at": "2026-10-22T13:09:04", "bytes_copied": 5026},
        {"watch_name": "t1", "status": "failed", "started_at": "2026-10-22T13:19:00"},
        {"watch_name": "t2", "status": "partial_failure", "started_at": "2026-10-23T08:00:00"},
        {"watch_name": "t2", "status": "cancelled", "started_at": "2026-10-23T09:00:00"},
    ]
    total, success, failure, total_bytes, daily, per_watch = da.GlobalTrendDialog._aggregate(SimpleNamespace(backup_history=hist))
    assert (total, success, failure, total_bytes) == (4, 1, 2, 5026)
    assert [d[0] for d in daily] == ["2026-10-22", "2026-10-23"]          # no "unknown" bucket
    assert per_watch["t1"]["failure"] == 1 and per_watch["t2"]["failure"] == 1


def test_naive_timestamps_are_local_time_not_utc(monkeypatch):
    """A backup made 3 h ago must not read 'Just now' in a UTC+9 timezone (the naive
    local time used to be interpreted as UTC, i.e. 9 h in the future)."""
    import os
    import time
    monkeypatch.setenv("TZ", "Asia/Tokyo")
    if hasattr(time, "tzset"):
        time.tzset()
    try:
        three_h_ago = (D.datetime.now() - D.timedelta(hours=3)).isoformat()
        text, _tip = da._fmt_past_ts(three_h_ago)
        assert "Just now" not in text and "minute" not in text
        in_two_h = (D.datetime.now().astimezone() + D.timedelta(hours=2)).replace(tzinfo=None).isoformat()
        text2, _ = da._fmt_future_ts(in_two_h)
        assert text2.startswith(("Today", "Tomorrow", "In")) and "minute" not in text2.split(" at ")[0]
    finally:
        monkeypatch.delenv("TZ", raising=False)
        if hasattr(time, "tzset"):
            time.tzset()
