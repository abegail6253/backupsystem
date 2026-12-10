"""The changed-files fast path trusts the pending queue completely.

A change the observer never reported (dropped SMB notification, event lost while
the watch was stopped / restarting) would therefore never be backed up.  The
safety net forces a complete scan when the last SUCCESSFUL one is too old, and
always once after the app (or the watch) starts.

Contract (WatcherManager):
  full_scan_due(wid, interval_s)         -> True if a full scan must be forced
  note_scan_mode(wid, token, full)       -> remember how the backup scans
  commit_backup(wid, token)              -> a full scan only COUNTS once the
                                            backup succeeded
  stop(wid)                              -> forgets the last full scan
"""
import pytest

import watcher

DAY = 24 * 3600.0


@pytest.fixture
def mgr():
    for d in (watcher._pending, watcher._inflight):
        d.clear()
    watcher._pending_overflow.clear()
    m = watcher.WatcherManager()
    yield m
    for d in (watcher._pending, watcher._inflight):
        d.clear()
    watcher._pending_overflow.clear()


def _backup(m, wid, full, succeed=True):
    token, _rows, _over = m.begin_backup(wid)
    m.note_scan_mode(wid, token, full=full)
    if succeed:
        m.commit_backup(wid, token)
    return token


def test_first_backup_after_start_is_due(mgr):
    assert mgr.full_scan_due("w", DAY)


def test_interval_zero_or_negative_disables_the_safety_net(mgr):
    assert not mgr.full_scan_due("w", 0)
    assert not mgr.full_scan_due("w", -5)
    assert not mgr.full_scan_due("w", None)


def test_successful_full_scan_clears_the_due_flag(mgr):
    _backup(mgr, "w", full=True)
    assert not mgr.full_scan_due("w", DAY)


def test_fast_path_backup_does_not_count_as_a_full_scan(mgr):
    _backup(mgr, "w", full=False)
    assert mgr.full_scan_due("w", DAY)


def test_failed_full_scan_does_not_count(mgr):
    _backup(mgr, "w", full=True, succeed=False)
    assert mgr.full_scan_due("w", DAY)


def test_full_scan_goes_stale_after_the_interval(mgr, monkeypatch):
    _backup(mgr, "w", full=True)
    real = watcher.time.monotonic
    monkeypatch.setattr(watcher.time, "monotonic", lambda: real() + DAY + 1)
    assert mgr.full_scan_due("w", DAY)
    assert not mgr.full_scan_due("w", 2 * DAY)


def test_watches_are_independent(mgr):
    _backup(mgr, "a", full=True)
    assert not mgr.full_scan_due("a", DAY)
    assert mgr.full_scan_due("b", DAY)


def test_stop_forgets_the_last_full_scan(mgr):
    """Changes made while nobody watched are not in the queue."""
    _backup(mgr, "w", full=True)
    mgr.stop("w")
    assert mgr.full_scan_due("w", DAY)


def test_failed_run_followed_by_fast_run_does_not_leak_or_count(mgr):
    t1 = _backup(mgr, "w", full=True, succeed=False)
    _backup(mgr, "w", full=False)
    assert t1 not in mgr._full_scan_tokens          # stale token dropped
    assert mgr.full_scan_due("w", DAY)


def test_commit_of_a_later_backup_counts_only_its_own_token(mgr):
    token, _r, _o = mgr.begin_backup("w")
    mgr.note_scan_mode("w", token, full=False)
    mgr.commit_backup("w", token)
    assert mgr.full_scan_due("w", DAY)


def test_commit_without_token_is_unchanged(mgr):
    mgr.commit_backup("w", None)
    assert mgr.full_scan_due("w", DAY)


def test_note_scan_mode_without_token_is_a_noop(mgr):
    mgr.note_scan_mode("w", None, full=True)
    assert not mgr._full_scan_tokens


class TestIntervalFromConfig:
    def test_default_is_24_hours(self):
        assert watcher.full_scan_interval_seconds({}) == DAY
        assert watcher.full_scan_interval_seconds(None) == DAY

    def test_custom_and_zero(self):
        assert watcher.full_scan_interval_seconds({"full_scan_interval_hours": 6}) == 6 * 3600
        assert watcher.full_scan_interval_seconds({"full_scan_interval_hours": "0.5"}) == 1800
        assert watcher.full_scan_interval_seconds({"full_scan_interval_hours": 0}) == 0

    @pytest.mark.parametrize("bad", [None, "abc", [], -3, float("nan")])
    def test_garbage_falls_back_to_default(self, bad):
        assert watcher.full_scan_interval_seconds(
            {"full_scan_interval_hours": bad}) == DAY
