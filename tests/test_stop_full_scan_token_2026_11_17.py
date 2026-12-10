"""stop() must not let a still-running full-scan backup re-validate the gap.

WatcherManager.stop() forgets the last successful full scan so that the next
backup scans everything (changes made while nobody watched are not in the
pending queue).  A full-scan backup that was already running holds a token;
its later commit_backup() used to turn that token into a fresh "last full
scan", which hid exactly the changes the safety net exists to catch.
"""
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402


def test_commit_after_stop_does_not_count_as_a_full_scan():
    mgr = watcher.WatcherManager()
    wid = "w_stop_token"
    token, _rows, _over = mgr.begin_backup(wid)
    mgr.note_scan_mode(wid, token, full=True)
    mgr.stop(wid)                       # watch stopped / restarted mid-backup
    mgr.commit_backup(wid, token)       # the backup itself still succeeds
    assert mgr.full_scan_due(wid, 3600.0), \
        "a backup that began before the gap cannot vouch for it"


def test_commit_without_stop_still_counts_as_a_full_scan():
    mgr = watcher.WatcherManager()
    wid = "w_ok_token"
    token, _rows, _over = mgr.begin_backup(wid)
    mgr.note_scan_mode(wid, token, full=True)
    mgr.commit_backup(wid, token)
    assert not mgr.full_scan_due(wid, 3600.0)


def test_stop_only_forgets_tokens_of_its_own_watch():
    mgr = watcher.WatcherManager()
    t_a, _, _ = mgr.begin_backup("w_a")
    t_b, _, _ = mgr.begin_backup("w_b")
    mgr.note_scan_mode("w_a", t_a, full=True)
    mgr.note_scan_mode("w_b", t_b, full=True)
    mgr.stop("w_a")
    mgr.commit_backup("w_a", t_a)
    mgr.commit_backup("w_b", t_b)
    assert mgr.full_scan_due("w_a", 3600.0)
    assert not mgr.full_scan_due("w_b", 3600.0)
