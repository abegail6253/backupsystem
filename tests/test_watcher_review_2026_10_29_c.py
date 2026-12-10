"""Regression tests: watcher restart retry, pending cap, SMB poller race."""
import sys
import threading
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402
from handlers.base import MAX_PENDING_PER_WATCH  # noqa: E402


class _DeadObserver:
    def is_alive(self):
        return False

    def stop(self):
        pass


def test_failed_restart_is_retried_when_share_comes_back(tmp_path):
    mgr = watcher.WatcherManager()
    mgr.RESTART_RETRY_INTERVAL = 0
    mgr._observers["w1"] = _DeadObserver()
    missing = str(tmp_path / "offline")
    assert mgr.check_and_restart_dead("w1", missing) is False   # share offline
    assert not mgr.is_watching("w1")
    (tmp_path / "offline").mkdir()                               # share is back
    try:
        assert mgr.check_and_restart_dead("w1", missing) is True
        assert mgr.is_watching("w1")
        assert "w1" not in mgr._restart_wanted
    finally:
        mgr.stop_all()


def test_failed_restart_retry_is_throttled(tmp_path):
    mgr = watcher.WatcherManager()
    mgr.RESTART_RETRY_INTERVAL = 3600
    mgr._observers["w1"] = _DeadObserver()
    calls = []
    mgr.start = lambda *a, **k: calls.append(1) or False
    mgr.check_and_restart_dead("w1", "/x")
    mgr.check_and_restart_dead("w1", "/x")
    mgr.check_and_restart_dead("w1", "/x")
    assert len(calls) == 1


def test_stop_forgets_pending_retry():
    mgr = watcher.WatcherManager()
    mgr._restart_wanted["w1"] = 0.0
    mgr.stop("w1")
    assert "w1" not in mgr._restart_wanted
    assert mgr.check_and_restart_dead("w1", "/x") is False


def test_cap_pending_locked_trims_and_flags(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {"w": [{"i": i} for i in range(MAX_PENDING_PER_WATCH + 10)]})
    monkeypatch.setattr(watcher, "_pending_overflow", set())
    with watcher._lock:
        watcher._cap_pending_locked("w")
    assert len(watcher._pending["w"]) == MAX_PENDING_PER_WATCH
    assert watcher._pending["w"][-1] == {"i": MAX_PENDING_PER_WATCH + 9}
    assert "w" in watcher._pending_overflow


def test_cap_pending_locked_leaves_small_queue_alone(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {"w": [{"i": 1}]})
    monkeypatch.setattr(watcher, "_pending_overflow", set())
    with watcher._lock:
        watcher._cap_pending_locked("w")
        watcher._cap_pending_locked("missing")
    assert watcher._pending == {"w": [{"i": 1}]}
    assert not watcher._pending_overflow


def test_concurrent_poller_start_runs_one_thread(monkeypatch):
    monkeypatch.setattr(watcher, "_smb_session_poll_threads", {})
    monkeypatch.setattr(watcher, "_smb_session_poll_stops", {})
    monkeypatch.setattr(watcher, "_get_net_session_enum_fn", lambda *_: None)
    host = "race-host"
    barrier = threading.Barrier(8)

    def go():
        barrier.wait()
        watcher.start_smb_session_poller(host, {})

    ts = [threading.Thread(target=go) for _ in range(8)]
    [t.start() for t in ts]
    [t.join() for t in ts]
    try:
        alive = [t for t in threading.enumerate() if t.name == f"smb-sess-poll-{host}"]
        assert len(alive) == 1
    finally:
        watcher.stop_smb_session_poller(host)


def test_poller_restarts_after_stop(monkeypatch):
    monkeypatch.setattr(watcher, "_smb_session_poll_threads", {})
    monkeypatch.setattr(watcher, "_smb_session_poll_stops", {})
    monkeypatch.setattr(watcher, "_get_net_session_enum_fn", lambda *_: None)
    watcher.start_smb_session_poller("h2", {})
    first = watcher._smb_session_poll_threads["h2"]
    watcher.stop_smb_session_poller("h2")
    watcher.start_smb_session_poller("h2", {})      # right after stop, old may still be alive
    second = watcher._smb_session_poll_threads["h2"]
    try:
        assert second is not first
    finally:
        watcher.stop_smb_session_poller("h2")
