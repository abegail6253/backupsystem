"""Regression tests: UNC notify error handling, 64 KB buffer, offline-share baseline."""
import sys
import threading
import time
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402


# ── 1. error classification (the 995/87/6 branch used to be unreachable) ─────

def test_successful_read_with_data_is_parsed():
    assert watcher.classify_notify_read(True, 48, 0) == "data"


def test_successful_read_with_zero_bytes_is_an_overflow():
    assert watcher.classify_notify_read(True, 0, 0) == "overflow"


def test_error_1022_is_an_overflow():
    assert watcher.classify_notify_read(False, 0, 1022) == "overflow"


@pytest.mark.parametrize("err", [995, 6])
def test_aborted_or_invalid_handle_stops_the_loop(err):
    # bytes is always 0 after a failed call; this used to be routed to overflow
    assert watcher.classify_notify_read(False, 0, err) == "stop"


def test_error_87_is_a_bad_parameter_not_an_overflow():
    assert watcher.classify_notify_read(False, 0, 87) == "bad_param"


@pytest.mark.parametrize("err", [0, 5, 53, 64, 1231])
def test_other_errors_are_retried(err):
    assert watcher.classify_notify_read(False, 0, err) == "retry"


def test_notify_thread_uses_the_classifier_and_the_network_safe_buffer():
    src = (ROOT / "watcher.py").read_text(encoding="utf-8")
    assert "classify_notify_read(ok, bytes_ret.value" in src
    assert "BUF_SIZE   = UNC_NOTIFY_BUF_SIZE" in src
    assert "262144" not in src
    assert 'if err == ERROR_NOTIFY_ENUM_DIR or bytes_ret.value == 0' not in src


# ── 2. buffer size ────────────────────────────────────────────────────────────

def test_buffer_is_within_the_documented_network_limit():
    assert watcher.UNC_NOTIFY_BUF_SIZE == 64 * 1024


# ── 3. offline share is not an empty share ───────────────────────────────────

_BASE = {"a.txt": {"size": 1, "mtime": 1}, "b/c.txt": {"size": 2, "mtime": 2}}


def test_empty_scan_of_a_missing_root_is_offline():
    assert watcher.scan_means_share_offline(_BASE, {}, lambda _p: False, "x")


def test_empty_scan_of_an_existing_root_is_a_real_deletion():
    assert not watcher.scan_means_share_offline(_BASE, {}, lambda _p: True, "x")


def test_non_empty_scan_never_checks_the_filesystem():
    def boom(_p):
        raise AssertionError("must not stat the share on a healthy scan")
    assert not watcher.scan_means_share_offline(_BASE, dict(_BASE), boom, "x")


def test_empty_baseline_is_never_offline():
    assert not watcher.scan_means_share_offline({}, {}, lambda _p: False, "x")


def test_path_exists_swallows_oserror(monkeypatch):
    def raiser(_p):
        raise OSError("network name no longer available")
    monkeypatch.setattr(watcher.os.path, "exists", raiser)
    assert watcher._path_exists("\\\\host\\share") is False


def test_poll_does_not_take_a_baseline_until_the_share_is_back(tmp_path, monkeypatch):
    import backup_engine
    calls = []

    def fake_snapshot(path, *a, **k):
        calls.append(path)
        return {"f.txt": {"size": 1, "mtime": 1}}

    monkeypatch.setattr(backup_engine, "build_snapshot", fake_snapshot)
    monkeypatch.setattr(backup_engine, "flush_smb_dir_cache", lambda _p: None)
    monkeypatch.setattr(backup_engine, "is_backup_running", lambda: False)
    monkeypatch.setattr(watcher, "_BASELINE_OFFLINE_RETRY_S", 0.05)

    share = tmp_path / "share"
    mgr = watcher.WatcherManager()
    try:
        mgr._start_polling("w-offline", str(share), None)
        time.sleep(0.4)
        assert calls == [], "baseline was taken while the share was offline"
        share.mkdir()
        deadline = time.monotonic() + 5
        while not calls and time.monotonic() < deadline:
            time.sleep(0.05)
        assert calls == [str(share)]
    finally:
        mgr._poll_stop_events["w-offline"].set()
        t = mgr._poll_threads.get("w-offline")
        if t:
            t.join(timeout=5)


def test_stopping_while_offline_ends_the_poll_thread(tmp_path, monkeypatch):
    import backup_engine
    monkeypatch.setattr(backup_engine, "is_backup_running", lambda: False)
    monkeypatch.setattr(watcher, "_BASELINE_OFFLINE_RETRY_S", 0.05)
    mgr = watcher.WatcherManager()
    mgr._start_polling("w-stop", str(tmp_path / "never"), None)
    time.sleep(0.2)
    mgr._poll_stop_events["w-stop"].set()
    t = mgr._poll_threads["w-stop"]
    t.join(timeout=5)
    assert not t.is_alive()


# ── 4. stopping the notify thread (handle guard) ─────────────────────────────

class _FakeKernel:
    """Stands in for ReadDirectoryChangesW / CancelIoEx / CloseHandle."""

    def __init__(self):
        self.log = []
        self.cancelled = threading.Event()

    def cancel(self, h):
        self.log.append(("cancel", h))
        self.cancelled.set()

    def close(self, h):
        self.log.append(("close", h))


def _blocking_reader(kernel, guard, stop_evt, reads_before_block=0):
    """A thread shaped like _notify_thread: blocks until cancelled."""
    def run():
        try:
            guard.set("h1")
            n = 0
            while not stop_evt.is_set():
                if n >= reads_before_block:
                    kernel.cancelled.wait(5)      # the "blocked" read
                    kernel.cancelled.clear()
                    if stop_evt.is_set():
                        break
                n += 1
        finally:
            guard.close()
    t = threading.Thread(target=run, daemon=True)
    return t


def test_stop_wakes_a_blocked_read_and_releases_the_handle():
    k = _FakeKernel()
    guard = watcher.NotifyHandleGuard(k.cancel, k.close)
    stop = threading.Event()
    t = _blocking_reader(k, guard, stop)
    t.start()
    time.sleep(0.1)
    stop.set()
    t0 = time.monotonic()
    assert guard.stop_thread(t, timeout=2.0)
    assert time.monotonic() - t0 < 1.0
    assert ("cancel", "h1") in k.log
    assert k.log[-1] == ("close", "h1")


def test_guard_ops_are_idempotent_and_never_touch_a_closed_handle():
    k = _FakeKernel()
    g = watcher.NotifyHandleGuard(k.cancel, k.close)
    assert g.cancel() is False            # nothing open yet
    g.set("h")
    g.close()
    g.close()
    assert g.cancel() is False            # closed: must not cancel it
    assert k.log == [("close", "h")]


def test_reopen_replaces_the_handle_that_cancel_targets():
    k = _FakeKernel()
    g = watcher.NotifyHandleGuard(k.cancel, k.close)
    g.set("old"); g.close(); g.set("new")
    g.cancel()
    assert k.log == [("close", "old"), ("cancel", "new")]


def test_cancel_is_repeated_when_the_thread_was_between_reads():
    """The first cancel can find nothing to cancel; stop_thread must retry."""
    k = _FakeKernel()
    calls = {"n": 0}

    def flaky_cancel(h):
        calls["n"] += 1
        if calls["n"] >= 3:               # only the 3rd cancel hits a pending read
            k.cancelled.set()

    g = watcher.NotifyHandleGuard(flaky_cancel, k.close)
    stop = threading.Event()
    t = _blocking_reader(k, g, stop)
    t.start()
    time.sleep(0.1)
    stop.set()
    assert g.stop_thread(t, timeout=3.0, step=0.05)
    assert calls["n"] >= 3


def test_stop_thread_gives_up_after_the_timeout():
    g = watcher.NotifyHandleGuard(lambda h: None, lambda h: None)
    g.set("h")
    never = threading.Event()
    t = threading.Thread(target=never.wait, args=(5,), daemon=True)
    t.start()
    try:
        assert g.stop_thread(t, timeout=0.3, step=0.05) is False
    finally:
        never.set()


def test_manager_stop_cancels_the_thread_and_forgets_it():
    k = _FakeKernel()
    mgr = watcher.WatcherManager()
    key = "w__unc_notify"
    g = watcher.NotifyHandleGuard(k.cancel, k.close)
    stop = threading.Event()
    t = _blocking_reader(k, g, stop)
    t.start()
    time.sleep(0.1)
    mgr._unc_notify_threads[key] = t
    mgr._unc_notify_stop_events[key] = stop
    mgr._unc_notify_guards[key] = g
    mgr._unc_notify_status[key] = {"mode": "realtime"}
    mgr._stop_unc_notify("w")
    assert not t.is_alive()
    assert key not in mgr._unc_notify_threads
    assert key not in mgr._unc_notify_guards
    assert mgr.get_unc_notify_status("w") is None


# ── 5. degraded mode is visible ──────────────────────────────────────────────

def test_status_api_returns_a_copy_and_none_for_unknown_watch():
    mgr = watcher.WatcherManager()
    assert mgr.get_unc_notify_status("nope") is None
    mgr._unc_notify_status["w__unc_notify"] = {
        "mode": "poll-only", "reason": "gave up after 20 consecutive overflows",
        "overflows": 20}
    st = mgr.get_unc_notify_status("w")
    assert st["mode"] == "poll-only" and st["overflows"] == 20
    st["mode"] = "tampered"
    assert mgr.get_unc_notify_status("w")["mode"] == "poll-only"


def test_every_notify_exit_reports_a_status():
    """Source check (the thread only runs on Windows): each way out of the
    notify thread must leave a reason behind."""
    src = (ROOT / "watcher.py").read_text(encoding="utf-8")
    for reason in ('open failed (error', 'gave up after', 'reopen failed after overflow',
                   'rejected its parameters (error 87)', 'fatal error:'):
        assert reason in src, reason
    assert "kernel32.CloseHandle(hDir)" not in src   # all closes go through the guard


# ── 6. the notify thread itself, against a fake kernel32 ─────────────────────

class _FakeFn:
    def __init__(self, impl):
        self._impl = impl
        self.argtypes = None
        self.restype = None

    def __call__(self, *a):
        return self._impl(*a)


class _FakeKernel32:
    """Just enough kernel32 for _notify_thread: the read blocks until cancelled."""

    def __init__(self, read_script=None):
        self.cancelled = threading.Event()
        self.closed = []
        self.opened = 0
        self.script = list(read_script or [])
        self.CreateFileW = _FakeFn(self._create)
        self.ReadDirectoryChangesW = _FakeFn(self._read)
        self.CancelIoEx = _FakeFn(lambda h, o: self.cancelled.set() or 1)
        self.CloseHandle = _FakeFn(lambda h: self.closed.append(h) or 1)
        self.last_error = 0

    def _create(self, *a):
        self.opened += 1
        return 1000 + self.opened

    def _read(self, h, buf, size, sub, filt, nbytes_ref, ov, cr):
        if self.script:                         # scripted failure, returns at once
            ok, err = self.script.pop(0)
            self.last_error = err
            return ok
        self.cancelled.wait(10)                 # a real blocking read
        self.last_error = 995
        return 0


def _run_thread_with_fake_kernel(monkeypatch, kernel):
    import ctypes
    import types

    monkeypatch.setattr(ctypes, "windll", types.SimpleNamespace(kernel32=kernel), raising=False)
    monkeypatch.setattr(ctypes, "GetLastError", lambda: kernel.last_error, raising=False)
    mgr = watcher.WatcherManager()
    real_name = watcher.os.name
    watcher.os.name = "nt"           # only for the platform check at the top
    try:
        started = mgr._start_unc_notify("w", "//host/share", None)
    finally:
        watcher.os.name = real_name
    return mgr, started


def test_stop_ends_a_blocked_notify_thread_and_closes_its_handle(monkeypatch):
    k = _FakeKernel32()
    mgr, started = _run_thread_with_fake_kernel(monkeypatch, k)
    assert started
    thread = mgr._unc_notify_threads["w__unc_notify"]
    assert mgr.get_unc_notify_status("w")["mode"] == "realtime"
    t0 = time.monotonic()
    mgr._stop_unc_notify("w")
    assert time.monotonic() - t0 < 1.5
    assert not thread.is_alive()
    assert k.closed == [1001]


def test_error_87_disables_notify_and_reports_why(monkeypatch):
    k = _FakeKernel32(read_script=[(0, 87)])
    mgr, started = _run_thread_with_fake_kernel(monkeypatch, k)
    time.sleep(0.2)
    st = mgr.get_unc_notify_status("w")
    assert st["mode"] == "poll-only" and "87" in st["reason"]
    assert st["overflows"] == 0          # not counted as an overflow
    assert k.opened == 1                 # and no reopen was attempted
    assert k.closed == [1001]
    mgr._stop_unc_notify("w")


def test_overflow_is_counted_and_the_handle_reopened(monkeypatch):
    k = _FakeKernel32(read_script=[(0, 1022)])
    mgr, started = _run_thread_with_fake_kernel(monkeypatch, k)
    deadline = time.monotonic() + 5
    while k.opened < 2 and time.monotonic() < deadline:
        time.sleep(0.05)
    st = mgr.get_unc_notify_status("w")
    assert k.opened == 2 and st["overflows"] == 1 and st["last_overflow"]
    assert st["mode"] == "realtime"
    mgr._stop_unc_notify("w")
    assert sorted(k.closed) == [1001, 1002]


def test_dead_notify_thread_is_restarted_not_reported_as_running(monkeypatch):
    """A thread that ended on its own (gave up) used to make start() answer
    "already running" for ever."""
    dead = threading.Thread(target=lambda: None)
    dead.start()
    dead.join()
    k = _FakeKernel32()
    mgr = watcher.WatcherManager()
    mgr._unc_notify_threads["w__unc_notify"] = dead
    mgr._unc_notify_stop_events["w__unc_notify"] = threading.Event()
    import ctypes
    import types
    monkeypatch.setattr(ctypes, "windll", types.SimpleNamespace(kernel32=k), raising=False)
    monkeypatch.setattr(ctypes, "GetLastError", lambda: k.last_error, raising=False)
    real_name = watcher.os.name
    watcher.os.name = "nt"
    try:
        assert mgr._start_unc_notify("w", "//host/share", None)
    finally:
        watcher.os.name = real_name
    assert mgr._unc_notify_threads["w__unc_notify"] is not dead
    mgr._stop_unc_notify("w")
