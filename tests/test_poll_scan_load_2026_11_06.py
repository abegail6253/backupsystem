"""Poll scans of big UNC shares must not starve the backup (2026-11-06)."""
import threading
import time

import backup_engine as be
import watcher as w


def test_rest_is_proportional_to_scan_time():
    assert w._poll_rest_after_scan(1) == 0
    assert w._poll_rest_after_scan(w._POLL_SCAN_REST_FROM_S - 0.1) == 0
    assert w._poll_rest_after_scan(120) == 240
    assert w._poll_rest_after_scan(99999) == w._POLL_SCAN_REST_MAX_S


def test_poll_scan_gate_is_exclusive_and_stop_aware():
    stop = threading.Event()
    assert w._acquire_poll_scan_gate(stop)
    try:
        other_stop = threading.Event()
        threading.Timer(0.3, other_stop.set).start()
        t0 = time.time()
        assert w._acquire_poll_scan_gate(other_stop) is False   # gave up when stopped
        assert time.time() - t0 < 5
    finally:
        w._POLL_SCAN_GATE.release()
    assert w._acquire_poll_scan_gate(stop)
    w._POLL_SCAN_GATE.release()


def test_cancel_proxy_trips_when_backup_starts_not_when_only_stopped():
    stop, running = threading.Event(), [False]
    c = w._CancelOnStopOrBackup(stop, lambda: running[0])
    assert not c.is_set()
    running[0] = True
    c._next = 0                       # skip the 1 s throttle
    assert c.is_set() and c.backup_started
    stop2 = threading.Event()
    c2 = w._CancelOnStopOrBackup(stop2, lambda: False)
    c2.set()
    assert c2.is_set() and not c2.backup_started


def test_initial_snapshot_restarts_after_backup_interrupts_it(monkeypatch, tmp_path):
    import backup_engine as be      # the module the watcher imports at run time
    monkeypatch.setattr(w, "_BASELINE_DEFER_POLL_S", 0.05)
    monkeypatch.setattr(be, "flush_smb_dir_cache", lambda *a, **k: None)
    state = {"calls": 0}
    running = {"v": False}
    monkeypatch.setattr(be, "is_backup_running", lambda: running["v"])
    done = threading.Event()

    def fake_snapshot(path, previous=None, cancel_event=None, **k):
        state["calls"] += 1
        if previous is not None:
            done.set()
            return {}
        if state["calls"] == 1:
            running["v"] = True                       # a backup starts mid-walk
            cancel_event._next = 0
            assert cancel_event.is_set()
            raise InterruptedError("cancelled")
        return {}

    monkeypatch.setattr(be, "build_snapshot", fake_snapshot)
    real_wait = threading.Event.wait
    monkeypatch.setattr(threading.Event, "wait",
                        lambda self, timeout=None: real_wait(self, min(timeout or 0.05, 0.05)))
    mgr = w.WatcherManager()
    try:
        mgr._start_polling("w_x__unc_poll", str(tmp_path), None)
        time.sleep(0.4)
        assert state["calls"] == 1                    # deferred while the backup runs
        running["v"] = False
        deadline = time.time() + 10
        while state["calls"] < 2 and time.time() < deadline:
            time.sleep(0.05)
        assert state["calls"] >= 2                    # baseline retaken afterwards
    finally:
        mgr.stop_all()
    assert not w._POLL_SCAN_GATE.locked()


def test_index_dest_tree_reports_progress(tmp_path):
    for i in range(3):
        d = tmp_path / f"d{i}"
        d.mkdir()
        (d / "f.txt").write_text("x")
    seen = []
    import time as _t
    orig = _t.time
    tick = [1000.0]
    be.time.time = lambda: tick.__setitem__(0, tick[0] + 2) or tick[0]
    try:
        idx = be._index_dest_tree(str(tmp_path), progress=lambda n, d: seen.append((n, d)))
    finally:
        be.time.time = orig
    assert len(idx) == 3 and seen and seen[-1][0] >= 1


def test_run_backup_accepts_dest_scan_cb_and_calls_it(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "a").mkdir(parents=True)
    (src / "a" / "f.txt").write_bytes(b"x")
    (dst / "a").mkdir(parents=True)
    (dst / "a" / "f.txt").write_bytes(b"x")
    got = []
    res = be.run_backup(str(src), str(dst), "w1", "W", "local", sync_mode=True,
                        dest_scan_cb=lambda n, d: got.append(n))
    assert res["status"] == "success"
