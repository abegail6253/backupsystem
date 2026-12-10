"""Follow-up to test_scan_stall_2026_11_09: the stall error must not be swallowed.

1. run_backup's destination check used `except Exception` -> a stalled
   destination listing (ScanStalledError) was logged as "pre-scan failed -
   falling back to full copy", i.e. the 58 000-file share was re-copied in full
   to a link that had just been found dead.  It must fail the run instead.
2. The UNC poll thread took its first snapshot outside any try/except, so the
   new ScanStalledError ended the thread silently (no more change detection for
   that watch until restart).  It must retry later.
"""
import threading
import time

import pytest

import backup_engine as be
import watcher as w


def _stall(*a, **k):
    raise be.ScanStalledError("listing did not answer")


@pytest.mark.parametrize("seeded", [False, True])
def test_stalled_destination_listing_fails_the_run_not_full_copy(tmp_path, monkeypatch, seeded):
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "a").mkdir(parents=True)
    (src / "a" / "f.txt").write_bytes(b"x")
    dst.mkdir()
    if seeded:                                   # 2nd run: previous snapshot exists
        be.run_backup(str(src), str(dst), "w1", "W", "local", sync_mode=True)
        (src / "a" / "g.txt").write_bytes(b"y")
        shutil_target = dst / "a" / "g.txt"
    else:
        shutil_target = dst / "a" / "f.txt"
    monkeypatch.setattr(be, "_index_dest_tree", _stall)
    try:
        res = be.run_backup(str(src), str(dst), "w1", "W", "local", sync_mode=True)
    except be.ScanStalledError:
        res = {"status": "failed"}
    assert res["status"] != "success"
    assert not shutil_target.exists()            # nothing was copied blindly


def test_poll_thread_survives_stalled_initial_snapshot(monkeypatch, tmp_path):
    import backup_engine as be      # the module the watcher imports at run time
    monkeypatch.setattr(w, "_BASELINE_DEFER_POLL_S", 0.05)
    monkeypatch.setattr(w, "_BASELINE_STALL_RETRY_S", 0.05, raising=False)
    monkeypatch.setattr(be, "flush_smb_dir_cache", lambda *a, **k: None)
    monkeypatch.setattr(be, "is_backup_running", lambda: False)
    calls = {"n": 0}
    done = threading.Event()

    def fake_snapshot(path, previous=None, cancel_event=None, **k):
        calls["n"] += 1
        if previous is None and calls["n"] == 1:
            raise be.ScanStalledError("dead link")
        if previous is not None:
            done.set()
        return {}

    monkeypatch.setattr(be, "build_snapshot", fake_snapshot)
    real_wait = threading.Event.wait
    monkeypatch.setattr(threading.Event, "wait",
                        lambda self, timeout=None: real_wait(self, min(timeout or 0.05, 0.05)))
    mgr = w.WatcherManager()
    try:
        mgr._start_polling("w_x__unc_poll", str(tmp_path), None)
        deadline = time.time() + 10
        while calls["n"] < 2 and time.time() < deadline:
            time.sleep(0.05)
        assert calls["n"] >= 2                   # snapshot was retried, thread alive
        assert mgr._poll_threads["w_x__unc_poll"].is_alive()
    finally:
        mgr.stop_all()
    assert not w._POLL_SCAN_GATE.locked()
