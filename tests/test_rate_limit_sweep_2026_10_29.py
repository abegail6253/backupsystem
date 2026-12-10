"""The in-process rate-limit stores must not grow for the life of the process."""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
os.environ.setdefault("BACKUPSYS_API_KEY", "testkeyforbackupsys_atleast32chars!!")

import backupsys_api as api  # noqa: E402


def _filled(n, ts):
    return {f"10.0.{i // 256}.{i % 256}": [ts] for i in range(n)}


def test_expired_keys_are_swept_once_the_store_is_large():
    now = 1_000_000.0
    store = _filled(api._RL_SWEEP_THRESHOLD + 500, now - 3600)   # all long expired
    api._rl_last_sweep.pop(id(store), None)
    assert api._sliding_window_allow(store, "1.2.3.4", 5, 60, now) is True
    assert list(store) == ["1.2.3.4"]


def test_live_keys_survive_the_sweep():
    now = 1_000_000.0
    store = _filled(api._RL_SWEEP_THRESHOLD + 10, now - 3600)
    store["live"] = [now - 5]
    api._rl_last_sweep.pop(id(store), None)
    api._sliding_window_allow(store, "new", 5, 60, now)
    assert "live" in store and "new" in store and len(store) == 2


def test_small_stores_are_left_alone():
    now = 1_000_000.0
    store = _filled(10, now - 3600)
    api._sliding_window_allow(store, "x", 5, 60, now)
    assert len(store) == 11


def test_sweep_runs_at_most_once_per_window():
    now = 1_000_000.0
    store = _filled(api._RL_SWEEP_THRESHOLD + 5, now)           # all still live
    api._rl_last_sweep.pop(id(store), None)
    api._sliding_window_allow(store, "a", 5, 60, now)           # sweeps, finds nothing
    n = len(store)
    # keys that expire a moment later are NOT scanned again until the next window slice
    api._sliding_window_allow(store, "b", 5, 60, now + 1)
    assert len(store) == n + 1


def test_limiting_behaviour_is_unchanged():
    store, now = {}, 1_000_000.0
    assert [api._sliding_window_allow(store, "ip", 3, 60, now + i) for i in range(5)] == \
           [True, True, True, False, False]
    assert api._sliding_window_allow(store, "ip", 3, 60, now + 61) is True
