"""A burst of deletes on a share must not sleep 2 s per file.

_record() retries NetSessionEnum up to 5 x 0.5 s for a DELETE (the SMB session
may be closing).  When no usable session exists that used to be repeated for
every deleted file on the single watchdog dispatcher thread, so deleting 1000
files on a share stalled the watch for ~30 minutes.  After one failed full
retry sequence the following deletes of the same host look up once.
"""
import sys
import types
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402
from handlers import base  # noqa: E402
from handlers.base import BaseEventHandler  # noqa: E402

UNC = "\\\\fileserver\\share\\dir\\f{}.txt"


class _FakeStop:
    """Stands in for index.stop so the retry pause costs no real time."""

    def __init__(self):
        self.waits = 0

    def wait(self, timeout=None):
        self.waits += 1
        return False

    def is_set(self):
        return False

    def set(self):
        pass


@pytest.fixture
def env(monkeypatch):
    fake = types.ModuleType("win32net")
    fake.NetUseAdd = lambda *a, **k: None
    fake.NetFileEnum = lambda *a, **k: ([], 0, 0)
    monkeypatch.setitem(sys.modules, "win32net", fake)
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)
    monkeypatch.setattr(base, "_smb_retry_failed_at", {})
    state = types.SimpleNamespace(calls=0, sessions=[])

    def _enum(host):
        state.calls += 1
        return list(state.sessions)

    monkeypatch.setattr(watcher, "_get_net_session_enum_fn",
                        lambda prefix="": _enum)
    h = BaseEventHandler("w1", None, [], {"username": "u", "password": "p"}, root=None)
    h.index.stop = _FakeStop()
    state.h = h
    return state


def test_first_delete_retries_then_burst_does_not(env):
    for i in range(6):
        assert env.h._record("deleted", UNC.format(i)) is not None
    # 5 attempts for the first delete, then one lookup for each of the others.
    assert env.calls == 5 + 5
    assert env.h.index.stop.waits == 4          # pauses only in the first sequence


def test_found_session_resets_the_back_off(env):
    env.h._record("deleted", UNC.format(0))     # fails -> back-off starts
    assert base._smb_retries_suppressed("fileserver")
    env.sessions = [{"client_name": "\\\\otherpc", "user_name": "bob",
                     "idle_time": 1, "active_time": 2}]
    entry = env.h._record("deleted", UNC.format(1))
    assert entry["smb_sessions_snapshot"][0]["username"] == "bob"
    assert not base._smb_retries_suppressed("fileserver")


def test_back_off_expires(env, monkeypatch):
    env.h._record("deleted", UNC.format(0))
    key = "fileserver"
    base._smb_retry_failed_at[key] -= base._SMB_RETRY_BACKOFF_S + 1
    assert not base._smb_retries_suppressed(key)
    before = env.calls
    env.h._record("deleted", UNC.format(1))
    assert env.calls - before == 5              # full retry sequence again


def test_failed_non_delete_lookup_does_not_start_back_off(env):
    env.h._record("modified", UNC.format(0))
    assert not base._smb_retries_suppressed("fileserver")
    before = env.calls
    env.h._record("deleted", UNC.format(1))
    assert env.calls - before == 5


def test_local_paths_never_touch_the_back_off(env, tmp_path):
    env.h._record("deleted", str(tmp_path / "x.txt"))
    assert env.calls == 0
    assert base._smb_retry_failed_at == {}


def test_stopped_watch_does_not_start_the_back_off(env):
    """stop() wakes the retry pause; that cut-short lookup proves nothing about
    the host, so it must not suppress the retries of later deletes."""
    class _Stopped(_FakeStop):
        def wait(self, timeout=None):
            self.waits += 1
            return True
    env.h.index.stop = _Stopped()
    env.h._record("deleted", UNC.format(0))
    assert env.calls == 1                       # aborted after the first attempt
    assert not base._smb_retries_suppressed("fileserver")
