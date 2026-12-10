"""Regression tests: user hooks must never crash run_backup; config writes ride
out a briefly locked target file."""
import os
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import backup_engine as be  # noqa: E402
import config_manager as cm  # noqa: E402

# Bytes that are invalid in UTF-8 and in most code pages (what a hook that
# writes the "wrong" encoding produces on a cp932 / UTF-8 mismatch).
_BAD_OUT = f'"{sys.executable}" -c "import sys; sys.stdout.buffer.write(bytes([255, 254, 128]))"'


def _backup(tmp_path, **kw):
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    dst.mkdir()
    (src / "a.txt").write_text("hi")
    return be.run_backup(source=str(src), destination=str(dst), watch_id="w",
                         watch_name="T", storage_type="local", **kw)


def test_post_hook_with_undecodable_output_does_not_break_a_finished_backup(tmp_path):
    r = _backup(tmp_path, post_backup_cmd=_BAD_OUT)
    assert r["status"] == "success"


def test_pre_hook_with_undecodable_output_is_not_an_error(tmp_path):
    r = _backup(tmp_path, pre_backup_cmd=_BAD_OUT)
    assert r["status"] == "success"


def test_failing_pre_hook_still_aborts_the_backup(tmp_path):
    r = _backup(tmp_path, pre_backup_cmd=f'"{sys.executable}" -c "import sys; sys.exit(3)"')
    assert r["ok"] is False and "exit 3" in r["error"]


def test_run_user_hook_never_raises(monkeypatch):
    def boom(*a, **k):
        raise OSError("cannot spawn")
    monkeypatch.setattr(be.subprocess, "run", boom)
    rc, err = be._run_user_hook("anything")
    assert rc == -1 and "OSError" in err


def test_atomic_write_retries_a_briefly_locked_target(tmp_path, monkeypatch):
    real, calls = os.replace, {"n": 0}

    def flaky(a, b):
        calls["n"] += 1
        if calls["n"] < 3:
            raise PermissionError("sharing violation")
        return real(a, b)

    monkeypatch.setattr(os, "replace", flaky)
    monkeypatch.setattr(cm.time, "sleep", lambda s: None)
    target = tmp_path / "x.json"
    cm._atomic_json_write(target, {"a": 1}, tmp_path)
    assert calls["n"] == 3 and target.read_text() == '{"a": 1}'


def test_atomic_write_gives_up_on_a_permanent_lock_and_cleans_up(tmp_path, monkeypatch):
    def locked(a, b):
        raise PermissionError("locked")

    monkeypatch.setattr(os, "replace", locked)
    monkeypatch.setattr(cm.time, "sleep", lambda s: None)
    with pytest.raises(PermissionError):
        cm._atomic_json_write(tmp_path / "x.json", {"a": 1}, tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_atomic_write_does_not_retry_other_errors(tmp_path, monkeypatch):
    calls = {"n": 0}

    def bad(a, b):
        calls["n"] += 1
        raise OSError("disk full")

    monkeypatch.setattr(os, "replace", bad)
    with pytest.raises(OSError):
        cm._atomic_json_write(tmp_path / "x.json", {}, tmp_path)
    assert calls["n"] == 1
