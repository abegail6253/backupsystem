"""JSON state files are flushed to disk before they replace the old file."""
import json
import os

import config_manager as cm


def test_atomic_json_write_fsyncs_before_replace(tmp_path, monkeypatch):
    order = []
    real_fsync, real_replace = os.fsync, os.replace
    monkeypatch.setattr(os, "fsync", lambda fd: (order.append("fsync"), real_fsync(fd))[1])
    monkeypatch.setattr(os, "replace", lambda a, b: (order.append("replace"), real_replace(a, b))[1])
    target = tmp_path / "state.json"
    cm._atomic_json_write(target, {"a": 1}, tmp_path)
    assert order == ["fsync", "replace"]
    assert json.loads(target.read_text()) == {"a": 1}


def test_atomic_json_write_survives_fsync_failure(tmp_path, monkeypatch):
    def boom(fd):
        raise OSError("no fsync here")
    monkeypatch.setattr(os, "fsync", boom)
    target = tmp_path / "state.json"
    cm._atomic_json_write(target, {"ok": True}, tmp_path)
    assert json.loads(target.read_text()) == {"ok": True}


def test_failed_write_leaves_old_file_and_no_temp(tmp_path):
    target = tmp_path / "state.json"
    cm._atomic_json_write(target, {"v": 1}, tmp_path)
    try:
        cm._atomic_json_write(target, {"v": object()}, tmp_path)   # not serialisable
    except TypeError:
        pass
    assert json.loads(target.read_text()) == {"v": 1}
    assert [p.name for p in tmp_path.iterdir()] == ["state.json"]
