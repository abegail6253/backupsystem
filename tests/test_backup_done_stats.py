"""_patch_watch_on_disk must update only the named fields of ONE watch, so a stale
in-memory config can never wipe a sibling watch's last_backup / backup_count."""
import copy
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
pytest.importorskip("PyQt6")
import desktop_app as da  # noqa: E402


def _disk():
    return {"watches": [
        {"id": "A", "last_backup": "2026-10-22T08:09:05", "backup_count": 2},
        {"id": "B", "last_backup": "2026-10-22T08:09:07", "backup_count": 1},   # written by worker
    ]}


def _run(monkeypatch, stale_mem, wid, updates, drop=()):
    disk = _disk()
    monkeypatch.setattr(da.config_manager, "load", lambda: copy.deepcopy(disk))
    saved = {}
    monkeypatch.setattr(da.config_manager, "save", lambda cfg: saved.update(copy.deepcopy(cfg)))
    stub = SimpleNamespace(cfg=stale_mem)
    da.MainWindow._patch_watch_on_disk(stub, wid, updates, drop)
    return saved, stub.cfg


def test_stale_memory_does_not_wipe_sibling_stats(monkeypatch):
    stale = {"watches": [{"id": "A", "backup_count": 0}, {"id": "B", "backup_count": 0}]}   # predates the worker save
    saved, mem = _run(monkeypatch, stale, "A", {"last_backup_status": "success"})
    by = {w["id"]: w for w in saved["watches"]}
    assert by["B"]["backup_count"] == 1 and by["B"]["last_backup"] == "2026-10-22T08:09:07"
    assert by["A"]["backup_count"] == 2 and by["A"]["last_backup_status"] == "success"
    assert mem["watches"][0]["last_backup_status"] == "success"      # mirrored into the live copy


def test_drop_removes_fields(monkeypatch):
    disk = _disk(); disk["watches"][0]["last_error"] = "boom"
    monkeypatch.setattr(da.config_manager, "load", lambda: copy.deepcopy(disk))
    saved = {}
    monkeypatch.setattr(da.config_manager, "save", lambda cfg: saved.update(copy.deepcopy(cfg)))
    stub = SimpleNamespace(cfg={"watches": [{"id": "A", "last_error": "boom"}]})
    da.MainWindow._patch_watch_on_disk(stub, "A", {"last_backup_status": "success"}, ("last_error",))
    assert "last_error" not in saved["watches"][0] and "last_error" not in stub.cfg["watches"][0]
