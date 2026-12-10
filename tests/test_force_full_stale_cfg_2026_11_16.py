"""BackupWorker's scheduled force-full stamp must not write a stale whole config.

BackupWorker keeps the ``cfg`` object it was constructed with.  A queued worker's
copy can predate a sibling watch's ``last_backup`` / ``backup_count`` reaching
disk (config_manager.update_watch_snapshot).  The force-full block used to call
``config_manager.save(cfg)`` and so reset the sibling to "Never backed up".
It now writes only ``last_force_full_at`` through ``update_watch_fields``.
"""
import ast
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import config_manager as cm  # noqa: E402


@pytest.fixture
def isolated_cfg(tmp_path, monkeypatch):
    monkeypatch.setattr(cm, "CONFIG_PATH", tmp_path / "config.json")
    monkeypatch.setattr(cm, "HISTORY_PATH", tmp_path / "history.json")
    if hasattr(cm, "SNAPSHOTS_DIR"):
        monkeypatch.setattr(cm, "SNAPSHOTS_DIR", tmp_path / "snaps")
    base = cm.load()
    base["watches"] = [
        {"id": "A", "name": "A", "source": "/a", "backup_count": 0, "last_backup": None},
        {"id": "B", "name": "B", "source": "/b", "backup_count": 5,
         "last_backup": "2026-11-01T00:00:00", "force_full_interval_days": 7},
    ]
    cm.save(base)
    return tmp_path


def _stats(cfg):
    return {w["id"]: (w["backup_count"], w["last_backup"]) for w in cfg["watches"]}


def test_field_level_stamp_keeps_sibling_stats(isolated_cfg):
    stale = cm.load()                       # the copy a queued worker B was built with
    cm.update_watch_snapshot(cm.load(), "A", {}, "2026-11-16T10:00:00", 100, "local")

    assert cm.update_watch_fields("B", last_force_full_at="2026-11-16T10:01:00Z")

    disk = cm.load()
    assert _stats(disk)["A"] == (1, "2026-11-16T10:00:00")
    assert next(w for w in disk["watches"] if w["id"] == "B")["last_force_full_at"] \
        == "2026-11-16T10:01:00Z"
    assert _stats(stale)["A"] == (0, None)  # proves the in-memory copy WAS stale


def test_backup_worker_run_never_saves_a_whole_config():
    """Structural guard: no ``config_manager.save(...)`` inside BackupWorker."""
    tree = ast.parse((ROOT / "desktop_app.py").read_text(encoding="utf-8-sig"))
    worker = next(n for n in ast.walk(tree)
                  if isinstance(n, ast.ClassDef) and n.name == "BackupWorker")
    bad = [n.lineno for n in ast.walk(worker)
           if isinstance(n, ast.Call) and isinstance(n.func, ast.Attribute)
           and n.func.attr == "save"
           and isinstance(n.func.value, ast.Name) and n.func.value.id == "config_manager"]
    assert not bad, f"BackupWorker saves a whole (possibly stale) config at line(s) {bad}"
