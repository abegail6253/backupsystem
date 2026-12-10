"""Regression tests for the 2026-10-28 (b) review.

* UNC change-notify thread: OLD/NEW rename records are paired (the NEW half used
  to be dropped, so renames were queued with dest=None), and exclusion goes
  through the shared handlers.base.blacklist_excluded.
* config_manager.load(): a blank per-watch destination is not re-"migrated" (and
  re-saved, rotating every auto-backup) on every load().
* config_manager.load_history_strict(): a permanently corrupt history.json heals
  after one quarantined copy instead of blocking history logging forever.
"""
import ctypes
import json
import struct
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import config_manager  # noqa: E402
import watcher  # noqa: E402
from handlers.base import append_history_rows, blacklist_excluded  # noqa: E402


# ── shared exclusion function ────────────────────────────────────────────────
def test_blacklist_excluded_covers_files_below_a_path_style_folder():
    assert blacklist_excluded("f.txt", ("cache", "old", "f.txt"), ["cache/old"])
    assert blacklist_excluded("a.dat", ("cache", "a.dat"), ["cache/*.dat"])
    assert blacklist_excluded("o.bin", ("build", "o.bin"), ["build/"])
    assert not blacklist_excluded("f.txt", ("src", "f.txt"), ["cache/old", "*.tmp"])
    assert not blacklist_excluded("keep.docx", ("keep.docx",), ["!*.docx"])  # include marker ignored


# ── UNC notify thread (Windows API faked) ────────────────────────────────────
def _record(action: int, name: str, last: bool) -> bytes:
    raw = name.encode("utf-16-le")
    body = struct.pack("<III", 0, action, len(raw)) + raw
    body += b"\0" * (-len(body) % 4)                       # records are DWORD aligned
    if not last:
        body = struct.pack("<I", len(body)) + body[4:]      # NextEntryOffset
    return body


def _buffer(*records) -> bytes:
    return b"".join(_record(a, n, i == len(records) - 1) for i, (a, n) in enumerate(records))


class _FakeOs:
    """Stands in for the ``os`` module for the 'is this Windows?' check only."""
    def __init__(self, real):
        self.__dict__["_real"] = real

    name = "nt"

    def __getattr__(self, item):
        return getattr(self._real, item)


def _run_unc_notify(monkeypatch, reads, exclude_patterns):
    """Feed *reads* (a list of raw buffers) through the real notify thread."""
    import os as real_os
    mgr = watcher.WatcherManager()
    got = []
    pending = {}
    monkeypatch.setattr(watcher, "_pending", pending)
    queue = list(reads)
    done = threading.Event()

    # Plain functions (not bound methods): the notify thread sets .restype /
    # .argtypes on the kernel32 entry points like it does on real ctypes
    # function objects, and a bound method rejects attribute assignment.
    def CreateFileW(*a):
        return 5

    def CloseHandle(h):
        return 1

    def CancelIoEx(h, overlapped):
        return 1

    def ReadDirectoryChangesW(h, buf, size, sub, filt, ref, *rest):
        if queue:
            data = queue.pop(0)
            ctypes.memmove(buf, data, len(data))
            ref._obj.value = len(data)
            return 1
        mgr._stop_unc_notify("w1")      # nothing left: let the thread finish
        done.set()
        ref._obj.value = 0
        return 1

    K32 = SimpleNamespace(CreateFileW=CreateFileW, CloseHandle=CloseHandle,
                          CancelIoEx=CancelIoEx,
                          ReadDirectoryChangesW=ReadDirectoryChangesW)
    monkeypatch.setattr(ctypes, "windll", SimpleNamespace(kernel32=K32), raising=False)
    monkeypatch.setattr(ctypes, "GetLastError", lambda: 0, raising=False)
    # c_ulong is 4 bytes on Windows (where this code runs) but 8 on Linux.
    monkeypatch.setattr(ctypes, "c_ulong", ctypes.c_uint32)
    monkeypatch.setitem(sys.modules, "os", _FakeOs(real_os))
    try:
        started = mgr._start_unc_notify("w1", r"\\host\share", lambda w, e: got.append(e),
                                        exclude_patterns)
    finally:
        monkeypatch.setitem(sys.modules, "os", real_os)
    assert done.wait(5), "notify thread did not finish"
    time.sleep(0.1)
    assert started in (True, False)
    return got, pending


def _rows(got):
    return [(e["type"], Path(e["path"]).name, Path(e["dest"]).name if e["dest"] else None)
            for e in got]


def test_unc_rename_records_are_paired(monkeypatch):
    got, pending = _run_unc_notify(monkeypatch, [_buffer((4, "a.txt"), (5, "b.txt"))], [])
    assert _rows(got) == [("renamed", "a.txt", "b.txt")]
    assert pending["w1"][0]["dest"].endswith("b.txt")        # the backup needs the NEW name


def test_unc_rename_halves_in_separate_reads_still_pair(monkeypatch):
    got, _ = _run_unc_notify(monkeypatch,
                             [_buffer((4, "a.txt")), _buffer((5, "b.txt"))], [])
    assert _rows(got) == [("renamed", "a.txt", "b.txt")]


def test_unc_atomic_save_from_excluded_temp_name_is_a_modification(monkeypatch):
    got, _ = _run_unc_notify(monkeypatch, [_buffer((4, "doc.tmp"), (5, "doc.docx"))], ["*.tmp"])
    assert _rows(got) == [("modified", "doc.docx", None)]


def test_unc_rename_into_excluded_name_is_a_deletion(monkeypatch):
    got, _ = _run_unc_notify(monkeypatch, [_buffer((4, "doc.docx"), (5, "doc.tmp"))], ["*.tmp"])
    assert _rows(got) == [("deleted", "doc.docx", None)]


def test_unc_ordinary_events_and_path_style_exclusion(monkeypatch):
    got, _ = _run_unc_notify(
        monkeypatch,
        [_buffer((1, "new.txt"), (3, "edit.txt"), (2, "gone.txt"),
                 (1, "cache/old/inside.txt"))],
        ["cache/old"])
    assert _rows(got) == [("added", "new.txt", None), ("modified", "edit.txt", None),
                          ("deleted", "gone.txt", None)]


# ── config_manager ───────────────────────────────────────────────────────────
@pytest.fixture
def cfg_dir(tmp_path, monkeypatch):
    monkeypatch.setattr(config_manager, "CONFIG_PATH", tmp_path / "config.json")
    monkeypatch.setattr(config_manager, "HISTORY_PATH", tmp_path / "history.json")
    monkeypatch.setitem(config_manager._config_cache, "cfg", None)
    return tmp_path


def test_blank_watch_destination_does_not_resave_config_on_every_load(cfg_dir, monkeypatch):
    cfg = config_manager.load()
    cfg["destination"] = ""
    cfg["watches"] = [{"id": "w1", "name": "n", "path": str(cfg_dir), "destination": ""}]
    config_manager.save(cfg)
    config_manager.load()                       # may legitimately fill in missing template keys
    saves = []
    real_save = config_manager.save
    monkeypatch.setattr(config_manager, "save", lambda c: (saves.append(1), real_save(c))[1])
    for _ in range(4):
        config_manager.load()
    assert saves == []


def test_blank_watch_destination_still_inherits_the_global_one(cfg_dir):
    cfg = config_manager.load()
    cfg["destination"] = str(cfg_dir / "bk")
    cfg["watches"] = [{"id": "w1", "name": "n", "path": str(cfg_dir), "destination": ""}]
    config_manager.save(cfg)
    assert config_manager.load()["watches"][0]["destination"] == str(cfg_dir / "bk")


def test_non_dict_watch_entry_does_not_crash_load(cfg_dir):
    cfg = config_manager.load()
    cfg["watches"] = ["garbage", {"id": "w1", "name": "n", "path": "x", "destination": "d"}]
    (cfg_dir / "config.json").write_text(json.dumps(cfg), encoding="utf-8")
    config_manager._config_cache["cfg"] = None
    watches = config_manager.load()["watches"]
    assert [w["id"] for w in watches] == ["w1"]       # garbage dropped, valid entry kept


def test_corrupt_history_heals_after_one_quarantined_copy(cfg_dir):
    hist = cfg_dir / "history.json"
    hist.write_text("{ not json")
    with pytest.raises(ValueError):                         # first sighting: keep the copy, raise
        append_history_rows(config_manager, [{"type": "added", "path": "a"}])
    assert hist.read_text() == "{ not json"
    copies = list(cfg_dir.glob("history.json.corrupt-*"))
    assert len(copies) == 1 and copies[0].read_text() == "{ not json"

    append_history_rows(config_manager, [{"type": "added", "path": "b"}])   # now it recovers
    assert [r["path"] for r in json.loads(hist.read_text())] == ["b"]
    assert len(list(cfg_dir.glob("history.json.corrupt-*"))) == 1            # no copy flood
    append_history_rows(config_manager, [{"type": "added", "path": "c"}])
    assert [r["path"] for r in json.loads(hist.read_text())] == ["b", "c"]
