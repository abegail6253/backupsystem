"""Regressions (2026-11-23).

1. A file that failed to copy must not stay in the returned snapshot: the app
   saves it as the baseline of the next incremental run (also after a
   "partial_failure"), and the file was then "unchanged" forever.
2. BackupIndex.get(): an invalidate() that lands while the listing is being
   rebuilt must not be lost (the stale listing was cached for the whole TTL).
"""
import builtins
import sys
import threading
from pathlib import Path

_HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_HERE))
import backup_engine as be  # noqa: E402


def _write(p: Path, data: bytes) -> None:
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_bytes(data)


def _run(src, dest, prev=None):
    return be.run_backup(source=str(src), destination=str(dest), watch_id="w",
                         watch_name="T", storage_type="local",
                         previous_snapshot=prev, incremental=prev is not None)


def test_failed_file_is_not_in_snapshot_and_is_retried(tmp_path, monkeypatch):
    src, dest = tmp_path / "src", tmp_path / "dest"
    _write(src / "ok.txt", b"ok")
    _write(src / "bad.txt", b"bad")

    real_open = builtins.open

    def fake_open(file, mode="r", *a, **kw):
        if "r" in str(mode) and str(file).endswith("bad.txt"):
            raise PermissionError("locked")
        return real_open(file, mode, *a, **kw)

    monkeypatch.setattr(builtins, "open", fake_open)
    r1 = _run(src, dest)
    monkeypatch.undo()

    assert r1["status"] == "partial_failure", r1["status"]
    assert any(f["path"] == "bad.txt" for f in r1["failed_files"])
    assert "bad.txt" not in r1["snapshot"]
    assert "ok.txt" in r1["snapshot"]

    # Next incremental run with the saved snapshot picks the file up again.
    r2 = _run(src, dest, prev=r1["snapshot"])
    assert any(c["path"] == "bad.txt" for c in r2["changes"]), r2["changes"]
    assert "bad.txt" in r2["snapshot"]
    copied = [p.name for p in Path(r2["backup_dir"]).rglob("*") if p.is_file()]
    assert "bad.txt" in copied


def test_backup_index_invalidate_during_rebuild_is_not_lost(tmp_path, monkeypatch):
    dest = tmp_path / "d"
    dest.mkdir()
    idx = be.BackupIndex()
    idx.invalidate(str(dest))
    key = idx._norm(str(dest))

    real_iterdir = Path.iterdir
    fired = []

    def slow_iterdir(self):
        if not fired and str(self) == key:
            fired.append(1)
            idx.invalidate(str(dest))          # backup finished mid-listing
        return real_iterdir(self)

    monkeypatch.setattr(Path, "iterdir", slow_iterdir)
    idx.get(str(dest))
    monkeypatch.undo()
    assert fired
    # The rebuilt listing was stale: it must not be trusted for the TTL.
    assert key in idx._dirty or key not in idx._cache
