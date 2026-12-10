"""diff_snapshots must report every deletion by default.

It used to stop after 500.  run_backup replaces the baseline snapshot with the
new one straight afterwards, so deletions past the cap were never reported by
this run or any later one (no delete marker, no history row).
"""
import json
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import backup_engine as be  # noqa: E402


def _snap(names):
    return {n: {"hash": "h" + n, "size": 1, "mtime": 1.0} for n in names}


def test_all_deletions_reported_by_default():
    old = _snap(f"f{i}" for i in range(1200))
    deleted = [c for c in be.diff_snapshots(old, {}) if c["type"] == "deleted"]
    assert len(deleted) == 1200


def test_explicit_cap_is_still_honoured():
    old = _snap(f"f{i}" for i in range(50))
    deleted = [c for c in be.diff_snapshots(old, {}, max_deletes=10) if c["type"] == "deleted"]
    assert len(deleted) == 10


def test_incremental_backup_records_every_deleted_file(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    dst.mkdir()
    n = 600
    for i in range(n):
        (src / f"f{i:04d}.txt").write_text(str(i))

    def run(prev, inc):
        return be.run_backup(str(src), str(dst), "w_t", "T", "local",
                             previous_snapshot=prev, incremental=inc)

    first = run(None, False)
    for i in range(n):
        os.remove(src / f"f{i:04d}.txt")
    (src / "keep.txt").write_text("k")
    second = run(first["snapshot"], True)
    manifest = json.loads((Path(second["backup_dir"]) / "MANIFEST.json").read_text(encoding="utf-8"))
    assert sum(1 for c in manifest["changes"] if c["type"] == "deleted") == n
