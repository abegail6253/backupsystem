"""Regression tests for the 2026-12-04 review fixes in backup_engine."""
import json
import os
import time

import backup_engine as be


def test_single_file_unchanged_is_not_recopied(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir(); dst.mkdir()
    f = src / "f.txt"
    f.write_text("hello")
    r1 = be.run_backup(str(f), str(dst), "w", "w", "local")
    r2 = be.run_backup(str(f), str(dst), "w", "w", "local",
                       previous_snapshot=r1["snapshot"])
    assert r2["changes"] == []
    assert r2["files_copied"] == 0


def test_single_file_changed_is_still_detected(tmp_path):
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir(); dst.mkdir()
    f = src / "f.txt"
    f.write_text("hello")
    r1 = be.run_backup(str(f), str(dst), "w", "w", "local")
    f.write_text("hello world, longer")
    r2 = be.run_backup(str(f), str(dst), "w", "w", "local",
                       previous_snapshot=r1["snapshot"])
    assert [c["type"] for c in r2["changes"]] == ["modified"]


def test_backup_index_ignores_non_object_manifest(tmp_path):
    for name, body in (("20260101_000000__a", '{"backup_id": "1", "files_copied": 1}'),
                       ("20260102_000000__a", "[]"),
                       ("20260103_000000__a", "null")):
        d = tmp_path / name
        d.mkdir()
        (d / "MANIFEST.json").write_text(body)
    got = be.BackupIndex().get(str(tmp_path))
    assert [b["backup_id"] for b in got] == ["1"]


def test_throttler_ignores_malformed_schedule_entry():
    th = be.BackupThrottler(10, [{"start": "00:00", "end": "23:59", "max_mbps": None},
                                 {"start": "bad", "end": "23:59", "max_mbps": 1},
                                 "junk"])
    th.throttle(10)      # must not raise


def test_gdrive_allow_list_matches_encrypted_compressed_files(tmp_path, monkeypatch):
    if not be.CRYPTO_AVAILABLE:
        return
    from pathlib import Path
    seen = {}
    monkeypatch.setattr(be, "_is_gdrive_ready", lambda c: True)

    def fake(local, cfg, allowed_rel_paths=None):
        seen["allowed"] = sorted(allowed_rel_paths or [])
        return {"ok": True, "uploaded": 0}
    monkeypatch.setattr(be, "upload_to_gdrive", fake)
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir(); dst.mkdir()
    (src / "a.txt").write_text("hello")
    be.run_backup(str(src), str(dst), "w", "w", "gdrive",
                  cloud_config={"_dest_type": "gdrive"},
                  encrypt_key=be.generate_encryption_key(), compress=True)
    assert seen["allowed"] == ["a.txt"]
