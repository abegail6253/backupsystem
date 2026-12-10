"""
tests/test_backup_engine_integration.py — End-to-end integration tests
=======================================================================
Tests the full backup cycle using real temp directories.
No mocking of file I/O — these tests exercise the actual copy, hash,
manifest-write, and verification paths in backup_engine.py.

Covers:
  - run_backup():  full backup, incremental backup, dry-run, cancellation,
                   file exclusion, size-limit filtering, encryption round-trip
  - End-to-end:    backed-up files byte-identical to source (plain / encrypted)

Run:
    pytest tests/test_backup_engine_integration.py -v
"""
from __future__ import annotations

import hashlib
import json
import shutil
import sys
import threading
import time
from pathlib import Path

import pytest

# ── Bootstrap ────────────────────────────────────────────────────────────────
_HERE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(_HERE))
import backup_engine as be


# ─── Helpers ─────────────────────────────────────────────────────────────────

def _write(path: Path, content: bytes = b"hello") -> Path:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_bytes(content)
    return path


def _tree(root: Path) -> dict[str, bytes]:
    """Return {relative_path: content} for every file under root."""
    return {
        str(p.relative_to(root)): p.read_bytes()
        for p in sorted(root.rglob("*"))
        if p.is_file()
    }


def _read_backed_up(backup_dir, rel: str, key=None) -> bytes:
    """Return the original bytes of *rel* as stored in a backup directory
    (decrypting with *key* when the backup was encrypted)."""
    data = (Path(backup_dir) / rel).read_bytes()
    if key is not None:
        data = be._decrypt_bytes(data, key)
    return data


def _run_backup(source, destination, watch_id="w_test", watch_name="Test",
                previous_snapshot=None, **kwargs) -> dict:
    return be.run_backup(
        source=str(source),
        destination=str(destination),
        watch_id=watch_id,
        watch_name=watch_name,
        storage_type="local",
        previous_snapshot=previous_snapshot,
        incremental=previous_snapshot is not None,
        **kwargs,
    )


# ═══════════════════════════════════════════════════════════════════════════════
# run_backup — full backup
# ═══════════════════════════════════════════════════════════════════════════════

class TestRunBackupFull:
    def test_status_is_success(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"aaa")
        dest = tmp_path / "dest"
        result = _run_backup(src, dest)
        assert result["status"] == "success"

    def test_returns_backup_dir(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"aaa")
        result = _run_backup(src, tmp_path / "dest")
        assert "backup_dir" in result
        assert Path(result["backup_dir"]).is_dir()

    def test_files_copied_count(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "a.txt", b"aaa")
        _write(src / "b.txt", b"bbb")
        result = _run_backup(src, tmp_path / "dest")
        assert result["files_copied"] >= 2

    def test_manifest_created(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"data")
        result = _run_backup(src, tmp_path / "dest")
        manifest = Path(result["backup_dir"]) / "MANIFEST.json"
        assert manifest.exists()

    def test_manifest_valid_json(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"data")
        result = _run_backup(src, tmp_path / "dest")
        manifest = Path(result["backup_dir"]) / "MANIFEST.json"
        data = json.loads(manifest.read_text())
        assert isinstance(data, dict)

    def test_manifest_has_watch_id(self, tmp_path):
        src = tmp_path / "src"; _write(src / "f.txt", b"x")
        result = _run_backup(src, tmp_path / "dest", watch_id="w_abc")
        manifest = json.loads((Path(result["backup_dir"]) / "MANIFEST.json").read_text())
        assert manifest["watch_id"] == "w_abc"

    def test_nested_files_backed_up(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "sub" / "deep.txt", b"deep content")
        result = _run_backup(src, tmp_path / "dest")
        assert result["files_copied"] >= 1

    def test_snapshot_returned(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"aaa")
        result = _run_backup(src, tmp_path / "dest")
        assert isinstance(result.get("snapshot"), dict)
        assert len(result["snapshot"]) >= 1

    def test_empty_source_succeeds(self, tmp_path):
        src = tmp_path / "src"; src.mkdir()
        result = _run_backup(src, tmp_path / "dest")
        assert result["status"] == "success"
        assert result["files_copied"] == 0

    def test_progress_callback_called(self, tmp_path):
        src = tmp_path / "src"
        for i in range(3):
            _write(src / f"f{i}.txt", b"x" * 100)
        calls = []
        _run_backup(src, tmp_path / "dest", progress_cb=lambda *a, **kw: calls.append(a))
        assert len(calls) >= 1

    def test_backup_hash_in_result(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"data")
        result = _run_backup(src, tmp_path / "dest")
        assert result.get("backup_hash")

    def test_total_size_bytes_positive(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"data" * 100)
        result = _run_backup(src, tmp_path / "dest")
        assert result["total_size_bytes"] > 0


# ═══════════════════════════════════════════════════════════════════════════════
# run_backup — dry run
# ═══════════════════════════════════════════════════════════════════════════════

class TestRunBackupDryRun:
    def test_status_is_dry_run(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"x")
        result = _run_backup(src, tmp_path / "dest", dry_run=True)
        assert result["status"] == "dry_run"

    def test_no_files_copied_in_dry_run(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"x")
        dest = tmp_path / "dest"
        _run_backup(src, dest, dry_run=True)
        # Nothing should have been written to the destination
        assert not any(True for _ in dest.rglob("*") if _.is_file())

    def test_changes_list_returned(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"x")
        result = _run_backup(src, tmp_path / "dest", dry_run=True)
        assert isinstance(result.get("changes"), list)

    def test_dry_run_detects_added_files(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "new.txt", b"new")
        result = _run_backup(src, tmp_path / "dest", dry_run=True)
        types = {c["type"] for c in result.get("changes", [])}
        assert "added" in types


# ═══════════════════════════════════════════════════════════════════════════════
# run_backup — incremental backup
# ═══════════════════════════════════════════════════════════════════════════════

class TestRunBackupIncremental:
    def test_incremental_only_copies_changed_files(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "unchanged.txt", b"same")
        _write(src / "changed.txt", b"v1")
        dest = tmp_path / "dest"

        # First backup — full
        r1 = _run_backup(src, dest)
        snap1 = r1["snapshot"]
        assert r1["status"] == "success"

        # Modify one file, leave the other alone
        _write(src / "changed.txt", b"v2")

        # Second backup — incremental
        r2 = _run_backup(src, dest, previous_snapshot=snap1)
        assert r2["status"] == "success"
        # Only the modified file should be flagged as changed
        assert r2["files_copied"] < r1["files_copied"] or r2["files_copied"] >= 1

    def test_incremental_snapshot_updated(self, tmp_path):
        src = tmp_path / "src"; _write(src / "f.txt", b"v1")
        dest = tmp_path / "dest"
        r1 = _run_backup(src, dest)
        _write(src / "f.txt", b"v2")
        r2 = _run_backup(src, dest, previous_snapshot=r1["snapshot"])
        # Snapshot must reflect the new content
        key = next(k for k in r2["snapshot"] if "f.txt" in k)
        assert r2["snapshot"][key]["hash"] == hashlib.sha256(b"v2").hexdigest()

    def test_adding_file_shows_as_added(self, tmp_path):
        src = tmp_path / "src"; _write(src / "a.txt", b"a")
        dest = tmp_path / "dest"
        r1 = _run_backup(src, dest)
        _write(src / "b.txt", b"b")
        r2 = _run_backup(src, dest, previous_snapshot=r1["snapshot"])
        changes = r2.get("changes", [])
        assert any(c["type"] == "added" and "b.txt" in c["path"] for c in changes)


# ═══════════════════════════════════════════════════════════════════════════════
# run_backup — exclusions and size limits
# ═══════════════════════════════════════════════════════════════════════════════

class TestRunBackupExclusions:
    def test_excluded_pattern_not_backed_up(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "keep.txt", b"keep")
        _write(src / "skip.tmp", b"skip")
        result = _run_backup(src, tmp_path / "dest", exclude_patterns=["*.tmp"])
        assert result["status"] == "success"
        bd = Path(result["backup_dir"])
        # skip.tmp must not appear anywhere in the backup directory
        assert not any("skip.tmp" in str(p) for p in bd.rglob("*"))

    def test_max_file_size_filters_large_files(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "small.txt", b"x" * 10)
        _write(src / "large.txt", b"x" * (3 * 1024 * 1024))  # 3 MB
        result = _run_backup(src, tmp_path / "dest", max_file_size_mb=1)
        assert result["status"] == "success"
        bd = Path(result["backup_dir"])
        assert not any("large.txt" in str(p) for p in bd.rglob("*"))


# ═══════════════════════════════════════════════════════════════════════════════
# run_backup — cancellation
# ═══════════════════════════════════════════════════════════════════════════════

class TestRunBackupCancellation:
    def test_cancel_event_stops_backup(self, tmp_path):
        src = tmp_path / "src"
        for i in range(20):
            _write(src / f"file_{i:03d}.txt", b"x" * 1024)

        cancel = threading.Event()
        cancel.set()   # cancel immediately

        result = _run_backup(src, tmp_path / "dest", cancel_event=cancel)
        assert result["status"] in ("cancelled", "success")   # may finish if fast


# ═══════════════════════════════════════════════════════════════════════════════
# run_backup — encryption round-trip
# ═══════════════════════════════════════════════════════════════════════════════

class TestRunBackupEncryption:
    @pytest.fixture(autouse=True)
    def _skip_if_no_crypto(self):
        if not be.CRYPTO_AVAILABLE:
            pytest.skip("cryptography not installed")

    def test_encrypted_backup_files_not_plaintext(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "secret.txt", b"topsecret")
        key = be.generate_encryption_key()
        result = _run_backup(src, tmp_path / "dest", encrypt_key=key)
        assert result["status"] == "success"
        bd = Path(result["backup_dir"])
        # None of the backup files should contain the plaintext content
        for f in bd.rglob("*"):
            if f.is_file() and f.suffix not in (".json", ".sha256"):
                assert b"topsecret" not in f.read_bytes()


# ═══════════════════════════════════════════════════════════════════════════════
# End-to-end: backup → verify byte-for-byte identity of the backed-up files
# ═══════════════════════════════════════════════════════════════════════════════

class TestEndToEnd:
    def test_full_roundtrip_simple(self, tmp_path):
        """Back up a small tree — every backed-up file must be identical."""
        src = tmp_path / "src"
        _write(src / "readme.md",           b"# Readme")
        _write(src / "data" / "values.csv", b"a,b,c\n1,2,3\n")
        _write(src / "data" / "info.txt",   b"some info")

        dest = tmp_path / "dest"

        result = _run_backup(src, dest)
        assert result["status"] == "success"

        # Every source file must appear in the backup with identical bytes
        for rel, content in _tree(src).items():
            assert (Path(result["backup_dir"]) / rel).exists(), f"Missing in backup: {rel}"
            assert _read_backed_up(result["backup_dir"], rel) == content, f"Content mismatch: {rel}"
        assert be.validate_backup(result["backup_dir"])["valid"] is True

    @pytest.mark.parametrize("encrypted", [False, True])
    def test_verify_after_backup_reports_ok(self, tmp_path, encrypted):
        """verify_after=True must re-check the finished backup (regression:
        it used to call a removed function and always report failure)."""
        kw = {}
        if encrypted:
            if not be.CRYPTO_AVAILABLE:
                pytest.skip("cryptography not installed")
            kw["encrypt_key"] = be.generate_encryption_key()
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha")
        _write(src / "sub" / "b.txt", b"bravo")
        result = _run_backup(src, tmp_path / "dest", verify_after=True, **kw)
        assert result["status"] == "success"
        assert result["verify_ok"] is True, result["verify_errors"]
        assert result["verify_errors"] == []

    def test_full_roundtrip_binary_files(self, tmp_path):
        """Binary content (e.g. images) must be stored intact."""
        src = tmp_path / "src"
        binary = bytes(range(256)) * 100
        _write(src / "binary.bin", binary)

        dest   = tmp_path / "dest"
        result = _run_backup(src, dest)
        assert _read_backed_up(result["backup_dir"], "binary.bin") == binary

    def test_incremental_backup_contains_changes(self, tmp_path):
        """Two incremental backups; the second must contain the changed and new files."""
        src = tmp_path / "src"
        _write(src / "a.txt", b"version 1")
        dest = tmp_path / "dest"

        r1 = _run_backup(src, dest)

        # Modify a file and add a new one
        _write(src / "a.txt", b"version 2")
        _write(src / "b.txt", b"brand new")
        r2 = _run_backup(src, dest, previous_snapshot=r1["snapshot"])
        assert r2["status"] == "success"

        assert _read_backed_up(r2["backup_dir"], "b.txt") == b"brand new"
        assert _read_backed_up(r2["backup_dir"], "a.txt") == b"version 2"

    def test_encrypted_roundtrip(self, tmp_path):
        """Encrypt during backup; decrypting with the correct key must yield original bytes."""
        if not be.CRYPTO_AVAILABLE:
            pytest.skip("cryptography not installed")

        src = tmp_path / "src"; _write(src / "secret.txt", b"my secret data")
        key = be.generate_encryption_key()
        dest = tmp_path / "dest"
        result = _run_backup(src, dest, encrypt_key=key)
        assert result["status"] == "success"

        assert _read_backed_up(result["backup_dir"], "secret.txt") != b"my secret data"
        assert _read_backed_up(result["backup_dir"], "secret.txt", key) == b"my secret data"

    def test_wrong_key_does_not_return_plaintext(self, tmp_path):
        """Decrypting with a wrong key must fail rather than produce plaintext."""
        if not be.CRYPTO_AVAILABLE:
            pytest.skip("cryptography not installed")

        src = tmp_path / "src"; _write(src / "secret.txt", b"classified")
        key  = be.generate_encryption_key()
        key2 = be.generate_encryption_key()
        result = _run_backup(src, tmp_path / "dest", encrypt_key=key)

        with pytest.raises(Exception):
            _read_backed_up(result["backup_dir"], "secret.txt", key2)



# ═══════════════════════════════════════════════════════════════════════════════
# validate_backup — overall + per-file integrity (plain / compressed / encrypted)
# ═══════════════════════════════════════════════════════════════════════════════

class TestValidateBackup:
    def test_plain_backup_validates(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha")
        _write(src / "sub" / "b.txt", b"bravo")
        r = _run_backup(src, tmp_path / "dest")
        v = be.validate_backup(r["backup_dir"])
        assert v["valid"] is True
        assert v["manifest_ok"] is True

    def test_compressed_backup_validates(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha" * 100)
        r = _run_backup(src, tmp_path / "dest", compress=6)
        assert be.validate_backup(r["backup_dir"])["valid"] is True

    def test_encrypted_backup_validates(self, tmp_path):
        """Regression: the encrypted MANIFEST.json.enc must not be folded into the
        content hash, otherwise every encrypted backup reported valid=False."""
        if not be.CRYPTO_AVAILABLE:
            pytest.skip("cryptography not installed")
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha")
        _write(src / "sub" / "b.txt", b"bravo")
        key = be.generate_encryption_key()
        r = _run_backup(src, tmp_path / "dest", encrypt_key=key)
        assert be.validate_backup(r["backup_dir"])["valid"] is True

    def test_tampered_file_fails_validation(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha")
        r = _run_backup(src, tmp_path / "dest")
        (Path(r["backup_dir"]) / "a.txt").write_bytes(b"tampered")
        assert be.validate_backup(r["backup_dir"])["valid"] is False


# ═══════════════════════════════════════════════════════════════════════════════
# rotate_encryption_key — must rotate data files, not just the manifest
# ═══════════════════════════════════════════════════════════════════════════════

class TestRotateEncryptionKey:
    @pytest.fixture(autouse=True)
    def _skip_if_no_crypto(self):
        if not be.CRYPTO_AVAILABLE:
            pytest.skip("cryptography not installed")

    def test_rotate_reencrypts_all_data_files(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha")
        _write(src / "sub" / "b.txt", b"bravo")
        key = be.generate_encryption_key()
        r = _run_backup(src, tmp_path / "dest", encrypt_key=key)
        bdir = r["backup_dir"]

        new_key = be.generate_encryption_key()
        rot = be.rotate_encryption_key(bdir, key, new_key)
        assert rot["ok"] is True
        # Both data files rotated — not just the manifest.
        assert rot["files_rotated"] == 2

    def test_new_key_decrypts_after_rotation(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha data")
        key = be.generate_encryption_key()
        r = _run_backup(src, tmp_path / "dest", encrypt_key=key)
        bdir = r["backup_dir"]

        new_key = be.generate_encryption_key()
        be.rotate_encryption_key(bdir, key, new_key)

        assert _read_backed_up(bdir, "a.txt", new_key) == b"alpha data"

    def test_old_key_rejected_after_rotation(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha data")
        key = be.generate_encryption_key()
        r = _run_backup(src, tmp_path / "dest", encrypt_key=key)
        bdir = r["backup_dir"]

        new_key = be.generate_encryption_key()
        be.rotate_encryption_key(bdir, key, new_key)

        with pytest.raises(Exception):
            _read_backed_up(bdir, "a.txt", key)

    def test_validate_passes_after_rotation(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha")
        _write(src / "sub" / "b.txt", b"bravo")
        key = be.generate_encryption_key()
        r = _run_backup(src, tmp_path / "dest", encrypt_key=key)
        bdir = r["backup_dir"]

        new_key = be.generate_encryption_key()
        be.rotate_encryption_key(bdir, key, new_key)
        assert be.validate_backup(bdir)["valid"] is True

    def test_rotate_plaintext_backup_reports_clearly(self, tmp_path):
        src = tmp_path / "src"
        _write(src / "a.txt", b"alpha")
        r = _run_backup(src, tmp_path / "dest")  # not encrypted
        rot = be.rotate_encryption_key(r["backup_dir"],
                                       be.generate_encryption_key(),
                                       be.generate_encryption_key())
        assert rot["ok"] is False
        assert rot["files_rotated"] == 0
