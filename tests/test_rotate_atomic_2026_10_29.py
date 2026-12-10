"""Key rotation is all-or-nothing (failure-injection tests).

A backup whose files are split between two keys is worse than a failed
rotation, so rotate_encryption_key() stages + verifies everything first, swaps
with a revert path, and writes the manifest last.
"""
import os
from pathlib import Path

import pytest

import backup_engine as be

pytestmark = pytest.mark.skipif(not be.CRYPTO_AVAILABLE, reason="cryptography not installed")


def _make_backup(tmp_path, files):
    src = tmp_path / "src"
    for rel, data in files.items():
        p = src / rel
        p.parent.mkdir(parents=True, exist_ok=True)
        p.write_bytes(data)
    key = be.generate_encryption_key()
    r = be.run_backup(source=str(src), destination=str(tmp_path / "dest"),
                      watch_id="w_t", watch_name="T", storage_type="local",
                      previous_snapshot=None, incremental=False, encrypt_key=key)
    return Path(r["backup_dir"]), key


def _dir_bytes(bd):
    return {str(p.relative_to(bd)): p.read_bytes()
            for p in sorted(bd.rglob("*")) if p.is_file()}


def _artifacts(bd):
    return [p for p in bd.rglob("*")
            if p.name.endswith((be._ROTATE_STAGE_SUFFIX, be._ROTATE_OLD_SUFFIX))]


def _decrypts_with(bd, files, key):
    for rel, data in files.items():
        if be._decrypt_bytes((bd / rel).read_bytes(), key) != data:
            return False
    return True


FILES = {"a.txt": b"alpha " * 50, "sub/b.txt": b"bravo " * 50, "c.bin": bytes(range(256))}


def test_success_leaves_no_artifacts_and_validates(tmp_path):
    bd, old = _make_backup(tmp_path, FILES)
    new = be.generate_encryption_key()
    r = be.rotate_encryption_key(str(bd), old, new)
    assert r["ok"] is True and r["files_rotated"] == len(FILES)
    assert _artifacts(bd) == []
    assert _decrypts_with(bd, FILES, new)
    assert be.validate_backup(str(bd))["valid"] is True


def test_encrypt_failure_on_second_file_changes_nothing(tmp_path, monkeypatch):
    bd, old = _make_backup(tmp_path, FILES)
    before = _dir_bytes(bd)
    real, calls = be._encrypt_file, {"n": 0}

    def flaky(src, dst, key):
        calls["n"] += 1
        if calls["n"] == 2:
            raise OSError("disk full")
        return real(src, dst, key)

    monkeypatch.setattr(be, "_encrypt_file", flaky)
    r = be.rotate_encryption_key(str(bd), old, be.generate_encryption_key())
    assert r["ok"] is False and r["files_rotated"] == 0
    assert any("disk full" in e for e in r["errors"])
    assert _dir_bytes(bd) == before          # every file + manifest + sha untouched
    assert _artifacts(bd) == []
    assert _decrypts_with(bd, FILES, old)


def test_verification_mismatch_changes_nothing(tmp_path, monkeypatch):
    bd, old = _make_backup(tmp_path, FILES)
    before = _dir_bytes(bd)
    new = be.generate_encryption_key()
    real = be._decrypt_file

    def lying(src, dst, key):
        real(src, dst, key)
        if key == new:                       # the staged copy "decrypts" to junk
            Path(dst).write_bytes(b"garbage")

    monkeypatch.setattr(be, "_decrypt_file", lying)
    r = be.rotate_encryption_key(str(bd), old, new)
    assert r["ok"] is False
    assert any("verification" in e for e in r["errors"])
    assert _dir_bytes(bd) == before and _artifacts(bd) == []


def test_wrong_old_key_changes_nothing(tmp_path):
    bd, old = _make_backup(tmp_path, FILES)
    before = _dir_bytes(bd)
    r = be.rotate_encryption_key(str(bd), be.generate_encryption_key(),
                                 be.generate_encryption_key())
    assert r["ok"] is False and r["files_rotated"] == 0
    assert _dir_bytes(bd) == before and _artifacts(bd) == []


def test_corrupt_data_file_aborts_before_any_swap(tmp_path):
    bd, old = _make_backup(tmp_path, FILES)
    (bd / "sub" / "b.txt").write_bytes(b"not ciphertext at all")
    before = _dir_bytes(bd)
    r = be.rotate_encryption_key(str(bd), old, be.generate_encryption_key())
    assert r["ok"] is False
    assert _dir_bytes(bd) == before and _artifacts(bd) == []
    # The files that were fine are still readable with the OLD key.
    assert _decrypts_with(bd, {k: v for k, v in FILES.items() if k != "sub/b.txt"}, old)


@pytest.mark.parametrize("fail_at", range(1, 13))
def test_os_replace_failure_at_any_step_is_all_or_nothing(tmp_path, monkeypatch, fail_at):
    """Whichever rename fails, the backup is entirely old-key or entirely new-key."""
    bd, old = _make_backup(tmp_path, FILES)
    before = _dir_bytes(bd)
    new = be.generate_encryption_key()
    real, calls = os.replace, {"n": 0}

    def flaky(a, b, *args, **kw):
        calls["n"] += 1
        if calls["n"] == fail_at:
            raise PermissionError("locked by another process")
        return real(a, b, *args, **kw)

    monkeypatch.setattr(os, "replace", flaky)
    r = be.rotate_encryption_key(str(bd), old, new)
    monkeypatch.undo()

    assert _artifacts(bd) == []
    if r["ok"]:                              # fail_at beyond the number of renames
        assert _decrypts_with(bd, FILES, new)
        assert be.validate_backup(str(bd))["valid"] is True
    else:
        assert r["files_rotated"] == 0
        assert _dir_bytes(bd) == before
        assert _decrypts_with(bd, FILES, old)
        assert be.validate_backup(str(bd))["valid"] is True


def test_manifest_is_swapped_last(tmp_path, monkeypatch):
    """If the very last rename (the manifest) fails, data files are reverted."""
    bd, old = _make_backup(tmp_path, FILES)
    before = _dir_bytes(bd)
    real = os.replace

    def flaky(a, b, *args, **kw):
        if str(b).endswith("MANIFEST.json.enc") and str(a).endswith(be._ROTATE_STAGE_SUFFIX):
            raise PermissionError("locked")
        return real(a, b, *args, **kw)

    monkeypatch.setattr(os, "replace", flaky)
    r = be.rotate_encryption_key(str(bd), old, be.generate_encryption_key())
    monkeypatch.undo()
    assert r["ok"] is False
    assert _dir_bytes(bd) == before and _artifacts(bd) == []


def test_failed_revert_is_reported_with_paths(tmp_path, monkeypatch):
    bd, old = _make_backup(tmp_path, FILES)
    real = os.replace

    def flaky(a, b, *args, **kw):
        if str(b).endswith("MANIFEST.json.enc") and str(a).endswith(be._ROTATE_STAGE_SUFFIX):
            raise PermissionError("locked")
        if str(a).endswith(be._ROTATE_OLD_SUFFIX):       # every revert fails too
            raise PermissionError("locked")
        return real(a, b, *args, **kw)

    monkeypatch.setattr(os, "replace", flaky)
    r = be.rotate_encryption_key(str(bd), old, be.generate_encryption_key())
    monkeypatch.undo()
    assert r["ok"] is False
    assert any(be._ROTATE_OLD_SUFFIX in e for e in r["errors"])


def test_refuses_to_run_over_an_interrupted_rotation(tmp_path):
    bd, old = _make_backup(tmp_path, FILES)
    leftover = bd / ("a.txt" + be._ROTATE_OLD_SUFFIX)
    leftover.write_bytes(b"original kept by a killed rotation")
    r = be.rotate_encryption_key(str(bd), old, be.generate_encryption_key())
    assert r["ok"] is False
    assert "interrupted" in r["errors"][0]
    assert leftover.read_bytes() == b"original kept by a killed rotation"


def test_stale_stage_files_from_a_killed_run_are_replaced(tmp_path):
    bd, old = _make_backup(tmp_path, FILES)
    (bd / ("a.txt" + be._ROTATE_STAGE_SUFFIX)).write_bytes(b"junk from a crash")
    new = be.generate_encryption_key()
    r = be.rotate_encryption_key(str(bd), old, new)
    assert r["ok"] is True and _artifacts(bd) == []
    assert _decrypts_with(bd, FILES, new)


def test_empty_file_rotates(tmp_path):
    files = {"empty.txt": b"", "x.txt": b"x"}
    bd, old = _make_backup(tmp_path, files)
    new = be.generate_encryption_key()
    r = be.rotate_encryption_key(str(bd), old, new)
    assert r["ok"] is True
    assert _decrypts_with(bd, files, new)
