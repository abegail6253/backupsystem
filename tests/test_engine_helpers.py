"""Engine helpers that no other test module exercised (found with coverage).

Written to fill the gap left by the empty ``tests/test_backup_engine.py``.
Everything here is local and deterministic: no network, no Windows API, no
real sleeping (the throttler runs on a fake clock).

Covered: safe_path, get_backup_by_id, browse_backup_contents, preview_cleanup,
get_watch_stats, export_backup_zip, BackupThrottler, _derive_aes_key.
"""
import hashlib
import hmac
import json
import os
import sys
import types
import zipfile
from datetime import datetime, timedelta
from pathlib import Path

import pytest

import backup_engine as be


# ── helpers ───────────────────────────────────────────────────────────────────

def _make_backup(dest: Path, folder: str, **manifest) -> Path:
    d = dest / folder
    d.mkdir(parents=True)
    (d / "MANIFEST.json").write_text(json.dumps(manifest), encoding="utf-8")
    return d


# ── safe_path ─────────────────────────────────────────────────────────────────

class TestSafePath:
    def test_file_inside_root_is_accepted_and_resolved(self, tmp_path):
        root = tmp_path / "root"
        (root / "sub").mkdir(parents=True)
        f = root / "sub" / "a.txt"
        f.write_text("x")
        assert be.safe_path(str(f), [str(root)]) == str(f.resolve())

    def test_root_itself_is_accepted(self, tmp_path):
        assert be.safe_path(str(tmp_path), [str(tmp_path)]) == str(tmp_path.resolve())

    def test_dotdot_traversal_is_rejected(self, tmp_path):
        root = tmp_path / "root"
        root.mkdir()
        (tmp_path / "secret.txt").write_text("s")
        assert be.safe_path(str(root / ".." / "secret.txt"), [str(root)]) is None

    def test_sibling_folder_sharing_a_name_prefix_is_rejected(self, tmp_path):
        """'/x/root2' must not count as inside '/x/root' (naive startswith bug)."""
        (tmp_path / "root").mkdir()
        (tmp_path / "root2").mkdir()
        assert be.safe_path(str(tmp_path / "root2" / "f.txt"),
                            [str(tmp_path / "root")]) is None

    @pytest.mark.parametrize("bad", ["", None, "a\x00b", "a\nb", "a\rb"])
    def test_empty_and_control_characters_are_rejected(self, tmp_path, bad):
        assert be.safe_path(bad, [str(tmp_path)]) is None

    def test_no_allowed_roots_rejects_everything(self, tmp_path):
        assert be.safe_path(str(tmp_path), []) is None

    def test_any_of_several_roots_is_enough(self, tmp_path):
        a, b = tmp_path / "a", tmp_path / "b"
        a.mkdir()
        b.mkdir()
        assert be.safe_path(str(b / "f"), [str(a), str(b)]) == str((b / "f").resolve())

    def test_symlink_pointing_outside_the_root_is_rejected(self, tmp_path):
        root, outside = tmp_path / "root", tmp_path / "outside"
        root.mkdir()
        outside.mkdir()
        (outside / "secret.txt").write_text("s")
        link = root / "link"
        try:
            os.symlink(outside, link, target_is_directory=True)
        except (OSError, NotImplementedError):
            pytest.skip("cannot create symlinks here (needs privilege on Windows)")
        assert be.safe_path(str(link / "secret.txt"), [str(root)]) is None

    @pytest.mark.skipif(os.name != "nt", reason="case-insensitive comparison is Windows-only")
    def test_windows_comparison_ignores_case(self, tmp_path):
        f = tmp_path / "Sub" / "A.txt"
        assert be.safe_path(str(f).upper(), [str(tmp_path).lower()]) is not None


# ── get_backup_by_id ──────────────────────────────────────────────────────────

class TestGetBackupById:
    def test_finds_a_backup_through_the_index(self, tmp_path):
        d = _make_backup(tmp_path, "20261101_000000__w", backup_id="id-1", watch_id="w")
        found = be.get_backup_by_id(str(tmp_path), "id-1")
        assert found is not None
        assert Path(found[0]) == d
        assert found[1]["backup_id"] == "id-1"

    def test_unknown_id_returns_none(self, tmp_path):
        _make_backup(tmp_path, "20261101_000000__w", backup_id="id-1")
        assert be.get_backup_by_id(str(tmp_path), "nope") is None

    def test_missing_destination_returns_none(self, tmp_path):
        assert be.get_backup_by_id(str(tmp_path / "gone"), "id-1") is None

    def test_backup_created_after_the_cache_was_filled_is_found_on_disk(self, tmp_path):
        """The index is trusted for CACHE_TTL_SECONDS; the disk scan covers the gap."""
        _make_backup(tmp_path, "20261101_000000__w", backup_id="old")
        assert be.list_backups(str(tmp_path))            # fills the cache
        d = _make_backup(tmp_path, "20261102_000000__w", backup_id="fresh")
        found = be.get_backup_by_id(str(tmp_path), "fresh")
        assert found is not None and Path(found[0]) == d

    def test_unreadable_manifest_does_not_hide_the_others(self, tmp_path):
        bad = tmp_path / "20261103_000000__w"
        bad.mkdir()
        (bad / "MANIFEST.json").write_text("{ not json", encoding="utf-8")
        _make_backup(tmp_path, "20261101_000000__w", backup_id="ok")
        assert be.get_backup_by_id(str(tmp_path), "ok") is not None


# ── browse_backup_contents ────────────────────────────────────────────────────

class TestBrowseBackupContents:
    def test_missing_folder_reports_an_error(self, tmp_path):
        r = be.browse_backup_contents(str(tmp_path / "gone"))
        assert r["error"] and r["files"] == [] and r["deleted"] == [] and r["total"] == 0

    def test_manifest_changes_are_listed_sorted_with_deleted_split_out(self, tmp_path):
        d = _make_backup(tmp_path, "b", changes=[
            {"type": "modified", "path": "z.txt", "size": 1},
            {"type": "added", "path": "a.txt", "size": 1},
            {"type": "deleted", "path": "gone.txt"},
            {"type": "renamed", "path": "ignored.txt"},      # not a copied file
        ])
        (d / "a.txt").write_bytes(b"x" * 2048)               # real size wins over the manifest
        (d / "z.txt").write_bytes(b"y")
        r = be.browse_backup_contents(str(d))
        assert [f["path"] for f in r["files"]] == ["a.txt", "z.txt"]
        assert r["files"][0]["size_human"] == "2.0 KB"
        assert r["files"][1]["size_human"] == "1 B"
        assert r["deleted"] == ["gone.txt"]
        assert r["total"] == 2

    def test_compressed_copy_shows_the_manifest_size(self, tmp_path):
        d = _make_backup(tmp_path, "b", changes=[
            {"type": "added", "path": "big.log", "size": 5 * 1024 * 1024}])
        (d / "big.log.gz").write_bytes(b"tiny")
        assert be.browse_backup_contents(str(d))["files"][0]["size_human"] == "5.0 MB"

    def test_file_missing_from_the_backup_still_listed_with_manifest_size(self, tmp_path):
        d = _make_backup(tmp_path, "b", changes=[{"type": "added", "path": "x", "size": 10}])
        assert be.browse_backup_contents(str(d))["files"] == [{"path": "x", "size_human": "10 B"}]

    def test_without_a_manifest_raw_files_are_listed_but_not_bookkeeping(self, tmp_path):
        d = tmp_path / "raw"
        (d / "sub").mkdir(parents=True)
        (d / "sub" / "f.txt").write_text("hi")
        (d / "BACKUP.sha256").write_text("abc  x")
        r = be.browse_backup_contents(str(d))
        assert [f["path"] for f in r["files"]] == [os.path.join("sub", "f.txt")]
        assert r["total"] == 1

    def test_corrupt_manifest_returns_an_error_not_an_exception(self, tmp_path):
        d = tmp_path / "b"
        d.mkdir()
        (d / "MANIFEST.json").write_text("{ nope", encoding="utf-8")
        r = be.browse_backup_contents(str(d))
        assert r["error"] and r["files"] == [] and r["total"] == 0


# ── preview_cleanup ───────────────────────────────────────────────────────────

class TestPreviewCleanup:
    @staticmethod
    def _ts(**ago):
        return (datetime.now() - timedelta(**ago)).isoformat()

    def test_only_backups_older_than_the_retention_are_listed(self, tmp_path):
        old = _make_backup(tmp_path, "old", timestamp=self._ts(days=31), watch_id="w")
        _make_backup(tmp_path, "edge", timestamp=self._ts(days=30, hours=1), watch_id="w")
        _make_backup(tmp_path, "new", timestamp=self._ts(days=5), watch_id="w")
        r = be.preview_cleanup(str(tmp_path), 30)
        assert r == {"to_delete": [str(old)]}     # 30 days + 1 h is still "30 days old"

    def test_watch_filter_limits_the_preview_to_one_watch(self, tmp_path):
        a = _make_backup(tmp_path, "a", timestamp=self._ts(days=90), watch_id="A")
        _make_backup(tmp_path, "b", timestamp=self._ts(days=90), watch_id="B")
        assert be.preview_cleanup(str(tmp_path), 30, watch_id="A")["to_delete"] == [str(a)]

    def test_unusable_entries_are_skipped_never_deleted(self, tmp_path):
        _make_backup(tmp_path, "no_ts", watch_id="w")
        _make_backup(tmp_path, "bad_ts", timestamp="yesterday-ish", watch_id="w")
        (tmp_path / "plain_dir").mkdir()                        # no manifest
        (tmp_path / "a_file.txt").write_text("x")               # not a folder
        broken = tmp_path / "broken"
        broken.mkdir()
        (broken / "MANIFEST.json").write_text("{ nope", encoding="utf-8")
        assert be.preview_cleanup(str(tmp_path), 0) == {"to_delete": []}

    def test_missing_or_non_folder_destination(self, tmp_path):
        f = tmp_path / "f.txt"
        f.write_text("x")
        assert be.preview_cleanup(str(tmp_path / "gone"), 30) == {"to_delete": []}
        assert be.preview_cleanup(str(f), 30) == {"to_delete": []}


# ── get_watch_stats ───────────────────────────────────────────────────────────

class TestGetWatchStats:
    def test_counts_statuses_files_and_disk_usage_per_watch(self, tmp_path):
        _make_backup(tmp_path, "20261101_000000__w", watch_id="w", status="success",
                     files_copied=3, timestamp="t1", total_size_bytes=1000)
        _make_backup(tmp_path, "20261102_000000__w", watch_id="w", status="cancelled",
                     files_copied=1, timestamp="t2", total_size_bytes=24)
        _make_backup(tmp_path, "20261103_000000__w", watch_id="w", status="failed",
                     timestamp="t3")
        # No status: judged by files_copied (0 -> failed), as BackupIndex does.
        _make_backup(tmp_path, "20261104_000000__w", watch_id="w", files_copied=0,
                     timestamp="t4")
        _make_backup(tmp_path, "20261105_000000__other", watch_id="other", status="success",
                     files_copied=99, timestamp="t5", total_size_bytes=7)
        s = be.get_watch_stats(str(tmp_path), "w")
        assert s["total_backups"] == 4
        assert s["success_count"] == 1
        assert s["cancelled_count"] == 1
        assert s["fail_count"] == 2
        assert s["total_files_copied"] == 4
        assert s["last_backup"] == "t4"                 # newest folder first
        assert s["disk_usage_bytes"] >= 1024            # 1000 + 24 from the manifests
        assert s["disk_usage_human"]

    def test_watch_without_backups(self, tmp_path):
        s = be.get_watch_stats(str(tmp_path), "nobody")
        assert s["total_backups"] == 0 and s["fail_count"] == 0
        assert s["last_backup"] is None and s["disk_usage_bytes"] == 0
        assert s["disk_usage_human"] == "0 B"


# ── export_backup_zip ─────────────────────────────────────────────────────────

class TestExportBackupZip:
    def test_missing_backup_folder(self, tmp_path):
        r = be.export_backup_zip(str(tmp_path / "gone"), str(tmp_path))
        assert r["ok"] is False and r["error"]

    def test_zip_contains_the_backup_folder_and_its_files(self, tmp_path):
        bd = tmp_path / "src" / "20261101_000000__w"
        (bd / "sub").mkdir(parents=True)
        (bd / "sub" / "f.txt").write_text("hello")
        out = tmp_path / "out"
        out.mkdir()
        r = be.export_backup_zip(str(bd), str(out))
        assert r["ok"] is True
        assert Path(r["path"]).is_file() and r["filename"] == Path(r["path"]).name
        assert r["filename"].startswith("backup_20261101_000000__w_")
        with zipfile.ZipFile(r["path"]) as z:
            names = {n.replace("\\", "/") for n in z.namelist()}
        assert "20261101_000000__w/sub/f.txt" in names


# ── BackupThrottler (fake clock: nothing really sleeps) ───────────────────────

class _Clock:
    def __init__(self, hhmm="12:00"):
        self.now = 1000.0
        self.slept = []
        self.hhmm = hhmm

    def namespace(self):
        def sleep(s):
            self.slept.append(s)
            self.now += s
        return types.SimpleNamespace(time=lambda: self.now, sleep=sleep,
                                     strftime=lambda fmt: self.hhmm,
                                     monotonic=lambda: self.now)


@pytest.fixture
def clock(monkeypatch):
    c = _Clock()
    monkeypatch.setattr(be, "time", c.namespace())
    return c


MB = 1024 * 1024


class TestBackupThrottler:
    @pytest.mark.parametrize("limit", [0, -1])
    def test_zero_or_negative_limit_means_unlimited(self, clock, limit):
        t = be.BackupThrottler(max_mbps=limit)
        t.throttle(500 * MB)
        assert clock.slept == []

    def test_sleeps_long_enough_to_hold_the_limit(self, clock):
        t = be.BackupThrottler(max_mbps=10)
        t.throttle(5 * MB)                    # 5 MB at 10 MB/s -> 0.5 s
        assert clock.slept == [pytest.approx(0.5)]

    def test_no_sleep_when_the_copy_is_already_slower_than_the_limit(self, clock):
        t = be.BackupThrottler(max_mbps=10)
        clock.now += 1.0                      # a second passed with nothing sent
        t.throttle(1 * MB)
        assert clock.slept == []

    def test_a_big_chunk_does_not_leave_debt_for_the_next_window(self, clock):
        """The old bug: debt carried over and the next small file slept for minutes."""
        t = be.BackupThrottler(max_mbps=1)
        t.throttle(8 * MB)                    # sleeps ~8 s, window then resets
        clock.slept.clear()
        t.throttle(1024)                      # tiny follow-up chunk
        assert sum(clock.slept) < 0.01

    def test_schedule_window_overrides_the_default_limit(self, clock):
        clock.hhmm = "10:30"
        t = be.BackupThrottler(max_mbps=100, schedule=[
            {"start": "09:00", "end": "17:00", "max_mbps": 2}])
        assert t._get_current_limit() == 2 * MB
        clock.hhmm = "20:00"
        assert t._get_current_limit() == 100 * MB

    def test_schedule_window_with_zero_is_unlimited_inside_the_window(self, clock):
        clock.hhmm = "02:00"
        t = be.BackupThrottler(max_mbps=1, schedule=[
            {"start": "01:00", "end": "05:00", "max_mbps": 0}])
        t.throttle(900 * MB)
        assert clock.slept == []

    @pytest.mark.parametrize("now,inside", [
        ("23:00", True), ("23:59", True), ("00:00", True), ("06:00", True),
        ("06:01", False), ("12:00", False), ("22:59", False)])
    def test_overnight_window_wraps_past_midnight(self, clock, now, inside):
        t = be.BackupThrottler()
        assert t._time_in_range(now, "23:00", "06:00") is inside

    def test_window_bounds_are_inclusive(self, clock):
        t = be.BackupThrottler()
        assert t._time_in_range("09:00", "09:00", "17:00")
        assert t._time_in_range("17:00", "09:00", "17:00")
        assert not t._time_in_range("17:01", "09:00", "17:00")


# ── _derive_aes_key ───────────────────────────────────────────────────────────

def _reference_hkdf_sha256(ikm: bytes, info: bytes, length: int = 32) -> bytes:
    """Independent RFC 5869 implementation (salt defaults to HashLen zero bytes)."""
    prk = hmac.new(b"\x00" * 32, ikm, hashlib.sha256).digest()
    okm, t = b"", b""
    for i in range(1, -(-length // 32) + 1):
        t = hmac.new(prk, t + info + bytes([i]), hashlib.sha256).digest()
        okm += t
    return okm[:length]


class TestDeriveAesKey:
    # Pinned known answers.  If these change, every existing encrypted backup
    # becomes undecryptable, so a failure here is never "just update the test".
    KAT = {
        bytes(32): "f0c4bab42a2275955b54a9bf008491b74467c77aa931bacad4bf579d6873e7a6",
        b"backupsys-test-key": "18af17ed3bf5bf2e82974af2d1c813990d92319f890e27af4e9f7933ad6df0d8",
    }

    @pytest.mark.parametrize("raw", list(KAT))
    def test_known_answer(self, raw):
        assert be._derive_aes_key(raw).hex() == self.KAT[raw]

    def test_matches_an_independent_rfc5869_implementation(self):
        for raw in (b"", b"k", os.urandom(32), os.urandom(100)):
            assert be._derive_aes_key(raw) == _reference_hkdf_sha256(
                raw, b"BackupSys-AES-GCM-v1")

    def test_stdlib_fallback_gives_the_same_key_as_the_cryptography_path(self, monkeypatch):
        raw = os.urandom(32)
        with_lib = be._derive_aes_key(raw)
        # A None entry in sys.modules makes the import raise ImportError.
        monkeypatch.setitem(sys.modules, "cryptography.hazmat.primitives.kdf.hkdf", None)
        assert be._derive_aes_key(raw) == with_lib

    def test_key_is_32_bytes_deterministic_and_input_sensitive(self):
        a, b = be._derive_aes_key(b"one"), be._derive_aes_key(b"two")
        assert len(a) == len(b) == 32
        assert a == be._derive_aes_key(b"one") and a != b
