"""BackupIndex must not serve stale listings forever (offline share / manual deletes)."""
import json
import os
import shutil
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import backup_engine as be  # noqa: E402


def _make_backup(dest, name="20261113_010101__w"):
    bd = os.path.join(dest, name)
    os.makedirs(bd)
    with open(os.path.join(bd, "MANIFEST.json"), "w", encoding="utf-8") as f:
        json.dump({"watch_id": "w", "files_copied": 1, "backup_id": name}, f)
    return bd


class TestBackupIndexFreshness(unittest.TestCase):
    def setUp(self):
        self.tmp = tempfile.mkdtemp()
        self.dest = os.path.join(self.tmp, "dest")

    def tearDown(self):
        be._backup_index.invalidate(self.dest)
        shutil.rmtree(self.tmp, ignore_errors=True)

    def test_missing_destination_is_not_cached_as_empty(self):
        self.assertEqual(be.list_backups(self.dest), [])      # share "offline"
        _make_backup(self.dest)                                # share comes back
        self.assertEqual(len(be.list_backups(self.dest)), 1)

    def test_manually_deleted_backup_disappears_after_ttl(self):
        bd = _make_backup(self.dest)
        self.assertEqual(len(be.list_backups(self.dest)), 1)
        shutil.rmtree(bd)
        self.assertEqual(len(be.list_backups(self.dest)), 1)   # still within TTL
        be._backup_index._loaded_at.clear()                    # simulate TTL expiry
        self.assertEqual(be.list_backups(self.dest), [])

    def test_cache_is_reused_within_ttl(self):
        _make_backup(self.dest)
        be.list_backups(self.dest)
        key = be._backup_index._norm(self.dest)
        stamp = be._backup_index._loaded_at[key]
        be.list_backups(self.dest)
        self.assertEqual(be._backup_index._loaded_at[key], stamp)   # no rescan


if __name__ == "__main__":
    unittest.main()


class TestHistoryLoadersRejectNonList(unittest.TestCase):
    def test_non_list_json_is_ignored(self):
        import config_manager as cm
        from unittest import mock
        with tempfile.TemporaryDirectory() as d:
            h = Path(d) / "history.json"
            q = Path(d) / "queue.json"
            h.write_text('{"a": 1}', encoding="utf-8")
            q.write_text('{"a": 1}', encoding="utf-8")
            with mock.patch.object(cm, "BACKUP_HISTORY_PATH", h), \
                 mock.patch.object(cm, "QUEUE_PATH", q):
                self.assertEqual(cm.load_backup_history(), [])
                self.assertEqual(cm.load_backup_queue(), [])
