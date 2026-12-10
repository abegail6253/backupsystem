"""No-delete policy: BackupSys must only back up, never delete files."""
import os
import re
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))


class TestNoDelete(unittest.TestCase):
    def test_cleanup_old_backups_deletes_nothing(self):
        import backup_engine
        with tempfile.TemporaryDirectory() as d:
            old = Path(d) / "20000101_000000_watch"
            old.mkdir()
            (old / "f.txt").write_text("keep me")
            res = backup_engine.cleanup_old_backups(d, 1)
            self.assertEqual(res["deleted"], 0)
            self.assertTrue((old / "f.txt").exists())

    def test_no_destructive_calls_in_backup_paths(self):
        """backup_engine / transport_utils / handlers must not contain any
        file-deletion primitive (temp-file housekeeping aside)."""
        banned = re.compile(
            r"shutil\.rmtree|_sh\.rmtree|\.unlink\(missing_ok=True\)\s*$|"
            r"rclone\"?,\s*\"purge|\.files\(\)\.delete|sftp\.remove|ftp\.delete")
        for name in ("transport_utils.py", "handlers/base.py"):
            text = (ROOT / name).read_text(encoding="utf-8")
            self.assertIsNone(banned.search(text), name)
        engine = (ROOT / "backup_engine.py").read_text(encoding="utf-8")
        self.assertNotIn('"purge"', engine)
        self.assertNotIn("files().delete", engine)
        # the only rmtree allowed are the temp-dir cleanups of extracted/remote
        # source copies (never destination data)
        self.assertNotIn("rmtree(str(backup_dir)", engine)
        self.assertNotIn("rmtree(p,", engine)


if __name__ == "__main__":
    unittest.main()
