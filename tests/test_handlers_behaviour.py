"""tests/test_handlers_behaviour.py — rename/folder-move handling and SMB
attribution filtering in handlers/."""

import os
import sys
import tempfile
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import watcher
from handlers.base import _open_file_matches_event


def _ev(src, dest=None, is_dir=False):
    ev = MagicMock()
    ev.is_directory = is_dir
    ev.src_path = src
    ev.dest_path = dest or ""
    return ev


def _pending(wid):
    with watcher._lock:
        return list(watcher._pending.get(wid, []))


@unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
class TestRenameClassification(unittest.TestCase):
    def setUp(self):
        with watcher._lock:
            watcher._pending.clear()

    def test_download_temp_rename_is_added(self):
        h = watcher._Handler("w_dl", exclude_patterns=["*.crdownload"])
        h.on_moved(_ev("/w/a.pdf.crdownload", "/w/a.pdf"))
        e = _pending("w_dl")
        self.assertEqual([x["type"] for x in e], ["added"])
        self.assertEqual(e[0]["path"], "/w/a.pdf")

    def test_editor_temp_rename_is_modified(self):
        h = watcher._Handler("w_ed", exclude_patterns=["*.tmp"])
        h.on_moved(_ev("/w/doc.tmp", "/w/doc.docx"))
        self.assertEqual([x["type"] for x in _pending("w_ed")], ["modified"])


@unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
class TestFolderMove(unittest.TestCase):
    def setUp(self):
        with watcher._lock:
            watcher._pending.clear()
        self.tmp = tempfile.TemporaryDirectory()
        self.root = self.tmp.name
        self.dest = os.path.join(self.root, "new")
        os.makedirs(os.path.join(self.dest, "sub"))
        for rel in ("a.txt", os.path.join("sub", "b.txt")):
            Path(self.dest, rel).write_text("x")
        self.src = os.path.join(self.root, "old")

    def tearDown(self):
        self.tmp.cleanup()

    def test_files_inside_moved_folder_are_recorded_as_renamed(self):
        h = watcher._Handler("w_dm", root=self.root)
        h.on_moved(_ev(self.src, self.dest, is_dir=True))
        got = {(e["type"], e["path"], e["dest"]) for e in _pending("w_dm")}
        self.assertEqual(got, {
            ("renamed", os.path.join(self.src, "a.txt"), os.path.join(self.dest, "a.txt")),
            ("renamed", os.path.join(self.src, "sub", "b.txt"), os.path.join(self.dest, "sub", "b.txt")),
        })

    def test_move_into_excluded_folder_records_deletes(self):
        h = watcher._Handler("w_dx", exclude_patterns=["new"], root=self.root)
        h.on_moved(_ev(self.src, self.dest, is_dir=True))
        e = _pending("w_dx")
        self.assertEqual({x["type"] for x in e}, {"deleted"})
        self.assertEqual(len(e), 2)

    def test_expansion_is_capped(self):
        from handlers import rename_handler
        h = watcher._Handler("w_cap2", root=self.root)
        with patch.object(rename_handler, "MAX_DIR_EXPANSION", 1):
            h.on_moved(_ev(self.src, self.dest, is_dir=True))
        self.assertEqual(len(_pending("w_cap2")), 1)

    def test_directory_delete_is_expanded_to_the_known_files(self):
        """A deleted folder is reported as one "deleted" row per file the
        known-file index listed below it (Windows sends no per-file events)."""
        h = watcher._Handler("w_dd", root=self.root)
        self.assertTrue(h._add_handler.index.ready.wait(10))
        h.on_deleted(_ev(self.dest, is_dir=True))
        e = _pending("w_dd")
        self.assertEqual({(x["type"], x["path"]) for x in e}, {
            ("deleted", os.path.join(self.dest, "a.txt")),
            ("deleted", os.path.join(self.dest, "sub", "b.txt")),
        })
        h.close()

    def test_directory_delete_without_index_is_one_folder_row(self):
        """If the file index is not usable the deletion must still be visible:
        a single row for the folder itself (never silently ignored)."""
        h = watcher._Handler("w_dd2", root=self.root)
        idx = h._add_handler.index
        self.assertTrue(idx.ready.wait(10))
        idx.complete = False
        idx.remove_under(self.dest)
        h.on_deleted(_ev(self.dest, is_dir=True))
        e = _pending("w_dd2")
        self.assertEqual([(x["type"], x["path"]) for x in e],
                         [("deleted", self.dest)])
        h.close()


class TestOpenFileMatching(unittest.TestCase):
    def test_matches_share_relative_suffix(self):
        ev = r"\\host\share\dir\f.docx"
        self.assertTrue(_open_file_matches_event(r"C:\shares\data\dir\F.docx", ev))
        self.assertFalse(_open_file_matches_event(r"C:\other\g.docx", ev))
        self.assertFalse(_open_file_matches_event(r"C:\shares\data\xdir\f.docx", ev))
        self.assertTrue(_open_file_matches_event(r"C:\s\x.docx", r"\\host\share\x.docx"))
        self.assertTrue(_open_file_matches_event(r"C:\s\x.docx", r"\\?\UNC\host\share\x.docx"))
        self.assertFalse(_open_file_matches_event("", ev))


@unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
class TestNetFileEnumAttribution(unittest.TestCase):
    def setUp(self):
        with watcher._lock:
            watcher._pending.clear()
        watcher._history_persist_suppressor = None

    def _run(self, entries, path="//host/share/dir/f.docx"):
        w32net = MagicMock()
        w32net.NetFileEnum.return_value = (entries, len(entries), 0)
        w32api = MagicMock()
        w32api.GetUserName.return_value = "me"
        mods = {"win32net": w32net, "win32netcon": MagicMock(), "win32api": w32api}
        h = watcher._Handler("w_smb")
        with patch.dict(sys.modules, mods), \
             patch.object(watcher, "_get_net_session_enum_fn", lambda *_a, **_k: (lambda host: [])):
            h.on_modified(_ev(path))
        return _pending("w_smb")[0].get("smb_sessions_snapshot")

    def test_only_user_with_the_changed_file_open_is_attributed(self):
        snap = self._run([
            {"fi3_username": "alice", "fi3_pathname": r"C:\shares\dir\f.docx"},
            {"fi3_username": "bob",   "fi3_pathname": r"C:\other\z.xlsx"},
        ])
        self.assertEqual([s["username"] for s in snap], ["alice"])

    def test_unrelated_open_files_give_no_attribution(self):
        snap = self._run([{"fi3_username": "bob", "fi3_pathname": r"C:\other\z.xlsx"}])
        self.assertIsNone(snap)


if __name__ == "__main__":
    unittest.main()
