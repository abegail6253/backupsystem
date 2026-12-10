"""
tests/test_watcher.py — Unit tests for watcher.py

Tests the internal event-buffering logic, exclude pattern matching,
and WatcherManager lifecycle.  No real filesystem watching is started;
watchdog events are injected directly into the handler.
"""

import sys
import time
import threading
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

# Guard: if watchdog is not installed the watcher module still imports but
# WATCHDOG_AVAILABLE will be False.  We test internal logic regardless.
import watcher


# ─── _pending buffer helpers ──────────────────────────────────────────────────

class TestPendingBuffer(unittest.TestCase):
    """Test the in-memory pending-change buffer directly."""

    def setUp(self):
        # Clear the module-level pending buffer before each test
        with watcher._lock:
            watcher._pending.clear()

    def _inject(self, handler, event_type: str, path: str, dest: str = None):
        """Simulate a filesystem event hitting the handler."""
        ev = MagicMock()
        ev.is_directory = False
        ev.src_path    = path
        ev.dest_path   = dest or ""
        if event_type == "modified":
            handler.on_modified(ev)
        elif event_type == "created":
            handler.on_created(ev)
        elif event_type == "deleted":
            handler.on_deleted(ev)
        elif event_type == "moved":
            handler.on_moved(ev)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_event_recorded_in_pending(self):
        h = watcher._Handler("w_test1")
        self._inject(h, "created", "/watch/file.txt")
        with watcher._lock:
            entries = watcher._pending.get("w_test1", [])
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["type"], "added")
        self.assertEqual(entries[0]["path"], "/watch/file.txt")

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_duplicate_path_replaced(self):
        """A second event for the same path replaces the first (one row per
        path).  created -> modified keeps "added": the file is still NEW since
        the last backup (see test_handlers_review_2026_11_04.py)."""
        h = watcher._Handler("w_test2")
        self._inject(h, "created",  "/watch/file.txt")
        self._inject(h, "modified", "/watch/file.txt")
        with watcher._lock:
            entries = watcher._pending.get("w_test2", [])
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["type"], "added")

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_directory_events_ignored(self):
        h = watcher._Handler("w_test3")
        ev = MagicMock(); ev.is_directory = True; ev.src_path = "/watch/subdir"
        h.on_created(ev)
        with watcher._lock:
            entries = watcher._pending.get("w_test3", [])
        self.assertEqual(len(entries), 0)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_buffer_cap_at_5000(self):
        """Buffer is pruned to 2500 entries once it exceeds 5000."""
        h = watcher._Handler("w_cap")
        for i in range(5005):
            ev = MagicMock(); ev.is_directory = False; ev.src_path = f"/watch/file{i}.txt"
            h.on_created(ev)
        with watcher._lock:
            entries = watcher._pending.get("w_cap", [])
        self.assertLessEqual(len(entries), 2500)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_deleted_event_recorded(self):
        h = watcher._Handler("w_del")
        self._inject(h, "deleted", "/watch/gone.txt")
        with watcher._lock:
            entries = watcher._pending.get("w_del", [])
        self.assertEqual(entries[0]["type"], "deleted")

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_moved_event_recorded_with_dest(self):
        h = watcher._Handler("w_mv")
        ev = MagicMock()
        ev.is_directory = False
        ev.src_path     = "/watch/old.txt"
        ev.dest_path    = "/watch/new.txt"
        h.on_moved(ev)
        with watcher._lock:
            entries = watcher._pending.get("w_mv", [])
        self.assertEqual(len(entries), 1)
        self.assertIn(entries[0]["type"], ("moved", "renamed", "modified", "added"))


# ─── Exclude pattern tests ────────────────────────────────────────────────────

class TestExcludePatterns(unittest.TestCase):

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def setUp(self):
        with watcher._lock:
            watcher._pending.clear()

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_tmp_files_excluded(self):
        h = watcher._Handler("w_excl", exclude_patterns=["*.tmp"])
        ev = MagicMock(); ev.is_directory = False; ev.src_path = "/watch/work.tmp"
        h.on_created(ev)
        with watcher._lock:
            entries = watcher._pending.get("w_excl", [])
        self.assertEqual(len(entries), 0, "*.tmp should be excluded")

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_non_excluded_file_recorded(self):
        h = watcher._Handler("w_excl2", exclude_patterns=["*.tmp"])
        ev = MagicMock(); ev.is_directory = False; ev.src_path = "/watch/doc.docx"
        h.on_created(ev)
        with watcher._lock:
            entries = watcher._pending.get("w_excl2", [])
        self.assertEqual(len(entries), 1)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_node_modules_directory_excluded(self):
        h = watcher._Handler("w_nm", exclude_patterns=["node_modules"])
        ev = MagicMock(); ev.is_directory = False
        ev.src_path = "/project/node_modules/lodash/index.js"
        h.on_created(ev)
        with watcher._lock:
            entries = watcher._pending.get("w_nm", [])
        self.assertEqual(len(entries), 0)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_office_lock_files_excluded(self):
        h = watcher._Handler("w_office", exclude_patterns=["~$*"])
        ev = MagicMock(); ev.is_directory = False
        ev.src_path = "/docs/~$report.docx"
        h.on_created(ev)
        with watcher._lock:
            entries = watcher._pending.get("w_office", [])
        self.assertEqual(len(entries), 0)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_git_dir_excluded(self):
        h = watcher._Handler("w_git", exclude_patterns=[".git"])
        ev = MagicMock(); ev.is_directory = False
        ev.src_path = "/project/.git/COMMIT_EDITMSG"
        h.on_created(ev)
        with watcher._lock:
            entries = watcher._pending.get("w_git", [])
        self.assertEqual(len(entries), 0)


# ─── on_change callback tests ─────────────────────────────────────────────────

class TestRenameAndSuppressionRegressions(unittest.TestCase):
    """Regression tests for handlers/rename_handler.py and handlers/base.py."""

    def setUp(self):
        with watcher._lock:
            watcher._pending.clear()
        self._old_supp = watcher._history_persist_suppressor

    def tearDown(self):
        watcher._history_persist_suppressor = self._old_supp

    def _moved(self, handler, src, dest):
        ev = MagicMock()
        ev.is_directory = False
        ev.src_path = src
        ev.dest_path = dest
        handler.on_moved(ev)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_atomic_save_tmp_to_real_name_is_recorded(self):
        """file.tmp -> report.docx (atomic save) must not be dropped."""
        h = watcher._Handler("w_atomic", exclude_patterns=["*.tmp"])
        self._moved(h, "/watch/report.tmp", "/watch/report.docx")
        with watcher._lock:
            entries = watcher._pending.get("w_atomic", [])
        self.assertEqual(len(entries), 1)
        self.assertEqual(entries[0]["type"], "modified")
        self.assertEqual(entries[0]["path"], "/watch/report.docx")

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_single_file_watch_atomic_save_is_recorded(self):
        """Single-file watch ('!name' include marker): temp -> target is a save."""
        h = watcher._Handler("w_single", exclude_patterns=["!notes.txt"])
        self._moved(h, "/watch/.notes.txt.swp", "/watch/notes.txt")
        with watcher._lock:
            entries = watcher._pending.get("w_single", [])
        self.assertEqual([e["path"] for e in entries], ["/watch/notes.txt"])

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_both_names_excluded_is_ignored(self):
        h = watcher._Handler("w_both", exclude_patterns=["*.tmp"])
        self._moved(h, "/watch/a.tmp", "/watch/b.tmp")
        with watcher._lock:
            self.assertEqual(watcher._pending.get("w_both", []), [])

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_rename_into_excluded_still_recorded_as_deleted(self):
        h = watcher._Handler("w_toexcl", exclude_patterns=["*.tmp"])
        self._moved(h, "/watch/file.txt", "/watch/file.tmp")
        with watcher._lock:
            entries = watcher._pending.get("w_toexcl", [])
        self.assertEqual(entries[0]["type"], "deleted")
        self.assertEqual(entries[0]["path"], "/watch/file.txt")

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_suppressed_event_skips_size_stat_and_smb_snapshot(self):
        """A suppressed event must be dropped BEFORE the slow stat/SMB work."""
        watcher._history_persist_suppressor = lambda wid, et, p: True
        h = watcher._Handler("w_supp")
        ev = MagicMock()
        ev.is_directory = False
        ev.src_path = "//host/share/file.txt"
        with patch.object(watcher, "_safe_size") as size_mock, \
             patch.dict(sys.modules, {"win32net": MagicMock()}) as _:
            h.on_created(ev)
            size_mock.assert_not_called()
        with watcher._lock:
            self.assertEqual(watcher._pending.get("w_supp", []), [])


class TestOnChangeCallback(unittest.TestCase):

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def setUp(self):
        with watcher._lock:
            watcher._pending.clear()

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_callback_invoked_on_event(self):
        received = []
        def _cb(watch_id, entry):
            received.append((watch_id, entry))

        h = watcher._Handler("w_cb", on_change=_cb)
        ev = MagicMock(); ev.is_directory = False; ev.src_path = "/watch/new.txt"
        h.on_created(ev)
        self.assertEqual(len(received), 1)
        self.assertEqual(received[0][0], "w_cb")
        self.assertEqual(received[0][1]["type"], "added")

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_callback_exception_does_not_propagate(self):
        def _bad_cb(watch_id, entry):
            raise RuntimeError("callback error")

        h = watcher._Handler("w_cbfail", on_change=_bad_cb)
        ev = MagicMock(); ev.is_directory = False; ev.src_path = "/watch/f.txt"
        # Must not raise
        try:
            h.on_created(ev)
        except Exception as e:
            self.fail(f"Callback exception propagated: {e}")


# ─── WatcherManager tests ─────────────────────────────────────────────────────

class TestWatcherManager(unittest.TestCase):
    """Smoke tests for WatcherManager API (watchdog mocked)."""

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def setUp(self):
        with watcher._lock:
            watcher._pending.clear()

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_add_and_remove_watch(self):
        import tempfile, shutil
        tmp = Path(tempfile.mkdtemp())
        try:
            mgr = watcher.WatcherManager()
            with patch("watcher.Observer") as mock_obs_cls:
                mock_obs = MagicMock()
                mock_obs_cls.return_value = mock_obs
                mgr.add_watch("w_mgr1", str(tmp))
                self.assertIn("w_mgr1", mgr._watches)
                mgr.remove_watch("w_mgr1")
                self.assertNotIn("w_mgr1", mgr._watches)
        finally:
            shutil.rmtree(str(tmp), ignore_errors=True)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_flush_returns_pending_and_clears(self):
        with watcher._lock:
            watcher._pending["w_flush"] = [{"type": "added", "path": "/f.txt", "timestamp": "", "size": 0}]
        mgr = watcher.WatcherManager()
        flushed = mgr.flush("w_flush")
        self.assertEqual(len(flushed), 1)
        with watcher._lock:
            remaining = watcher._pending.get("w_flush", [])
        self.assertEqual(len(remaining), 0)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_flush_unknown_watch_returns_empty(self):
        mgr = watcher.WatcherManager()
        result = mgr.flush("w_nonexistent_xyz")
        self.assertEqual(result, [])

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_unc_notify_started_with_base_id_and_stopped(self):
        """Regression: start() must call _start_unc_notify with the BASE watch_id.

        It previously passed watch_id + '__unc_notify', and _start_unc_notify
        appends '__unc_notify' again, registering the thread under
        '<id>__unc_notify__unc_notify' — while stop() -> _stop_unc_notify('<id>')
        looks for '<id>__unc_notify'.  The real-time UNC notify thread (and its
        open SMB directory handle) was therefore never stopped on stop()/restart().
        """
        import tempfile, shutil
        tmp = Path(tempfile.mkdtemp())
        try:
            mgr = watcher.WatcherManager()
            started_ids = []

            def _fake_start_unc(watch_id, path, on_change, exclude_patterns=None, **_kw):
                # Mimic the real _start_unc_notify's registration key.
                started_ids.append(watch_id)
                key = watch_id + "__unc_notify"
                mgr._unc_notify_stop_events[key] = threading.Event()
                mgr._unc_notify_threads[key] = MagicMock()
                return True

            with patch("watcher.Observer") as mock_obs_cls, \
                 patch.object(watcher.WatcherManager, "_is_unc_path",
                              staticmethod(lambda p: True)), \
                 patch.object(mgr, "_start_unc_notify", side_effect=_fake_start_unc), \
                 patch.object(mgr, "_start_polling"):
                mock_obs_cls.return_value = MagicMock()
                mgr.start("w_unc", str(tmp))

            # start() must pass the base id, not a pre-suffixed one.
            self.assertEqual(started_ids, ["w_unc"])
            key = "w_unc__unc_notify"
            self.assertIn(key, mgr._unc_notify_threads)

            # stop() must clear exactly that key (no leaked notify thread).
            mgr.stop("w_unc")
            self.assertNotIn(key, mgr._unc_notify_threads)
            self.assertNotIn(key, mgr._unc_notify_stop_events)
        finally:
            shutil.rmtree(str(tmp), ignore_errors=True)

    @unittest.skipUnless(watcher.WATCHDOG_AVAILABLE, "watchdog not installed")
    def test_stop_all_does_not_raise(self):
        mgr = watcher.WatcherManager()
        with patch("watcher.Observer") as mock_obs_cls:
            mock_obs_cls.return_value = MagicMock()
            import tempfile, shutil
            tmp = Path(tempfile.mkdtemp())
            try:
                mgr.add_watch("w_stop", str(tmp))
                mgr.stop_all()
            finally:
                shutil.rmtree(str(tmp), ignore_errors=True)


# ─── watchdog not installed path ──────────────────────────────────────────────

class TestWatchdogUnavailable(unittest.TestCase):

    def test_watchdog_unavailable_flag(self):
        """Module should import cleanly even without watchdog."""
        # watcher already imported; WATCHDOG_AVAILABLE reflects reality
        self.assertIsInstance(watcher.WATCHDOG_AVAILABLE, bool)


if __name__ == "__main__":
    unittest.main()


class TestHandlerExclusion(unittest.TestCase):
    """Regression tests for handlers/base.py::_is_excluded."""

    def _h(self, patterns, root=None):
        from handlers.base import BaseEventHandler
        return BaseEventHandler("w", None, patterns, None, root)

    def test_parent_folder_named_like_pattern_does_not_silence_watch(self):
        h = self._h(["logs", "build"], root="/data/logs/proj")
        self.assertFalse(h._is_excluded("/data/logs/proj/a.txt"))
        self.assertTrue(h._is_excluded("/data/logs/proj/build/a.txt"))

    def test_single_file_watch_ignores_same_name_in_subfolder(self):
        h = self._h(["!report.xlsx"], root="/d")
        self.assertFalse(h._is_excluded("/d/report.xlsx"))
        self.assertTrue(h._is_excluded("/d/sub/report.xlsx"))
        self.assertTrue(h._is_excluded("/d/other.xlsx"))

    def test_single_file_watch_case_insensitive_on_windows(self):
        import os
        h = self._h(["!Report.xlsx"], root="/d")
        if os.name == "nt":
            self.assertFalse(h._is_excluded("/d/report.xlsx"))
        else:
            self.assertTrue(h._is_excluded("/d/report.xlsx"))
