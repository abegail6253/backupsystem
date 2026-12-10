"""Regression tests for the 2026-10-28 review pass."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import backup_engine as be


class TestExcludeRulesUnderDriveRoot:
    """A source that IS a drive root ("D:\\" / "/") already ends with a
    separator; a full-path rule below it used to be reported as "outside"."""

    def test_drive_root_source_converts_rules(self):
        out, problems = be.normalize_exclude_patterns(
            ["D:\\Temp", "D:/Cache/x"], "D:\\")
        assert out == ["Temp", "Cache/x"]
        assert problems == []

    def test_drive_root_source_itself_is_reported(self):
        out, problems = be.normalize_exclude_patterns(["D:\\"], "D:/")
        assert out == []
        assert problems == [("source", "D:\\")]

    def test_rule_on_other_drive_is_still_outside(self):
        out, problems = be.normalize_exclude_patterns(["E:\\Temp"], "D:\\")
        assert out == ["E:\\Temp"]
        assert problems == [("outside", "E:\\Temp")]

    def test_non_root_source_unchanged(self):
        assert be.normalize_exclude_patterns(
            ["D:\\data\\old"], "D:\\data") == (["old"], [])
        # sibling folder with a common prefix is NOT inside the source
        out, problems = be.normalize_exclude_patterns(["D:\\data2\\x"], "D:\\data")
        assert problems == [("outside", "D:\\data2\\x")]

    def test_unc_source_unchanged(self):
        assert be.normalize_exclude_patterns(
            ["\\\\svr\\C\\tmp"], "\\\\svr\\C") == (["tmp"], [])


class TestHumanSizeRounding:
    def test_value_that_rounds_to_1024_moves_up_a_unit(self):
        assert be._human_size(1048575) == "1.0 MB"
        assert be._human_size(1073741823) == "1.0 GB"
        assert be._human_size(1099511627775) == "1.0 TB"

    def test_ordinary_values_unchanged(self):
        assert be._human_size(0) == "0 B"
        assert be._human_size(1023) == "1023 B"
        assert be._human_size(1024) == "1.0 KB"
        assert be._human_size(1536) == "1.5 KB"


class TestRestoredFolderIsNotSkipped:
    """_expand_added_directory skips files whose own event already arrived.
    A pending "deleted" row (folder deleted, then put back) or the OLD name of a
    "renamed" row must not count as "already recorded"."""

    @staticmethod
    def _row(kind, path, dest=None):
        return {"type": kind, "path": path, "dest": dest, "timestamp": "t",
                "size": 0, "detection_source": "watchdog"}

    def test_restored_and_renamed_files(self, tmp_path):
        import watcher
        from handlers.add_handler import AddEventHandler
        d = tmp_path / "m"
        d.mkdir()
        for n in ("y.txt", "z.txt", "r_new.txt"):
            (d / n).write_text("x")
        saved_pending = dict(watcher._pending)
        saved_defer = watcher._defer_history_to_app
        watcher._defer_history_to_app = True
        watcher._pending["wr"] = [
            self._row("deleted", str(d / "y.txt")),
            self._row("added", str(d / "z.txt")),
            self._row("renamed", str(d / "r_old.txt"), str(d / "r_new.txt")),
        ]
        h = AddEventHandler("wr", None, [], None, root=str(tmp_path))
        try:
            assert h._expand_added_directory(str(d)) == 1
            rows = sorted((e["type"], Path(e["path"]).name) for e in watcher._pending["wr"])
            # y.txt existed at the last backup (pending "deleted" row), so its
            # re-creation is queued as "modified"; z.txt was already "added".
            assert rows == [("added", "z.txt"), ("modified", "y.txt"), ("renamed", "r_old.txt")]
        finally:
            h.close()
            watcher._pending.pop("wr", None)
            watcher._pending.update(saved_pending)
            watcher._defer_history_to_app = saved_defer
