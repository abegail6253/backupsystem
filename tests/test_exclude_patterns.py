"""Folder-style exclude patterns ("node_modules/", "build\\") must match."""
import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import backup_engine  # noqa: E402
from handlers import AddEventHandler  # noqa: E402


def _handler(root, patterns):
    return AddEventHandler("w", None, patterns, {}, str(root))


def test_watcher_trailing_slash_pattern_excludes_folder(tmp_path):
    h = _handler(tmp_path, ["node_modules/", "build\\"])
    assert h._is_excluded(str(tmp_path / "node_modules" / "a.js"))
    assert h._is_excluded(str(tmp_path / "build" / "a.js"))
    assert not h._is_excluded(str(tmp_path / "src" / "a.js"))


def test_engine_trailing_slash_pattern_excludes_folder(tmp_path):
    f = tmp_path / "node_modules" / "a.js"
    assert backup_engine._is_excluded("node_modules/a.js", f, ["node_modules/"])
    assert not backup_engine._is_excluded("src/a.js", tmp_path / "src" / "a.js", ["node_modules/"])


def test_plain_patterns_unchanged(tmp_path):
    h = _handler(tmp_path, ["*.tmp"])
    assert h._is_excluded(str(tmp_path / "x.tmp"))
    assert not h._is_excluded(str(tmp_path / "x.txt"))
