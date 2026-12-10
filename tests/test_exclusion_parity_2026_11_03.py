"""The watcher and the backup engine must agree on which files are in scope.

The exclusion rules are implemented twice (backup_engine._is_excluded and
handlers/base.py).  These tests compare them on random inputs so an edit to one
side that is not made to the other fails here, and pin the include-only
behaviour for folder watches vs single-file watches.
"""
import os
import random
import time
from pathlib import Path

import pytest

import backup_engine as be
import watcher
from handlers.base import (BaseEventHandler, blacklist_excluded,
                           include_only_excluded, include_only_patterns)

NAMES = ["a", "b", "cache", "old", "x.tmp", "f.txt", "Thumbs.db", "~$doc",
         "node_modules", "build", "sub", "dir"]
EXCLUDE_RULES = ["*.tmp", "cache", "cache/", "cache/*", "sub/dir", "a*c", "~$*",
                 "node_modules/", "build\\", "*/old", "dir/*.txt", "?", "sub",
                 "x.tmp", "cache/old"]
INCLUDE_RULES = ["*.docx", "docs/*.md", "*.txt", "report.xlsx", "sub/*"]
INC_NAMES = ["docs", "sub", "a.docx", "b.md", "c.txt", "report.xlsx", "x"]


def test_blacklist_rules_match_engine():
    rnd = random.Random(1)
    for _ in range(5000):
        parts = tuple(rnd.choice(NAMES) for _ in range(rnd.randint(1, 4)))
        rules = rnd.sample(EXCLUDE_RULES, rnd.randint(1, 3))
        rel = os.sep.join(parts)
        assert be._is_excluded(rel, Path("/r") / rel, rules) == \
            blacklist_excluded(parts[-1], parts, rules), (rel, rules)


def test_include_only_rules_match_engine_on_folder_watches():
    """top_level_literals=False is what a FOLDER watch uses."""
    rnd = random.Random(2)
    for _ in range(5000):
        parts = tuple(rnd.choice(INC_NAMES) for _ in range(rnd.randint(1, 3)))
        rules = ["!" + r for r in rnd.sample(INCLUDE_RULES, rnd.randint(1, 2))]
        rel = os.sep.join(parts)
        assert be._is_excluded(rel, Path("/r") / rel, rules) == \
            include_only_excluded(parts, include_only_patterns(rules),
                                  top_level_literals=False, is_dir=False), (rel, rules)


def _handler(tmp_path, single_file):
    return BaseEventHandler("w1", None, ["!report.xlsx"], {}, root=str(tmp_path),
                            single_file=single_file)


def test_plain_include_name_matches_in_subfolders_on_folder_watch(tmp_path):
    h = _handler(tmp_path, single_file=False)
    try:
        assert not h._is_excluded(str(tmp_path / "report.xlsx"))
        assert not h._is_excluded(str(tmp_path / "sub" / "report.xlsx"))
        assert h._is_excluded(str(tmp_path / "sub" / "other.xlsx"))
        assert not h._is_excluded(str(tmp_path / "sub"), is_dir=True)   # may hold it
    finally:
        h.close()


def test_plain_include_name_is_root_only_on_single_file_watch(tmp_path):
    h = _handler(tmp_path, single_file=True)
    try:
        assert not h._is_excluded(str(tmp_path / "report.xlsx"))
        assert h._is_excluded(str(tmp_path / "sub" / "report.xlsx"))
    finally:
        h.close()


def test_unflagged_handler_keeps_old_root_only_behaviour(tmp_path):
    h = _handler(tmp_path, single_file=None)
    try:
        assert h._is_excluded(str(tmp_path / "sub" / "report.xlsx"))
    finally:
        h.close()


@pytest.mark.skipif(not watcher.WATCHDOG_AVAILABLE, reason="watchdog not installed")
def test_real_folder_watch_reports_include_rule_file_in_subfolder(tmp_path):
    root = tmp_path / "w"
    (root / "sub").mkdir(parents=True)
    mgr = watcher.WatcherManager()
    try:
        assert mgr.start("par", str(root), on_change=lambda *a, **k: None,
                         exclude_patterns=["!report.xlsx"])
        time.sleep(1.0)
        (root / "sub" / "report.xlsx").write_text("x")
        (root / "sub" / "other.xlsx").write_text("y")
        end = time.monotonic() + 10
        names = set()
        while time.monotonic() < end and "report.xlsx" not in names:
            names = {os.path.basename(e["path"]) for e in mgr.get_pending("par")}
            time.sleep(0.1)
        assert "report.xlsx" in names
        assert "other.xlsx" not in names
    finally:
        mgr.stop_all()


@pytest.mark.skipif(not watcher.WATCHDOG_AVAILABLE, reason="watchdog not installed")
def test_real_single_file_watch_ignores_same_name_in_subfolder(tmp_path):
    root = tmp_path / "w"
    (root / "sub").mkdir(parents=True)
    target = root / "report.xlsx"
    target.write_text("v1")
    mgr = watcher.WatcherManager()
    try:
        assert mgr.start("psf", str(target), on_change=lambda *a, **k: None)
        time.sleep(1.0)
        (root / "sub" / "report.xlsx").write_text("decoy")
        target.write_text("v2 changed")
        end = time.monotonic() + 10
        rows = []
        while time.monotonic() < end and not rows:
            rows = list(mgr.get_pending("psf"))
            time.sleep(0.1)
        time.sleep(1.0)
        paths = {os.path.normcase(os.path.normpath(e["path"])) for e in mgr.get_pending("psf")}
        assert os.path.normcase(str(target)) in paths
        assert os.path.normcase(str(root / "sub" / "report.xlsx")) not in paths
    finally:
        mgr.stop_all()
