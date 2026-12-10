"""Regression tests for the 2026-11-05 review.

1. watch_backup_dirs(): the storage chart and the CLI matched a watch's backup
   folders by substring / glob, so "docs" also picked up "my_docs", "docs2" and
   "...__my__docs"; an empty or numeric name matched every folder.
2. watcher UNC poll: the scan thread read its result dict / cancel event / snapshot
   from the enclosing loop, so a scan abandoned after a timeout wrote its late
   "error" into the NEXT cycle's result.  Those objects are now bound per cycle.
"""
import ast
from pathlib import Path

import backup_engine
import backupsys_cli

ROOT = Path(__file__).resolve().parent.parent


def _make(tmp_path, *names, files=()):
    for n in names:
        (tmp_path / n).mkdir()
    for n in files:
        (tmp_path / n).write_text("x")


def test_only_exact_watch_folders_match(tmp_path):
    _make(tmp_path,
          "20261028_082739_074180__docs", "20261029_082739_074180__docs",
          "20261030_082739_074180__my_docs", "20261031_000000_000001__my__docs",
          "20261101_000000_000001__docs2",
          files=("20261105_000000_000001__docs",))      # a file, not a folder
    got = [d.name for d in backup_engine.watch_backup_dirs(tmp_path, "docs")]
    assert got == ["20261029_082739_074180__docs", "20261028_082739_074180__docs"]


def test_name_is_sanitised_like_run_backup(tmp_path):
    _make(tmp_path, "20261030_082739_074180__my_docs", "20261028_082739_074180__docs")
    got = [d.name for d in backup_engine.watch_backup_dirs(tmp_path, "my docs")]
    assert got == ["20261030_082739_074180__my_docs"]


def test_empty_name_does_not_match_every_folder(tmp_path):
    _make(tmp_path, "20261028_082739_074180__docs", "20261029_082739_074180__")
    got = [d.name for d in backup_engine.watch_backup_dirs(tmp_path, "")]
    assert got == ["20261029_082739_074180__"]


def test_unreadable_destination_returns_empty(tmp_path):
    assert backup_engine.watch_backup_dirs(tmp_path / "missing", "docs") == []


def test_cli_latest_backup_dir_ignores_lookalike_watches(tmp_path):
    _make(tmp_path, "20261028_082739_074180__docs",
          "20261105_082739_074180__my__docs")       # newer, but another watch
    assert backupsys_cli._latest_backup_dir(str(tmp_path), "docs").endswith(
        "20261028_082739_074180__docs")


def test_unc_scan_thread_binds_cycle_objects():
    tree = ast.parse((ROOT / "watcher.py").read_text(encoding="utf-8"))
    fn = next(n for n in ast.walk(tree)
              if isinstance(n, ast.FunctionDef) and n.name == "_do_scan_thread")
    bound = {a.arg for a in fn.args.args}
    assert {"_snap", "_cancel", "_res", "_cycle"} <= bound
    assert len(fn.args.defaults) == 4
    # and the body must not fall back to the loop variables
    names = {n.id for stmt in fn.body for n in ast.walk(stmt) if isinstance(n, ast.Name)}
    assert not names & {"_scan_result", "_scan_cancel", "snap", "_poll_cycle"}
