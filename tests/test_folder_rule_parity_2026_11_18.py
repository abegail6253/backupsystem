"""A slash-less wildcard rule must not prune a FOLDER the engine still scans.

backup_engine._is_excluded judges each file by its own relative path, so the
rule "x*d" (fnmatch's "*" also spans "/") excludes the file "x/d" but NOT
"x/d/f1.txt".  The watcher used to treat the folder "x/d" as excluded, so
changes below it were never reported (and a deleted folder was never expanded).
"""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import backup_engine  # noqa: E402
from handlers.base import blacklist_excluded  # noqa: E402


def _engine(rel, rules):
    return backup_engine._is_excluded(rel, Path(rel), rules)


def test_folder_matching_only_by_whole_path_is_not_pruned():
    parts = ("x", "d")
    assert blacklist_excluded("d", parts, ["x*d"], is_dir=True) is False
    # ...so its files are judged on their own, exactly like the engine
    f = ("x", "d", "f1.txt")
    assert blacklist_excluded("f1.txt", f, ["x*d"]) is _engine("x/d/f1.txt", ["x*d"]) is False


def test_file_with_whole_path_match_is_still_excluded():
    assert blacklist_excluded("d", ("x", "d"), ["x*d"]) is True
    assert _engine("x/d", ["x*d"]) is True


def test_component_and_path_style_rules_still_prune_folders():
    assert blacklist_excluded("cache", ("cache",), ["cache"], is_dir=True) is True
    assert blacklist_excluded("d", ("a", "d"), ["a/d"], is_dir=True) is True
    assert blacklist_excluded("old", ("p", "old"), ["*old"], is_dir=True) is True
