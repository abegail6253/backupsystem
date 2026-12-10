"""tests/test_bugfix_review_2026_11_18.py

Regressions from the 2026-11-18 review of handlers/, i18n and the exclusion rules.

1. An include-only rule that is a plain file NAME containing glob characters
   (``report[1].xlsx``) was matched literally by the watcher but as a character
   class by the backup engine: the change was reported and the file never copied.
2. ``null`` / bool / list entries in ``exclude_patterns`` (hand-edited
   config.json) became the rule ``"None"`` / ``"True"`` in
   normalize_exclude_patterns, silently excluding files with those names.
"""

import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import backup_engine as be
from handlers.base import BaseEventHandler


def _watcher_excludes(patterns, rel, single_file=False):
    root = os.path.join(os.sep, "watched")
    h = BaseEventHandler("w", None, patterns, {}, root=root, single_file=single_file)
    h.index.close()          # no background walk of a folder that does not exist
    return h._is_excluded(os.path.join(root, *rel.split("/")))


def _engine_excludes(patterns, rel):
    return be._is_excluded(rel, Path(os.path.join(os.sep, "watched", *rel.split("/"))), patterns)


class TestIncludeRuleWithGlobCharactersInName:
    def test_engine_includes_a_file_named_exactly_like_the_rule(self):
        for name in ("report[1].xlsx", "[draft].docx", "a?b.txt", "x*y.txt"):
            assert _engine_excludes(["!" + name], name) is False, name

    def test_engine_still_excludes_other_files(self):
        assert _engine_excludes(["!report[1].xlsx"], "other.xlsx") is True
        assert _engine_excludes(["!report[1].xlsx"], "sub/other.xlsx") is True

    def test_glob_meaning_is_kept(self):
        # "[1]" is still a character class: it keeps matching report1.xlsx.
        assert _engine_excludes(["!report[1].xlsx"], "report1.xlsx") is False
        assert _engine_excludes(["!*.docx"], "a/b.docx") is False
        assert _engine_excludes(["!*.docx"], "a/b.txt") is True

    def test_watcher_and_engine_agree_on_a_folder_watch(self):
        cases = [
            (["!report[1].xlsx"], "report[1].xlsx"),
            (["!report[1].xlsx"], "sub/report[1].xlsx"),
            (["!report[1].xlsx"], "report1.xlsx"),
            (["!report[1].xlsx"], "other.txt"),
            (["!*.docx", "!notes[v2].txt"], "notes[v2].txt"),
            (["!*.docx", "!notes[v2].txt"], "x/y.docx"),
            (["!*.docx", "!notes[v2].txt"], "x/y.txt"),
        ]
        for patterns, rel in cases:
            assert _watcher_excludes(patterns, rel) == _engine_excludes(patterns, rel), \
                (patterns, rel)


class TestNormalizeIgnoresJunkEntries:
    def test_none_is_not_turned_into_a_rule_named_none(self):
        out, problems = be.normalize_exclude_patterns([None, "build"], "D:/src")
        assert out == ["build"]
        assert problems == []

    def test_bool_and_containers_are_ignored(self):
        out, _ = be.normalize_exclude_patterns([True, False, ["x"], {"a": 1}, "keep"], "D:/src")
        assert out == ["keep"]

    def test_numbers_keep_their_old_meaning(self):
        out, _ = be.normalize_exclude_patterns([2024, "logs"], "D:/src")
        assert out == ["2024", "logs"]

    def test_a_file_named_none_is_no_longer_excluded(self):
        out, _ = be.normalize_exclude_patterns([None], "D:/src")
        assert be._is_excluded("None", Path("D:/src/None"), out) is False
