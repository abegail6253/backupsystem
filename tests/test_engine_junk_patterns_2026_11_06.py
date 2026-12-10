"""backup_engine._is_excluded must tolerate junk rules exactly like the watcher."""
from pathlib import Path

import backup_engine as be


def _ex(patterns, rel="a/x.txt"):
    return be._is_excluded(rel, Path("/r") / rel, patterns)


def test_non_string_rules_are_ignored_not_fatal():
    assert _ex(["*.tmp", None, 5]) is False
    assert _ex(["*.tmp", None], "a/x.tmp") is True


def test_bare_bang_is_not_an_include_rule():
    # Used to switch on whitelist mode with nothing matching: every file excluded.
    assert _ex(["!"]) is False
    assert _ex(["!  ", "*.log"]) is False
    assert _ex(["!", "*.log"], "a/x.log") is True


def test_real_include_rule_still_whitelists():
    assert _ex(["!*.docx"], "a/x.txt") is True
    assert _ex(["!*.docx"], "a/x.docx") is False
