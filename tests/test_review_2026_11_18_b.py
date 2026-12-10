"""Regressions from the second 2026-11-18 review.

1. Whitespace around an include-only rule ("!*.docx ") was ignored by the
   watcher but not by backup_engine._is_excluded: the change was reported and
   the file never copied.
2. The file-change handler probed lazily created attributes with hasattr() /
   getattr(); on a MainWindow whose Qt base was not initialised PyQt6 raises
   RuntimeError (not AttributeError), so the handler died.
"""
import os
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import backup_engine as be
from handlers.base import BaseEventHandler


def _engine(patterns, rel):
    return be._is_excluded(rel, Path(os.path.join(os.sep, "watched", *rel.split("/"))), patterns)


def _watcher(patterns, rel):
    root = os.path.join(os.sep, "watched")
    h = BaseEventHandler("w", None, patterns, {}, root=root, single_file=False)
    h.index.close()
    return h._is_excluded(os.path.join(root, *rel.split("/")))


def test_include_rule_whitespace_is_ignored_by_the_engine():
    for rule in ("!*.docx ", "! *.docx", "!  *.docx  "):
        assert _engine([rule], "a/b.docx") is False, rule
        assert _engine([rule], "a/b.txt") is True, rule


def test_watcher_and_engine_agree_on_padded_include_rules():
    for rule in ("!*.docx ", "! *.docx", "!report.xlsx "):
        for rel in ("a.docx", "x/y.docx", "x/y.txt", "report.xlsx", "s/report.xlsx"):
            assert _watcher([rule], rel) == _engine([rule], rel), (rule, rel)


def test_file_change_handler_does_not_probe_attributes_with_hasattr():
    src = (Path(__file__).resolve().parent.parent / "desktop_app.py").read_text(encoding="utf-8")
    a = src.index("    def _on_file_change(self")
    b = src.index("\n    def ", src.index("    def _on_file_change_inner(self") + 10)
    seg = src[a:b]
    import re
    assert not re.search(r"hasattr\(self,\s*['\"]_", seg)
    assert not re.search(r"getattr\(self,\s*['\"]_", seg)
