"""Differential fuzz: the watcher and the backup engine must agree on exclusions.

The exclusion rules exist twice - ``backup_engine._is_excluded`` (what the
backup copies) and ``handlers/base.py`` (what the real-time watcher reports).
Every time the two drifted, a change was either reported but never backed up,
or silently never reported at all.  Instead of patching each disagreement as
it turns up, this test throws random rules and random paths at both and
requires:

  1. FILE parity    - for a file, ``BaseEventHandler._is_excluded`` equals
                      ``backup_engine._is_excluded``.
  2. PRUNE soundness - if the watcher treats a FOLDER as excluded (and so never
                      expands or reports anything below it), the engine must
                      exclude EVERY file below that folder.  (The watcher may
                      keep a folder the engine would skip; it may never prune
                      one the engine still scans.)

Reproduce a failure with the seed in the assertion message::

    BACKUPSYS_FUZZ_SEED=<seed> pytest tests/test_exclusion_fuzz.py

Raise the volume for a long local run with ``BACKUPSYS_FUZZ_N=200000``.

Not generated on purpose, because only the watcher implements them and the
engine handles them elsewhere: backup-output folders / the app meta folder
(``handlers.base.is_app_owned``) and browser-download temp suffixes
(``is_download_temp``).  Rules with a mid-path backslash are generated on
Windows only: the engine matches the raw rule against a ``/``-joined path on
POSIX, which is irrelevant for a Windows app but would be a false alarm here.
"""
import os
import random
from pathlib import Path

import pytest

import backup_engine as be
from handlers.base import BaseEventHandler, FileIndex

_N = int(os.environ.get("BACKUPSYS_FUZZ_N", "3000"))
_SEEDS = ([int(os.environ["BACKUPSYS_FUZZ_SEED"])]
          if os.environ.get("BACKUPSYS_FUZZ_SEED") else [1, 2, 3, 4, 5, 6])

# Components that are never app-owned / download temp (see module docstring).
NAMES = ["a", "b", "c", "abc", "cache", "old", "sub", "dir", "docs", "build",
         "node_modules", "x", "x.tmp", "f.txt", "r.docx", "Thumbs.db", "~$doc",
         "report.xlsx", "report[1].xlsx", "My File.txt", "Docs", "CACHE"]

# Building blocks for random rules.
_BLACKLIST_ATOMS = [
    "*.tmp", "*.txt", "cache", "cache/", "cache/*", "sub/dir", "a*c", "~$*",
    "node_modules/", "*/old", "dir/*.txt", "?", "sub", "x.tmp", "cache/old",
    "x*d", "*d", "d*", "*/*", "docs/*", "*old*", "[ab]", "[!a]*", "a/b",
    "a/*/c", "*", "**", "build/", "report[1].xlsx", "*.docx", "Docs", "cache/",
    "sub/", "",
]
_INCLUDE_ATOMS = [
    "*.docx", "docs/*.md", "*.txt", "report.xlsx", "sub/*", "report[1].xlsx",
    "docs", "sub", "a", "f.txt", "*", "?", "a/b", "*/c", "x*d", "[ab]",
    "My File.txt", "docs/", "*.xlsx",
]
_JUNK = [None, 5, 2024, True, False, 1.5, ["x"], {"a": 1}, b"x", "", "  ", "!",
         "! ", "!  "]


def _rule(rnd: random.Random) -> object:
    roll = rnd.random()
    if roll < 0.07:
        return rnd.choice(_JUNK)
    if roll < 0.27:
        pad = rnd.choice(["", "", "", " ", "  ", "\t"])
        return "!" + pad + rnd.choice(_INCLUDE_ATOMS) + rnd.choice(["", "", " ", "  "])
    if rnd.random() < 0.15:
        # glued from generated parts: "x*/y", "*a", "b?" ...
        return rnd.choice(["", "*", "?"]) + rnd.choice(NAMES[:8]) + rnd.choice(
            ["", "*", "/*", "/" + rnd.choice(NAMES[:8]), "/"])
    atom = rnd.choice(_BLACKLIST_ATOMS)
    if os.name == "nt" and rnd.random() < 0.2:
        atom = atom.replace("/", "\\")
    elif rnd.random() < 0.05:
        atom += "\\"          # trailing backslash is stripped on every OS
    return atom


def _rules(rnd: random.Random) -> list:
    # Mostly blacklist-only; some include-only; some mixed (include wins).
    mode = rnd.random()
    n = rnd.randint(0, 4)
    out = [_rule(rnd) for _ in range(n)]
    if mode < 0.5:
        out = [r for r in out if not (isinstance(r, str) and r.startswith("!"))]
    return out


def _handler(root: str, rules: list) -> BaseEventHandler:
    # index=FileIndex() -> no background directory walk is started.
    return BaseEventHandler("fuzz", None, rules, None, root=root,
                            index=FileIndex(), single_file=False)


def _engine(rel: str, root: str, rules: list) -> bool:
    return be._is_excluded(rel, Path(root) / rel, rules)


@pytest.fixture(scope="module")
def root(tmp_path_factory):
    # Existing folder name only used as a prefix: nothing is created below it.
    return str(tmp_path_factory.mktemp("fuzzroot"))


@pytest.mark.parametrize("seed", _SEEDS)
def test_watcher_and_engine_agree_on_files_and_pruned_folders(seed, root):
    rnd = random.Random(seed)
    for case in range(_N):
        rules = _rules(rnd)
        parts = tuple(rnd.choice(NAMES) for _ in range(rnd.randint(1, 4)))
        rel = os.sep.join(parts)
        h = _handler(root, rules)
        try:
            ctx = f"seed={seed} case={case} rules={rules!r} rel={rel!r}"

            # 1. file parity
            watcher_says = h._is_excluded(os.path.join(root, rel))
            engine_says = _engine(rel, root, rules)
            assert watcher_says == engine_says, (
                f"FILE disagreement (watcher={watcher_says}, engine={engine_says}) {ctx}")

            # 2. a folder the watcher prunes must hold only engine-excluded files
            for i in range(1, len(parts)):
                folder = os.path.join(root, *parts[:i])
                if h._is_excluded(folder, is_dir=True):
                    assert engine_says, (
                        f"PRUNE disagreement: watcher prunes {os.sep.join(parts[:i])!r} "
                        f"but the engine still scans {rel!r} {ctx}")
        finally:
            h.close()


def test_pinned_regressions_from_the_2026_11_18_reviews(root):
    """The three disagreements found by hand on 2026-11-18, kept as fixed cases."""
    cases = [
        # padded include rule: engine did not strip it
        (["!*.docx "], "a.docx"),
        # include rule that is a literal name with glob characters
        (["!report[1].xlsx"], "report[1].xlsx"),
        # slash-less wildcard over the whole path pruned a folder the engine scans
        (["x*d"], os.sep.join(["x", "d", "f1.txt"])),
        # null / junk entries
        ([None, 5, True, "cache"], "cache" + os.sep + "f.txt"),
    ]
    for rules, rel in cases:
        h = _handler(root, rules)
        try:
            assert h._is_excluded(os.path.join(root, rel)) == _engine(rel, root, rules), (rules, rel)
        finally:
            h.close()
