"""check_repo_hygiene.py - fail on source files that were silently emptied.

A 0-byte ``tests/test_backup_engine.py`` shipped in the 1.1.11 source zip: it
collected no tests, nothing failed, and the release builder packaged it as
"clean".  Typical causes are a failed save, a bad merge or a sync tool.  This
check is run by CI, by ``scripts/create_release_zip.py`` and by
``tests/test_repo_hygiene.py`` so the same thing cannot happen unnoticed again.

It reports two kinds of problem:

  * a ``.py`` file that is empty (0 bytes) or only whitespace, except
    ``__init__.py`` (an empty package marker is normal);
  * a ``tests/test_*.py`` module that defines no test (no ``test*`` function
    and no ``Test*`` / ``unittest.TestCase`` class), which pytest would
    silently collect as nothing.

Usage::

    python scripts/check_repo_hygiene.py [ROOT]      # exit 1 on any problem
"""
from __future__ import annotations

import ast
import os
import sys
from pathlib import Path
from typing import Iterable, List

# Folders that never hold project sources.
SKIP_DIRS = {
    ".git", ".hg", ".svn", ".idea", ".vscode", "__pycache__", ".pytest_cache",
    ".ruff_cache", ".mypy_cache", ".tox", ".venv", "venv", "env", "build",
    "dist", "node_modules", "site-packages", ".eggs",
}


def iter_py_files(root: Path) -> Iterable[Path]:
    for dirpath, dirnames, filenames in os.walk(root):
        dirnames[:] = sorted(d for d in dirnames
                             if d not in SKIP_DIRS and not d.endswith(".egg-info"))
        for name in sorted(filenames):
            if name.endswith(".py"):
                yield Path(dirpath) / name


def blank_problem(path: Path) -> str | None:
    """Describe *path* if it is an empty / whitespace-only non-__init__ module."""
    if path.name == "__init__.py":
        return None
    try:
        data = path.read_bytes()
    except OSError as e:
        return f"cannot be read: {e}"
    if len(data) == 0:
        return "is empty (0 bytes)"
    if not data.decode("utf-8", errors="replace").strip("\ufeff \t\r\n"):
        return "contains only whitespace"
    return None


def _defines_a_test(tree: ast.AST) -> bool:
    for node in getattr(tree, "body", []):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)) \
                and node.name.startswith("test"):
            return True
        if isinstance(node, ast.ClassDef):
            if node.name.startswith("Test"):
                return True
            for base in node.bases:
                name = base.id if isinstance(base, ast.Name) else getattr(base, "attr", "")
                if name.endswith("TestCase"):
                    return True
    return False


def no_tests_problem(path: Path) -> str | None:
    """Describe *path* if it is a test module that would collect no tests."""
    try:
        tree = ast.parse(path.read_text(encoding="utf-8-sig"))
    except SyntaxError as e:
        return f"does not parse: {e.msg} (line {e.lineno})"
    except (OSError, UnicodeDecodeError) as e:
        return f"cannot be read: {e}"
    return None if _defines_a_test(tree) else "defines no tests (pytest would collect nothing)"


def find_problems(root: Path) -> List[str]:
    """Return one human-readable line per problem found below *root*."""
    root = Path(root).resolve()
    problems: List[str] = []
    tests_dir = root / "tests"
    for path in iter_py_files(root):
        rel = path.relative_to(root).as_posix()
        msg = blank_problem(path)
        if msg is None and path.parent == tests_dir and path.name.startswith("test_"):
            msg = no_tests_problem(path)
        if msg:
            problems.append(f"{rel} {msg}")
    return problems


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    root = Path(argv[0]) if argv else Path(__file__).resolve().parent.parent
    problems = find_problems(root)
    if problems:
        print("Repo hygiene check FAILED - these files look truncated or are not real tests:")
        for p in problems:
            print(f"  - {p}")
        print("Restore the file from version control / backup, or delete it on purpose.")
        return 1
    print("Repo hygiene check passed: no empty .py files, every test module defines tests.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
