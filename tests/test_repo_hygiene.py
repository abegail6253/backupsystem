"""A silently emptied source file must fail loudly (scripts/check_repo_hygiene.py).

Background: ``tests/test_backup_engine.py`` was a 0-byte file in the 1.1.11
source zip.  It collected no tests, nothing failed, and the release builder
packaged it.  These tests keep the guard itself honest and check that the real
tree is clean.
"""
import sys
import zipfile
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT / "scripts"))

import check_repo_hygiene as hygiene  # noqa: E402
import create_release_zip as release  # noqa: E402


def _write(root: Path, rel: str, text: str = "") -> Path:
    p = root / rel
    p.parent.mkdir(parents=True, exist_ok=True)
    p.write_text(text, encoding="utf-8")
    return p


GOOD_TEST = "def test_ok():\n    assert True\n"


def test_the_real_project_tree_is_clean():
    assert hygiene.find_problems(ROOT) == []


class TestChecker:
    def test_empty_module_is_reported(self, tmp_path):
        _write(tmp_path, "pkg/mod.py", "")
        assert hygiene.find_problems(tmp_path) == ["pkg/mod.py is empty (0 bytes)"]

    def test_whitespace_only_module_is_reported(self, tmp_path):
        _write(tmp_path, "mod.py", "\ufeff \n\t\r\n")
        assert hygiene.find_problems(tmp_path) == ["mod.py contains only whitespace"]

    def test_empty_init_is_allowed(self, tmp_path):
        _write(tmp_path, "pkg/__init__.py", "")
        _write(tmp_path, "tests/__init__.py", "")
        assert hygiene.find_problems(tmp_path) == []

    def test_empty_test_module_is_reported_once(self, tmp_path):
        _write(tmp_path, "tests/test_a.py", "")
        assert hygiene.find_problems(tmp_path) == ["tests/test_a.py is empty (0 bytes)"]

    @pytest.mark.parametrize("body", [
        "# only a comment\n",
        "import os\n\nHELPER = 1\n\ndef helper():\n    pass\n",
        "class Helper:\n    def test_but_not_a_test_class(self):\n        pass\n",
    ])
    def test_test_module_without_tests_is_reported(self, tmp_path, body):
        _write(tmp_path, "tests/test_a.py", body)
        problems = hygiene.find_problems(tmp_path)
        assert len(problems) == 1 and "defines no tests" in problems[0]

    @pytest.mark.parametrize("body", [
        GOOD_TEST,
        "async def test_async():\n    pass\n",
        "class TestThing:\n    def test_x(self):\n        pass\n",
        "import unittest\n\nclass Checks(unittest.TestCase):\n    def test_x(self):\n        pass\n",
    ])
    def test_real_test_modules_pass(self, tmp_path, body):
        _write(tmp_path, "tests/test_a.py", body)
        assert hygiene.find_problems(tmp_path) == []

    def test_helper_modules_in_tests_need_no_tests(self, tmp_path):
        _write(tmp_path, "tests/conftest.py", "import pytest\n")
        _write(tmp_path, "tests/helpers.py", "X = 1\n")
        assert hygiene.find_problems(tmp_path) == []

    def test_unparseable_test_module_is_reported(self, tmp_path):
        _write(tmp_path, "tests/test_a.py", "def test_x(:\n")
        problems = hygiene.find_problems(tmp_path)
        assert len(problems) == 1 and "does not parse" in problems[0]

    def test_generated_and_vendored_folders_are_ignored(self, tmp_path):
        for d in ("build", "dist", ".git", "venv", "__pycache__", "x.egg-info"):
            _write(tmp_path, f"{d}/empty.py", "")
        assert hygiene.find_problems(tmp_path) == []

    def test_main_exit_codes(self, tmp_path, capsys):
        _write(tmp_path, "tests/test_a.py", GOOD_TEST)
        assert hygiene.main([str(tmp_path)]) == 0
        _write(tmp_path, "oops.py", "")
        assert hygiene.main([str(tmp_path)]) == 1
        assert "oops.py" in capsys.readouterr().out


class TestReleaseBuilder:
    def test_verify_zip_flags_empty_py_but_not_empty_init(self, tmp_path):
        z = tmp_path / "r.zip"
        with zipfile.ZipFile(z, "w") as zf:
            zf.writestr("tests/__init__.py", "")
            zf.writestr("tests/test_good.py", GOOD_TEST)
            zf.writestr("tests/test_backup_engine.py", "")
            zf.writestr("empty.txt", "")          # only .py modules matter
        assert release._verify_zip(z) == ["tests/test_backup_engine.py"]

    def test_release_aborts_before_building_when_a_test_file_is_empty(
            self, tmp_path, monkeypatch, capsys):
        root = tmp_path / "proj"
        _write(root, "CHANGELOG.md", "# Changelog\n")
        _write(root, "tests/test_backup_engine.py", "")
        monkeypatch.setattr(release, "ROOT", root)
        monkeypatch.setattr(release, "DIST_DIR", root / "dist")
        with pytest.raises(SystemExit) as e:
            release.main()
        assert e.value.code == 1
        assert "test_backup_engine.py" in capsys.readouterr().out
        assert not list((root / "dist").glob("*.zip"))      # nothing was built

    def test_the_checker_ships_with_the_source_zip(self):
        # CI and tests/test_repo_hygiene.py both need it in a zip-extracted tree.
        assert "scripts/check_repo_hygiene.py" in release.SAFE_SOURCE_FILES
