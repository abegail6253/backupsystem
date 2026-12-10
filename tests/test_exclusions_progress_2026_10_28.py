"""robocopy progress is not double counted; full-path exclusion rules work."""
import io
import logging
import os
from pathlib import Path

import pytest

import backup_engine as be
from tests.test_slow_link_2026_10_27 import DST, SRC, _NtOs, _WPath

ROOT = Path(__file__).resolve().parent.parent


# ── robocopy output accounting ───────────────────────────────────────────────
class _Proc:
    def __init__(self, text):
        self.stdout = io.StringIO(text)
        self.returncode = 1

    def poll(self):
        return 1

    def wait(self, timeout=None):
        return 1

    def terminate(self):
        pass


def _run(monkeypatch, text, entries):
    monkeypatch.setattr(be, "os", _NtOs())
    monkeypatch.setattr(be, "Path", _WPath)
    monkeypatch.setattr(be.subprocess, "Popen", lambda cmd, **kw: _Proc(text))
    seen = []
    ok, n, b = be._robocopy_dir(
        SRC, DST, files_to_copy=entries,
        progress_cb=lambda *a: seen.append(a),
        total_files=len(entries), total_bytes=sum(e["size"] for e in entries))
    return ok, n, b, seen


ENTRIES = [{"path": "d/a.bin", "size": 1000}, {"path": "d/b.bin", "size": 3000}]
NAME_FIRST = ("\t    New File  \t\t     1000\ta.bin\n  0.0%\n 50.0%\n100%\n"
              "\t    New File  \t\t     3000\tb.bin\n  0.0%\n 50.0%\n100%\n")
PCT_FIRST = ("  0.0%\n 50.0%\n100%\n\t    New File  \t\t     1000\ta.bin\n"
             "  0.0%\n 50.0%\n100%\n\t    New File  \t\t     3000\tb.bin\n")
NO_PCT = "\t    New File  \t\t     1000\ta.bin\n\t    New File  \t\t     3000\tb.bin\n"


@pytest.mark.parametrize("text", [NAME_FIRST, PCT_FIRST, NO_PCT],
                         ids=["name_first", "percent_first", "no_percent_lines"])
def test_bytes_and_files_are_counted_once(monkeypatch, text):
    ok, n, b, seen = _run(monkeypatch, text, ENTRIES)
    assert ok and n == 2 and b == 4000
    assert max(s[3] for s in seen) == 4000          # progress never exceeds the real total


def test_name_first_progress_moves_with_the_percentage_lines(monkeypatch):
    _ok, _n, _b, seen = _run(monkeypatch, NAME_FIRST, ENTRIES)
    byts = [s[3] for s in seen]
    assert byts == sorted(byts)                     # never goes backwards
    assert 500 in byts and 1000 in byts             # half of a.bin, then all of it


def test_sizes_printed_without_bytes_switch_are_understood(monkeypatch):
    big = [{"path": "d/big.bin", "size": 0}]        # size NOT known in advance
    text = "\t    New File  \t\t    1.5 g\tbig.bin\n  0.0%\n100%\n"
    _ok, n, b, _seen = _run(monkeypatch, text, big)
    assert n == 1 and b == int(1.5 * 1024 ** 3)


@pytest.mark.parametrize("text,want", [("1234", 1234), ("1,234", 1234), ("2.0 k", 2048),
                                       ("3 m", 3 * 1024 ** 2), (" 1.5 g ", int(1.5 * 1024 ** 3)),
                                       ("", 0), ("abc", 0), ("New File", 0)])
def test_parse_rc_size(text, want):
    assert be._parse_rc_size(text) == want


def test_a_file_cut_off_half_way_is_not_counted_as_done(monkeypatch):
    text = "\t    New File  \t\t     3000\tb.bin\n  0.0%\n 50.0%\n"
    _ok, n, b, _seen = _run(monkeypatch, text, [{"path": "d/b.bin", "size": 3000}])
    assert n == 0 and b == 1500                     # only what the % lines reported


# ── exclusion rules written as full paths ────────────────────────────────────
N = be.normalize_exclude_patterns


def test_full_path_below_the_source_becomes_relative():
    out, bad = N([r"D:\backups\test2", "D:/BACKUPS/a/b", r"d:\backups\x\*.tmp"], "D:/backups")
    assert out == ["test2", "a/b", "x\\*.tmp"] and bad == []


def test_unc_and_extended_prefix_rules():
    out, bad = N([r"\\svr\C\Users\temp", r"\\?\UNC\svr\C\logs"], r"\\svr\C")
    assert out == ["Users\\temp", "logs"] and bad == []
    out, _ = N([r"D:\backups\test2"], r"\\?\D:\backups")
    assert out == ["test2"]


def test_rules_that_are_not_full_paths_are_untouched():
    rules = ["test2", "*.tmp", r"sub\dir", "sub/dir", "!*.docx", "Thumbs.db", ""]
    assert N(rules, "D:/backups") == (rules, [])


@pytest.mark.skipif(os.name != "nt", reason="a leading '/' is only a rooted pattern on Windows")
def test_a_rooted_pattern_is_not_a_full_path_on_windows():
    assert N(["/cache", "\\cache"], "D:/backups") == (["/cache", "\\cache"], [])


@pytest.mark.skipif(os.name == "nt", reason="POSIX full paths")
def test_posix_full_paths_are_converted_case_sensitively():
    assert N(["/srv/data/Test2"], "/srv/data") == (["Test2"], [])
    out, bad = N(["/srv/DATA/test2"], "/srv/data")
    assert out == ["/srv/DATA/test2"] and bad == [("outside", "/srv/DATA/test2")]


def test_full_path_outside_the_source_is_kept_and_reported():
    out, bad = N([r"E:\other\x", r"D:\backupsX\y"], "D:/backups")
    assert out == [r"E:\other\x", r"D:\backupsX\y"]    # "D:\backupsX" is not inside "D:\backups"
    assert [k for k, _ in bad] == ["outside", "outside"]
    assert "not inside the source" in be.describe_exclude_problem(bad[0], "D:/backups")


def test_the_source_itself_is_dropped_and_reported():
    out, bad = N([r"D:\backups", "keep"], "D:/backups/")
    assert out == ["keep"] and bad == [("source", r"D:\backups")]


def test_duplicates_after_conversion_are_removed_and_no_source_is_harmless():
    assert N([r"D:\backups\a", "a", "a"], "D:/backups")[0] == ["a"]
    assert N([r"D:\backups\a"], "")[0] == [r"D:\backups\a"]
    assert N(None, "D:/backups") == ([], [])


# ── end to end: the backup honours a full-path rule and says what it skipped ──
def test_backup_honours_a_full_path_exclusion(tmp_path, caplog):
    src, dst = tmp_path / "src", tmp_path / "dst"
    (src / "test2").mkdir(parents=True)
    (src / "keep").mkdir()
    (src / "test2" / "no.txt").write_bytes(b"x" * 40)
    (src / "test2" / "no2.txt").write_bytes(b"x" * 60)
    (src / "keep" / "yes.txt").write_bytes(b"x" * 5)
    with caplog.at_level(logging.INFO, logger=be.logger.name):
        res = be.run_backup(str(src), str(dst), "w1", "W", "local", sync_mode=True,
                            exclude_patterns=[str(src / "test2")])
    assert res["status"] == "success"
    assert (dst / "keep" / "yes.txt").exists()
    assert not (dst / "test2").exists()
    msgs = " ".join(r.getMessage() for r in caplog.records)
    assert "skipped 2 file(s)" in msgs and "test2" in msgs


def test_backup_logs_when_a_rule_matches_nothing(tmp_path, caplog):
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    (src / "a.txt").write_bytes(b"x")
    with caplog.at_level(logging.INFO, logger=be.logger.name):
        be.run_backup(str(src), str(dst), "w1", "W", "local", sync_mode=True,
                      exclude_patterns=["nothing_like_this"])
    assert any("matched no files" in r.getMessage() for r in caplog.records)


def test_backup_warns_about_a_full_path_outside_the_source(tmp_path, caplog):
    src, dst = tmp_path / "src", tmp_path / "dst"
    src.mkdir()
    (src / "a.txt").write_bytes(b"x")
    with caplog.at_level(logging.WARNING, logger=be.logger.name):
        be.run_backup(str(src), str(dst), "w1", "W", "local", sync_mode=True,
                      exclude_patterns=[str(tmp_path / "elsewhere" / "x")])
    assert any("not inside the source folder" in r.getMessage() for r in caplog.records)


def test_build_snapshot_counts_excluded_files(tmp_path):
    (tmp_path / "t").mkdir()
    (tmp_path / "t" / "a").write_bytes(b"x" * 10)
    (tmp_path / "t" / "b").write_bytes(b"x" * 20)
    (tmp_path / "c").write_bytes(b"x")
    stats = {}
    snap = be.build_snapshot(str(tmp_path), exclude_patterns=["t"], excluded_stats=stats)
    assert list(snap) == ["c"] and stats["files"] == 2 and stats["bytes"] == 30
    assert len(stats["samples"]) == 2


def test_watcher_normalises_full_path_rules(tmp_path):
    import watcher
    if not watcher.WATCHDOG_AVAILABLE:
        pytest.skip("watchdog not installed")
    (tmp_path / "test2").mkdir()
    mgr = watcher.WatcherManager()
    try:
        assert mgr.start("wx", str(tmp_path), None, [str(tmp_path / "test2")])
        h = mgr._event_handlers["wx"]
        assert h._add_handler.exclude_patterns == ["test2"]
        assert h._add_handler._is_excluded(str(tmp_path / "test2" / "f.txt"))
        assert not h._add_handler._is_excluded(str(tmp_path / "other" / "f.txt"))
    finally:
        mgr.stop("wx")


# ── desktop app wiring (source level: PyQt is not importable in CI) ──────────
def test_dialogs_normalise_and_callers_show_the_problems():
    src = (ROOT / "desktop_app.py").read_text(encoding="utf-8-sig")
    assert src.count("_normalize_exclusions(excl,") == 2        # Edit + Add dialog get_values()
    assert src.count("_show_exclusion_problems(self, dlg)") == 3  # watch settings, add, edit
    assert "def _show_exclusion_problems" in src
