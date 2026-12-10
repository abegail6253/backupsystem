"""Regression tests for handlers/ (exclusion matching, download renames)."""
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402
from handlers.base import BaseEventHandler  # noqa: E402
from handlers.rename_handler import RenameEventHandler  # noqa: E402


@pytest.fixture
def clean_watcher(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)
    return watcher


def _h(cls, root, patterns, got=None):
    cb = (lambda wid, e: got.append(e)) if got is not None else None
    return cls("w1", cb, patterns, None, root=str(root))


def test_path_style_pattern_excludes_matching_files(tmp_path):
    h = _h(BaseEventHandler, tmp_path, ["cache/*.dat", "sub/*.bak"])
    assert h._is_excluded(str(tmp_path / "cache" / "a.dat"))
    assert h._is_excluded(str(tmp_path / "sub" / "x.bak"))
    assert not h._is_excluded(str(tmp_path / "cache" / "a.txt"))
    assert not h._is_excluded(str(tmp_path / "other" / "a.dat"))


def test_plain_patterns_still_work(tmp_path):
    h = _h(BaseEventHandler, tmp_path, ["*.tmp", "build/"])
    assert h._is_excluded(str(tmp_path / "x.tmp"))
    assert h._is_excluded(str(tmp_path / "build" / "o.bin"))
    assert not h._is_excluded(str(tmp_path / "keep.txt"))


def test_parent_folder_name_does_not_silence_watch(tmp_path):
    root = tmp_path / "logs"
    root.mkdir()
    h = _h(BaseEventHandler, root, ["logs"])
    assert not h._is_excluded(str(root / "a.txt"))


def test_finished_download_is_recorded_as_added(tmp_path, clean_watcher):
    got = []
    h = _h(RenameEventHandler, tmp_path, ["*.tmp"], got)
    final = tmp_path / "report.pdf"
    final.write_bytes(b"x" * 10)
    h.handle(SimpleNamespace(
        is_directory=False,
        src_path=str(tmp_path / "report.pdf.crdownload"),
        dest_path=str(final)))
    assert [(e["type"], e["path"]) for e in got] == [("added", str(final))]


def test_normal_rename_unchanged(tmp_path, clean_watcher):
    got = []
    h = _h(RenameEventHandler, tmp_path, ["*.tmp"], got)
    new = tmp_path / "b.txt"
    new.write_text("hi")
    h.handle(SimpleNamespace(is_directory=False,
                             src_path=str(tmp_path / "a.txt"), dest_path=str(new)))
    assert got[0]["type"] == "renamed" and got[0]["size"] == 2


def test_atomic_save_recorded_as_modified(tmp_path, clean_watcher):
    got = []
    f = tmp_path / "doc.txt"
    f.write_text("v1")          # an atomic save overwrites a file that already exists
    h = _h(RenameEventHandler, tmp_path, ["*.tmp"], got)
    assert h.index.ready.wait(5) and h.index.contains(str(f))
    f.write_text("v2")
    h.handle(SimpleNamespace(is_directory=False,
                             src_path=str(tmp_path / "doc.txt.tmp"), dest_path=str(f)))
    assert got[0]["type"] == "modified"


# ── folder created / moved INTO the watched tree ─────────────────────────────

from handlers.add_handler import AddEventHandler  # noqa: E402
import handlers.base as hbase  # noqa: E402


class _FakeCfg:
    def __init__(self):
        self.rows, self.saves = [], 0

    def load_history(self):
        return list(self.rows)

    def save_history(self, rows):
        self.rows, self.saves = list(rows), self.saves + 1


def _tree(base, n=3):
    d = base / "newdir" / "sub"
    d.mkdir(parents=True)
    for i in range(n):
        (d / f"f{i}.txt").write_text("x" * (i + 1))
    (base / "newdir" / "skip.tmp").write_text("t")
    return base / "newdir"


def test_created_folder_records_each_file_once_write(tmp_path, clean_watcher, monkeypatch):
    cfg = _FakeCfg()
    monkeypatch.setattr(watcher, "config_manager", cfg)
    monkeypatch.setattr(watcher, "_defer_history_to_app", False)
    got = []
    h = _h(AddEventHandler, tmp_path, ["*.tmp"], got)
    h.DIR_EXPAND_DELAY = 0
    d = _tree(tmp_path)
    h.handle(SimpleNamespace(is_directory=True, src_path=str(d)))
    assert sorted(Path(e["path"]).name for e in got) == ["f0.txt", "f1.txt", "f2.txt"]
    assert {e["type"] for e in got} == {"added"}
    assert cfg.saves == 1 and len(cfg.rows) == 3   # one write for the whole folder


def test_created_folder_skips_files_that_already_have_events(tmp_path, clean_watcher):
    got = []
    h = _h(AddEventHandler, tmp_path, [], got)
    d = _tree(tmp_path)
    h._record("added", str(d / "sub" / "f0.txt"))      # per-file event arrived first
    got.clear()
    assert h._expand_added_directory(str(d)) == 3      # f1, f2 and skip.tmp (no excludes here)
    assert "f0.txt" not in {Path(e["path"]).name for e in got}


def test_created_folder_respects_cap(tmp_path, clean_watcher, monkeypatch):
    monkeypatch.setattr(hbase, "MAX_DIR_EXPANSION", 2)
    h = _h(AddEventHandler, tmp_path, ["*.tmp"])
    assert h._expand_added_directory(str(_tree(tmp_path, 5))) == 2


def test_created_file_event_unchanged(tmp_path, clean_watcher):
    got = []
    h = _h(AddEventHandler, tmp_path, [], got)
    f = tmp_path / "a.txt"
    f.write_text("hey")
    h.handle(SimpleNamespace(is_directory=False, src_path=str(f)))
    assert got[0]["type"] == "added" and got[0]["size"] == 3


def test_folder_rename_persists_history_once(tmp_path, clean_watcher, monkeypatch):
    cfg = _FakeCfg()
    monkeypatch.setattr(watcher, "config_manager", cfg)
    monkeypatch.setattr(watcher, "_defer_history_to_app", False)
    h = _h(RenameEventHandler, tmp_path, ["*.tmp"])
    d = _tree(tmp_path)
    h.handle(SimpleNamespace(is_directory=True, src_path=str(tmp_path / "olddir"),
                             dest_path=str(d)))
    assert cfg.saves == 1 and len(cfg.rows) == 3


# ── include-only ("!pattern") rules ──────────────────────────────────────────
# The watcher compared these as literal names in the root only, so a rule such
# as "*.docx" (the UI's own example) silenced every event of the watch.

def test_include_only_glob_matches_like_backup_engine(tmp_path):
    h = _h(BaseEventHandler, tmp_path, ["!*.docx"])
    assert not h._is_excluded(str(tmp_path / "a.docx"))
    assert not h._is_excluded(str(tmp_path / "sub" / "deep" / "b.docx"))
    assert h._is_excluded(str(tmp_path / "a.txt"))


def test_include_only_path_rule(tmp_path):
    h = _h(BaseEventHandler, tmp_path, ["!docs/*.md"])
    assert not h._is_excluded(str(tmp_path / "docs" / "r.md"))
    assert h._is_excluded(str(tmp_path / "other" / "r.md"))


def test_include_only_literal_with_brackets_is_exact(tmp_path):
    h = _h(BaseEventHandler, tmp_path, ["!report[1].xlsx"])
    assert not h._is_excluded(str(tmp_path / "report[1].xlsx"))
    assert h._is_excluded(str(tmp_path / "other.xlsx"))
    assert h._is_excluded(str(tmp_path / "sub" / "report[1].xlsx"))


def test_include_only_glob_does_not_prune_directories(tmp_path):
    h = _h(BaseEventHandler, tmp_path, ["!*.docx"])
    assert not h._is_excluded(str(tmp_path / "newfolder"), is_dir=True)


def test_single_file_watch_still_prunes_directories(tmp_path):
    h = _h(BaseEventHandler, tmp_path, ["!report.xlsx"])
    assert h._is_excluded(str(tmp_path / "newfolder"), is_dir=True)


def test_new_folder_expanded_with_include_only_glob(tmp_path, clean_watcher):
    d = tmp_path / "newdir" / "inner"
    d.mkdir(parents=True)
    (d / "a.docx").write_text("x")
    (d / "b.txt").write_text("x")
    got = []
    h = _h(BaseEventHandler, tmp_path, ["!*.docx"], got)
    assert h._expand_added_directory(str(tmp_path / "newdir"), skip_known=False) == 1
    assert [Path(e["path"]).name for e in got] == ["a.docx"]


def test_unc_notify_filter_shares_include_only_rules():
    from handlers.base import include_only_excluded, include_only_patterns
    inc = include_only_patterns(["*.tmp", "!*.docx"])
    assert inc == ["*.docx"]
    assert not include_only_excluded(("sub", "a.docx"), inc)
    assert include_only_excluded(("a.txt",), inc)


def test_add_handler_close_cancels_started_timers(tmp_path, clean_watcher):
    from handlers.add_handler import AddEventHandler
    h = AddEventHandler("w1", None, [], None, root=str(tmp_path))
    d = tmp_path / "newdir"
    d.mkdir()
    h.handle(SimpleNamespace(is_directory=True, src_path=str(d)))
    with h._timers_lock:
        timers = list(h._timers)
    assert timers and all(t.is_alive() for t in timers)
    h.close()
    for t in timers:
        t.join(timeout=2)
    assert not any(t.is_alive() for t in timers)


# ── folder delete expansion ──────────────────────────────────────────────────

def _delete_h(root, got):
    from handlers.delete_handler import DeleteEventHandler
    h = _h(DeleteEventHandler, root, [], got)
    assert h.index.ready.wait(5)
    return h


def test_deleted_folder_expands_to_known_files(tmp_path, clean_watcher):
    import shutil
    sub = tmp_path / "sub" / "deep"
    sub.mkdir(parents=True)
    (tmp_path / "sub" / "a.txt").write_text("a")
    (sub / "b.txt").write_text("b")
    (tmp_path / "keep.txt").write_text("k")
    got = []
    h = _delete_h(tmp_path, got)
    shutil.rmtree(tmp_path / "sub")
    h.handle(SimpleNamespace(is_directory=True, src_path=str(tmp_path / "sub")))
    assert sorted((e["type"], e["path"]) for e in got) == sorted([
        ("deleted", str(tmp_path / "sub" / "a.txt")),
        ("deleted", str(sub / "b.txt")),
    ])
    assert len(h.index) == 1          # only keep.txt is left


def test_index_follows_events(tmp_path, clean_watcher):
    got = []
    h = _delete_h(tmp_path, got)
    d = tmp_path / "d"
    d.mkdir()
    f = d / "new.txt"
    f.write_text("x")
    h._record("added", str(f))
    h._record("renamed", str(f), str(d / "moved.txt"))
    h._record("added", str(d / "gone.txt"))
    h._record("deleted", str(d / "gone.txt"))
    assert h.index.under(str(d)) == [str(d / "moved.txt")]


def test_deleted_folder_without_index_records_folder_row(tmp_path, clean_watcher):
    from handlers.base import FileIndex
    got = []
    h = _h(BaseEventHandler, tmp_path, [], got)
    h.index = FileIndex()             # never finished building
    h._expand_deleted_directory(str(tmp_path / "gone"))
    assert [(e["type"], e["path"]) for e in got] == [("deleted", str(tmp_path / "gone"))]


def test_deleted_empty_folder_with_ready_index_records_nothing(tmp_path, clean_watcher):
    got = []
    h = _delete_h(tmp_path, got)
    h.handle(SimpleNamespace(is_directory=True, src_path=str(tmp_path / "empty")))
    assert got == []


# ── rename over an existing file ─────────────────────────────────────────────

def test_rename_over_existing_file_replaces_pending_row(tmp_path, clean_watcher):
    got = []
    h = _h(RenameEventHandler, tmp_path, [], got)
    target = tmp_path / "b.txt"
    target.write_text("new")
    h._record("modified", str(target))
    h.handle(SimpleNamespace(is_directory=False,
                             src_path=str(tmp_path / "a.txt"), dest_path=str(target)))
    rows = clean_watcher._pending["w1"]
    assert [(r["type"], r["path"]) for r in rows] == [("renamed", str(tmp_path / "a.txt"))]


# ── folder delete as reported by watchdog on Windows ─────────────────────────

import shutil  # noqa: E402
from handlers.delete_handler import DeleteEventHandler  # noqa: E402


def _indexed(cls, root, patterns, got):
    h = _h(cls, root, patterns, got)
    assert h.index.ready.wait(5)
    return h


def test_deleted_folder_reported_as_file_event_is_expanded(tmp_path, clean_watcher):
    """watchdog's Windows backend emits FileDeletedEvent (is_directory=False)
    for a removed FOLDER; it must still become one row per file."""
    d = _tree(tmp_path)
    got = []
    h = _indexed(DeleteEventHandler, tmp_path, ["*.tmp"], got)
    shutil.rmtree(d)
    h.handle(SimpleNamespace(is_directory=False, src_path=str(d)))
    assert sorted(Path(e["path"]).name for e in got) == ["f0.txt", "f1.txt", "f2.txt"]
    assert {e["type"] for e in got} == {"deleted"}


def test_deleted_known_file_is_still_a_single_row(tmp_path, clean_watcher):
    f = tmp_path / "a.txt"
    f.write_text("x")
    got = []
    h = _indexed(DeleteEventHandler, tmp_path, [], got)
    f.unlink()
    h.handle(SimpleNamespace(is_directory=False, src_path=str(f)))
    assert [(e["type"], e["path"]) for e in got] == [("deleted", str(f))]


def test_deleted_unknown_path_is_a_single_row(tmp_path, clean_watcher):
    got = []
    h = _indexed(DeleteEventHandler, tmp_path, [], got)
    ghost = tmp_path / "ghost"
    h.handle(SimpleNamespace(is_directory=False, src_path=str(ghost)))
    assert [(e["type"], e["path"]) for e in got] == [("deleted", str(ghost))]


# ── folder move: watchdog's per-item follow-up events must not duplicate ─────

import os  # noqa: E402
from collections import Counter  # noqa: E402
from watchdog.events import DirMovedEvent, generate_sub_moved_events  # noqa: E402


def test_folder_move_with_watchdog_sub_events_records_each_file_once(tmp_path, clean_watcher):
    src = tmp_path / "p"
    (src / "s1" / "s2").mkdir(parents=True)
    for n in ("a.txt", "s1/b.txt", "s1/s2/c.txt"):
        (src / n).write_text("x")
    got = []
    h = _indexed(RenameEventHandler, tmp_path, [], got)
    dest = tmp_path / "q"
    os.rename(src, dest)
    events = [DirMovedEvent(str(src), str(dest))] + \
        list(generate_sub_moved_events(str(src), str(dest)))
    assert len(events) > 1
    for e in events:
        h.handle(e)
    counts = Counter(Path(e["path"]).name for e in got)
    assert counts == {"a.txt": 1, "b.txt": 1, "c.txt": 1}


def test_rename_of_same_old_path_later_is_not_swallowed(tmp_path, clean_watcher):
    """A claim is consumed by the first matching event."""
    src = tmp_path / "p"
    src.mkdir()
    (src / "a.txt").write_text("x")
    got = []
    h = _indexed(RenameEventHandler, tmp_path, [], got)
    dest = tmp_path / "q"
    os.rename(src, dest)
    h.handle(DirMovedEvent(str(src), str(dest)))
    ev = SimpleNamespace(is_directory=False, src_path=str(src / "a.txt"),
                         dest_path=str(dest / "a.txt"))
    h.handle(ev)           # watchdog's synthetic duplicate -> dropped
    h.handle(ev)           # a genuine later event for the same path -> kept
    assert len(got) == 2


# ── a stopped handler must not record ────────────────────────────────────────

def test_closed_handler_records_nothing(tmp_path, clean_watcher):
    got = []
    h = _h(BaseEventHandler, tmp_path, [], got)
    f = tmp_path / "a.txt"
    f.write_text("x")
    h.close()
    assert h._record("modified", str(f)) is None
    assert got == [] and watcher._pending == {}


def test_attribution_hint_is_logged_once_per_host(caplog):
    """The SMB troubleshooting hints used to repeat for every file of a bulk
    delete; they are now logged once per host per interval and are complete
    sentences."""
    import logging
    from handlers import base
    base._hint_last.clear()
    with caplog.at_level(logging.INFO, logger=base.logger.name):
        for _ in range(5):
            base._log_hint_once(base._HINT_NETFILEENUM_DENIED, "pc1", "watch_id='w'")
        base._log_hint_once(base._HINT_NETFILEENUM_DENIED, "pc2")
    msgs = [r.getMessage() for r in caplog.records if "HINT" in r.getMessage()]
    assert len(msgs) == 2
    assert "pc1" in msgs[0] and "Administrators group" in msgs[0]
    assert "{host}" not in "".join(msgs)


def test_download_temp_names_are_always_excluded(tmp_path):
    h = _h(BaseEventHandler, tmp_path, [])
    for n in ("a.crdownload", "a.PART", "a.partial", "a.download", "a.opdownload"):
        assert h._is_excluded(str(tmp_path / n)), n
    assert not h._is_excluded(str(tmp_path / "a.pdf"))
    assert not h._is_excluded(str(tmp_path / "dir.part"), is_dir=True)
    # also in include-only mode
    h2 = _h(BaseEventHandler, tmp_path, ["!*.pdf*"])
    assert h2._is_excluded(str(tmp_path / "a.pdf.crdownload"))


def test_download_temp_never_enters_pending_or_index(tmp_path, clean_watcher):
    from handlers.add_handler import AddEventHandler
    tmp_name = tmp_path / "report.pdf.crdownload"
    tmp_name.write_bytes(b"x")
    adder = _h(AddEventHandler, tmp_path, [])
    adder.handle(SimpleNamespace(is_directory=False, src_path=str(tmp_name)))
    assert not adder.index.contains(str(tmp_name))
    assert not watcher._pending.get("w1")

    final = tmp_path / "report.pdf"
    tmp_name.rename(final)
    ren = RenameEventHandler("w1", None, [], None, root=str(tmp_path), index=adder.index)
    ren.handle(SimpleNamespace(is_directory=False,
                               src_path=str(tmp_name), dest_path=str(final)))
    assert [(e["type"], e["path"]) for e in watcher._pending["w1"]] == [("added", str(final))]
    assert adder.index.contains(str(final))


def test_temp_to_temp_rename_is_not_recorded(tmp_path, clean_watcher):
    got = []
    h = _h(RenameEventHandler, tmp_path, [], got)
    h.handle(SimpleNamespace(is_directory=False,
                             src_path=str(tmp_path / "a.crdownload"),
                             dest_path=str(tmp_path / "a.part")))
    assert got == []


def test_folder_renamed_into_excluded_scope_records_deleted(tmp_path, clean_watcher):
    got = []
    src = tmp_path / "src"
    build = tmp_path / "build"
    build.mkdir()
    (build / "a.txt").write_text("x")
    h = _h(RenameEventHandler, tmp_path, ["build"], got)
    old = str(src / "a.txt")
    h.index.add(old)
    # folder "src" was renamed to the excluded name "build"
    h.handle(SimpleNamespace(is_directory=True, src_path=str(src), dest_path=str(build)))
    # dest itself is excluded -> whole folder reported as deleted
    assert [(e["type"], e["path"]) for e in got] == [("deleted", old)]
    assert not h.index.contains(old)


def test_folder_rename_file_newly_excluded_by_path_pattern(tmp_path, clean_watcher):
    got = []
    dest = tmp_path / "newname"
    dest.mkdir()
    (dest / "a.dat").write_text("x")
    (dest / "b.txt").write_text("x")
    h = _h(RenameEventHandler, tmp_path, ["newname/*.dat"], got)
    old_dat = str(tmp_path / "oldname" / "a.dat")
    h.index.add(old_dat)
    h.handle(SimpleNamespace(is_directory=True,
                             src_path=str(tmp_path / "oldname"), dest_path=str(dest)))
    kinds = sorted((e["type"], Path(e["path"]).name) for e in got)
    assert kinds == [("deleted", "a.dat"), ("renamed", "b.txt")]
    assert not h.index.contains(old_dat)


def test_folder_rename_file_newly_included_by_path_pattern(tmp_path, clean_watcher):
    """Mirror of the test above: a file that was excluded under its OLD path
    ("oldname/*.dat") but is tracked under the new one must be recorded (as
    "added"), not dropped because _record skips an excluded source."""
    got = []
    dest = tmp_path / "newname"
    dest.mkdir()
    (dest / "a.dat").write_text("x")
    (dest / "b.txt").write_text("x")
    h = _h(RenameEventHandler, tmp_path, ["oldname/*.dat"], got)
    h.handle(SimpleNamespace(is_directory=True,
                             src_path=str(tmp_path / "oldname"), dest_path=str(dest)))
    kinds = sorted((e["type"], Path(e["path"]).name) for e in got)
    assert kinds == [("added", "a.dat"), ("renamed", "b.txt")]
    assert h.index.contains(str(dest / "a.dat"))


def _rows(wid="w1"):
    return [(e["type"], Path(e["path"]).name, Path(e["dest"]).name if e["dest"] else None)
            for e in watcher._pending[wid]]


def test_recreating_old_name_keeps_the_rename_row(tmp_path, clean_watcher):
    """report.docx -> report_old.docx, then a NEW report.docx is saved.  The
    backup's fast path reads both path and dest of pending rows; dropping the
    rename row (same ``path``) lost report_old.docx from the incremental scan."""
    from handlers.add_handler import AddEventHandler
    (tmp_path / "report_old.docx").write_text("old")
    (tmp_path / "report.docx").write_text("new")
    ren = _h(RenameEventHandler, tmp_path, [])
    add = AddEventHandler("w1", None, [], None, root=str(tmp_path), index=ren.index)
    ren.handle(SimpleNamespace(is_directory=False,
                               src_path=str(tmp_path / "report.docx"),
                               dest_path=str(tmp_path / "report_old.docx")))
    add._record("added", str(tmp_path / "report.docx"))
    assert _rows() == [("renamed", "report.docx", "report_old.docx"),
                       ("added", "report.docx", None)]


def test_repeated_identical_rename_is_not_duplicated(tmp_path, clean_watcher):
    h = _h(RenameEventHandler, tmp_path, [])
    for _ in range(3):
        h._record("renamed", str(tmp_path / "a.txt"), str(tmp_path / "b.txt"))
    assert _rows() == [("renamed", "a.txt", "b.txt")]


def test_plain_rows_are_still_replaced_by_newer_event(tmp_path, clean_watcher):
    h = _h(BaseEventHandler, tmp_path, [])
    p = str(tmp_path / "a.txt")
    h._record("modified", p)
    h._record("deleted", p)
    assert _rows() == [("deleted", "a.txt", None)]
    # (added -> modified is deliberately different: see
    # test_handlers_review_2026_11_04.py::test_new_file_stays_added_*)


def test_rename_supersedes_plain_row_at_its_destination(tmp_path, clean_watcher):
    h = _h(BaseEventHandler, tmp_path, [])
    h._record("modified", str(tmp_path / "b.txt"))
    h._record("renamed", str(tmp_path / "a.txt"), str(tmp_path / "b.txt"))
    assert _rows() == [("renamed", "a.txt", "b.txt")]


def test_nested_folder_copy_is_recorded_once_per_file(tmp_path, clean_watcher):
    """Copying A/B/C fires a "created" event for A, A/B and A/B/C; the three
    expansion timers used to run in parallel and each recorded the files below
    it, so one file produced several rows."""
    import time
    from handlers.add_handler import AddEventHandler

    deepest = tmp_path / "A" / "B" / "C"
    deepest.mkdir(parents=True)
    for n in range(200):
        (deepest / f"f{n}.txt").write_text("x")

    got = []
    h = _h(AddEventHandler, tmp_path, [], got)
    h.DIR_EXPAND_DELAY = 0.05
    try:
        for sub in ("A", "A/B", "A/B/C"):
            h.handle(SimpleNamespace(is_directory=True,
                                     src_path=str(tmp_path / sub)))
        deadline = time.time() + 10
        while time.time() < deadline and len(got) < 200:
            time.sleep(0.05)
        time.sleep(0.5)             # let any (wrong) duplicate rows arrive
    finally:
        h.close()
    paths = [e["path"] for e in got]
    assert len(paths) == len(set(paths)) == 200
