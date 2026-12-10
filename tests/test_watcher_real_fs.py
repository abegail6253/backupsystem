"""End-to-end watcher tests against the REAL filesystem and the real watchdog
backend (inotify on Linux, ReadDirectoryChangesW on Windows).

Everything else in the suite feeds hand-made events to the handlers; these
tests catch what that cannot - e.g. Windows reporting a dragged-in folder as a
single event, or a folder delete arriving as a *file* delete.  They are skipped
when watchdog is not installed.  Timeouts are generous because backends differ.
"""
import os
import shutil
import time

import pytest

import watcher

pytestmark = pytest.mark.skipif(not watcher.WATCHDOG_AVAILABLE,
                                reason="watchdog not installed")


def _wait(pred, timeout=10.0):
    end = time.monotonic() + timeout
    while time.monotonic() < end:
        if pred():
            return True
        time.sleep(0.1)
    return False


@pytest.fixture
def watch(tmp_path):
    root = tmp_path / "watched"
    root.mkdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    mgr = watcher.WatcherManager()
    wid = "real_fs_watch"

    def start(exclude=None):
        assert mgr.start(wid, str(root), on_change=lambda *a, **k: None,
                         exclude_patterns=exclude or [])
        time.sleep(1.0)     # observer up + known-file index built

    def rows(kind=None):
        r = mgr.get_pending(wid)
        return [e for e in r if kind is None or e.get("type") == kind]

    def paths(kind):
        return {os.path.normcase(os.path.normpath(e["path"])) for e in rows(kind)}

    def norm(p):
        return os.path.normcase(os.path.normpath(str(p)))

    ns = type("W", (), {})()
    ns.root, ns.outside, ns.start, ns.rows, ns.paths, ns.norm, ns.mgr, ns.wid = \
        root, outside, start, rows, paths, norm, mgr, wid
    yield ns
    mgr.stop_all()


def test_create_modify_delete_rename(watch):
    keep = watch.root / "keep.txt"
    keep.write_text("v1")
    watch.start()

    new = watch.root / "new.txt"
    new.write_text("x")
    # The pending queue keeps only the LATEST event per path, so a new file
    # that is then written to (create + modify) shows up as "modified".
    assert _wait(lambda: watch.norm(new) in watch.paths("added") | watch.paths("modified"))

    keep.write_text("v2 longer")
    assert _wait(lambda: watch.norm(keep) in watch.paths("modified"))

    renamed = watch.root / "renamed.txt"
    os.rename(new, renamed)
    assert _wait(lambda: any(watch.norm(e["path"]) == watch.norm(new)
                             and watch.norm(e.get("dest", "")) == watch.norm(renamed)
                             for e in watch.rows("renamed")))

    os.remove(keep)
    assert _wait(lambda: watch.norm(keep) in watch.paths("deleted"))


def test_atomic_save_over_tracked_file_is_not_lost(watch):
    target = watch.root / "report.xlsx"
    target.write_text("old")
    watch.start(exclude=["~*"])
    tmp = watch.root / "~tmp123"
    tmp.write_text("new contents")
    os.replace(tmp, target)
    assert _wait(lambda: any(watch.norm(e["path"]) == watch.norm(target)
                             for e in watch.rows()))


def test_folder_moved_in_records_each_file_once(watch):
    watch.start()
    src = watch.outside / "dropped"
    (src / "sub").mkdir(parents=True)
    (src / "a.txt").write_text("a")
    (src / "sub" / "b.txt").write_text("b")
    shutil.move(str(src), str(watch.root / "dropped"))

    want = {watch.norm(watch.root / "dropped" / "a.txt"),
            watch.norm(watch.root / "dropped" / "sub" / "b.txt")}
    assert _wait(lambda: want <= watch.paths("added"), timeout=15)
    time.sleep(2.5)    # let any late duplicate expansion arrive
    added = [watch.norm(e["path"]) for e in watch.rows("added")]
    for p in want:
        assert added.count(p) == 1, f"{p} recorded {added.count(p)} times"


def test_folder_deleted_expands_to_its_files(watch):
    d = watch.root / "gone"
    d.mkdir()
    (d / "a.txt").write_text("a")
    (d / "b.txt").write_text("b")
    watch.start()
    shutil.rmtree(d)
    want = {watch.norm(d / "a.txt"), watch.norm(d / "b.txt")}
    assert _wait(lambda: want <= watch.paths("deleted"), timeout=15)


def test_folder_moved_out_is_reported_deleted(watch):
    d = watch.root / "leaving"
    d.mkdir()
    (d / "a.txt").write_text("a")
    watch.start()
    shutil.move(str(d), str(watch.outside / "leaving"))
    assert _wait(lambda: watch.norm(d / "a.txt") in watch.paths("deleted"), timeout=15)
