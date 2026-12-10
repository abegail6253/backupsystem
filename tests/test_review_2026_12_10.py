"""Regression tests from the 2026-12-10 review."""
import time


def test_debounce_keeps_two_renames_from_the_same_old_name():
    """Two renames that share an OLD path but go to different destinations
    inside the debounce window must both reach on_change (the key used to be
    (watch_id, path, type), so the second cancelled the first)."""
    import watcher
    mgr = watcher.WatcherManager()
    mgr.DEBOUNCE_DELAY = 0.2
    got = []
    cb = mgr._make_debounced_callback("w", lambda wid, e: got.append((e["path"], e["dest"])))
    cb("w", {"type": "renamed", "path": "/d/a.txt", "dest": "/d/b.txt"})
    cb("w", {"type": "renamed", "path": "/d/a.txt", "dest": "/d/c.txt"})
    time.sleep(0.6)
    assert sorted(got) == [("/d/a.txt", "/d/b.txt"), ("/d/a.txt", "/d/c.txt")]


def test_debounce_still_collapses_identical_events():
    import watcher
    mgr = watcher.WatcherManager()
    mgr.DEBOUNCE_DELAY = 0.2
    got = []
    cb = mgr._make_debounced_callback("w", lambda wid, e: got.append(e))
    for _ in range(3):
        cb("w", {"type": "modified", "path": "/d/a.txt"})
    time.sleep(0.6)
    assert len(got) == 1


def test_stop_still_cancels_timers_with_four_part_keys():
    import watcher
    mgr = watcher.WatcherManager()
    mgr.DEBOUNCE_DELAY = 0.2
    got = []
    cb = mgr._make_debounced_callback("w", lambda wid, e: got.append(e))
    cb("w", {"type": "renamed", "path": "/d/a", "dest": "/d/b"})
    mgr.stop("w")
    time.sleep(0.5)
    assert got == []


def test_non_object_translation_file_is_retried_not_cached(tmp_path):
    import json
    import i18n
    (tmp_path / "translations").mkdir()
    p = tmp_path / "translations" / "ja.json"
    p.write_text("[]", encoding="utf-8")
    orig = i18n._candidate_dirs
    i18n._candidate_dirs = lambda: [str(tmp_path)]
    i18n._maps.pop("ja", None)
    i18n._load_failed.pop("ja", None)
    try:
        i18n.set_language("ja")
        assert i18n.tr("Save") == "Save"
        assert "ja" not in i18n._maps          # not cached as final
        p.write_text(json.dumps({"Save": "保存"}), encoding="utf-8")
        i18n._load_failed["ja"] -= i18n._RETRY_AFTER_SECONDS + 1
        assert i18n.tr("Save") == "保存"
    finally:
        i18n._candidate_dirs = orig
        i18n._maps.pop("ja", None)
        i18n._load_failed.pop("ja", None)
        i18n.set_language(i18n.DEFAULT_LANGUAGE)
