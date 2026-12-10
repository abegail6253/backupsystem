"""Regression tests for the 2026-10-23 follow-up review."""
import json
import sys
import time
from pathlib import Path
from types import SimpleNamespace

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import watcher  # noqa: E402
from handlers.add_handler import AddEventHandler  # noqa: E402


@pytest.fixture
def clean_watcher(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)
    return watcher


def _make_folder(tmp_path):
    folder = tmp_path / "dropped"
    (folder / "sub").mkdir(parents=True)
    (folder / "a.txt").write_text("a")
    (folder / "sub" / "b.txt").write_text("bb")
    return folder


# ── folder-expansion timers must not outlive the watch ───────────────────────
def test_closed_add_handler_does_not_expand_folder(tmp_path, clean_watcher, monkeypatch):
    monkeypatch.setattr(AddEventHandler, "DIR_EXPAND_DELAY", 0.2)
    got = []
    h = AddEventHandler("w1", lambda wid, e: got.append(e), [], None, root=str(tmp_path))
    folder = _make_folder(tmp_path)
    h.handle(SimpleNamespace(is_directory=True, src_path=str(folder)))
    h.close()
    time.sleep(0.6)
    assert got == []
    assert watcher._pending.get("w1", []) == []


def test_add_handler_still_expands_when_not_closed(tmp_path, clean_watcher, monkeypatch):
    monkeypatch.setattr(AddEventHandler, "DIR_EXPAND_DELAY", 0.1)
    got = []
    h = AddEventHandler("w1", lambda wid, e: got.append(e), [], None, root=str(tmp_path))
    folder = _make_folder(tmp_path)
    h.handle(SimpleNamespace(is_directory=True, src_path=str(folder)))
    time.sleep(0.6)
    assert sorted(Path(e["path"]).name for e in got) == ["a.txt", "b.txt"]


def test_closed_handler_ignores_new_directory_events(tmp_path, clean_watcher, monkeypatch):
    monkeypatch.setattr(AddEventHandler, "DIR_EXPAND_DELAY", 0)
    got = []
    h = AddEventHandler("w1", lambda wid, e: got.append(e), [], None, root=str(tmp_path))
    h.close()
    h.handle(SimpleNamespace(is_directory=True, src_path=str(_make_folder(tmp_path))))
    assert got == []


@pytest.mark.skipif(not watcher.WATCHDOG_AVAILABLE, reason="watchdog not installed")
def test_manager_stop_cancels_pending_folder_expansion(tmp_path, clean_watcher, monkeypatch):
    monkeypatch.setattr(AddEventHandler, "DIR_EXPAND_DELAY", 0.5)
    root = tmp_path / "watch"
    root.mkdir()
    mgr = watcher.WatcherManager()
    got = []
    assert mgr.start("w-stop", str(root), lambda wid, e: got.append(e))
    try:
        time.sleep(0.3)
        folder = _make_folder(tmp_path)
        folder.rename(root / "dropped")
        time.sleep(0.2)          # observer saw the folder; timer is pending
        mgr.stop("w-stop")
        time.sleep(1.2)          # well past DIR_EXPAND_DELAY + debounce
    finally:
        mgr.stop_all()
    assert "w-stop" not in watcher._pending
    assert got == []


# ── ja.json: surrounding whitespace must match the English source ────────────
def test_ja_translations_keep_edge_whitespace_of_source():
    ja = json.loads((ROOT / "translations" / "ja.json").read_text(encoding="utf-8-sig"))
    bad = [(k, v) for k, v in ja.items()
           if not k.startswith("_")
           and (k[:1].isspace() != v[:1].isspace() or k[-1:].isspace() != v[-1:].isspace())]
    assert not bad, bad


# ── packaging: dashboard templates must reach the wheel ──────────────────────
def test_templates_are_a_package_and_declared_as_package_data():
    assert (ROOT / "templates" / "__init__.py").is_file()
    toml = (ROOT / "pyproject.toml").read_text(encoding="utf-8")
    assert 'templates = ["*.html"]' in toml


def test_release_zip_allowlist_includes_templates_package():
    text = (ROOT / "scripts" / "create_release_zip.py").read_text(encoding="utf-8")
    assert '"templates/__init__.py"' in text


# ── WebDAV removal ───────────────────────────────────────────────────────────
import re  # noqa: E402

import config_manager  # noqa: E402
import credential_store  # noqa: E402
import transport_utils  # noqa: E402


def test_webdav_api_is_gone():
    for name in ("upload_to_webdav", "test_webdav_connection", "download_from_webdav"):
        assert not hasattr(transport_utils, name), name
    for name in ("get_webdav_password", "set_webdav_password"):
        assert not hasattr(credential_store, name), name
    assert "dest_webdav" not in config_manager.DEFAULT_CONFIG


@pytest.mark.parametrize("fname", [
    "desktop_app.py", "transport_utils.py", "backup_engine.py",
    "credential_store.py", "backupsys_cli.py", "setup_wizard.py", "build_exe.py",
    "requirements_desktop.txt", "pyproject.toml", "config.template.json",
    "translations/ja.json",
])
def test_no_webdav_references_left(fname):
    text = (ROOT / fname).read_text(encoding="utf-8-sig")
    assert not re.search(r"webdav|nextcloud|owncloud", text, re.I)


def test_engine_has_no_webdav_source_parameters():
    import inspect
    import backup_engine
    assert "source_webdav_cfg" not in inspect.signature(backup_engine.run_backup).parameters
    assert "webdav_cfg" not in inspect.signature(backup_engine._download_remote_source).parameters


def test_dest_combo_indices_consistent_in_settings_dialog():
    """GDrive moved from index 7 to 6 when WebDAV left the Settings combo."""
    text = (ROOT / "desktop_app.py").read_text(encoding="utf-8")
    assert '6: "gdrive"' in text and '7: "gdrive"' not in text
    assert "dest_gdrive_widget.setVisible(idx == 6)" in text


def _load_with(tmp_path, monkeypatch, data):
    p = tmp_path / "config.json"
    p.write_text(json.dumps(data), encoding="utf-8")
    monkeypatch.setattr(config_manager, "CONFIG_PATH", p)
    monkeypatch.setitem(config_manager._config_cache, "cfg", None)
    return config_manager.load()


def test_legacy_webdav_global_destination_falls_back_to_local(tmp_path, monkeypatch):
    cfg = _load_with(tmp_path, monkeypatch, {
        "dest_type": "webdav",
        "dest_webdav": {"url": "https://x.example.com", "username": "u"},
        "watches": [{"id": "w1", "name": "n", "path": str(tmp_path),
                     "webdav_cfg": {"url": "x"}}],
    })
    assert cfg["dest_type"] == "local"
    assert "dest_webdav" not in cfg
    assert "webdav_cfg" not in cfg["watches"][0]


def test_non_webdav_destination_untouched_by_migration(tmp_path, monkeypatch):
    cfg = _load_with(tmp_path, monkeypatch, {"dest_type": "sftp", "watches": []})
    assert cfg["dest_type"] == "sftp"
