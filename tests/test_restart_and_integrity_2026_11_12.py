"""Regression tests: language-change restart, single-instance wait, integrity log line."""
import sys
import threading
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent))
from test_desktop_app import da  # noqa: E402  (installs the Qt mocks)


def _panel(workers):
    win = SimpleNamespace(_workers=workers, _watcher_mgr=MagicMock(),
                          _history_log=[{"x": 1}], _tray=MagicMock())
    return SimpleNamespace(parent=lambda: win), win


def test_restart_refused_while_backup_running():
    panel, win = _panel({"w1": object()})
    with patch("subprocess.Popen") as popen, patch.object(da, "QMessageBox"), \
            patch.object(da, "QApplication") as qa:
        da.AdminPanel._restart_app(panel)
    popen.assert_not_called()
    qa.quit.assert_not_called()
    win._watcher_mgr.stop_all.assert_not_called()


def test_restart_cleans_up_instead_of_hard_exit():
    panel, win = _panel({})
    with patch("subprocess.Popen") as popen, patch.object(da, "QApplication") as qa, \
            patch.object(da.threading, "Timer") as timer, \
            patch.object(da.config_manager, "save_history") as save, \
            patch.object(da.os, "_exit") as hard_exit:
        da.AdminPanel._restart_app(panel)
    assert "--restarted" in popen.call_args[0][0]
    win._watcher_mgr.stop_all.assert_called_once()
    save.assert_called_once_with(win._history_log)
    win._tray.hide.assert_called_once()
    qa.quit.assert_called_once()
    timer.assert_called_once()          # backstop armed, not fired
    hard_exit.assert_not_called()


def test_restart_does_not_duplicate_flag():
    panel, _ = _panel({})
    with patch("subprocess.Popen") as popen, patch.object(da, "QApplication"), \
            patch.object(da.threading, "Timer"), patch.object(da.config_manager, "save_history"), \
            patch.object(sys, "argv", ["x", "--restarted"]):
        da.AdminPanel._restart_app(panel)
    assert popen.call_args[0][0].count("--restarted") == 1


def test_lock_wait_retries_until_released(tmp_path, monkeypatch):
    monkeypatch.setattr("tempfile.gettempdir", lambda: str(tmp_path))
    held = da._acquire_single_instance_lock()
    assert held not in (None, "FALLBACK")
    assert da._acquire_single_instance_lock() is None          # no wait: refused
    t0 = time.monotonic()
    assert da._acquire_single_instance_lock(wait_s=0.6) is None
    assert time.monotonic() - t0 >= 0.5                         # it did wait
    threading.Timer(0.3, held.close).start()
    got = da._acquire_single_instance_lock(wait_s=5.0)
    assert got not in (None, "FALLBACK")
    got.close()


def test_integrity_run_finished_uses_worker_summary_keys():
    import i18n
    log = MagicMock()
    i18n.set_language("en")
    try:
        da.MainWindow._on_integrity_run_finished(SimpleNamespace(_append_log=log),
                                                 {"ok": 3, "failed": 1, "skipped": 2})
    finally:
        i18n.set_language(i18n.DEFAULT_LANGUAGE)
    assert log.call_args[0][0] == "✔ Integrity check complete: 3/4 passed, 1 failed"


def test_integrity_run_finished_silent_when_nothing_checked():
    log = MagicMock()
    da.MainWindow._on_integrity_run_finished(SimpleNamespace(_append_log=log),
                                             {"ok": 0, "failed": 0, "skipped": 5})
    log.assert_not_called()
