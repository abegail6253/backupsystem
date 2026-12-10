# conftest.py — pytest configuration for BackupSys tests
import pytest


@pytest.fixture(autouse=True)
def _isolate_known_hosts(tmp_path, monkeypatch):
    """Never let a test read or write the developer's real ~/.backupsys_known_hosts."""
    try:
        import transport_utils
    except Exception:
        return
    monkeypatch.setattr(transport_utils, "_known_hosts_file",
                        lambda: tmp_path / "known_hosts_isolated")


@pytest.fixture(autouse=True)
def _isolate_watcher_history():
    """Keep watcher tests from writing fake events into the REAL history.json.

    handlers/base.py persists every event to config_manager's history file
    unless watcher._defer_history_to_app is set.  Without this, running the
    suite appended thousands of fake rows ("/watch/file.txt", ...) to the
    developer's real history and made test_buffer_cap_at_5000 extremely slow.
    """
    try:
        import watcher
    except Exception:
        yield
        return
    prev = watcher._defer_history_to_app
    watcher._defer_history_to_app = True
    try:
        yield
    finally:
        watcher._defer_history_to_app = prev
