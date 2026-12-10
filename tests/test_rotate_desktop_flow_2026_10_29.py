"""EditWatchDialog._rotate_key never leaves a watch with snapshots on two keys.

The engine rotates one snapshot all-or-nothing; this covers the loop over
several snapshots: stop at the first failure, put the already-rotated ones back
on the old key, and only then decide whether the new key goes into the field.
"""
import sys
from unittest.mock import MagicMock

import pytest

sys.path.insert(0, __file__.rsplit("tests", 1)[0])
from tests.test_desktop_app import da  # noqa: E402  (installs the Qt stubs)

OLD = "O" * 44
NEW = "N" * 44


class _Engine:
    """Stand-in for backup_engine: per-snapshot scripted results + call log."""

    def __init__(self, results):
        self.results = results          # {(dir, direction): result}
        self.calls = []

    def list_backups(self, dest, watch_id):
        return [{"backup_dir": d} for d in ("s1", "s2", "s3")]

    def rotate_encryption_key(self, bd, old, new, progress_cb=None):
        direction = "forward" if (old, new) == (OLD, NEW) else "revert"
        self.calls.append((bd, direction))
        return self.results.get((bd, direction), {"ok": True, "files_rotated": 1, "errors": []})


@pytest.fixture
def run(monkeypatch):
    widgets = sys.modules["PyQt6.QtWidgets"]
    dlg_cls = MagicMock()
    dlg_cls.exec.return_value = dlg_cls.DialogCode.Accepted
    dlg_cls.return_value.exec.return_value = dlg_cls.DialogCode.Accepted
    monkeypatch.setattr(widgets, "QDialog", dlg_cls, raising=False)
    line_edit = MagicMock()
    line_edit.return_value.text.return_value = NEW
    monkeypatch.setattr(widgets, "QLineEdit", line_edit, raising=False)
    monkeypatch.setattr(da, "BACKEND_AVAILABLE", True)
    mb = MagicMock()
    mb.question.return_value = mb.StandardButton.Yes
    monkeypatch.setattr(da, "QMessageBox", mb)
    monkeypatch.setattr(da, "QLineEdit", line_edit)
    # desktop_app binds the Qt classes as module globals, so patching only
    # PyQt6.QtWidgets is not enough.  With the stubs of tests/test_desktop_app
    # every name is a mock anyway, but when real PyQt6 is installed and
    # desktop_app was imported first, QDialog(self) built a REAL widget without
    # a QApplication and Qt aborted the whole pytest process.  Patch them all.
    monkeypatch.setattr(da, "QDialog", dlg_cls)
    for _name in ("QVBoxLayout", "QFormLayout", "QLabel", "QPushButton",
                  "QDialogButtonBox", "QProgressDialog"):
        monkeypatch.setattr(da, _name, MagicMock(), raising=False)
    monkeypatch.setattr(widgets, "QApplication", MagicMock(), raising=False)

    def _run(results, snapshots=("s1", "s2", "s3")):
        eng = _Engine(results)
        eng.list_backups = lambda dest, wid: [{"backup_dir": d} for d in snapshots]
        monkeypatch.setattr(da, "backup_engine", eng)
        me = MagicMock()
        me.watch = {"encrypt_key": OLD, "destination": "/dest", "id": "w1"}
        da.EditWatchDialog._rotate_key(me)
        return eng, me, mb
    return _run


def test_all_snapshots_rotate_and_new_key_is_placed(run):
    eng, me, mb = run({})
    assert [c for c in eng.calls] == [("s1", "forward"), ("s2", "forward"), ("s3", "forward")]
    me.encrypt_input.setText.assert_called_once_with(NEW)
    mb.information.assert_called()


def test_failure_reverts_earlier_snapshots_and_keeps_old_key(run):
    eng, me, mb = run({("s3", "forward"): {"ok": False, "files_rotated": 0, "errors": ["s3: disk full"]}})
    assert eng.calls == [("s1", "forward"), ("s2", "forward"), ("s3", "forward"),
                         ("s2", "revert"), ("s1", "revert")]
    me.encrypt_input.setText.assert_not_called()      # field keeps the OLD key
    mb.warning.assert_called()
    assert "s3: disk full" in mb.warning.call_args[0][2]


def test_failure_on_first_snapshot_has_nothing_to_revert(run):
    eng, me, mb = run({("s1", "forward"): {"ok": False, "files_rotated": 0, "errors": ["wrong key"]}})
    assert eng.calls == [("s1", "forward")]
    me.encrypt_input.setText.assert_not_called()


def test_failed_revert_is_called_out_and_old_key_kept(run):
    eng, me, mb = run({
        ("s3", "forward"): {"ok": False, "files_rotated": 0, "errors": ["boom"]},
        ("s1", "revert"): {"ok": False, "files_rotated": 0, "errors": ["locked"]},
    })
    me.encrypt_input.setText.assert_not_called()
    mb.critical.assert_called()
    text = mb.critical.call_args[0][2]
    assert OLD in text and NEW in text and "s1" in text


def test_unencrypted_old_snapshot_is_skipped_not_fatal(run):
    eng, me, mb = run({("s1", "forward"): {"ok": False, "files_rotated": 0,
                                           "errors": ["not encrypted"], "not_encrypted": True}})
    assert ("s2", "forward") in eng.calls and ("s3", "forward") in eng.calls
    me.encrypt_input.setText.assert_called_once_with(NEW)
