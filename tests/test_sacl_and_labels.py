"""Regression tests: SACL script safety, schedule banner, 'Next:' day label."""
import datetime as D
import re
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
pytest.importorskip("PyQt6")
import desktop_app as da  # noqa: E402
import i18n  # noqa: E402


@pytest.fixture(autouse=True)
def _english():
    i18n.set_language("en")
    yield
    i18n.set_language(i18n.DEFAULT_LANGUAGE)


@pytest.mark.parametrize("p,expected", [
    ("D:", True), ("D:\\", True), ("D:/", True), ("c:\\", True),
    ("\\\\svr\\share", True),
    ("D:\\backups", False), ("D:/backups", False), ("\\\\svr\\share\\sub", False),
    ("", False),
])
def test_is_drive_root(p, expected):
    assert da._is_drive_root(p) is expected


def test_wevtutil_never_shrinks_the_security_log():
    """'wevtutil sl /ms:N' sets the size unconditionally; every call site must be
    guarded so a larger existing Security log is never shrunk."""
    src = (ROOT / "desktop_app.py").read_text(encoding="utf-8", errors="replace")
    hits = [m.start() for m in re.finditer(r"wevtutil sl Security /ms:", src)]
    assert hits, "expected at least one wevtutil call"
    for pos in hits:
        before = src[max(0, pos - 160):pos]
        assert "MaximumSizeInBytes" in before, f"unguarded wevtutil near offset {pos}"


def test_day_label():
    now = D.datetime(2026, 10, 21, 16, 30, 0)           # Wednesday
    assert da._sched_day_label(now, 30 * 60) == ""              # 17:00 today
    assert da._sched_day_label(now, 23 * 3600 + 51 * 60) == "tomorrow"   # 16:21 next day
    assert da._sched_day_label(now, 2 * 86400) == "Fri"


def _banner(cfg):
    stub = SimpleNamespace(cfg=cfg, auto_lbl=MagicMock())
    da.MainWindow._update_auto_label(stub)
    return stub.auto_lbl.setText.call_args[0][0]


def test_banner_shows_interval_without_schedule():
    t = _banner({"auto_backup": True, "interval_min": 30, "watches": [{"id": "a"}]})
    assert "Every <b>30 min</b>" in t


def test_banner_shows_global_times_instead_of_interval():
    t = _banner({"auto_backup": True, "interval_min": 30,
                 "backup_schedule_times": ["17:00", {"time": "02:00", "days": 127}],
                 "watches": [{"id": "a"}]})
    assert "At <b>02:00, 17:00</b>" in t and "Every" not in t


def test_banner_per_watch_schedules():
    t = _banner({"auto_backup": True, "interval_min": 30,
                 "watches": [{"id": "a", "schedule_times": ["17:00"]}]})
    assert "Per-watch schedules" in t and "Every" not in t


def test_banner_off():
    assert "OFF" in _banner({"auto_backup": False})


def test_banner_off_but_schedule_set_warns():
    t = _banner({"auto_backup": False, "backup_schedule_times": ["13:04"], "watches": [{"id": "a"}]})
    assert "13:04" in t and "NOT active" in t


def test_banner_off_without_schedule_is_unchanged():
    assert "Manual backups only" in _banner({"auto_backup": False, "watches": [{"id": "a"}]})


def test_card_next_label_respects_master_switch():
    # Other test modules replace PyQt6 with mocks (no GUI in CI); desktop_app's
    # classes are then mock objects, not real classes, and have no methods.
    if not isinstance(da.WatchCard, type):
        pytest.skip("PyQt6 is mocked in this session")
    stub = SimpleNamespace(next_lbl=MagicMock(), watch={"id": "a"})
    da.WatchCard.refresh_next_backup_lbl(stub, {"auto_backup": False, "backup_schedule_times": ["13:04"]})
    assert stub.next_lbl.setText.call_args[0][0] == "Auto backup is off"
    stub2 = SimpleNamespace(next_lbl=MagicMock(), watch={"id": "a"})
    da.WatchCard.refresh_next_backup_lbl(stub2, {"auto_backup": True, "backup_schedule_times": ["13:04"]})
    assert "13:04" in stub2.next_lbl.setText.call_args[0][0]
