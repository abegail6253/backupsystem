"""Notifications on every outcome, notify_on_cancel, atomic-write temp files."""
import os
import threading
import time
from pathlib import Path

import pytest

import backup_engine as be
import config_manager as cm
import notification_utils as nu


# ── outcome policy ───────────────────────────────────────────────────────────
@pytest.mark.parametrize("status,want", [
    ("success", "success"), ("cancelled", "cancelled"), ("canceled", "cancelled"),
    ("failed", "failed"), ("partial_failure", "failed"), ("error", "failed"),
    ("", "failed"), (None, "failed"),
])
def test_outcome_of(status, want):
    assert nu.outcome_of({"status": status}) == want


@pytest.mark.parametrize("status,cfg,want", [
    ("success",   {},                           False),
    ("success",   {"notify_on_success": True},  True),
    ("failed",    {},                           True),
    ("failed",    {"notify_on_failure": False}, False),
    ("partial_failure", {},                     True),
    ("cancelled", {},                           False),   # default: not a failure
    ("cancelled", {"notify_on_failure": True},  False),
    ("cancelled", {"notify_on_cancel": True},   True),
])
def test_should_notify(status, cfg, want):
    assert nu.should_notify(cfg, {"status": status}) is want
    assert nu.should_notify(cfg, status) is want


# ── dispatchers: every channel x every outcome ───────────────────────────────
CHANNELS = [
    ("dispatch_ntfy",     "ntfy_config",     "send_ntfy_notification",     {"topic": "t"}),
    ("dispatch_telegram", "telegram_config", "send_telegram_notification", {"bot_token": "b", "chat_id": "1"}),
    ("dispatch_pushover", "pushover_config", "send_pushover_notification", {"user_key": "u", "api_token": "a"}),
]


@pytest.mark.parametrize("dispatch,key,sender,extra", CHANNELS)
@pytest.mark.parametrize("status,flags,sent", [
    ("success",   {},                         False),
    ("failed",    {},                         True),
    ("cancelled", {},                         False),
    ("cancelled", {"notify_on_cancel": True}, True),
])
def test_dispatchers_by_outcome(monkeypatch, dispatch, key, sender, extra,
                                status, flags, sent):
    calls = []
    monkeypatch.setattr(nu, sender, lambda *a, **k: calls.append(a) or {"ok": True, "error": ""})
    cfg = {key: {"enabled": True, **extra, **flags}}
    getattr(nu, dispatch)(cfg, {"status": status, "watch_name": "W"})
    assert bool(calls) is sent


# ── run_backup: email + webhook for every outcome ────────────────────────────
@pytest.fixture
def sink(monkeypatch):
    got = {"email": [], "webhook": []}
    monkeypatch.setattr(be, "send_email_notification",
                        lambda cfg, s, b: got["email"].append(s) or {"ok": True, "error": ""})
    monkeypatch.setattr(be, "send_webhook_notification",
                        lambda url, payload: got["webhook"].append(payload) or {"ok": True})
    monkeypatch.setattr(be, "NOTIFICATIONS_AVAILABLE", True)
    return got


def _cc(**over):
    return {"email_config": {"enabled": True}, "webhook_url": "https://example.test/h", **over}


def _src(tmp_path):
    s = tmp_path / "src"
    s.mkdir()
    (s / "a.txt").write_text("x")
    return s


def _run(tmp_path, cc, **kw):
    return be.run_backup(source=str(_src(tmp_path)), destination=str(tmp_path / "dst"),
                         watch_id="w", watch_name="W", storage_type="local",
                         cloud_config=cc, **kw)


def test_failed_run_sends_email_and_webhook(tmp_path, sink, monkeypatch):
    """Regression: these blocks used to sit in the success path only."""
    def boom(n):
        raise RuntimeError("kaboom")
    monkeypatch.setattr(be, "_human_size", boom)
    r = _run(tmp_path, _cc())
    assert r["status"] == "failed"
    assert len(sink["email"]) == 1
    assert [p["status"] for p in sink["webhook"]] == ["failed"]
    assert sink["webhook"][0]["error"] == "kaboom"


def test_cancelled_run_is_silent_by_default(tmp_path, sink):
    ev = threading.Event(); ev.set()
    r = _run(tmp_path, _cc(), cancel_event=ev)
    assert r["status"] == "cancelled"
    assert sink["email"] == [] and sink["webhook"] == []


def test_cancelled_run_notifies_when_opted_in(tmp_path, sink):
    ev = threading.Event(); ev.set()
    cc = _cc(webhook_on_cancel=True)
    cc["email_config"]["notify_on_cancel"] = True
    _run(tmp_path, cc, cancel_event=ev)
    assert len(sink["email"]) == 1 and len(sink["webhook"]) == 1


def test_success_still_respects_opt_in_flags(tmp_path, sink):
    assert _run(tmp_path, _cc())["status"] == "success"
    assert sink["email"] == [] and sink["webhook"] == []
    other = tmp_path / "b"
    other.mkdir()
    _run(other, _cc(webhook_on_success=True))
    assert len(sink["webhook"]) == 1


def test_a_broken_channel_does_not_block_the_others_or_the_result(tmp_path, sink, monkeypatch):
    def broken(*a, **k):
        raise OSError("smtp down")
    monkeypatch.setattr(be, "send_email_notification", broken)
    cc = _cc()
    cc["email_config"]["notify_on_success"] = True
    cc["webhook_on_success"] = True
    r = _run(tmp_path, cc)
    assert r["status"] == "success"           # result not masked
    assert len(sink["webhook"]) == 1          # webhook still sent


# ── atomic writes / stale temp files ─────────────────────────────────────────
@pytest.fixture
def datadir(tmp_path, monkeypatch):
    monkeypatch.setattr(cm, "CONFIG_PATH", tmp_path / "config.json", raising=False)
    monkeypatch.setattr(cm, "QUEUE_PATH", tmp_path / "backup_queue.json", raising=False)
    monkeypatch.setattr(cm, "HISTORY_PATH", tmp_path / "history.json", raising=False)
    monkeypatch.setattr(cm, "BACKUP_HISTORY_PATH", tmp_path / "backup_history.json", raising=False)
    monkeypatch.setattr(cm, "SNAPSHOTS_DIR", tmp_path / "snapshots", raising=False)
    return tmp_path


def _old(p, age):
    t = time.time() - age
    os.utime(p, (t, t))


def test_sweep_removes_only_stale_temp_files(datadir):
    stale = datadir / ".backupsys-abc123.tmp";  stale.write_text("{")
    fresh = datadir / ".backupsys-live99.tmp";  fresh.write_text("{")
    legacy_old = datadir / "tmpi6qdxjk0.tmp";   legacy_old.write_text("{")
    legacy_new = datadir / "tmpabcdefgh.tmp";   legacy_new.write_text("{")
    keep = [datadir / "config.json", datadir / "notes.tmp",
            datadir / "tmp_not_8chars.tmp", datadir / "mytmpi6qdxjk0.tmp"]
    for k in keep:
        k.write_text("keep"); _old(k, 10 * 86400)
    _old(stale, 7200); _old(legacy_old, 2 * 86400); _old(legacy_new, 7200)
    removed = {Path(p).name for p in cm.sweep_stale_temp_files()}
    assert removed == {stale.name, legacy_old.name}
    assert fresh.exists() and legacy_new.exists()
    assert all(k.exists() for k in keep)


def test_sweep_ignores_directories_and_missing_dirs(datadir):
    d = datadir / ".backupsys-dir.tmp"; d.mkdir(); _old(d, 10 * 86400)
    assert cm.sweep_stale_temp_files([datadir, datadir / "nope"]) == []
    assert d.exists()


def test_atomic_write_leaves_no_temp_on_any_failure(datadir):
    class Bad:
        pass
    for exc_data in (Bad(),):          # not JSON-serialisable
        with pytest.raises(TypeError):
            cm._atomic_json_write(datadir / "x.json", exc_data, datadir)
    assert list(datadir.glob("*.tmp")) == [] and not (datadir / "x.json").exists()


def test_atomic_write_cleans_up_on_keyboard_interrupt(datadir, monkeypatch):
    def interrupt(*a, **k):
        raise KeyboardInterrupt
    monkeypatch.setattr(cm.json, "dump", interrupt)
    with pytest.raises(KeyboardInterrupt):
        cm._atomic_json_write(datadir / "x.json", {}, datadir)
    assert list(datadir.glob("*.tmp")) == []


def test_save_and_queue_use_the_prefixed_atomic_writer(datadir, monkeypatch):
    seen = []
    real = cm.tempfile.mkstemp
    monkeypatch.setattr(cm.tempfile, "mkstemp",
                        lambda **k: seen.append(k.get("prefix")) or real(**k))
    cm.save({"watches": []})
    cm.save_backup_queue([{"a": 1}])
    assert seen and all(p == cm._TMP_PREFIX for p in seen)
    assert list(datadir.glob("*.tmp")) == []
