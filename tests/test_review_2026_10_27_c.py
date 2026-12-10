"""Regression tests for the 2026-10-27 review (history safety, pending overflow,
fast-path folder deletes, notifications, SFTP host-key pinning)."""
import json
import logging
import sys
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import config_manager  # noqa: E402
import notification_utils as nu  # noqa: E402
import watcher  # noqa: E402
import handlers.base as hbase  # noqa: E402
from handlers.base import BaseEventHandler, append_history_rows  # noqa: E402


@pytest.fixture
def clean_watcher(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_pending_overflow", set())
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)
    return watcher


# ── history.json must never be replaced by "[] + new rows" ───────────────────
@pytest.fixture
def hist(tmp_path, monkeypatch):
    p = tmp_path / "history.json"
    monkeypatch.setattr(config_manager, "HISTORY_PATH", p)
    return p


def test_load_history_strict_raises_and_keeps_copy_for_corrupt_file(hist):
    hist.write_text("{ not json")
    with pytest.raises(ValueError):
        config_manager.load_history_strict()
    assert list(hist.parent.glob("history.json.corrupt-*"))
    assert config_manager.load_history() == []          # lenient loader unchanged


def test_load_history_strict_rejects_non_list(hist):
    hist.write_text('{"a": 1}')
    with pytest.raises(ValueError):
        config_manager.load_history_strict()


def test_append_history_rows_does_not_overwrite_unreadable_history(hist):
    hist.write_text("[garbage")
    with pytest.raises(ValueError):
        append_history_rows(config_manager, [{"type": "added"}])
    assert hist.read_text() == "[garbage"


def test_append_history_rows_appends_and_caps(hist):
    hist.write_text(json.dumps([{"i": i} for i in range(4999)]))
    append_history_rows(config_manager, [{"i": "a"}, {"i": "b"}])
    rows = json.loads(hist.read_text())
    assert len(rows) == 5000 and rows[-1] == {"i": "b"}


# ── pending queue overflow ───────────────────────────────────────────────────
def test_pending_overflow_is_flagged_and_cleared(tmp_path, clean_watcher, monkeypatch):
    monkeypatch.setattr(hbase, "MAX_PENDING_PER_WATCH", 3)
    h = BaseEventHandler("w1", None, [], None, root=str(tmp_path))
    mgr = watcher.WatcherManager()
    for i in range(3):
        h._record("added", str(tmp_path / f"f{i}.txt"))
    assert not mgr.pending_overflowed("w1")
    h._record("added", str(tmp_path / "f3.txt"))
    assert mgr.pending_overflowed("w1") and mgr.pending_count("w1") == 3
    mgr.clear_pending("w1")
    assert not mgr.pending_overflowed("w1")


# ── engine fast path: deleted folder removes the files below it ──────────────
def test_fast_path_removes_files_of_deleted_folder(tmp_path):
    import backup_engine as be
    (tmp_path / "keep.txt").write_text("k")
    (tmp_path / "gone").mkdir()
    prev = {
        "keep.txt": {"hash": "", "size": 1, "mtime": 1.0},
        "gone/a.txt": {"hash": "", "size": 1, "mtime": 1.0},
        "gone/sub/b.txt": {"hash": "", "size": 1, "mtime": 1.0},
        "goner.txt": {"hash": "", "size": 1, "mtime": 1.0},
    }
    prev = {k.replace("/", __import__("os").sep): v for k, v in prev.items()}
    (tmp_path / "gone").rmdir()
    (tmp_path / "goner.txt").write_text("x")          # name shares a prefix with "gone"
    snap = be.build_snapshot(str(tmp_path), previous=prev,
                             changed_paths=[str(tmp_path / "gone")])
    assert sorted(snap) == ["goner.txt", "keep.txt"]


# ── notifications ────────────────────────────────────────────────────────────
def test_pushover_failure_keeps_high_priority_with_default_config():
    cfg = {"pushover_config": {"enabled": True, "user_key": "u", "api_token": "t",
                               "priority": 0, "notify_on_failure": True}}
    with patch.object(nu, "send_pushover_notification",
                      return_value={"ok": True}) as m:
        nu.dispatch_pushover(cfg, {"status": "failed", "watch_name": "w"})
    assert m.call_args.kwargs["priority"] == 1


def test_pushover_success_uses_configured_priority():
    cfg = {"pushover_config": {"enabled": True, "user_key": "u", "api_token": "t",
                               "priority": -1, "notify_on_success": True}}
    with patch.object(nu, "send_pushover_notification",
                      return_value={"ok": True}) as m:
        nu.dispatch_pushover(cfg, {"status": "success", "watch_name": "w"})
    assert m.call_args.kwargs["priority"] == -1


def test_email_sends_to_every_recipient():
    cfg = {"smtp_host": "h", "smtp_port": 587, "username": "me@x.com",
           "to_addr": "a@x.com, b@x.com; c@x.com"}
    with patch("smtplib.SMTP") as smtp:
        server = smtp.return_value.__enter__.return_value
        server.has_extn.return_value = False
        res = nu.send_email_notification(cfg, "s", "b")
    assert res["ok"]
    assert server.sendmail.call_args.args[1] == ["a@x.com", "b@x.com", "c@x.com"]


def test_email_blank_port_uses_default_and_bad_port_is_an_error():
    with patch("smtplib.SMTP") as smtp:
        smtp.return_value.__enter__.return_value.has_extn.return_value = False
        assert nu.send_email_notification(
            {"smtp_host": "h", "smtp_port": "", "username": "a@x.com",
             "to_addr": "b@x.com"}, "s", "b")["ok"]
        assert smtp.call_args.args[:2] == ("h", 587)
    bad = nu.send_email_notification(
        {"smtp_host": "h", "smtp_port": "abc", "to_addr": "b@x.com",
         "username": "a@x.com"}, "s", "b")
    assert not bad["ok"] and "port" in bad["error"].lower()


def test_webhook_url_secret_is_not_logged(caplog):
    url = "https://hooks.example.com/services/T000/B000/SECRETTOKEN"
    resp = MagicMock(status=200)
    resp.__enter__.return_value = resp
    with patch("urllib.request.urlopen", return_value=resp), \
            caplog.at_level(logging.DEBUG, logger=nu.logger.name):
        assert nu.send_webhook_notification(url, {"a": 1})["ok"]
    assert "SECRETTOKEN" not in caplog.text and "hooks.example.com" in caplog.text


def test_ntfy_blank_server_falls_back_to_public_server():
    resp = MagicMock(status=200)
    resp.__enter__.return_value = resp
    with patch("urllib.request.urlopen", return_value=resp) as m:
        nu.send_ntfy_notification({"server": "", "topic": "t"}, "T", "m")
    assert m.call_args.args[0].full_url == "https://ntfy.sh/t"


def test_telegram_dispatch_always_sends_html():
    cfg = {"telegram_config": {"enabled": True, "bot_token": "x", "chat_id": "1",
                               "parse_mode": "MarkdownV2", "notify_on_failure": True}}
    with patch.object(nu, "send_telegram_notification",
                      return_value={"ok": True}) as m:
        nu.dispatch_telegram(cfg, {"status": "failed", "watch_name": "w"})
    assert m.call_args.args[0]["parse_mode"] == "HTML"


@pytest.mark.parametrize("builder", [nu.build_backup_email, nu.build_ntfy_notification,
                                     nu.build_telegram_message,
                                     nu.build_pushover_notification])
def test_builders_tolerate_none_timestamp_and_duration(builder):
    builder({"status": "success", "watch_name": "w", "timestamp": None,
             "duration_s": None})


# ── SFTP host-key type pinning ───────────────────────────────────────────────
def test_pin_known_key_types_restricts_to_stored_types():
    import transport_utils as tu
    sec = SimpleNamespace(key_types=["ssh-ed25519", "ssh-rsa", "ecdsa-sha2-nistp256"])
    transport = SimpleNamespace(get_security_options=lambda: sec)
    stored = {"ssh-rsa": object()}
    kh = SimpleNamespace(lookup=lambda _h: stored)
    tu._pin_known_key_types(transport, kh, "host")
    assert sec.key_types == ["ssh-rsa"]


def test_pin_known_key_types_unknown_host_is_untouched():
    import transport_utils as tu
    sec = SimpleNamespace(key_types=["ssh-ed25519", "ssh-rsa"])
    tu._pin_known_key_types(SimpleNamespace(get_security_options=lambda: sec),
                            SimpleNamespace(lookup=lambda _h: None), "host")
    assert sec.key_types == ["ssh-ed25519", "ssh-rsa"]
