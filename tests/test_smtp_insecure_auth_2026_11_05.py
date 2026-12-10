"""SMTP credentials must not be sent unencrypted unless the user opted in.

A server that does not offer STARTTLS - or an attacker who strips the offer from
the EHLO reply - used to receive the mailbox password in clear text, because the
code logged in whether or not the channel was encrypted.
"""
from unittest.mock import MagicMock, patch

import pytest

import notification_utils as nu


def _cfg(**over):
    cfg = {"smtp_host": "mail.example.com", "smtp_port": 587, "smtp_use_ssl": False,
           "username": "u@example.com", "password": "secret",
           "from_addr": "u@example.com", "to_addr": "admin@example.com",
           "enabled": True}
    cfg.update(over)
    return cfg


def _server(starttls: bool):
    s = MagicMock()
    s.__enter__ = lambda self: s
    s.__exit__ = MagicMock(return_value=False)
    s.has_extn.return_value = starttls
    return s


def test_no_starttls_refuses_to_send_password():
    srv = _server(starttls=False)
    with patch("smtplib.SMTP", return_value=srv):
        r = nu.send_email_notification(_cfg(), "s", "b")
    assert r["ok"] is False
    assert "STARTTLS" in r["error"] and "NOT sent" in r["error"]
    srv.login.assert_not_called()
    srv.sendmail.assert_not_called()       # and no unauthenticated send either


def test_starttls_offered_logs_in_after_upgrade():
    srv = _server(starttls=True)
    with patch("smtplib.SMTP", return_value=srv):
        r = nu.send_email_notification(_cfg(), "s", "b")
    assert r["ok"] is True
    srv.starttls.assert_called_once()
    srv.login.assert_called_once_with("u@example.com", "secret")


def test_opt_in_allows_cleartext_login():
    srv = _server(starttls=False)
    with patch("smtplib.SMTP", return_value=srv):
        r = nu.send_email_notification(_cfg(smtp_allow_insecure_auth=True), "s", "b")
    assert r["ok"] is True
    srv.login.assert_called_once()


@pytest.mark.parametrize("value", ["false", "no", 1, "yes", None, ""])
def test_only_a_real_true_opts_in(value):
    """A hand-edited config with a truthy string must not silently opt in."""
    srv = _server(starttls=False)
    with patch("smtplib.SMTP", return_value=srv):
        r = nu.send_email_notification(_cfg(smtp_allow_insecure_auth=value), "s", "b")
    assert r["ok"] is False
    srv.login.assert_not_called()


@pytest.mark.parametrize("host", ["localhost", "LOCALHOST", "127.0.0.1", "127.1.2.3", "::1", "[::1]"])
def test_loopback_host_needs_no_opt_in(host):
    srv = _server(starttls=False)
    with patch("smtplib.SMTP", return_value=srv):
        r = nu.send_email_notification(_cfg(smtp_host=host), "s", "b")
    assert r["ok"] is True
    srv.login.assert_called_once()


@pytest.mark.parametrize("host", ["127.0.0.1.evil.com", "localhost.evil.com", "10.0.0.5",
                                  "128.0.0.1", "127.0.0"])
def test_lookalike_hosts_are_not_loopback(host):
    assert nu._is_loopback_host(host) is False


def test_no_credentials_means_no_restriction():
    """An open relay without authentication has no password to protect."""
    srv = _server(starttls=False)
    with patch("smtplib.SMTP", return_value=srv):
        r = nu.send_email_notification(_cfg(username="", password=""), "s", "b")
    assert r["ok"] is True
    srv.login.assert_not_called()
    srv.sendmail.assert_called_once()


def test_ssl_connection_is_always_allowed():
    srv = _server(starttls=False)
    with patch("smtplib.SMTP_SSL", return_value=srv):
        r = nu.send_email_notification(_cfg(smtp_use_ssl=True, smtp_port=465), "s", "b")
    assert r["ok"] is True
    srv.login.assert_called_once()


def test_default_config_has_the_option_off():
    import config_manager
    ec = config_manager.DEFAULT_CONFIG["email_config"]
    assert ec["smtp_allow_insecure_auth"] is False


# ── GUI: the "Send Test Email" button must report the real outcome ───────────

def _fake_settings_page(**fields):
    page = MagicMock()
    page.email_smtp_host.text.return_value = fields.get("host", "mail.example.com")
    page.email_smtp_port.value.return_value = 587
    page.email_use_ssl.isChecked.return_value = False
    page.email_allow_insecure.isChecked.return_value = fields.get("insecure", False)
    page.email_username.text.return_value = "u@example.com"
    page.email_password.text.return_value = "secret"
    page.email_from.text.return_value = "u@example.com"
    page.email_to.text.return_value = "admin@example.com"
    return page


def test_test_email_button_shows_failure_not_success(monkeypatch):
    import desktop_app as da
    box = MagicMock()
    monkeypatch.setattr(da, "QMessageBox", box)
    srv = _server(starttls=False)
    with patch("smtplib.SMTP", return_value=srv):
        da.AdminPanel._test_email(_fake_settings_page())
    box.critical.assert_called_once()
    assert "STARTTLS" in box.critical.call_args[0][2]
    box.information.assert_not_called()
    srv.login.assert_not_called()


def test_test_email_button_passes_the_checkbox_through(monkeypatch):
    import desktop_app as da
    box = MagicMock()
    monkeypatch.setattr(da, "QMessageBox", box)
    srv = _server(starttls=False)
    with patch("smtplib.SMTP", return_value=srv):
        da.AdminPanel._test_email(_fake_settings_page(insecure=True))
    box.information.assert_called_once()
    box.critical.assert_not_called()
    srv.login.assert_called_once()


def test_send_email_notification_returns_the_result(monkeypatch):
    import desktop_app as da
    assert da._send_email_notification({"email_config": {"enabled": False}}, "s", "b")["ok"] is False
    srv = _server(starttls=True)
    with patch("smtplib.SMTP", return_value=srv):
        r = da._send_email_notification({"email_config": _cfg()}, "s", "b")
    assert r == {"ok": True, "error": None}
