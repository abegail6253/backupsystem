"""
notification_utils.py — Email and webhook notification helpers for BackupSys.

Provides:
    send_email_notification(email_config, subject, body)  → dict
    send_webhook_notification(url, payload)               → dict
    build_backup_email(result)                            → (subject, body)

Integration — call from desktop_app.py (or wherever run_backup() results are
handled) after each backup completes, for example:

    from notification_utils import (
        send_email_notification, send_webhook_notification, build_backup_email
    )

    # ── Email notification ─────────────────────────────────────────────────
    ec = cfg.get("email_config", {})
    if ec.get("enabled"):
        success = result["status"] == "success"
        should_notify = (
            (success     and ec.get("notify_on_success", False)) or
            (not success and ec.get("notify_on_failure", True))
        )
        if should_notify:
            subj, body = build_backup_email(result)
            email_result = send_email_notification(ec, subj, body)
            if not email_result["ok"]:
                logger.warning(f"Email notification failed: {email_result['error']}")

    # ── Webhook notification ───────────────────────────────────────────────
    webhook_url = cfg.get("webhook_url", "")
    if webhook_url:
        success = result["status"] == "success"
        if success and not cfg.get("webhook_on_success", False):
            pass  # success webhooks are opt-in
        else:
            send_webhook_notification(webhook_url, {
                "event":      "backup_complete",
                "status":     result["status"],
                "watch_name": result.get("watch_name"),
                "watch_id":   result.get("watch_id"),
                "backup_id":  result.get("backup_id"),
                "timestamp":  result.get("timestamp"),
                "files_copied": result.get("files_copied", 0),
                "total_size": result.get("total_size", "0 B"),
                "duration_s": result.get("duration_s", 0),
                "error":      result.get("error"),
            })

email_config shape (from config.json):
    {
        "enabled":           true/false,
        "smtp_host":         "smtp.gmail.com",
        "smtp_port":         587,
        "smtp_use_ssl":      false,          # true = SMTP over SSL (port 465); false = STARTTLS
        "username":          "you@gmail.com",
        "password":          "app_password",
        "from_addr":         "you@gmail.com",
        "to_addr":           "alerts@example.com",
        "notify_on_success": false,
        "notify_on_failure": true
    }

The password may also be supplied via the BACKUPSYS_EMAIL_PASSWORD environment
variable (config_manager.py already injects this override on load).
"""

import logging
import os
import ssl
import smtplib
from email.mime.multipart import MIMEMultipart
from email.mime.text import MIMEText
from typing import Optional

logger = logging.getLogger(__name__)


def _safe_url(url: str) -> str:
    """URL for log output with the secret parts removed.

    Webhook URLs (Slack / Discord / n8n ...) and ntfy topics carry the secret in
    the path or query, and the log file is routinely attached to bug reports.
    Only scheme and host are kept.
    """
    try:
        from urllib.parse import urlsplit
        u = urlsplit(str(url))
        if u.scheme and u.hostname:
            return f"{u.scheme}://{u.hostname}/…"
    except Exception:
        pass
    return "<url>"


def _ts(result: dict) -> str:
    """``YYYY-MM-DD HH:MM:SS`` from a result dict; tolerates a missing/None timestamp."""
    return str(result.get("timestamp") or "")[:19].replace("T", " ")


def _secs(result: dict) -> float:
    """duration_s as a float; tolerates a missing/None/non-numeric value."""
    try:
        return float(result.get("duration_s") or 0)
    except (TypeError, ValueError):
        return 0.0


def _num(value, default: float = 0.0) -> float:
    """``value`` as a finite float; None / "" / text / NaN / bool -> *default*."""
    if isinstance(value, bool):
        return default
    try:
        f = float(value)
    except (TypeError, ValueError):
        return default
    return f if f == f and f not in (float("inf"), float("-inf")) else default


def _txt(value, default: str = "") -> str:
    """``str(value)``, but None / "" -> *default* (so None never prints as "None")."""
    return default if value is None or value == "" else str(value)


def _as_list(value) -> list:
    """*value* if it is a list/tuple, else [] (a None ``failed_files`` is common)."""
    return list(value) if isinstance(value, (list, tuple)) else []


def outcome_of(result: dict) -> str:
    """Collapse a backup result's status to "success" | "cancelled" | "failed".

    "partial_failure", "failed", "error", a missing status, ... are all
    "failed": something went wrong and the user should hear about it.
    """
    status = str((result or {}).get("status") or "").strip().lower()
    if status == "success":
        return "success"
    if status in ("cancelled", "canceled"):
        return "cancelled"
    return "failed"


def should_notify(channel_cfg: dict, result_or_status) -> bool:
    """Single place that decides whether a channel sends for a given outcome.

    * success   -> ``notify_on_success``  (default False)
    * failed    -> ``notify_on_failure``  (default True)
    * cancelled -> ``notify_on_cancel``   (default False)

    A user pressing Cancel is not a failure and must not page them as one;
    previously every dispatcher treated "not success" as "failure", so a
    cancelled run fired the failure alert.
    """
    outcome = (outcome_of(result_or_status) if isinstance(result_or_status, dict)
               else outcome_of({"status": result_or_status}))
    cfg = channel_cfg or {}
    if outcome == "success":
        return bool(cfg.get("notify_on_success", False))
    if outcome == "cancelled":
        return bool(cfg.get("notify_on_cancel", False))
    return bool(cfg.get("notify_on_failure", True))


# ─── Email ────────────────────────────────────────────────────────────────────

_INSECURE_AUTH_ERROR = (
    "The mail server does not offer STARTTLS, so the password was NOT sent "
    "(it would travel unencrypted). Use port 587 (STARTTLS) or port 465 "
    "(SSL/TLS), or tick \"Allow unencrypted login\" if this is a trusted "
    "internal mail relay."
)


def _is_loopback_host(host: str) -> bool:
    """True for a mail server on this very machine (nothing can sniff that)."""
    h = (host or "").strip().strip("[]").lower()
    if h in ("localhost", "::1"):
        return True
    parts = h.split(".")
    return len(parts) == 4 and parts[0] == "127" and all(p.isdigit() for p in parts)


def may_send_password(tls_active: bool, host: str, email_config: dict) -> bool:
    """Whether SMTP credentials may be sent on this connection.

    They may when the channel is encrypted (SSL/TLS or a completed STARTTLS),
    when the server is this machine, or when the user explicitly allowed
    unencrypted login (``smtp_allow_insecure_auth``).  Logging in on a
    connection where STARTTLS was not available - which is also what an
    attacker who strips the STARTTLS offer produces - handed the mailbox
    password to anyone on the network path.
    """
    return bool(tls_active
                or _is_loopback_host(host)
                or email_config.get("smtp_allow_insecure_auth", False) is True)


def send_email_notification(
    email_config: dict,
    subject: str,
    body: str,
    body_html: Optional[str] = None,
) -> dict:
    """
    Send an email notification via SMTP/SMTPS.

    Supports:
      - STARTTLS  (smtp_use_ssl=False, typical port 587)
      - SSL/TLS   (smtp_use_ssl=True,  typical port 465)
      - Plain SMTP (smtp_port=25, no TLS — not recommended)

    Returns { ok: bool, error: str | None }.
    """
    host     = (email_config.get("smtp_host") or "").strip()
    try:
        port = int(email_config.get("smtp_port") or 587)   # "" / None -> default
    except (TypeError, ValueError):
        return {"ok": False, "error": f"Invalid SMTP port: {email_config.get('smtp_port')!r}"}
    use_ssl  = bool(email_config.get("smtp_use_ssl", False))
    username = (email_config.get("username") or "").strip()
    password = email_config.get("password", "")
    from_addr = (email_config.get("from_addr") or username).strip() or username
    to_addr   = (email_config.get("to_addr") or "").strip()
    # "a@x.com, b@x.com" / "a@x.com; b@x.com": sendmail() needs one entry per
    # recipient; passing the whole string as a single address made the server
    # reject the message for every recipient.
    from email.utils import getaddresses
    recipients = [a for _n, a in getaddresses([to_addr.replace(";", ",")]) if a]

    if not host:
        return {"ok": False, "error": "SMTP host not configured"}
    if not to_addr or not recipients:
        return {"ok": False, "error": "Recipient email (to_addr) not configured"}
    if not from_addr:
        return {"ok": False, "error": "Sender email (from_addr / username) not configured"}

    # Build the MIME message
    if body_html:
        msg = MIMEMultipart("alternative")
        msg.attach(MIMEText(body, "plain", "utf-8"))
        msg.attach(MIMEText(body_html, "html", "utf-8"))
    else:
        msg = MIMEMultipart()
        msg.attach(MIMEText(body, "plain", "utf-8"))

    msg["Subject"] = subject
    msg["From"]    = from_addr
    msg["To"]      = ", ".join(recipients)

    try:
        if use_ssl:
            # Direct SSL connection (port 465)
            context = ssl.create_default_context()
            with smtplib.SMTP_SSL(host, port, context=context, timeout=30) as server:
                if username and password:
                    server.login(username, password)
                server.sendmail(from_addr, recipients, msg.as_string())
        else:
            # STARTTLS (port 587) or plain (port 25)
            with smtplib.SMTP(host, port, timeout=30) as server:
                server.ehlo()
                # Upgrade to TLS if server supports it
                tls_active = False
                if server.has_extn("STARTTLS"):
                    context = ssl.create_default_context()
                    server.starttls(context=context)
                    server.ehlo()
                    tls_active = True
                if username and password:
                    if not may_send_password(tls_active, host, email_config):
                        logger.warning(f"[email] {_INSECURE_AUTH_ERROR} (host={host!r})")
                        return {"ok": False, "error": _INSECURE_AUTH_ERROR}
                    server.login(username, password)
                server.sendmail(from_addr, recipients, msg.as_string())

        logger.info(f"[email] Notification sent to {to_addr}: {subject}")
        return {"ok": True, "error": None}

    except smtplib.SMTPAuthenticationError:
        err = "SMTP authentication failed — check username/password or use an App Password"
        logger.warning(f"[email] {err}")
        return {"ok": False, "error": err}
    except smtplib.SMTPConnectError as e:
        err = f"Could not connect to {host}:{port} — {e}"
        logger.warning(f"[email] {err}")
        return {"ok": False, "error": err}
    except smtplib.SMTPException as e:
        err = f"SMTP error: {e}"
        logger.warning(f"[email] {err}")
        return {"ok": False, "error": err}
    except OSError as e:
        err = f"Network error connecting to {host}:{port}: {e}"
        logger.warning(f"[email] {err}")
        return {"ok": False, "error": err}
    except Exception as e:
        logger.warning(f"[email] Unexpected error: {e}")
        return {"ok": False, "error": str(e)}


def build_backup_email(result: dict) -> tuple:
    """
    Build a (subject, plain_text_body) tuple from a backup result dict.
    Returns concise, human-readable content suitable for any email client.

    Tolerates missing / None fields (status, compression_ratio, files_copied,
    failed_files, cloud_upload ...).  The outcome comes from outcome_of(), the
    same function should_notify() uses, so "Success" / "canceled" are classified
    identically by the gate and by the message.
    """
    result     = result or {}
    outcome    = outcome_of(result)
    status     = {"success": "SUCCESS", "cancelled": "CANCELLED"}.get(outcome) or (
        _txt(result.get("status"), "unknown").strip().upper() or "UNKNOWN")
    watch_name = _txt(result.get("watch_name"), "Unknown Watch")
    timestamp  = _ts(result)
    error      = _txt(result.get("error"))
    backup_id  = _txt(result.get("backup_id"), "N/A")

    if outcome == "success":
        icon    = "✅"
        summary = (
            f"Backup completed successfully.\n\n"
            f"  Watch:         {watch_name}\n"
            f"  Time:          {timestamp}\n"
            f"  Files copied:  {_txt(result.get('files_copied'), '0')}\n"
            f"  Size:          {_txt(result.get('total_size'), '0 B')}\n"
            f"  Duration:      {_secs(result):.1f}s\n"
            f"  Backup ID:     {backup_id}\n"
        )
        ratio = _num(result.get("compression_ratio"))
        if ratio > 0:
            summary += f"  Compression:   {ratio:g}% saved\n"
        cu = result.get("cloud_upload")
        if cu:
            if isinstance(cu, dict):
                cu_text = "✅ OK" if cu.get("ok") else "⚠ " + _txt(cu.get("error"), "failed")
            else:
                cu_text = _txt(cu)
            summary += f"  Cloud upload:  {cu_text}\n"
        failed = _as_list(result.get("failed_files"))
        if failed:
            summary += f"\n⚠ {len(failed)} file(s) could not be copied:\n"
            for ff in failed[:10]:
                if isinstance(ff, dict):
                    summary += f"  - {_txt(ff.get('path'), '?')}: {_txt(ff.get('reason'), '?')}\n"
                else:
                    summary += f"  - {_txt(ff, '?')}\n"
            if len(failed) > 10:
                summary += f"  … and {len(failed) - 10} more\n"
    elif outcome == "cancelled":
        icon    = "⏹"
        summary = (
            f"Backup was cancelled by the user.\n\n"
            f"  Watch:    {watch_name}\n"
            f"  Time:     {timestamp}\n"
            f"  Backup ID: {backup_id}\n"
        )
    else:
        icon    = "❌"
        summary = (
            f"Backup FAILED.\n\n"
            f"  Watch:     {watch_name}\n"
            f"  Time:      {timestamp}\n"
            f"  Error:     {error or 'Unknown error'}\n"
            f"  Backup ID: {backup_id}\n"
        )

    subject = f"{icon} BackupSys — {status}: {watch_name} ({timestamp})"
    body    = f"BackupSys Notification\n{'=' * 50}\n\n{summary}\n"
    return subject, body


# ─── Webhook ──────────────────────────────────────────────────────────────────

def send_webhook_notification(url: str, payload: dict) -> dict:
    """
    POST a JSON payload to a webhook URL.

    Uses only the standard library (urllib). Compatible with Slack incoming
    webhooks, Discord webhooks, n8n/Zapier/Make HTTP triggers, and any custom
    REST endpoint that accepts application/json.

    Returns { ok: bool, status: int | None, error: str | None }.
    """
    import json as _json
    import urllib.request
    import urllib.error

    if not url or not url.strip():
        return {"ok": False, "status": None, "error": "Webhook URL is empty"}
    # A URL pasted with surrounding whitespace made urllib reject it
    # ("unknown url type"), although the emptiness check above had passed.
    url = url.strip()

    try:
        data = _json.dumps(payload, default=str).encode("utf-8")
        req  = urllib.request.Request(
            url,
            data=data,
            headers={"Content-Type": "application/json", "User-Agent": "BackupSys/2.0"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            status = resp.status
            if 200 <= status < 300:
                logger.info(f"[webhook] POST → {_safe_url(url)}  ({status})")
                return {"ok": True, "status": status, "error": None}
            else:
                err = f"HTTP {status}"
                logger.warning(f"[webhook] POST → {_safe_url(url)} returned {err}")
                return {"ok": False, "status": status, "error": err}

    except urllib.error.HTTPError as e:
        err = f"HTTP {e.code}: {e.reason}"
        logger.warning(f"[webhook] {err} for {_safe_url(url)}")
        return {"ok": False, "status": e.code, "error": err}
    except urllib.error.URLError as e:
        err = f"URL error: {e.reason}"
        logger.warning(f"[webhook] {err} for {_safe_url(url)}")
        return {"ok": False, "status": None, "error": err}
    except Exception as e:
        logger.warning(f"[webhook] Unexpected error for {_safe_url(url)}: {str(e).replace(str(url), _safe_url(url))}")
        return {"ok": False, "status": None, "error": str(e)}


def test_webhook(url: str) -> dict:
    """
    Send a test ping to a webhook URL to verify connectivity before saving.
    Returns { ok, status, error }.
    """
    return send_webhook_notification(url, {
        "event":   "test",
        "message": "BackupSys webhook test — if you see this it works!",
        "source":  "BackupSys",
    })


def test_email(email_config: dict) -> dict:
    """
    Send a test email using the provided config to verify SMTP connectivity.
    Mirrors test_webhook() — returns { ok: bool, error: str | None }.

    Useful for validating settings before saving, without waiting for a real backup.
    Note: send_email_notification() does not itself check the "enabled" flag —
    callers (run_backup, desktop_app) gate on it.  This helper forces a send so a
    test works even while notifications are disabled.
    """
    to_addr = email_config.get("to_addr", "").strip()
    if not to_addr:
        return {"ok": False, "error": "Recipient email (to_addr) not configured"}

    test_cfg = dict(email_config)
    test_cfg["enabled"] = True  # force enabled so the send isn't skipped

    return send_email_notification(
        test_cfg,
        subject="✅ BackupSys — Test Email",
        body=(
            "BackupSys Email Test\n"
            "====================\n\n"
            "If you received this, your SMTP settings are configured correctly.\n\n"
            "You can now save your email notification settings.\n"
        ),
    )

# ─── ntfy.sh Push Notifications ───────────────────────────────────────────────
#
# ntfy_config shape (from config.json):
#     {
#         "enabled":          true/false,
#         "server":           "https://ntfy.sh",       # or self-hosted URL
#         "topic":            "my-backupsys-alerts",   # REQUIRED
#         "token":            "",                      # optional Bearer token
#         "notify_on_success": false,
#         "notify_on_failure": true,
#         "priority":         "default"               # min/low/default/high/urgent
#     }
#
# Call send_ntfy_notification(cfg, result) after each backup completes.

def send_ntfy_notification(ntfy_config: dict, title: str, message: str,
                            priority: str = "default", tags: list | None = None) -> dict:
    """
    Send a push notification via ntfy.sh (or any self-hosted ntfy server).

    Returns { ok: bool, status: int | None, error: str | None }.
    """
    import urllib.request
    import urllib.error

    # A blank server field (saved as "") used to give the URL "/<topic>", which
    # urllib rejects; fall back to the public server like an absent key does.
    server = (ntfy_config.get("server") or "https://ntfy.sh").strip().rstrip("/")
    topic  = (ntfy_config.get("topic") or "").strip()
    token  = (ntfy_config.get("token") or "").strip()

    if not topic:
        return {"ok": False, "status": None, "error": "ntfy topic not configured"}

    url = f"{server}/{topic}"

    headers = {
        "Title":        title.encode("utf-8"),
        "Priority":     priority,
        "Content-Type": "text/plain; charset=utf-8",
    }
    if token:
        headers["Authorization"] = f"Bearer {token}"
    if tags:
        headers["Tags"] = ",".join(tags)

    try:
        data = message.encode("utf-8")
        req  = urllib.request.Request(url, data=data, headers=headers, method="POST")
        with urllib.request.urlopen(req, timeout=15) as resp:
            status = resp.status
            if 200 <= status < 300:
                logger.info(f"[ntfy] Notification sent → {_safe_url(url)}  ({status})")
                return {"ok": True, "status": status, "error": None}
            err = f"HTTP {status}"
            logger.warning(f"[ntfy] POST → {_safe_url(url)} returned {err}")
            return {"ok": False, "status": status, "error": err}
    except urllib.error.HTTPError as e:
        err = f"HTTP {e.code}: {e.reason}"
        logger.warning(f"[ntfy] {err} for {_safe_url(url)}")
        return {"ok": False, "status": e.code, "error": err}
    except urllib.error.URLError as e:
        err = f"URL error: {e.reason}"
        logger.warning(f"[ntfy] {err} for {_safe_url(url)}")
        return {"ok": False, "status": None, "error": err}
    except Exception as e:
        logger.warning(f"[ntfy] Unexpected error for {_safe_url(url)}: {str(e).replace(url, _safe_url(url))}")
        return {"ok": False, "status": None, "error": str(e)}


def build_ntfy_notification(result: dict) -> tuple:
    """
    Build (title, message, priority, tags) for an ntfy push from a backup result.
    Returns values suitable for send_ntfy_notification().
    """
    result     = result or {}
    outcome    = outcome_of(result)
    watch_name = _txt(result.get("watch_name"), "Unknown Watch")
    timestamp  = _ts(result)

    if outcome == "success":
        title    = f"✅ Backup OK: {watch_name}"
        message  = (
            f"Files: {_txt(result.get('files_copied'), '0')}  ·  "
            f"Size: {_txt(result.get('total_size'), '0 B')}  ·  "
            f"Duration: {_secs(result):.1f}s\n"
            f"Time: {timestamp}"
        )
        priority = "default"
        tags     = ["white_check_mark", "floppy_disk"]
    elif outcome == "cancelled":
        title    = f"⏹ Backup cancelled: {watch_name}"
        message  = f"Backup was cancelled by the user.\nTime: {timestamp}"
        priority = "low"
        tags     = ["octagonal_sign"]
    else:
        error = result.get("error") or "Unknown error"
        title    = f"❌ Backup FAILED: {watch_name}"
        message  = f"Error: {error}\nTime: {timestamp}"
        priority = "high"
        tags     = ["x", "rotating_light"]

    return title, message, priority, tags


def dispatch_ntfy(cfg: dict, result: dict):
    """
    Convenience wrapper — reads ntfy_config from the global config dict,
    checks enabled/notify_on_* flags, and sends the notification.
    Mirrors the pattern used by _send_email_notification() in desktop_app.py.
    """
    nc = cfg.get("ntfy_config", {})
    if not nc.get("enabled", False):
        return

    if not should_notify(nc, result):
        return

    title, message, priority, tags = build_ntfy_notification(result)
    # Failure notifications go out at the priority build_ntfy_notification chose
    # ("high") REGARDLESS of the configured priority, so they break through Do Not
    # Disturb on supported devices (documented behaviour). The configured priority
    # only overrides success/cancelled notifications.  Previously the unconditional
    # override below demoted failure alerts to the configured priority (default
    # "default"), silently breaking the README's guarantee.
    if outcome_of(result) != "failed":
        priority = nc.get("priority", priority)
    result_r = send_ntfy_notification(nc, title, message, priority=priority, tags=tags)
    if not result_r["ok"]:
        logger.warning(f"[ntfy] Notification failed: {result_r['error']}")


def test_ntfy(ntfy_config: dict) -> dict:
    """
    Send a test push notification to verify ntfy connectivity.
    Returns { ok, status, error }.
    """
    return send_ntfy_notification(
        ntfy_config,
        title    = "✅ BackupSys — ntfy test",
        message  = "If you see this, your ntfy push notifications are working!",
        priority = "default",
        tags     = ["white_check_mark"],
    )


# ─── Telegram Bot Notifications ───────────────────────────────────────────────
#
# telegram_config shape (from config.json):
#     {
#         "enabled":           true/false,
#         "bot_token":         "123456:ABC-DEF...",   # from @BotFather
#         "chat_id":           "-1001234567890",       # user ID or group/channel chat_id
#         "notify_on_success": false,
#         "notify_on_failure": true,
#         "parse_mode":        "HTML"                 # HTML or MarkdownV2 (optional)
#     }
#
# To obtain a bot token: message @BotFather on Telegram → /newbot.
# To find your chat_id: message @userinfobot on Telegram.

def send_telegram_notification(telegram_config: dict, text: str) -> dict:
    """
    Send a message via the Telegram Bot API (sendMessage).

    Uses only the standard library (urllib).  Supports HTML and MarkdownV2
    parse modes for rich formatting.

    Returns { ok: bool, status: int | None, error: str | None }.
    """
    import json as _json
    import urllib.request
    import urllib.error

    token     = (telegram_config.get("bot_token") or "").strip()
    chat_id   = str(telegram_config.get("chat_id") or "").strip()
    parse_mode = telegram_config.get("parse_mode", "HTML")

    if not token:
        return {"ok": False, "status": None, "error": "Telegram bot_token not configured"}
    if not chat_id:
        return {"ok": False, "status": None, "error": "Telegram chat_id not configured"}

    url     = f"https://api.telegram.org/bot{token}/sendMessage"
    payload = {
        "chat_id":    chat_id,
        "text":       text,
        "parse_mode": parse_mode,
    }

    try:
        data = _json.dumps(payload).encode("utf-8")
        req  = urllib.request.Request(
            url, data=data,
            headers={"Content-Type": "application/json", "User-Agent": "BackupSys/2.0"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            status = resp.status
            body   = _json.loads(resp.read().decode("utf-8"))
            if body.get("ok"):
                logger.info(f"[telegram] Message sent to chat_id={chat_id}")
                return {"ok": True, "status": status, "error": None}
            err = body.get("description", f"Telegram API error (HTTP {status})")
            logger.warning(f"[telegram] API error: {err}")
            return {"ok": False, "status": status, "error": err}

    except urllib.error.HTTPError as e:
        err = f"HTTP {e.code}: {e.reason}"
        logger.warning(f"[telegram] {err}")
        return {"ok": False, "status": e.code, "error": err}
    except urllib.error.URLError as e:
        err = f"URL error: {e.reason}"
        logger.warning(f"[telegram] {err}")
        return {"ok": False, "status": None, "error": err}
    except Exception as e:
        _msg = str(e).replace(token, "<token>")
        logger.warning(f"[telegram] Unexpected error: {_msg}")
        return {"ok": False, "status": None, "error": _msg}


def build_telegram_message(result: dict) -> str:
    """
    Build an HTML-formatted Telegram message from a backup result dict.
    Returns a single string suitable for send_telegram_notification().
    """
    result     = result or {}
    outcome    = outcome_of(result)
    watch_name = _txt(result.get("watch_name"), "Unknown Watch")
    timestamp  = _ts(result)

    # Escape HTML special chars in user-supplied strings
    def _esc(s: str) -> str:
        return (str(s)
                .replace("&", "&amp;")
                .replace("<", "&lt;")
                .replace(">", "&gt;"))

    if outcome == "success":
        icon  = "✅"
        lines = [
            f"{icon} <b>Backup OK</b> — {_esc(watch_name)}",
            "",
            f"📁 Files: <code>{_esc(_txt(result.get('files_copied'), '0'))}</code>",
            f"💾 Size: <code>{_esc(_txt(result.get('total_size'), '0 B'))}</code>",
            f"⏱ Duration: <code>{_secs(result):.1f}s</code>",
            f"🕐 Time: <code>{_esc(timestamp)}</code>",
        ]
        failed = _as_list(result.get("failed_files"))
        if failed:
            lines.append(f"\n⚠ <b>{len(failed)} file(s) could not be copied</b>")
    elif outcome == "cancelled":
        icon  = "⏹"
        lines = [
            f"{icon} <b>Backup Cancelled</b> — {_esc(watch_name)}",
            f"🕐 Time: <code>{_esc(timestamp)}</code>",
        ]
    else:
        icon  = "❌"
        # Telegram rejects messages over 4096 chars: a long error dropped the alert.
        error = _esc(str(result.get("error") or "Unknown error")[:1500])
        lines = [
            f"{icon} <b>Backup FAILED</b> — {_esc(watch_name)}",
            "",
            f"🔴 Error: <code>{error}</code>",
            f"🕐 Time: <code>{_esc(timestamp)}</code>",
        ]

    return "\n".join(lines)


def dispatch_telegram(cfg: dict, result: dict):
    """
    Convenience wrapper — reads telegram_config from the global config dict,
    checks enabled/notify_on_* flags, and sends the notification.
    """
    tc = cfg.get("telegram_config", {})
    if not tc.get("enabled", False):
        return

    if not should_notify(tc, result):
        return

    text   = build_telegram_message(result)
    # build_telegram_message() produces HTML; a hand-edited MarkdownV2 parse_mode
    # made Telegram reject every message ("can't parse entities").
    res    = send_telegram_notification(dict(tc, parse_mode="HTML"), text)
    if not res["ok"]:
        logger.warning(f"[telegram] Notification failed: {res['error']}")


def test_telegram(telegram_config: dict) -> dict:
    """
    Send a test message via Telegram to verify bot_token and chat_id.
    Returns { ok, status, error }.
    """
    # The text is HTML; a configured MarkdownV2 parse_mode made the test fail
    # while real notifications (dispatch_telegram forces HTML) worked.
    return send_telegram_notification(
        dict(telegram_config, parse_mode="HTML"),
        text="✅ <b>BackupSys — Telegram test</b>\n\nIf you see this, your Telegram bot notifications are working!",
    )


# ─── Pushover Notifications ───────────────────────────────────────────────────
#
# pushover_config shape (from config.json):
#     {
#         "enabled":           true/false,
#         "user_key":          "uXXXX...",    # your Pushover user key
#         "api_token":         "aXXXX...",    # your application API token
#         "device":            "",            # optional: restrict to one device name
#         "priority":          0,             # -2 lowest … 2 emergency (int)
#         "sound":             "",            # optional: cashregister, magic, etc.
#         "notify_on_success": false,
#         "notify_on_failure": true
#     }
#
# Priority semantics (Pushover docs):
#   -2 = no notification, -1 = quiet, 0 = normal, 1 = high, 2 = emergency
# Priority 2 (emergency) requires retry + expire params — not supported here;
# use priority 1 (high) for urgent backup failure alerts instead.

def send_pushover_notification(pushover_config: dict, title: str, message: str,
                                priority: int = 0) -> dict:
    """
    POST a notification to the Pushover API (/messages.json).

    Uses only the standard library (urllib).
    Returns { ok: bool, status: int | None, error: str | None }.
    """
    import json as _json
    import urllib.request
    import urllib.error
    import urllib.parse

    user_key  = (pushover_config.get("user_key")  or "").strip()
    api_token = (pushover_config.get("api_token") or "").strip()
    device    = (pushover_config.get("device")    or "").strip()
    sound     = (pushover_config.get("sound")     or "").strip()

    # Clamp priority to valid range; avoid emergency (2) which needs extra params
    priority = max(-2, min(1, int(priority)))

    if not user_key:
        return {"ok": False, "status": None, "error": "Pushover user_key not configured"}
    if not api_token:
        return {"ok": False, "status": None, "error": "Pushover api_token not configured"}

    fields = {
        "token":    api_token,
        "user":     user_key,
        "title":    title,
        "message":  message,
        "priority": str(priority),
    }
    if device:
        fields["device"] = device
    if sound:
        fields["sound"] = sound

    url = "https://api.pushover.net/1/messages.json"

    try:
        data = urllib.parse.urlencode(fields).encode("utf-8")
        req  = urllib.request.Request(
            url, data=data,
            headers={"User-Agent": "BackupSys/2.0"},
            method="POST",
        )
        with urllib.request.urlopen(req, timeout=15) as resp:
            status = resp.status
            body   = _json.loads(resp.read().decode("utf-8"))
            if body.get("status") == 1:
                logger.info(f"[pushover] Notification sent to user_key=***")
                return {"ok": True, "status": status, "error": None}
            errors = "; ".join(body.get("errors", [f"Pushover error (HTTP {status})"]))
            logger.warning(f"[pushover] API error: {errors}")
            return {"ok": False, "status": status, "error": errors}

    except urllib.error.HTTPError as e:
        err = f"HTTP {e.code}: {e.reason}"
        logger.warning(f"[pushover] {err}")
        return {"ok": False, "status": e.code, "error": err}
    except urllib.error.URLError as e:
        err = f"URL error: {e.reason}"
        logger.warning(f"[pushover] {err}")
        return {"ok": False, "status": None, "error": err}
    except Exception as e:
        logger.warning(f"[pushover] Unexpected error: {e}")
        return {"ok": False, "status": None, "error": str(e)}


def build_pushover_notification(result: dict) -> tuple:
    """
    Build (title, message, priority) for a Pushover push from a backup result dict.
    """
    result     = result or {}
    outcome    = outcome_of(result)
    watch_name = _txt(result.get("watch_name"), "Unknown Watch")
    timestamp  = _ts(result)

    if outcome == "success":
        title    = f"✅ Backup OK: {watch_name}"
        message  = (
            f"Files: {_txt(result.get('files_copied'), '0')}  ·  "
            f"Size: {_txt(result.get('total_size'), '0 B')}  ·  "
            f"Duration: {_secs(result):.1f}s\n"
            f"Time: {timestamp}"
        )
        priority = 0
    elif outcome == "cancelled":
        title    = f"⏹ Backup Cancelled: {watch_name}"
        message  = f"Backup was cancelled by the user.\nTime: {timestamp}"
        priority = -1
    else:
        error    = str(result.get("error") or "Unknown error")[:800]  # Pushover caps message at 1024
        title    = f"❌ Backup FAILED: {watch_name}"[:250]
        message  = f"Error: {error}\nTime: {timestamp}"
        priority = 1   # high — shows above the fold on iOS/Android

    return title, message, priority


def dispatch_pushover(cfg: dict, result: dict):
    """
    Convenience wrapper — reads pushover_config from the global config dict,
    checks enabled/notify_on_* flags, and sends the notification.
    """
    pc = cfg.get("pushover_config", {})
    if not pc.get("enabled", False):
        return

    if not should_notify(pc, result):
        return

    title, message, priority = build_pushover_notification(result)
    # The configured priority only applies to success / cancelled messages.
    # Failures keep the "high" priority chosen by build_pushover_notification():
    # with the default config priority (0) the unconditional override demoted
    # every failure alert to normal priority.  (dispatch_ntfy behaves the same.)
    if outcome_of(result) != "failed":
        try:
            priority = int(pc.get("priority", priority))
        except (TypeError, ValueError):
            pass
    res = send_pushover_notification(pc, title, message, priority=priority)
    if not res["ok"]:
        logger.warning(f"[pushover] Notification failed: {res['error']}")


def test_pushover(pushover_config: dict) -> dict:
    """
    Send a test notification via Pushover to verify user_key and api_token.
    Returns { ok, status, error }.
    """
    return send_pushover_notification(
        pushover_config,
        title   = "✅ BackupSys — Pushover test",
        message = "If you see this, your Pushover notifications are working!",
        priority = 0,
    )
