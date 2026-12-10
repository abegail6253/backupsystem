"""
credential_store.py — Secure credential storage for BackupSys.

Passwords for SFTP, FTP, and SMTP are sensitive.  Storing them as
plaintext in config.json is convenient but risky — any process that reads
the file (or any backup of it) gets all credentials.

This module wraps the ``keyring`` library so passwords are stored in the
OS-native credential vault:
  - Windows  : Windows Credential Manager
  - macOS    : macOS Keychain
  - Linux    : SecretService (GNOME Keyring / KWallet)

Fallback behaviour
------------------
If ``keyring`` is not installed, or the OS vault is unavailable, every call
transparently falls back to the value stored in config.json.  Nothing breaks
— the user simply doesn't get the security upgrade until they install keyring.

Usage
-----
    from credential_store import get_password, set_password, delete_password

    # Store a password (call from Settings UI when user saves credentials)
    set_password("sftp", "myserver", "mypassword")

    # Retrieve — returns the keyring value if available, else falls back to
    # the plain value from config (passed as 'fallback')
    pw = get_password("sftp", "myserver", fallback=cfg["dest_sftp"]["password"])

    # Remove when a destination is deleted
    delete_password("sftp", "myserver")

Service name format
-------------------
Keys are stored as:  BackupSys/<service>/<identifier>

  service     : "sftp" | "ftp" | "smtp" | "gdrive"
  identifier  : "user@host:port" for SFTP / FTP accounts, "default" for SMTP

Passwords for different servers AND for different accounts on the same server
are stored under separate entries so rotating one does not affect others.

Legacy identifiers
------------------
Older versions keyed SFTP / FTP passwords by host name only, so two accounts on
one host overwrote each other's password.  Reads still understand the old key
(see _get_account_password): the first account to read it after the upgrade
claims it and gets a copy under its own new key; any OTHER account on that
host is not handed the claimed password and must have its own entered once.
The legacy entry is left in place so a rollback to an older version still works.
"""

import logging
from typing import Optional

logger = logging.getLogger(__name__)

_KEYRING_APP = "BackupSys"

# ── Try to import keyring ──────────────────────────────────────────────────────

try:
    import keyring as _kr
    import keyring.errors as _kr_errors
    _KEYRING_AVAILABLE = True
    logger.debug("credential_store: keyring available (%s)", _kr.get_keyring().__class__.__name__)
except ImportError:
    _KEYRING_AVAILABLE = False
    _kr = None  # exposed as None so tests can monkeypatch it cleanly
    logger.debug("credential_store: keyring not installed — falling back to config.json passwords")


# ── Public API ─────────────────────────────────────────────────────────────────

def is_available() -> bool:
    """Return True if the OS keyring backend is usable."""
    return _KEYRING_AVAILABLE


def service_name(service: str) -> str:
    """Return the full keyring service string for *service*."""
    return f"{_KEYRING_APP}/{service}"


def get_password(service: str, identifier: str, fallback: str = "") -> str:
    """
    Return the password for *service* / *identifier*.

    If keyring is unavailable or the entry does not exist, returns *fallback*
    (which should be the value already in config.json so callers never break).
    """
    if not _KEYRING_AVAILABLE:
        return fallback
    try:
        stored = _kr.get_password(service_name(service), identifier)
        return stored if stored is not None else fallback
    except Exception as exc:
        logger.warning("credential_store.get_password(%s, %s) failed: %s", service, identifier, exc)
        return fallback


def set_password(service: str, identifier: str, password: str) -> bool:
    """
    Store *password* in the OS keyring under *service* / *identifier*.

    Returns True on success, False on failure (e.g. no keyring backend).
    Callers should still write an empty string to config.json on success so
    the config file does not contain the real password.
    """
    if not _KEYRING_AVAILABLE:
        logger.debug("credential_store.set_password: keyring unavailable — skipping")
        return False
    try:
        _kr.set_password(service_name(service), identifier, password)
        logger.info("credential_store: stored password for %s/%s in OS keyring", service, identifier)
        return True
    except Exception as exc:
        logger.warning("credential_store.set_password(%s, %s) failed: %s", service, identifier, exc)
        return False


def delete_password(service: str, identifier: str) -> bool:
    """
    Delete the keyring entry for *service* / *identifier*.

    Returns True if deleted, False if not found or on error.
    """
    if not _KEYRING_AVAILABLE:
        return False
    try:
        _kr.delete_password(service_name(service), identifier)
        logger.info("credential_store: deleted keyring entry for %s/%s", service, identifier)
        return True
    except Exception as exc:
        logger.debug("credential_store.delete_password(%s, %s): %s", service, identifier, exc)
        return False


# ── Convenience helpers for each destination type ─────────────────────────────

def _host_key(cfg_section: dict, key: str = "host") -> str:
    """Return a stable identifier string from a dest config dict."""
    return (cfg_section.get(key) or cfg_section.get("server") or "default").strip()


def _account_id(cfg_section: dict, default_port: int) -> str:
    """Keyring identifier for ONE account: ``user@host:port``.

    Keyed by host only, two accounts on one server shared (and overwrote) a
    single entry.  With no username configured there is nothing to tell
    accounts apart, so the legacy host-only identifier is used.
    """
    host = _host_key(cfg_section)
    user = (cfg_section.get("username") or cfg_section.get("user") or "").strip()
    if not user:
        return host
    try:
        port = int(cfg_section.get("port") or default_port)
    except (TypeError, ValueError):
        port = default_port
    return f"{user}@{host}:{port}"


def _legacy_owner_id(host: str) -> str:
    return f"{host}#legacy-owner"


def _get_account_password(service: str, cfg_section: dict, default_port: int) -> str:
    fallback = cfg_section.get("password", "")
    if not _KEYRING_AVAILABLE:
        return fallback
    new_id = _account_id(cfg_section, default_port)
    host = _host_key(cfg_section)
    try:
        svc = service_name(service)
        stored = _kr.get_password(svc, new_id)
        if stored is not None:
            return stored
        if new_id == host:
            return fallback                      # no username: host-only IS the key
        # Not stored under the per-account key yet: legacy host-only entry?
        legacy = _kr.get_password(svc, host)
        if legacy is None:
            return fallback
        owner = _kr.get_password(svc, _legacy_owner_id(host))
        if owner is None:
            # First account to ask claims the legacy password (and we remember
            # who, so a second account is never handed it).
            _kr.set_password(svc, _legacy_owner_id(host), new_id)
            _kr.set_password(svc, new_id, legacy)
            logger.info("credential_store: migrated legacy %s password for host %s to %s",
                        service, host, new_id)
            return legacy
        if owner != new_id:
            logger.warning(
                "credential_store: the stored %s password for host %s belongs to %s; "
                "enter the password for %s once in Settings", service, host, owner, new_id)
        return fallback
    except Exception as exc:
        logger.warning("credential_store: reading %s password for %s failed: %s",
                       service, new_id, exc)
        return fallback


def get_sftp_password(sftp_cfg: dict) -> str:
    """Return SFTP password, preferring keyring over config.json."""
    return _get_account_password("sftp", sftp_cfg, 22)


def set_sftp_password(sftp_cfg: dict, password: str) -> bool:
    return set_password("sftp", _account_id(sftp_cfg, 22), password)


def delete_sftp_password(sftp_cfg: dict) -> bool:
    return delete_password("sftp", _account_id(sftp_cfg, 22))


def get_ftp_password(ftp_cfg: dict) -> str:
    """Return FTP/FTPS password, preferring keyring over config.json."""
    return _get_account_password("ftp", ftp_cfg, 21)


def set_ftp_password(ftp_cfg: dict, password: str) -> bool:
    return set_password("ftp", _account_id(ftp_cfg, 21), password)


def delete_ftp_password(ftp_cfg: dict) -> bool:
    return delete_password("ftp", _account_id(ftp_cfg, 21))




def get_smtp_password(email_cfg: dict) -> str:
    """
    Return SMTP password.  Priority order (matches the code below):
      1. BACKUPSYS_EMAIL_PASSWORD environment variable (explicit override)
      2. OS keyring
      3. email_config.password in config.json (plaintext fallback)
    """
    import os
    env_pw = os.environ.get("BACKUPSYS_EMAIL_PASSWORD", "").strip()
    if env_pw:
        return env_pw
    return get_password("smtp", "default", fallback=email_cfg.get("password", ""))


def set_smtp_password(password: str) -> bool:
    return set_password("smtp", "default", password)
