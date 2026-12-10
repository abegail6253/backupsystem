"""
BackupSys - Config Manager  v1.9
Loads, saves, and validates the configuration file (config.json).
Includes persistent backup queue for disaster recovery.

Changes vs v1.8:
- ADDED: Persistent backup queue (backup_queue.json)
- ADDED: save_backup_queue() and load_backup_queue() functions
- CONFIRMED: skip_auto_backup per-watch flag support
"""

import copy
import json
import os
import random
import re
import string
import sys
import tempfile
import time
import threading
from pathlib import Path
from typing import List, Optional

import logging
logger = logging.getLogger(__name__)

# ── Portable mode ─────────────────────────────────────────────────────────────
# If a "portable.flag" file exists next to the script (or the PyInstaller exe),
# ALL data (config, snapshots, logs, queue) lives inside the app folder so the
# entire installation can be moved around as a single directory (e.g. USB drive).
# Portable mode overrides BACKUPSYS_DATA_DIR completely.
# To enable: create an empty file named "portable.flag" next to desktop_app.py.
# To disable: delete portable.flag and restart the app.
_HERE         = Path(__file__).resolve().parent
_PORTABLE_FLAG = _HERE / "portable.flag"
_IS_PORTABLE  = _PORTABLE_FLAG.exists() or os.environ.get("BACKUPSYS_PORTABLE", "").strip() == "1"
_DATA_DIR     = _HERE if _IS_PORTABLE else Path(os.environ.get("BACKUPSYS_DATA_DIR", str(_HERE)))

CONFIG_PATH   = _DATA_DIR / "config.json"
QUEUE_PATH    = _DATA_DIR / "backup_queue.json"
HISTORY_PATH  = _DATA_DIR / "history.json"
BACKUP_HISTORY_PATH = _DATA_DIR / "backup_history.json"
SNAPSHOTS_DIR = _DATA_DIR / "snapshots"
_save_lock    = threading.Lock()
# Held across a whole load -> change -> save (see update_config).  _save_lock
# only covers the file write, so two callers that each loaded the config before
# either saved still overwrote each other.  Re-entrant: helpers may nest.
_update_lock  = threading.RLock()

# Temp files written by the atomic-save helpers.  A recognisable prefix (the
# default "tmpXXXXXXXX.tmp" looked like anyone's temp file) lets a crash
# leftover be identified and swept safely; see sweep_stale_temp_files().
_TMP_PREFIX = ".backupsys-"
_TMP_SUFFIX = ".tmp"

DEFAULT_CONFIG = {
    "storage_type":        "local",
    "dest_type":           "local",
    "dest_sftp":           {},
    "dest_ftp":            {},
    "dest_https":          {},
    "dest_rclone":         {"remote": "", "path": "/backups"},
    "auto_backup":         False,
    "interval_min":        30,
    "interval_unit":       "minutes",
    "webhook_url":         "",
    "webhook_on_success":  False,
    "compression_enabled": False,
    "auto_retry":          False,
    "retry_delay_min":     5,
    "max_backup_mbps":     0.0,
    "bandwidth_schedule":  [],     # List of {"start": "HH:MM", "end": "HH:MM", "max_mbps": float}
    "idle_threshold_cpu":  0,     # 0 = disabled; auto-backup only when CPU% < this value
    "pause_on_metered":    False,  # Pause auto-backups on metered network connections (Windows only)
    "backup_schedule_times": [],   # e.g. ["02:00", "14:00"] — run at specific times of day
    # ── Backup window — only START new auto-backups inside this time range ─
    # Both fields are HH:MM strings.  Leave either blank to omit that bound.
    # Example: start="02:00", end="06:00" → only back up between 2 am and 6 am.
    # Overnight ranges work: start="22:00", end="06:00".
    "backup_window_start": "",    # earliest time a new backup may be started (HH:MM or "")
    "backup_window_end":   "",    # latest  time a new backup may be started (HH:MM or "")
    # ── Integrity check scheduler ──────────────────────────────────────────
    "integrity_check_enabled":       False,  # run scheduled hash-verification of stored backups
    "integrity_check_interval_days": 7,      # how many days between checks (per watch)
    "low_disk_threshold_gb":         5.0,    # warn when backup destination has less than this many GB free
    # ── Remote audit auto-setup over SMB (opt-in) ─────────────────────────────
    # When watching a coworker's share whose PC has WinRM AND WMI/DCOM disabled
    # (the "RPC server is unavailable" case), BackupSys cannot auto-configure the
    # audit SACL / open the Security-log firewall the usual way.  With this ON it
    # falls back to an SMB Service-Control bootstrap (the PsExec technique, over
    # port 445) using the admin credentials already saved for that watch.  Left
    # OFF by default because creating a remote service is a pattern some
    # antivirus/EDR products flag.  Requires admin credentials on the target PC.
    "remote_setup_smb_fallback":     False,
    "email_config": {
        "enabled":           False,
        "notify_on_success": False,   # ← send email on successful backup
        "notify_on_failure": True,    # ← send email on failed backup (default on when email enabled)
        "notify_on_cancel":  False,   # a user cancel is not a failure; opt in
        "smtp_use_ssl":      False,
        # Send the SMTP password even when the server offers no STARTTLS (a
        # trusted internal relay).  Off by default: the password would
        # otherwise travel unencrypted.  Loopback hosts never need it.
        "smtp_allow_insecure_auth": False,
        "smtp_host":         "",
        "smtp_port":         587,
        "username":          "",
        "password":          "",
        "from_addr":         "",
        "to_addr":           "",
    },
    # ── ntfy.sh / self-hosted ntfy push notifications ─────────────────────────
    "ntfy_config": {
        "enabled":           False,
        "server":            "https://ntfy.sh",
        "topic":             "",
        "token":             "",        # optional Bearer auth token
        "priority":          "default", # min/low/default/high/urgent
        "notify_on_success": False,
        "notify_on_failure": True,
        "notify_on_cancel":  False,   # a user cancel is not a failure; opt in
    },
    # ── Telegram Bot notifications ─────────────────────────────────────────────
    # Get a bot token from @BotFather on Telegram.
    # Find your chat_id by messaging @userinfobot on Telegram.
    "telegram_config": {
        "enabled":           False,
        "bot_token":         "",        # from @BotFather
        "chat_id":           "",        # your user ID or group/channel chat_id
        "parse_mode":        "HTML",    # HTML or MarkdownV2
        "notify_on_success": False,
        "notify_on_failure": True,
        "notify_on_cancel":  False,   # a user cancel is not a failure; opt in
    },
    # ── Pushover notifications ─────────────────────────────────────────────────
    # Register at https://pushover.net — free 30-day trial, one-time $5 per platform.
    "pushover_config": {
        "enabled":           False,
        "user_key":          "",        # your Pushover user key
        "api_token":         "",        # your application API token
        "device":            "",        # optional: restrict to one device name
        "priority":          0,         # -2 lowest … 1 high (int; 2=emergency not supported)
        "sound":             "",        # optional sound name (cashregister, magic, …)
        "notify_on_success": False,
        "notify_on_failure": True,
        "notify_on_cancel":  False,   # a user cancel is not a failure; opt in
    },
    # ── Scheduled force-full backup ───────────────────────────────────────────
    # 0 = disabled.  N > 0 = force a full backup every N days regardless of
    # the incremental chain length.  Applied per-watch; the watch-level
    # force_full_interval_days overrides this global value when > 0.
    "force_full_interval_days": 0,
    # ── Periodic full scan (safety net for the changed-files fast path) ──────
    # Auto backups normally look only at the files the real-time watcher
    # reported.  A change it never reported would be skipped forever, so a
    # complete scan is forced when the last successful one is older than this
    # (and once after every app / watch start).  Only the scan is full: files
    # that did not change are not copied again.  0 = disabled.  Unlike
    # force_full_interval_days this never re-uploads unchanged files.
    "full_scan_interval_hours": 24,
    "default_exclude_patterns": [
        ".git", ".gitignore", "__pycache__", "node_modules",
        "*.pyc", "*.tmp", ".DS_Store", "Thumbs.db",
        "*.lock", "*.db", "*.sqlite*", ".env",
        "~$*",   # Office lock files — silently skip, never log a warning
    ],
    "watches":        [],
}

WATCH_TEMPLATE = {
    "id":               "",
    "name":             "",
    "path":             "",
    "type":             "local",
    "active":           True,
    "paused":           False,
    "tags":             [],
    "notes":            "",
    "last_backup":      None,
    "last_snapshot":    None,
    "exclude_patterns": [],
    "backup_count":     0,
    "last_backup_size": 0,
    "compression":      False,
    "max_file_size_mb": 0,        # 0 = no limit; skip files larger than N MB
    "max_backup_bytes": 0,        # 0 = no limit; refuse new backup if stored bytes exceed this
    "skip_auto_backup": False,    # exclude from daemon without pausing manual backups
    "color":            "",       # optional color label (hex or empty)
    "interval_min":     0,
    "schedule_times":   [],       # per-watch time-of-day schedule e.g. ["01:00", "13:00"]; [] = use global
    "destinations":     [],       # list of {"dest_type": "sftp", "config": {...}}
    "cloud_config":     {},       # Google Drive OAuth credentials per-watch
    "encrypt_key":      "",       # Fernet key (44 chars, URL-safe base64); empty = no encryption
    "last_integrity_check":    None, # ISO timestamp of last scheduled integrity check, or None
    # Scheduled force-full backup (per-watch override) ─────────────────────
    # 0 = use global force_full_interval_days.  N > 0 = force full every N days
    # for THIS watch specifically.  -1 = disable for this watch even if global > 0.
    "force_full_interval_days": 0,
    "last_force_full_at":       None, # ISO timestamp of last forced full backup, or None
    # ── USB / external-drive trigger ─────────────────────────────────────────
    # When a drive whose volume label or serial matches drive_trigger_label /
    # drive_trigger_serial is connected, this watch is backed up automatically.
    # Both fields are optional; if both are set, EITHER match fires the backup.
    # drive_trigger_label  — case-insensitive volume label match  (e.g. "MY_BACKUP")
    # drive_trigger_serial — Windows volume serial (decimal or 8-hex, e.g. "ABCD1234")
    "drive_trigger_label":  "",   # empty = disabled
    "drive_trigger_serial": "",   # empty = disabled
    # ── Remote source (SFTP / FTP) ─────────────────────────────────────────
    # source_type controls where BackupSys *reads* files from.
    # "local" (default) — ordinary local path or UNC share.
    # "sftp"            — download source from SFTP before each backup run.
    # "ftp"             — download source from FTP/FTPS before each backup run.
    # When source_type is non-local the `path` field is the remote path on the
    # server (e.g. "/home/user/docs") and source_sftp_cfg / source_ftp_cfg hold
    # the connection credentials.  The watcher falls back to interval polling
    # because watchdog cannot monitor remote filesystems directly.
    "source_type":     "local",  # "local" | "sftp" | "ftp"
    "source_sftp_cfg": {},        # {host, port, username, password|key_path, key_passphrase}
    "source_ftp_cfg":  {},        # {host, port, username, password, use_tls}
    # ── Same-host UNC robocopy override ──────────────────────────────────────
    # When source and destination are on the same Windows host, BackupSys normally
    # uses robocopy /MT:8 /J — much faster than the Python read→write loop.
    "force_robocopy":  False,     # True = always use robocopy, even for same-host UNC copies
}


# ─── NEW: Robust Path Normalizer ─────────────────────────────────────────────

def _norm_path(path: str) -> str:
    """
    Normalize paths safely even if they don't exist.
    On Windows, comparison is case-insensitive.
    """
    try:
        p = Path(path)
        normalised = (
            str(p.resolve()) if p.exists()
            else os.path.normpath(os.path.abspath(str(p)))
        )
        return normalised.lower() if os.name == "nt" else normalised
    except Exception:
        return path


# ─── NEW: Persistent Backup Queue ─────────────────────────────────────────────

def save_backup_queue(queue: list):
    """
    Persist backup queue to disk.
    Called when a backup is queued to ensure it survives app restart.
    """
    try:
        with _save_lock:
            QUEUE_PATH.parent.mkdir(parents=True, exist_ok=True)
            # Atomic write (temp file + os.replace) so a crash mid-write can't
            # truncate the queue — matches save_history / save / save_snapshot.
            _atomic_json_write(QUEUE_PATH, queue, QUEUE_PATH.parent, indent=2)
            logger.info(f"💾 Backup queue saved: {len(queue)} item(s)")
    except Exception as e:
        logger.warning(f"⚠️  Failed to save backup queue: {e}")


def load_backup_queue() -> list:
    """
    Restore backup queue from disk.
    Called on app startup to resume queued backups.
    """
    if QUEUE_PATH.exists():
        try:
            with open(QUEUE_PATH, "r", encoding="utf-8") as f:
                queue = json.load(f)
            if not isinstance(queue, list):
                logger.warning("⚠️  Backup queue is not a list, starting fresh")
                return []
            logger.info(f"📋 Backup queue restored: {len(queue)} item(s)")
            return queue
        except json.JSONDecodeError:
            logger.warning(f"⚠️  Backup queue corrupted, starting fresh")
            return []
        except Exception as e:
            logger.warning(f"⚠️  Failed to load backup queue: {e}")
            return []
    return []


def clear_backup_queue():
    """
    Clear the persisted backup queue.
    Called after all queued backups are processed or on manual reset.
    """
    try:
        if QUEUE_PATH.exists():
            QUEUE_PATH.unlink()
            logger.info(f"🗑 Backup queue cleared")
    except Exception as e:
        logger.warning(f"⚠️  Failed to clear backup queue: {e}")


def _replace_with_retry(src, dst, attempts: int = 5, delay: float = 0.05) -> None:
    """os.replace() that rides out a briefly locked target.

    On Windows an antivirus scanner, the search indexer or a backup tool can
    hold config.json / history.json open for a moment; os.replace() then raises
    PermissionError (sharing violation) although nothing is wrong.  A single
    attempt turned that into a silently lost save (save_history only logs a
    warning).  Only PermissionError is retried, with a short growing pause
    (about 1.5 s in total); every other error, and a lock that does not clear,
    is raised exactly as before.
    """
    for attempt in range(attempts):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            if attempt == attempts - 1:
                raise
            time.sleep(delay * (2 ** attempt))


def _atomic_json_write(path, data, directory, **dump_kw):
    """Write *data* as JSON to *path* via a temp file + os.replace.

    The data is fsync'ed before the rename (see below).
    The temp file is removed if anything fails (disk full, unserialisable
    value, locked target) so stray temp files no longer pile up next to the
    config / history / snapshot files.  BaseException is caught on purpose:
    KeyboardInterrupt / SystemExit mid-write must not leave a temp file behind.
    A hard kill still can; sweep_stale_temp_files() removes those at startup.
    """
    fd, tmp = tempfile.mkstemp(dir=directory, prefix=_TMP_PREFIX, suffix=_TMP_SUFFIX)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(data, f, **dump_kw)
            # Flush the data to disk BEFORE the rename.  Without it a power
            # loss / hard kill can commit the rename but not the contents,
            # leaving a zero-length config / history / snapshot file.
            f.flush()
            try:
                os.fsync(f.fileno())
            except OSError:
                pass        # e.g. a filesystem without fsync: best effort
        _replace_with_retry(tmp, path)
    except BaseException:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except Exception:
            pass
        raise


_LEGACY_TMP_RE = re.compile(r"^tmp[a-z0-9_]{8}\.tmp$")   # tempfile.mkstemp() default name
_startup_swept = False


def sweep_stale_temp_files(directories=None, max_age_s: float = 3600.0,
                           legacy_max_age_s: float = 86400.0) -> list:
    """Delete temp files left behind by an interrupted atomic write.

    Removes ``.backupsys-*.tmp`` older than *max_age_s* (default 1 h) and the
    old-style ``tmpXXXXXXXX.tmp`` names that earlier versions produced, older
    than *legacy_max_age_s* (default 24 h).  Only the application's own data
    directories are scanned, non-recursively, and only regular files are
    touched.  Returns the removed paths.  Never raises.
    """
    if directories is None:
        directories = {CONFIG_PATH.parent, QUEUE_PATH.parent, HISTORY_PATH.parent,
                       BACKUP_HISTORY_PATH.parent, SNAPSHOTS_DIR}
    now = time.time()
    removed = []
    for d in directories:
        try:
            entries = list(os.scandir(d))
        except OSError:
            continue
        for e in entries:
            try:
                name = e.name
                if name.startswith(_TMP_PREFIX) and name.endswith(_TMP_SUFFIX):
                    limit = max_age_s
                elif _LEGACY_TMP_RE.match(name):
                    limit = legacy_max_age_s
                else:
                    continue
                if not e.is_file(follow_symlinks=False):
                    continue
                if now - e.stat().st_mtime < limit:
                    continue                # may belong to a write in progress
                os.remove(e.path)
                removed.append(e.path)
                logger.info("Removed stale temp file left by an interrupted write: %s", e.path)
            except OSError:
                continue
    return removed


def _startup_sweep_once() -> None:
    global _startup_swept
    if _startup_swept:
        return
    _startup_swept = True
    try:
        sweep_stale_temp_files()
    except Exception:
        logger.debug("temp-file sweep failed", exc_info=True)


# ─── Persistent Change History ─────────────────────────────────────────────────

def save_history(entries: list):
    """
    Persist change history log to disk (capped at 5000 entries).
    Called periodically from the desktop app when new entries arrive.
    """
    try:
        HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
        _atomic_json_write(HISTORY_PATH, entries[-5000:], HISTORY_PATH.parent)
    except Exception as e:
        logger.warning(f"⚠️ Failed to save history: {e}")


def load_history_strict() -> list:
    """Load the change history, RAISING if it exists but cannot be read.

    Callers that read-modify-write the file (append a row, save it back) must
    use this instead of load_history(): load_history() answers ``[]`` for an
    unreadable file, and saving "[] + one new row" over a history that was only
    briefly locked (antivirus, a concurrent write on Windows) wiped up to 5000
    rows.  A transient OS error is retried a few times; a file that is not a
    JSON list is copied aside (history.json.corrupt-<time>) before the error
    is raised so the data is never silently lost.
    """
    if not HISTORY_PATH.exists():
        return []
    last_err: Exception = OSError("history.json could not be read")
    for attempt in range(3):
        try:
            with open(HISTORY_PATH, encoding="utf-8") as f:
                data = json.load(f)
        except ValueError as e:                 # JSONDecodeError / UnicodeDecodeError
            last_err = e
            break
        except OSError as e:                    # locked / transient
            last_err = e
            time.sleep(0.05 * (attempt + 1))
            continue
        if isinstance(data, list):
            return data
        last_err = ValueError("history.json does not contain a JSON list")
        break
    if isinstance(last_err, ValueError):
        try:
            import shutil
            # A file that stays corrupt used to be copied aside AND raised on
            # every call, so history logging was dead until someone fixed the
            # file by hand (and a new copy was written every second).  Once an
            # identical copy is safely stored, retire the bad file and start a
            # fresh history: nothing is lost, it is all in the .corrupt copy.
            _bad = HISTORY_PATH.read_bytes()
            _have_copy = any(
                _c.stat().st_size == len(_bad) and _c.read_bytes() == _bad
                for _c in HISTORY_PATH.parent.glob(HISTORY_PATH.name + ".corrupt-*"))
            if _have_copy:
                os.remove(HISTORY_PATH)
                logger.warning("history.json was unreadable (%s); a copy was kept as "
                               "%s.corrupt-*, starting a new history", last_err, HISTORY_PATH.name)
                return []
            shutil.copy2(HISTORY_PATH, str(HISTORY_PATH) + time.strftime(".corrupt-%Y%m%d-%H%M%S"))
        except Exception:
            pass
    raise last_err


def load_history() -> list:
    """
    Load persisted change history from disk.
    Called once on app startup.

    Never raises: an unreadable file yields ``[]`` (see load_history_strict()
    for callers that are about to write the history back).
    """
    try:
        return load_history_strict()
    except Exception as e:
        logger.warning(f"⚠️ Failed to load history: {e}")
        return []


# ─── Persistent Backup History ────────────────────────────────────────────────

def save_backup_history(entries: list):
    """
    Persist backup history log to disk (capped at 1000 backup records).
    Called after each backup completes.
    """
    try:
        BACKUP_HISTORY_PATH.parent.mkdir(parents=True, exist_ok=True)
        _atomic_json_write(BACKUP_HISTORY_PATH, entries[-1000:], BACKUP_HISTORY_PATH.parent)
    except Exception as e:
        logger.warning(f"⚠️ Failed to save backup history: {e}")


def load_backup_history() -> list:
    """
    Load persisted backup history from disk.
    Called once on app startup.
    """
    if BACKUP_HISTORY_PATH.exists():
        try:
            with open(BACKUP_HISTORY_PATH, encoding="utf-8") as f:
                data = json.load(f)
            if isinstance(data, list):
                return data
            logger.warning("⚠️ Backup history is not a list, ignoring it")
        except Exception as e:
            logger.warning(f"⚠️ Failed to load backup history: {e}")
    return []


# ─── Load / Save ──────────────────────────────────────────────────────────────

_config_cache: dict = {"cfg": None, "mtime": 0.0}
_cache_lock = threading.Lock()  # separate lock so reads don't block saves

def load(_retries_left: int = 3, _recovered: bool = False) -> dict:
    _startup_sweep_once()
    try:
        mtime = CONFIG_PATH.stat().st_mtime if CONFIG_PATH.exists() else 0.0
        with _cache_lock:
            if _config_cache["cfg"] is not None and mtime == _config_cache["mtime"]:
                # Hand out a copy: callers mutate the dict, and a shared
                # object would leak those edits into every later load().
                return copy.deepcopy(_config_cache["cfg"])
    except Exception:
        pass
    if CONFIG_PATH.exists():
        try:
            # Stat BEFORE reading so a write that lands mid-load is never
            # cached under the newer mtime.
            try:
                _mtime_at_read = CONFIG_PATH.stat().st_mtime
            except OSError:
                _mtime_at_read = 0.0
            # utf-8-sig: Windows Notepad adds a BOM when a user hand-edits
            # config.json; plain utf-8 treats that as corrupt JSON and the
            # whole config would be swapped for a backup / the defaults.
            with open(CONFIG_PATH, encoding="utf-8-sig") as f:
                cfg = json.load(f)
            if not isinstance(cfg, dict):
                raise ValueError("config.json top level is not a JSON object")

            for k, v in DEFAULT_CONFIG.items():
                if k not in cfg:
                    cfg[k] = copy.deepcopy(v)   # never share nested objects with the defaults

            # A hand-edited config can hold a non-list "watches" or non-dict
            # entries; every loop below (and most of the app) indexes watches
            # as dicts, so one bad entry crashed load() with a TypeError.  Drop
            # the garbage once, here (warned, and the file itself is untouched
            # unless something else makes load() re-save it).
            _watches_raw = cfg.get("watches", [])
            if not isinstance(_watches_raw, list):
                logger.warning("config: 'watches' is not a list; ignoring it")
                _watches_raw = []
            _watches_ok = [w for w in _watches_raw if isinstance(w, dict)]
            if len(_watches_ok) != len(_watches_raw):
                logger.warning("config: ignoring %d malformed watch entr%s",
                               len(_watches_raw) - len(_watches_ok),
                               "y" if len(_watches_raw) - len(_watches_ok) == 1 else "ies")
            cfg["watches"] = _watches_ok

            # Migration: WebDAV support was removed.  A global destination of
            # "webdav" can no longer run, so fall back to local instead of
            # failing every backup; drop the dead credential blocks.  Watches /
            # extra destinations that still point at WebDAV are left untouched
            # so their backups fail visibly rather than being silently rewritten.
            if cfg.get("dest_type") == "webdav":
                logger.warning("config: dest_type 'webdav' is no longer supported; "
                               "using 'local'. Re-create the destination as SFTP/FTP/rclone.")
                cfg["dest_type"] = "local"
            cfg.pop("dest_webdav", None)
            for _w in cfg.get("watches", []):
                if isinstance(_w, dict):
                    _w.pop("webdav_cfg", None)
                    if _w.get("type") == "webdav":
                        logger.warning("config: watch %r uses the removed WebDAV source type "
                                       "and will fail until it is re-created.", _w.get("name"))

            # Merge missing email_config sub-keys from defaults
            default_ec = DEFAULT_CONFIG.get("email_config", {})
            cfg_ec = cfg.setdefault("email_config", {})
            for k, v in default_ec.items():
                if k not in cfg_ec:
                    cfg_ec[k] = copy.deepcopy(v)

            # Merge missing ntfy / telegram / pushover sub-keys from defaults
            for _sub in ("ntfy_config", "telegram_config", "pushover_config"):
                _defaults = DEFAULT_CONFIG.get(_sub, {})
                _sub_cfg  = cfg.setdefault(_sub, {})
                for k, v in _defaults.items():
                    if k not in _sub_cfg:
                        _sub_cfg[k] = copy.deepcopy(v)

            # Migration: copy global destination into any watch that has a blank per-watch destination.
            # This ensures existing configs are not broken after removing the global destination fallback.
            _global_dest = cfg.get("destination", "")
            if _global_dest and not os.path.isabs(_global_dest):
                _global_dest = str((CONFIG_PATH.parent / _global_dest).resolve())
            _migrated = False
            for _w in cfg.get("watches", []):
                if not isinstance(_w, dict):
                    continue            # hand-edited garbage must not crash load()
                if not (_w.get("destination") or "").strip():
                    # Only a REAL change counts as a migration.  With a blank
                    # global destination this assigned "" to "" and still set
                    # _migrated, so EVERY load() re-saved config.json and
                    # rotated all auto-backups into copies of the live file.
                    if _w.get("destination") != _global_dest:
                        _w["destination"] = _global_dest
                        _migrated = True
            if _migrated:
                try:
                    save(cfg)
                except Exception:
                    pass

            # Guard against hand-edited bad values that would spin the daemon
            try:
                cfg["interval_min"] = max(1, int(cfg.get("interval_min", 30)))
            except (TypeError, ValueError):
                cfg["interval_min"] = 30   # hand-edited garbage must not crash load()
            # Normalize schedule entries → list of {"time": "HH:MM", "days": int}
            # Legacy plain strings are treated as all-days (bitmask 127).
            def _norm_sched_entry(e):
                if isinstance(e, str) and len(e) == 5:
                    return {"time": e, "days": 127}
                if isinstance(e, dict):
                    t = e.get("time", "")
                    if isinstance(t, str) and len(t) == 5:
                        try:
                            _days = int(e.get("days", 127))
                        except (TypeError, ValueError):
                            _days = 127   # hand-edited garbage -> every day
                        return {"time": t, "days": _days}
                return None

            sched = cfg.get("backup_schedule_times", [])
            if not isinstance(sched, list):
                sched = []
            cfg["backup_schedule_times"] = [
                n for n in (_norm_sched_entry(s) for s in sched) if n is not None
            ]

            migrated = False
            for w in cfg.get("watches", []):
                for k, v in WATCH_TEMPLATE.items():
                    if k not in w:
                        w[k] = copy.deepcopy(v)   # dict/list defaults must never be shared
                        migrated = True

                # Ensure per-watch schedule_times is always a clean list of {"time","days"} dicts
                w_sched = w.get("schedule_times", [])
                if not isinstance(w_sched, list):
                    w_sched = []
                w["schedule_times"] = [
                    n for n in (_norm_sched_entry(s) for s in w_sched) if n is not None
                ]

            # Migration: ensure ~$* is in default_exclude_patterns so Office lock
            # files are silently skipped on all existing installations.
            _excl = cfg.setdefault("default_exclude_patterns", [])
            if "~$*" not in _excl:
                _excl.append("~$*")
                migrated = True

            if migrated:
                try:
                    save(cfg)
                except Exception:
                    pass

            # Allow overriding email password via env var (safer than plaintext in config)
            env_pw = os.environ.get("BACKUPSYS_EMAIL_PASSWORD", "").strip()
            if env_pw and "email_config" in cfg:
                cfg["email_config"]["password"] = env_pw

            # Per-watch encryption key override via environment variable.
            # Set BACKUPSYS_ENCRYPT_KEY_<WATCH_ID>=<fernet_key> to avoid storing
            # keys in plain text in config.json.
            # Example: BACKUPSYS_ENCRYPT_KEY_w_kkxjf0=your44charbase64key
            for w in cfg.get("watches", []):
                wid     = w.get("id", "")
                env_key = os.environ.get(f"BACKUPSYS_ENCRYPT_KEY_{wid}", "").strip()
                if env_key:
                    w["encrypt_key"] = env_key

            # Global fallback key (applies only to watches that have no key set)
            global_env_key = os.environ.get("BACKUPSYS_ENCRYPT_KEY_DEFAULT", "").strip()
            if global_env_key:
                for w in cfg.get("watches", []):
                    if not w.get("encrypt_key"):
                        w["encrypt_key"] = global_env_key

            # Webhook URL override via env var
            env_webhook = os.environ.get("BACKUPSYS_WEBHOOK_URL", "").strip()
            if env_webhook:
                cfg["webhook_url"] = env_webhook

            # Pause-on-metered override via env var
            if os.environ.get("BACKUPSYS_PAUSE_ON_METERED", "").strip() == "1":
                cfg["pause_on_metered"] = True

            with _cache_lock:
                _config_cache["cfg"] = copy.deepcopy(cfg)
                _config_cache["mtime"] = _mtime_at_read
            return cfg

        except OSError as e:
            # A read error (file briefly locked by antivirus / a concurrent
            # os.replace on Windows, share hiccup, ...) is NOT corruption.
            # Treating it as corrupt used to restore an OLDER auto-backup over
            # the user's config - or, with no backup, reset it to defaults and
            # save - destroying good settings because of a transient lock.
            # Retry briefly, then fall back to the last good in-memory copy (or
            # defaults) WITHOUT writing anything to disk.
            if _retries_left > 0:
                time.sleep(0.2)
                return load(_retries_left=_retries_left - 1)
            logger.warning("config.json could not be read (%s); using the last "
                           "good in-memory config and leaving the file untouched", e)
            with _cache_lock:
                _stale = _config_cache["cfg"]
            return copy.deepcopy(_stale) if _stale is not None else copy.deepcopy(DEFAULT_CONFIG)

        except ValueError as e:   # ValueError covers JSONDecodeError AND UnicodeDecodeError
            print(f"[config_manager] WARNING: config.json is corrupt ({e}), attempting recovery from auto-backups.", file=sys.stderr)
            _backup_corrupt_config()

            # ── Auto-backup recovery ──────────────────────────────────────
            # Before wiping everything, try each rotating backup (newest first)
            # until we find one that is valid JSON.  This preserves all watch
            # settings even when the live config.json gets corrupted or truncated
            # by a crash, disk-full event, or bad manual edit.
            _parent = CONFIG_PATH.parent
            # _recovered guards against endless recursion: a backup that is valid
            # JSON but still fails the merge below must not be restored again.
            for _n in (range(1, CONFIG_BACKUP_KEEP + 1) if not _recovered else ()):
                _bak = _parent / f"config.backup.{_n}.json"
                if not _bak.exists():
                    continue
                try:
                    with open(_bak, encoding="utf-8-sig") as _f:
                        if not isinstance(json.load(_f), dict):   # validate only; full merge happens on re-entry
                            continue
                    import shutil as _sh
                    _sh.copy2(str(_bak), str(CONFIG_PATH))
                    with _cache_lock:
                        _config_cache["cfg"]   = None
                        _config_cache["mtime"] = 0.0
                    print(
                        f"[config_manager] Recovered config from auto-backup #{_n} "
                        f"({_bak.name}) — your watches and settings have been restored.",
                        file=sys.stderr,
                    )
                    return load(_recovered=True)   # re-run with restored file so all merge/migration runs normally
                except Exception:
                    continue   # backup itself corrupt — try next one

            print("[config_manager] No recoverable backup found — resetting to defaults.", file=sys.stderr)

    cfg = copy.deepcopy(DEFAULT_CONFIG)
    save(cfg)
    return cfg


def _backup_corrupt_config():
    import shutil as _sh
    if CONFIG_PATH.exists():
        bak = CONFIG_PATH.with_suffix(f".{int(time.time())}.bak")
        try:
            _sh.copy2(str(CONFIG_PATH), str(bak))
        except Exception:
            pass

    # Clean up .bak files older than 7 days
    try:
        cutoff = time.time() - (7 * 86400)
        for f in CONFIG_PATH.parent.glob("*.bak"):
            try:
                if f.stat().st_mtime < cutoff:
                    f.unlink()
            except Exception:
                pass
    except Exception:
        pass


def _env_override_values() -> dict:
    """Current environment-variable overrides that load() merges into the config."""
    return {
        "email_pw":  os.environ.get("BACKUPSYS_EMAIL_PASSWORD", "").strip(),
        "webhook":   os.environ.get("BACKUPSYS_WEBHOOK_URL", "").strip(),
        "metered":   os.environ.get("BACKUPSYS_PAUSE_ON_METERED", "").strip() == "1",
        "key_dflt":  os.environ.get("BACKUPSYS_ENCRYPT_KEY_DEFAULT", "").strip(),
    }


def _without_env_overrides(cfg: dict) -> dict:
    """Return a copy of *cfg* safe to write to disk.

    load() merges secrets from environment variables (email password, per-watch
    encrypt keys, webhook URL) into the returned dict so they can stay out of
    config.json.  Any caller doing load() -> tweak -> save() would otherwise
    write those secrets to disk in plain text.  For every field whose value is
    exactly the env-supplied one, restore what is currently on disk (or the
    default).  A value the user deliberately typed (different from the env
    value) is saved normally.
    """
    ov = _env_override_values()
    wid_keys = {}
    for w in cfg.get("watches", []) or []:
        wid = w.get("id", "") if isinstance(w, dict) else ""
        k = os.environ.get(f"BACKUPSYS_ENCRYPT_KEY_{wid}", "").strip() if wid else ""
        if k:
            wid_keys[wid] = k
    if not (ov["email_pw"] or ov["webhook"] or ov["metered"] or ov["key_dflt"] or wid_keys):
        return cfg   # nothing overridden -> write exactly what we were given

    try:
        with open(CONFIG_PATH, encoding="utf-8-sig") as f:
            disk = json.load(f)
        if not isinstance(disk, dict):
            disk = {}
    except Exception:
        disk = {}

    out = copy.deepcopy(cfg)

    if ov["email_pw"] and isinstance(out.get("email_config"), dict) \
            and out["email_config"].get("password") == ov["email_pw"]:
        out["email_config"]["password"] = (
            (disk.get("email_config") or {}).get(
                "password", DEFAULT_CONFIG.get("email_config", {}).get("password", "")))
    if ov["webhook"] and out.get("webhook_url") == ov["webhook"]:
        out["webhook_url"] = disk.get("webhook_url", DEFAULT_CONFIG.get("webhook_url", ""))
    if ov["metered"] and out.get("pause_on_metered") is True:
        out["pause_on_metered"] = disk.get(
            "pause_on_metered", DEFAULT_CONFIG.get("pause_on_metered", False))

    disk_watches = {w.get("id"): w for w in (disk.get("watches") or []) if isinstance(w, dict)}
    for w in out.get("watches", []) or []:
        if not isinstance(w, dict):
            continue
        env_vals = {v for v in (wid_keys.get(w.get("id", "")), ov["key_dflt"]) if v}
        if env_vals and w.get("encrypt_key") in env_vals:
            w["encrypt_key"] = (disk_watches.get(w.get("id")) or {}).get("encrypt_key", "")
    return out


def save(cfg: dict):
    with _cache_lock:
        _config_cache["cfg"] = None  # invalidate cache on save
    import tempfile

    CONFIG_PATH.parent.mkdir(parents=True, exist_ok=True)

    with _save_lock:
        # ATOMIC SAVE: Prevent config corruption during crashes
        _atomic_json_write(CONFIG_PATH, _without_env_overrides(cfg),
                           CONFIG_PATH.parent, indent=2)
        # Auto-backup: keep rotating copies so a corrupted/deleted config
        # can be recovered without losing all watch settings.
        _auto_backup_config()


def update_config(mutate) -> dict:
    """Apply ``mutate(cfg)`` to a FRESH copy of the config and save it.

    The load, the change and the save happen under one lock, so a background
    thread (integrity worker, backup worker...) can record its own small
    result without writing back a stale copy of the whole config that it loaded
    before a slow operation - which silently reverted whatever the user saved
    in between.  Use this instead of ``load()`` ... ``save()`` whenever the
    code only wants to change a few fields.  Returns the saved config.
    ``mutate`` may return False to skip the save (nothing to change).
    """
    with _update_lock:
        cfg = load()
        if mutate(cfg) is False:
            return cfg
        save(cfg)
        return cfg


def update_watch_fields(watch_id: str, **fields) -> bool:
    """Set ``fields`` on one watch of the on-disk config (fresh read-modify-write).

    Returns False - and writes nothing - if the watch no longer exists (it was
    deleted while the caller was busy).
    """
    found = []

    def _apply(cfg):
        for w in cfg.get("watches", []):
            if w.get("id") == watch_id:
                w.update(fields)
                found.append(True)
                return True
        return False

    update_config(_apply)
    return bool(found)


def _snapshot_path(watch_id: str, dest_type: str = "") -> Path:
    """Return the snapshot file path for a given watch + destination type.

    Each destination gets its own snapshot so that SFTP and GDrive
    each independently track what they have backed up.  A watch that has never
    backed up to a particular destination will find no snapshot file and will
    therefore perform a full backup to that destination on the first run.

    Legacy single-snapshot files (no dest_type suffix) are still readable via
    load_snapshot() — they are migrated transparently on first write.
    """
    suffix = f"_{dest_type}" if dest_type else ""
    return SNAPSHOTS_DIR / f"{watch_id}{suffix}.json"


def save_snapshot(watch_id: str, snapshot: dict, dest_type: str = ""):
    """Save snapshot keyed by watch_id + dest_type (e.g. 'sftp', 'gdrive')."""
    try:
        SNAPSHOTS_DIR.mkdir(exist_ok=True)
        path = _snapshot_path(watch_id, dest_type)
        _atomic_json_write(path, snapshot, SNAPSHOTS_DIR)
    except Exception as e:
        logger.warning(f"⚠️ Failed to save snapshot for {watch_id} ({dest_type}): {e}")

def load_snapshot(watch_id: str, dest_type: str = "") -> dict:
    """Load snapshot for a specific destination.

    Falls back to the legacy unsuffixed file so existing installations keep
    working after the upgrade.  On the first successful backup the new
    per-destination file will be written and the legacy file is no longer used.
    """
    path = _snapshot_path(watch_id, dest_type)
    if path.exists():
        try:
            with open(path, encoding="utf-8") as f:
                return json.load(f)
        except Exception:
            pass
    # Fallback: legacy single-snapshot file (no dest_type suffix)
    if dest_type:
        legacy = SNAPSHOTS_DIR / f"{watch_id}.json"
        if legacy.exists():
            try:
                with open(legacy, encoding="utf-8") as f:
                    return json.load(f)
            except Exception:
                pass
    return {}

def delete_snapshot(watch_id: str, dest_type: str = ""):
    """Delete snapshot for a watch (and destination), forcing a full backup next run.

    If dest_type is empty, deletes ALL snapshot files for the watch (legacy +
    all per-destination variants) so a full backup runs to every destination.
    """
    try:
        if dest_type:
            # Delete only the specific destination snapshot
            p = _snapshot_path(watch_id, dest_type)
            if p.exists():
                p.unlink()
        else:
            # Delete every snapshot file that belongs to this watch_id
            SNAPSHOTS_DIR.mkdir(exist_ok=True)
            # "<id>.json" and "<id>_<dest>.json" only: a bare "<id>*" also matched
            # the files of any other watch whose id starts with this one, and an
            # id containing glob characters ([ ] ? *) matched unrelated files.
            import glob as _glob
            _eid = _glob.escape(watch_id)
            for p in (list(SNAPSHOTS_DIR.glob(f"{_eid}.json")) +
                      list(SNAPSHOTS_DIR.glob(f"{_eid}_*.json"))):
                try:
                    p.unlink()
                except Exception:
                    pass
    except Exception as e:
        logger.warning(f"⚠️ Failed to delete snapshot for {watch_id} ({dest_type}): {e}")

# ─── Watch CRUD ───────────────────────────────────────────────────────────────

def add_watch(cfg: dict, name: str, path: str, watch_type: str = "local",
              tags: Optional[list] = None, notes: str = "",
              exclude_patterns: Optional[list] = None,
              skip_path_check: bool = False,
              cloud_config: Optional[dict] = None,
              interval_min: int = 0,
              encrypt_key: Optional[str] = None,
              destination: Optional[str] = None) -> dict:
    """Add a new watch target with validation."""

    norm_path = _norm_path(path)

    # ─── VALIDATION SECTION ───────────────────────────────────────────────

    # 1. Check path is not empty
    if not path or not path.strip():
        raise ValueError("Path cannot be empty")

    # 2. Check for dangerous/system paths
    dangerous_paths = {
        # Windows
        r"C:\$Recycle.Bin",
        r"C:\System Volume Information",
        r"C:\ProgramData",
        r"C:\Program Files",
        r"C:\Program Files (x86)",
        r"C:\Windows",
        r"C:\PerfLogs",
        # Unix/Linux
        "/sys",
        "/proc",
        "/dev",
        "/etc",
        "/root",
        "/boot",
        "/var/log",
    }

    norm_lower = norm_path.lower() if os.name == "nt" else norm_path
    for dangerous in dangerous_paths:
        dangerous_norm = _norm_path(dangerous).lower() if os.name == "nt" else _norm_path(dangerous)
        _d = dangerous_norm.rstrip("/\\")
        if norm_lower == _d or norm_lower.startswith(_d + os.sep) or norm_lower.startswith(_d + "/"):
            raise ValueError(f"Cannot watch system/protected path: {path}")

    # 3. Check path exists
    try:
        p = Path(path)

        if not p.exists() and not skip_path_check:
            raise ValueError(f"Path does not exist: {path}")

        # Allow files and directories
        pass

        # 4. Try to access path with timeout (catch permission + network hang)
        try:
            import signal

            def _timeout_handler(signum, frame):
                raise TimeoutError("Path access timed out (possibly network share)")

            alarm_set = False
            if hasattr(signal, 'SIGALRM'):
                try:
                    signal.signal(signal.SIGALRM, _timeout_handler)
                    signal.alarm(3)
                    alarm_set = True
                except Exception:
                    pass  # signal only works on main thread; skip timeout in threaded Flask

            try:
                if p.is_dir():
                    list(p.iterdir())
                else:
                    p.stat()  # just verify file is accessible
            finally:
                if alarm_set and hasattr(signal, 'SIGALRM'):
                    signal.alarm(0)

        except TimeoutError as e:
            raise ValueError(str(e))
        except PermissionError:
            raise ValueError(f"Permission denied: cannot access {path}")
        except OSError as e:
            raise ValueError(f"Cannot access path: {e}")

    except ValueError:
        raise
    except Exception as e:
        raise ValueError(f"Invalid path: {e}")

    # ─── DUPLICATE CHECK ────────────────────────────────────────────────────

    new_dest_norm = _norm_path(destination) if destination else ""
    for w in cfg["watches"]:
        w_norm = _norm_path(w["path"])
        if w_norm == norm_path:
            w_dest_norm = _norm_path(w.get("destination", "")) if w.get("destination") else ""
            if w_dest_norm == new_dest_norm:
                raise ValueError(f"Path already watched: {path}")

        # Warn about overlapping watches
        if (norm_path.lower().startswith(w_norm.lower() + os.sep) if os.name == "nt"
                else norm_path.startswith(w_norm + os.sep)):
            logger.warning(f"⚠️  Watch '{path}' overlaps with existing watch '{w['path']}' — files may be backed up twice")
        elif (w_norm.lower().startswith(norm_path.lower() + os.sep) if os.name == "nt"
              else w_norm.startswith(norm_path + os.sep)):
            logger.warning(f"⚠️  Existing watch '{w['path']}' overlaps with new watch '{path}' — files may be backed up twice")

    # ─── CREATE WATCH ───────────────────────────────────────────────────────

    # Never reuse an existing id: two watches sharing one id would share their
    # snapshots, pending queue and history rows (and removing one deletes both
    # snapshot files).
    _taken_ids = {w.get("id") for w in cfg.get("watches", [])}
    while True:
        wid = "w_" + "".join(random.choices(string.ascii_lowercase + string.digits, k=6))
        if wid not in _taken_ids:
            break

    watch: dict = {}
    for k, v in WATCH_TEMPLATE.items():
        watch[k] = copy.deepcopy(v)

    watch.update({
        "id":               wid,
        "name":             name,
        "path":             path,
        "type":             watch_type,
        "tags":             list(tags) if tags else [],
        "notes":            notes or "",
        # copy: sharing cfg["default_exclude_patterns"] meant editing one watch's
        # exclusions silently edited the global defaults (and every watch made after)
        "exclude_patterns": list(exclude_patterns) if exclude_patterns else list(cfg.get("default_exclude_patterns", [])),
        "cloud_config":     cloud_config or {},
        "interval_min":     max(0, int(interval_min)),
        "encrypt_key":      encrypt_key.strip() if encrypt_key else "",
        "destination":      destination.strip() if destination else "",
    })

    cfg["watches"].append(watch)
    save(cfg)
    return watch


def remove_watch(cfg: dict, watch_id: str) -> bool:
    before = len(cfg["watches"])
    cfg["watches"] = [w for w in cfg["watches"] if w["id"] != watch_id]
    save(cfg)
    removed = len(cfg["watches"]) < before
    if removed:
        # Remove the legacy <id>.json AND every per-destination <id>_<dest>.json;
        # only the legacy file used to be deleted, leaving orphaned snapshots.
        try:
            if SNAPSHOTS_DIR.exists():
                import glob as _glob
                _eid = _glob.escape(watch_id)
                for snap in list(SNAPSHOTS_DIR.glob(f"{_eid}.json")) + \
                            list(SNAPSHOTS_DIR.glob(f"{_eid}_*.json")):
                    try:
                        snap.unlink()
                    except Exception:
                        pass
        except Exception:
            pass
    return removed


def get_watch(cfg: dict, watch_id: str) -> Optional[dict]:
    return next((w for w in cfg["watches"] if w["id"] == watch_id), None)


def get_watch_by_path(cfg: dict, path: str) -> Optional[dict]:
    """Look up a watch by normalized path."""
    norm = _norm_path(path)
    for w in cfg["watches"]:
        if _norm_path(w["path"]) == norm:
            return w
    return None


def get_all_watch_ids(cfg: dict) -> List[str]:
    return [w["id"] for w in cfg.get("watches", [])]


def update_watch_snapshot(cfg: dict, watch_id: str, snapshot: dict, ts: str,
                          size_bytes: int = 0, dest_type: str = ""):
    # Snapshot payload is stored outside the config file.
    save_snapshot(watch_id, snapshot, dest_type)

    # Persist the per-watch stats (last_backup, backup_count, size) via a FRESH
    # read-modify-write instead of saving back the whole `cfg` object passed in.
    #
    # Backups are serialized one-at-a-time, but a queued BackupWorker keeps the
    # `cfg` reference it was constructed with — a snapshot that can predate a
    # sibling watch's backup_count increment reaching disk.  Saving that stale
    # object back would silently reset the sibling's count to 0 (symptom: a watch
    # showing "0 backups" even after several successful runs).  Loading the config
    # fresh here always reflects every prior watch's committed increment, so the
    # increment can never clobber another watch's count.
    try:
        with _update_lock:          # load -> change -> save must not interleave
            disk_cfg = load()
            found = False
            new_count = None
            for w in disk_cfg.get("watches", []):
                if w["id"] == watch_id:
                    w["last_snapshot"]    = None   # no longer stored in config
                    w["last_backup"]      = ts
                    w["backup_count"]     = int(w.get("backup_count", 0) or 0) + 1
                    w["last_backup_size"] = size_bytes
                    new_count = w["backup_count"]
                    found = True
            if found:
                save(disk_cfg)
        if found:
            # Mirror the authoritative values back into the caller's in-memory
            # cfg so any code that keeps using it stays consistent.
            for w in cfg.get("watches", []):
                if w["id"] == watch_id:
                    w["last_snapshot"]    = None
                    w["last_backup"]      = ts
                    w["backup_count"]     = new_count
                    w["last_backup_size"] = size_bytes
            return
    except Exception:
        pass  # fall through to the legacy in-place save below

    # Fallback (fresh load failed, or the watch is not yet persisted to disk):
    # update the caller's cfg in place and save it, as before.
    for w in cfg["watches"]:
        if w["id"] == watch_id:
            w["last_snapshot"]    = None
            w["last_backup"]      = ts
            w["backup_count"]     = int(w.get("backup_count", 0) or 0) + 1
            w["last_backup_size"] = size_bytes
    save(cfg)


def pause_watch(cfg: dict, watch_id: str, paused: bool):
    for w in cfg["watches"]:
        if w["id"] == watch_id:
            w["paused"] = paused
    save(cfg)


def update_watch_meta(
    cfg: dict,
    watch_id: str,
    name:              Optional[str]  = None,
    tags:              Optional[list] = None,
    notes:             Optional[str]  = None,
    exclude_patterns:  Optional[list] = None,
    skip_auto_backup:  Optional[bool] = None,
    reset_snapshot:    Optional[bool] = None,
    color:             Optional[str]  = None,
    interval_min:      Optional[int]  = None,
    active:            Optional[bool] = None,
    compression:       Optional[bool] = None,   # ← added
    encrypt_key:       Optional[str]  = None,   # ← added: Fernet key or "" to disable
    sync_mode:         Optional[bool] = None,   # ← added: mirror/sync mode
    destination:       Optional[str]  = None,   # ← per-watch destination override
    schedule_times:    Optional[list] = None,   # ← per-watch time-of-day schedule e.g. ["01:00"]
    source_type:       Optional[str]  = None,   # ← "local" | "sftp" | "ftp"
    source_sftp_cfg:   Optional[dict] = None,   # ← SFTP source credentials
    source_ftp_cfg:    Optional[dict] = None,   # ← FTP source credentials
    max_file_size_mb:  Optional[int]  = None,   # ← max individual file size filter (0 = unlimited)
    max_backup_bytes:  Optional[int]  = None,   # ← max total backup size in bytes (0 = unlimited)
    pre_backup_cmd:    Optional[str]  = None,   # ← shell command to run before backup
    post_backup_cmd:   Optional[str]  = None,   # ← shell command to run after backup
    sftp_cfg:          Optional[dict] = None,   # ← SFTP source credentials (read by BackupWorker)
    ftp_cfg:           Optional[dict] = None,   # ← FTP source credentials  (read by BackupWorker)
):
    """Update watch metadata and optionally reset snapshot for full re-backup."""
    for w in cfg["watches"]:
        if w["id"] == watch_id:
            if name             is not None: w["name"]             = name
            if tags             is not None: w["tags"]             = list(tags)
            if notes            is not None: w["notes"]            = notes
            if exclude_patterns is not None: w["exclude_patterns"] = list(exclude_patterns)
            if skip_auto_backup is not None: w["skip_auto_backup"] = bool(skip_auto_backup)
            if color            is not None: w["color"]            = color[:7]  # max #rrggbb
            if interval_min     is not None: w["interval_min"]     = max(0, int(interval_min))
            if active           is not None: w["active"]           = bool(active)
            if compression      is not None: w["compression"]      = compression            # ← updated to store int
            if encrypt_key      is not None: w["encrypt_key"]      = encrypt_key.strip()     # ← persist key edits/clears from the UI
            if sync_mode        is not None: w["sync_mode"]        = bool(sync_mode)              # ← added
            if destination      is not None: w["destination"]      = destination.strip()           # ← per-watch destination
            if schedule_times   is not None:                                                       # ← per-watch schedule
                def _nsched(e):
                    if isinstance(e, str) and len(e.strip()) == 5:
                        return {"time": e.strip(), "days": 127}
                    if isinstance(e, dict):
                        t = e.get("time", "")
                        if isinstance(t, str) and len(t) == 5:
                            try:
                                _d = int(e.get("days", 127))
                            except (TypeError, ValueError):
                                _d = 127
                            return {"time": t, "days": _d}
                    return None
                w["schedule_times"] = [n for n in (_nsched(s) for s in schedule_times) if n is not None]
            if source_type     is not None: w["source_type"]     = source_type.strip()
            if source_sftp_cfg is not None: w["source_sftp_cfg"] = dict(source_sftp_cfg)
            if source_ftp_cfg  is not None: w["source_ftp_cfg"]  = dict(source_ftp_cfg)
            if max_file_size_mb  is not None: w["max_file_size_mb"]  = max(0, int(max_file_size_mb))
            if max_backup_bytes  is not None: w["max_backup_bytes"]  = max(0, int(max_backup_bytes))
            if pre_backup_cmd    is not None: w["pre_backup_cmd"]    = pre_backup_cmd.strip()
            if post_backup_cmd   is not None: w["post_backup_cmd"]   = post_backup_cmd.strip()
            if sftp_cfg          is not None: w["sftp_cfg"]          = dict(sftp_cfg)
            if ftp_cfg           is not None: w["ftp_cfg"]           = dict(ftp_cfg)
            if reset_snapshot   is not None and reset_snapshot:
                w["last_snapshot"] = None
    save(cfg)


def update_watch_path(cfg: dict, watch_id: str, new_path: str):
    for w in cfg["watches"]:
        if w["id"] == watch_id:
            w["path"]          = new_path
            w["last_snapshot"] = None
    save(cfg)


def clone_watch(cfg: dict, watch_id: str, new_name: str, new_path: str) -> Optional[dict]:
    src = get_watch(cfg, watch_id)
    if not src:
        return None
    new_watch = add_watch(
        cfg, new_name, new_path, src["type"],
        list(src.get("tags", [])),
        src.get("notes", ""),
        list(src.get("exclude_patterns", [])),
        interval_min=src.get("interval_min", 0),
        encrypt_key=src.get("encrypt_key", ""),   # BUG FIX: carry over encryption key
    )
    # Preserve ALL per-watch settings from source
    if new_watch:
        update_watch_meta(
            cfg, new_watch["id"],
            skip_auto_backup=src.get("skip_auto_backup", False),
            active=src.get("active", True),
            compression=src.get("compression", False),
            color=src.get("color", ""),
            encrypt_key=src.get("encrypt_key", ""),  # BUG FIX: persist in config too
            sync_mode=src.get("sync_mode", False),
            schedule_times=src.get("schedule_times", []),
            destination=src.get("destination", "") or None,
            max_file_size_mb=src.get("max_file_size_mb", 0),
            max_backup_bytes=src.get("max_backup_bytes", 0),
            pre_backup_cmd=src.get("pre_backup_cmd", ""),
            post_backup_cmd=src.get("post_backup_cmd", ""),
            sftp_cfg=src.get("sftp_cfg") or None,
            ftp_cfg=src.get("ftp_cfg") or None,
        )
        for _k in ("destination", "smb_audit_cfg"):
            if src.get(_k):
                new_watch[_k] = copy.deepcopy(src[_k])
        new_watch["skip_auto_backup"] = src.get("skip_auto_backup", False)
        new_watch["compression"]      = src.get("compression", False)
        new_watch["color"]            = src.get("color", "")
        new_watch["encrypt_key"]      = src.get("encrypt_key", "")  # BUG FIX: return dict too
        new_watch["sync_mode"]        = src.get("sync_mode", False)
        new_watch["schedule_times"]   = list(src.get("schedule_times", []))
    return new_watch


def reorder_watches(cfg: dict, ordered_ids: list):
    """Reorder watches to match the given list of IDs."""
    id_map = {w["id"]: w for w in cfg["watches"]}
    reordered = [id_map[wid] for wid in ordered_ids if wid in id_map]
    # Append any watches not in the list (safety net)
    included = set(ordered_ids)
    for w in cfg["watches"]:
        if w["id"] not in included:
            reordered.append(w)
    cfg["watches"] = reordered
    save(cfg)


# ─── Settings validation ──────────────────────────────────────────────────────

def validate_destination(path: str) -> dict:
    if not path or not path.strip():
        return {"ok": False, "error": "Path cannot be empty"}

    for ch in ("\x00",):
        if ch in path:
            return {"ok": False, "error": "Path contains illegal characters"}

    try:
        p = Path(path)
        p.mkdir(parents=True, exist_ok=True)
        test_file = p / ".backupsys_write_test"
        test_file.touch()
        test_file.unlink()
        return {"ok": True}

    except PermissionError:
        return {"ok": False, "error": f"Permission denied: cannot write to '{path}'"}
    except OSError as e:
        return {"ok": False, "error": f"OS error: {e}"}
    except Exception as e:
        return {"ok": False, "error": str(e)}


# ─── Auto Config Backup ───────────────────────────────────────────────────────
# BackupSys rotates up to CONFIG_BACKUP_KEEP numbered copies of config.json
# every time save() succeeds.  The newest snapshot is kept as config.backup.1.json.
#
# Files written:  config.backup.1.json  (most recent)
#                 config.backup.2.json
#                 …
#                 config.backup.5.json  (oldest)

CONFIG_BACKUP_KEEP = 5   # number of rotating backups to keep


def _auto_backup_config():
    """
    Rotate config backups: 1 = newest … CONFIG_BACKUP_KEEP = oldest.
    Called automatically from save() after every successful write.
    Safe to call even if the config file does not exist yet.
    """
    try:
        if not CONFIG_PATH.exists():
            return
        parent = CONFIG_PATH.parent

        # Shift existing backups: .5 → deleted, .4 → .5, …, .1 → .2
        for n in range(CONFIG_BACKUP_KEEP, 0, -1):
            src = parent / f"config.backup.{n}.json"
            dst = parent / f"config.backup.{n + 1}.json"
            if src.exists():
                if n == CONFIG_BACKUP_KEEP:
                    try:
                        src.unlink()   # drop the oldest slot
                    except Exception:
                        pass
                else:
                    try:
                        import shutil as _sh
                        _sh.copy2(str(src), str(dst))
                    except Exception:
                        pass

        # Copy current config.json → config.backup.1.json
        dest_bak = parent / "config.backup.1.json"
        import shutil as _sh
        _sh.copy2(str(CONFIG_PATH), str(dest_bak))
        logger.debug("🗄  Config auto-backup written: config.backup.1.json")

    except Exception as exc:
        logger.warning(f"⚠️  Failed to write config auto-backup: {exc}")


def list_config_backups() -> list:
    """
    Return a list of available config backups sorted from newest to oldest.
    Each entry is a dict:
        { "n": int, "path": str, "mtime": float, "mtime_iso": str, "size": int }
    """
    parent = CONFIG_PATH.parent
    results = []
    for n in range(1, CONFIG_BACKUP_KEEP + 1):
        p = parent / f"config.backup.{n}.json"
        if p.exists():
            try:
                st = p.stat()
                from datetime import datetime as _dt
                results.append({
                    "n":        n,
                    "path":     str(p),
                    "mtime":    st.st_mtime,
                    "mtime_iso": _dt.fromtimestamp(st.st_mtime).isoformat(),
                    "size":     st.st_size,
                })
            except Exception:
                pass
    return results