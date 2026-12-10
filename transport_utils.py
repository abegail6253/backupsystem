"""
transport_utils.py — Remote destination upload helpers for BackupSys.

Provides upload_to_sftp(), upload_to_ftp(), upload_to_https().
Each function accepts a local_dir path and a destination-specific config dict,
and returns { ok: bool, uploaded: int, path: str, error: str }.

Integration — add to backup_engine.py run_backup() after the cloud block:

    from transport_utils import (
        upload_to_sftp, upload_to_ftp, upload_to_https
    )

    # ── SFTP / FTP / HTTPS upload (dest_type from global config) ─────
    dest_type = cfg.get("dest_type", "local") if cfg else storage_type
    if dest_type == "sftp" and cfg.get("dest_sftp"):
        upload_result = upload_to_sftp(str(backup_dir), cfg["dest_sftp"])
    elif dest_type == "ftp" and cfg.get("dest_ftp"):
        upload_result = upload_to_ftp(str(backup_dir), cfg["dest_ftp"])
    elif dest_type == "https" and cfg.get("dest_https"):
        upload_result = upload_to_https(str(backup_dir), cfg["dest_https"])

Config shapes expected (mirrors config.json):

    dest_sftp:  { host, port(=22), username, password, key_path, remote_path }
    dest_ftp:   { host, port(=21), username, password, remote_path, use_tls(=true) }
    dest_https: { url, token, headers, verify_ssl(=true) }
"""

import os
import logging
import subprocess
import time
from pathlib import Path
from typing import Optional
import base64
import hashlib
import io
import operator
import threading

# Suppress console-window pop-ups on Windows for every subprocess call.
_NO_WINDOW = {"creationflags": 0x08000000} if os.name == "nt" else {}

logger = logging.getLogger(__name__)

# ── OS-generated junk files ───────────────────────────────────────────────────
# Files the OS creates automatically (Explorer thumbnail caches, folder-view
# settings, macOS Finder metadata).  They carry no user data.  Previously these
# were mirrored to remote/cloud destinations even though the filesystem sync
# path leaves them out — producing an inconsistent file count between a watch's
# destinations (e.g. Drive showed "5 uploaded" while the SMB dest held 4).
# Skip them on every upload so all destinations agree.
# NOTE: kept in sync with the identical helper in backup_engine.py (used by the
# gdrive uploader, which lives there and must not depend on this optional import).
_OS_JUNK_EXACT = {
    "thumbs.db", "ehthumbs.db", "ehthumbs_vista.db",
    "desktop.ini", ".ds_store", "icon\r",
}

def is_os_junk(name: str) -> bool:
    """True if *name* is an OS-generated junk file that should never be uploaded."""
    n = name.lower()
    if n in _OS_JUNK_EXACT:
        return True
    if n.startswith("thumbcache_") and n.endswith(".db"):
        return True
    if n.startswith("._"):   # macOS AppleDouble resource forks
        return True
    return False

# ── Upload retry / exponential backoff ────────────────────────────────────────

import random as _random

def _retry_with_backoff(fn, *, max_retries: int = 3, base_delay: float = 2.0,
                        max_delay: float = 60.0, label: str = "upload") -> object:
    """
    Call *fn()* up to *max_retries* additional times (i.e. 1 + max_retries total
    attempts) using exponential backoff with full jitter on each retry.

    Jitter formula:  sleep = uniform(0, min(base_delay * 2**attempt, max_delay))

    Raises the last exception if every attempt fails.
    Returns the return value of the first successful call.
    """
    last_exc: Exception = RuntimeError("unreachable")
    for attempt in range(max_retries + 1):
        try:
            return fn()
        except Exception as exc:
            last_exc = exc
            if attempt < max_retries:
                cap   = min(base_delay * (2 ** attempt), max_delay)
                delay = _random.uniform(0, cap)
                logger.warning(
                    f"[retry] {label}: attempt {attempt + 1}/{max_retries} failed "
                    f"({exc.__class__.__name__}: {exc}) — retrying in {delay:.1f}s"
                )
                time.sleep(delay)
    raise last_exc

# ── Optional keyring-backed credential store ──────────────────────────────────
# If credential_store.py is present, passwords are read from the OS keyring
# first (falling back to the value in config.json if the keyring has nothing).
try:
    from credential_store import (
        get_sftp_password as _cred_sftp,
        get_ftp_password  as _cred_ftp,
    )
    _CRED_STORE = True
except ImportError:
    _CRED_STORE = False


# ─── SFTP ─────────────────────────────────────────────────────────────────────

def _pin_known_key_types(transport, known_hosts, host_id) -> None:
    """Offer only the host-key types already stored for *host_id*.

    The stored-key comparison looks the key up BY TYPE.  A server (or a
    man-in-the-middle) that presented a different type than the one on file
    found no stored key to compare against and was accepted without any
    check.  Restricting negotiation to the stored types closes that gap.
    """
    try:
        stored = known_hosts.lookup(host_id)
        if not stored:
            return
        allowed = set(stored.keys())
        if "ssh-rsa" in allowed:
            # paramiko names an RSA host key "ssh-rsa" but negotiates it as
            # rsa-sha2-256 / rsa-sha2-512 - without this the pin was a no-op
            # for RSA hosts.
            allowed |= {"rsa-sha2-256", "rsa-sha2-512"}
        sec = transport.get_security_options()
        types = [t for t in sec.key_types if t in allowed]
        if types:
            sec.key_types = types
    except Exception:
        logger.debug("[sftp] could not pin host-key types for %s", host_id, exc_info=True)


# ── SFTP host-key verification (one implementation for every SFTP code path) ──
#
# upload_to_sftp, test_sftp_connection, download_from_sftp and the free-space
# pre-flight all go through _connect_verified().  Earlier each path carried its
# own copy of the check, the copies drifted apart, and two of them (download,
# pre-flight) never verified the server at all.

_KNOWN_HOSTS_LOCK = threading.Lock()
_TMP_PREFIX = ".backupsys-"          # same prefix config_manager uses for temp files


def _known_hosts_file() -> Path:
    return Path.home() / ".backupsys_known_hosts"


def sftp_host_id(host: str, port: int) -> str:
    """Name a host is stored under in the known-hosts file (OpenSSH style)."""
    return f"[{host}]:{port}" if int(port) != 22 else host


def verify_host_key(presented_type: str, presented_key, stored_keys,
                    equal=operator.eq) -> str:
    """Decide whether a presented host key is acceptable.  Pure: no paramiko.

    *stored_keys* maps key type -> key for everything on file for this host
    (empty / None when the host has never been seen).  Returns:

      "new"       nothing on file for this host (trust-on-first-use applies)
      "ok"        a key of the SAME type is on file and it is identical
      "mismatch"  anything else - including a key of a type that is NOT on
                  file.  Once a host has any stored key, a presented key of a
                  different type is a mismatch, never a "new host": treating
                  it as new let a man-in-the-middle pick an unpinned key type.
    """
    if not stored_keys:
        return "new"
    stored = stored_keys.get(presented_type)
    if stored is None:
        return "mismatch"
    try:
        return "ok" if equal(stored, presented_key) else "mismatch"
    except Exception:
        return "mismatch"


def _fingerprint(key) -> str:
    """OpenSSH-style 'SHA256:...' fingerprint of a paramiko key ('' if unknown)."""
    try:
        digest = hashlib.sha256(key.asbytes()).digest()
        return "SHA256:" + base64.b64encode(digest).decode("ascii").rstrip("=")
    except Exception:
        return ""


def first_use_allowed(fingerprint: str, sftp_config: Optional[dict]) -> tuple:
    """Policy for a host with nothing on file.  Pure.  Returns (allowed, reason).

    * ``host_key_fingerprint`` in the SFTP config pins the expected
      fingerprint ("SHA256:..." as printed by ``ssh-keygen -lf``): the first
      connection must present exactly that key.
    * ``strict_host_key`` true refuses trust-on-first-use altogether (the key
      must already be in the known-hosts file).
    * otherwise trust-on-first-use, as before.
    """
    cfg = sftp_config or {}
    pinned = str(cfg.get("host_key_fingerprint") or "").strip()
    if pinned:
        norm = lambda s: s.removeprefix("SHA256:").rstrip("=")
        if fingerprint and norm(pinned) == norm(fingerprint):
            return True, ""
        return False, (f"the server's key fingerprint ({fingerprint or 'unknown'}) "
                       f"does not match the host_key_fingerprint in the SFTP settings")
    if cfg.get("strict_host_key"):
        return False, ("this host is not in the known-hosts file and strict host-key "
                       "checking is on (add its key, or set host_key_fingerprint)")
    return True, ""


def _stored_keys_for(known_hosts, host_id: str) -> dict:
    stored = known_hosts.lookup(host_id)
    if not stored:
        return {}
    return {t: stored.get(t) for t in stored.keys()}


def _load_known_hosts(paramiko, path: Path):
    """Load the known-hosts file.  A missing file is an empty store; an
    unreadable one raises OSError.

    Fail closed: the old code ignored a load error, saw an empty store, treated
    every host as new, trusted whatever key was presented and then overwrote
    the file with that single entry - so a locked or damaged file silently
    disabled man-in-the-middle protection for every host.
    """
    kh = paramiko.HostKeys()
    try:
        kh.load(str(path))
    except FileNotFoundError:
        pass
    return kh


def _save_known_hosts(known_hosts, path: Path) -> None:
    """Persist the store atomically (temp file + os.replace)."""
    import tempfile
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=_TMP_PREFIX, suffix=".tmp")
    os.close(fd)
    try:
        known_hosts.save(tmp)
        if os.path.getsize(tmp) == 0:
            return          # nothing was written; never replace the store with an empty file
        try:                # persist the contents before the rename (power loss)
            _fd = os.open(tmp, os.O_RDWR)
            try:
                os.fsync(_fd)
            finally:
                os.close(_fd)
        except OSError:
            pass
        os.replace(tmp, str(path))
    finally:
        try:
            if os.path.exists(tmp):
                os.remove(tmp)
        except OSError:
            pass


def _connect_verified(paramiko, host: str, port: int, sftp_config: Optional[dict] = None,
                      window_size: Optional[int] = None, packet_size: Optional[int] = None):
    """Open an SSH transport whose host key has been verified.  No credentials
    are sent before this returns.

    Returns ``(transport, "")`` on success or ``(None, reason)`` when the
    server must not be trusted.  Network / SSH errors propagate, so callers'
    existing ``except`` clauses still apply.  The returned transport is open;
    the caller closes it.
    """
    path = _known_hosts_file()
    try:
        known_hosts = _load_known_hosts(paramiko, path)
    except Exception as e:
        return None, (f"cannot read the SFTP known-hosts file {path} ({e}); refusing to "
                      f"connect because the server's identity cannot be verified")

    host_id = sftp_host_id(host, port)
    transport = paramiko.Transport((host, port))
    try:
        if window_size:
            transport.default_window_size = window_size
        if packet_size:
            transport.default_max_packet_size = packet_size
        _pin_known_key_types(transport, known_hosts, host_id)
        transport.connect()          # key exchange only - authentication follows

        key = transport.get_remote_server_key()
        key_type = key.get_name()
        verdict = verify_host_key(key_type, key, _stored_keys_for(known_hosts, host_id))

        if verdict == "new":
            fp = _fingerprint(key)
            allowed, why = first_use_allowed(fp, sftp_config)
            if not allowed:
                raise _HostKeyRejected(f"SFTP host key for {host}:{port} was not accepted: {why}.")
            # Re-read under a lock: another watch may have just stored this
            # host, in which case ITS key is the one to compare against.
            with _KNOWN_HOSTS_LOCK:
                fresh = _load_known_hosts(paramiko, path)
                verdict = verify_host_key(key_type, key, _stored_keys_for(fresh, host_id))
                if verdict == "new":
                    fresh.add(host_id, key_type, key)
                    try:
                        _save_known_hosts(fresh, path)
                    except Exception as e:
                        logger.warning("[sftp] could not save host key for %s: %s", host_id, e)
                    logger.warning("[sftp] trusting new host key for %s on first use: %s %s",
                                   host_id, key_type, fp or "(fingerprint unavailable)")
                    verdict = "ok"

        if verdict != "ok":
            raise _HostKeyRejected(
                f"SFTP host key mismatch for {host}:{port} - the server's key "
                "does not match the one on file, which may indicate a "
                "man-in-the-middle attack. If the server was legitimately "
                f"reinstalled, delete its entry from {path} and reconnect.")
        return transport, ""
    except _HostKeyRejected as e:
        try:
            transport.close()
        except Exception:
            pass
        return None, str(e)
    except BaseException:
        try:
            transport.close()
        except Exception:
            pass
        raise


class _HostKeyRejected(Exception):
    pass


def upload_to_sftp(local_dir: str, sftp_config: dict, progress_cb=None, verify=False,
                   max_retries: int = 3) -> dict:
    """
    Upload a backup folder to an SFTP server using Paramiko.

    Recreates the full subdirectory tree under remote_path/<backup_folder_name>/.
    Supports both password auth and private-key auth.

    progress_cb(bytes_done, total_bytes, filename) — optional, called per chunk.
    verify — optional, if True, verify uploaded files by comparing MD5 of first 8192 bytes.
    """
    host       = sftp_config.get("host", "").strip()
    port       = int(sftp_config.get("port", 22))
    # Accept both "username" (transport_utils convention) and "user" (desktop_app convention)
    username   = (sftp_config.get("username") or sftp_config.get("user", "")).strip()
    # Accept both "password" and "pass"
    password   = _cred_sftp(sftp_config) if _CRED_STORE else (sftp_config.get("password") or sftp_config.get("pass", ""))
    # Accept both "key_path" and "keyfile"
    key_path   = (sftp_config.get("key_path") or sftp_config.get("keyfile", "")).strip()
    key_pass   = sftp_config.get("key_passphrase") or sftp_config.get("key_pass", "")
    # Accept both "remote_path" and "path"
    remote_base = (sftp_config.get("remote_path") or sftp_config.get("path", "/backups")).rstrip("/")

    if not host:
        return {"ok": False, "error": "SFTP host not configured"}
    if not username:
        return {"ok": False, "error": "SFTP username not configured"}

    # Validate the config first so a misconfigured watch gets the specific
    # error even on machines where paramiko is missing.
    try:
        import paramiko
    except ImportError:
        return {"ok": False, "error": "paramiko not installed — run: pip install paramiko"}

    transport = None
    sftp      = None

    # Larger SSH window/packet sizes drastically improve throughput for big files:
    # default window=2MB, packet=32KB → we use window=33MB, packet=32KB.
    # This matches OpenSSH client behaviour and avoids the "slow SFTP" problem.
    _WIN_SIZE = 33 * 1024 * 1024   # 33 MB window
    _PKT_SIZE = 32 * 1024           # 32 KB max packet (SSH spec limit)

    try:
        # Host-key verification (trust-on-first-use, pinned afterwards) -
        # see _connect_verified().  No credential is sent before it passes.
        transport, _hk_err = _connect_verified(
            paramiko, host, port, sftp_config,
            window_size=_WIN_SIZE, packet_size=_PKT_SIZE)
        if transport is None:
            return {"ok": False, "error": _hk_err}

        # Key-based auth
        if key_path and Path(key_path).exists():
            pkey = None
            _needs_passphrase = False
            for key_cls in (paramiko.RSAKey, paramiko.Ed25519Key, paramiko.ECDSAKey):
                try:
                    pkey = key_cls.from_private_key_file(key_path, password=key_pass or None)
                    break
                except paramiko.ssh_exception.PasswordRequiredException:
                    _needs_passphrase = True
                    break
                except paramiko.SSHException:
                    continue
            if pkey is None:
                if _needs_passphrase:
                    return {"ok": False, "error": f"Private key is passphrase-protected — set key_passphrase in your SFTP config: {key_path}"}
                return {"ok": False, "error": f"Could not load private key (unsupported format or wrong passphrase): {key_path}"}
            transport.auth_publickey(username, pkey)
        else:
            # Password auth
            if not password:
                return {"ok": False, "error": "SFTP password (or key_path) not configured"}
            transport.auth_password(username, password)

        if not transport.is_authenticated():
            return {"ok": False, "error": "SFTP authentication failed"}

        sftp     = paramiko.SFTPClient.from_transport(transport)
        ld       = Path(local_dir)
        uploaded = 0

        # Internal backup metadata — never upload to remote destinations
        _SKIP = {"MANIFEST.json", "BACKUP.sha256"}

        def _mkdir_p(remote_dir: str):
            """Recursively create remote directories, ignoring existing ones."""
            parts = remote_dir.replace("\\", "/").split("/")
            current = ""
            for part in parts:
                if not part:
                    current = "/"
                    continue
                current = (current.rstrip("/") + "/" + part) if current else part
                try:
                    sftp.stat(current)
                except FileNotFoundError:
                    try:
                        sftp.mkdir(current)
                    except Exception:
                        pass  # may already exist due to race or permission; continue

        # Pre-compute total bytes for accurate progress reporting
        _all_files   = [fp for fp in ld.rglob("*") if fp.is_file() and fp.name not in _SKIP and not is_os_junk(fp.name)]
        _total_bytes = sum(fp.stat().st_size for fp in _all_files)
        _bytes_done  = 0
        _SFTP_CHUNK  = 256 * 1024   # 256 KB — balances round-trips vs. memory

        for fp in _all_files:
            rel         = fp.relative_to(ld)
            remote_file = f"{remote_base}/{ld.name}/{str(rel).replace(os.sep, '/')}"
            remote_dir  = str(Path(remote_file).parent).replace("\\", "/")
            _mkdir_p(remote_dir)
            _file_base = _bytes_done
            try:
                def _do_upload_sftp():
                    nonlocal _bytes_done
                    # A retry re-sends the file from byte 0: forget what the
                    # failed attempt already counted, or progress overshoots.
                    _bytes_done = _file_base
                    with open(str(fp), "rb") as fh:
                        if progress_cb:
                            f_handle = sftp.open(remote_file, "wb")
                            try:
                                while True:
                                    chunk = fh.read(_SFTP_CHUNK)
                                    if not chunk:
                                        break
                                    f_handle.write(chunk)
                                    _bytes_done += len(chunk)
                                    try:
                                        progress_cb(_bytes_done, _total_bytes, fp.name)
                                    except Exception:
                                        pass
                            finally:
                                f_handle.close()
                            # putfo() confirms the remote size; this write loop
                            # did not, so a silently truncated upload counted
                            # as success.  Raising lets the retry re-send it.
                            # (Only when the server reports a size: some omit
                            # st_size, and that must not fail every upload.)
                            try:
                                _rsize = sftp.stat(remote_file).st_size
                            except Exception:
                                _rsize = None
                            if isinstance(_rsize, int) and _rsize != fp.stat().st_size:
                                raise IOError(
                                    f"size mismatch after upload: remote {_rsize} "
                                    f"!= local {fp.stat().st_size}")
                        else:
                            sftp.putfo(fh, remote_file, file_size=fp.stat().st_size)
                _retry_with_backoff(
                    _do_upload_sftp,
                    max_retries=max_retries,
                    label=f"sftp:{rel}",
                )
                if not progress_cb:
                    _bytes_done += fp.stat().st_size
                uploaded += 1
            except Exception as e:
                _bytes_done = _file_base   # failed file: drop its partial count
                logger.warning(f"[sftp] Failed to upload {rel}: {e}")

        logger.info(f"[sftp] Uploaded {uploaded} file(s) to {host}:{remote_base}/{ld.name}")

        # ── Post-upload verification: remote file count must match local ──────
        result = {"ok": True, "uploaded": uploaded, "path": f"{remote_base}/{ld.name}"}
        _expected = len(_all_files)
        if _expected > 0 and uploaded == 0:
            # Total failure — every file errored. Reporting ok=True here would
            # mask complete data loss as success, so fail explicitly.
            result["ok"] = False
            result["error"] = (
                f"All {_expected} file(s) failed to upload to {host} "
                f"— check the log for per-file errors"
            )
        elif _expected > 0 and uploaded != _expected:
            _missing = _expected - uploaded
            logger.warning(
                f"[sftp] Verification warning: expected {_expected} file(s), "
                f"only {uploaded} confirmed uploaded ({_missing} may have failed silently)"
            )
            result["warning"] = f"{_missing} file(s) may not have uploaded correctly " \
                               f"({uploaded}/{_expected} confirmed)"

        if verify:
            warnings = []
            for fp in _all_files:
                rel = fp.relative_to(ld)
                remote_file = f"{remote_base}/{ld.name}/{str(rel).replace(os.sep, '/')}"
                try:
                    _rsize = sftp.stat(remote_file).st_size
                    if isinstance(_rsize, int) and _rsize != fp.stat().st_size:
                        warnings.append(
                            f"Size mismatch for {rel}: remote {_rsize} != local {fp.stat().st_size}")
                        continue
                    local_md5 = hashlib.md5()
                    with open(str(fp), 'rb') as f:
                        local_md5.update(f.read(8192))
                    with sftp.open(remote_file, 'rb') as remote_f:
                        remote_data = remote_f.read(8192)
                    remote_md5 = hashlib.md5(remote_data)
                    if local_md5.hexdigest() != remote_md5.hexdigest():
                        warnings.append(f"MD5 mismatch for {rel}")
                except Exception as e:
                    warnings.append(f"Verification failed for {rel}: {e}")
            if warnings:
                result["warnings"] = warnings

        return result

    except paramiko.AuthenticationException as e:
        return {"ok": False, "error": f"SFTP authentication failed: {e}"}
    except paramiko.SSHException as e:
        return {"ok": False, "error": f"SSH/SFTP error: {e}"}
    except OSError as e:
        return {"ok": False, "error": f"Network error connecting to {host}:{port}: {e}"}
    except Exception as e:
        return {"ok": False, "error": str(e)}
    finally:
        try:
            if sftp:
                sftp.close()
        except Exception:
            pass
        try:
            if transport:
                transport.close()
        except Exception:
            pass


# ─── FTP / FTPS ───────────────────────────────────────────────────────────────

def _ftp_read_head(ftp, name: str, n: int = 8192) -> bytes:
    """First *n* bytes of the remote file *name* in the current directory.

    The verification only compares the first 8 KB, but it used to run
    ``retrbinary`` and simply ignore everything after them: every file of the
    backup was downloaded IN FULL (gigabytes over a slow link) just to hash 8 KB.
    This opens the transfer, reads what it needs and closes the data
    connection; the server then answers 426/451 (transfer cut short) or 226,
    and either reply is fine.
    """
    import ftplib
    ftp.voidcmd("TYPE I")      # binary: ASCII mode would rewrite line endings
    conn = ftp.transfercmd(f"RETR {name}")
    buf = b""
    try:
        while len(buf) < n:
            chunk = conn.recv(n - len(buf))
            if not chunk:
                break
            buf += chunk
    finally:
        conn.close()
    try:
        ftp.voidresp()
    except (ftplib.error_temp, ftplib.error_perm, ftplib.error_reply):
        pass    # we closed the data connection on purpose
    return buf


class _CountingReader:
    """File-like wrapper for ftplib.storbinary() that reports the bytes read.

    The previous inline version stored a plain function in a class dict, which
    Python binds as a method: read(blocksize) then received the object as its
    first argument and crashed with "'int' object has no attribute 'read'".
    Every FTP/FTPS upload that had a progress callback (i.e. every upload from
    the app) failed for that reason.
    """

    def __init__(self, fh, on_bytes):
        self._fh = fh
        self._on_bytes = on_bytes

    def read(self, size=-1):
        chunk = self._fh.read(size)
        if chunk:
            self._on_bytes(len(chunk))
        return chunk


def upload_to_ftp(local_dir: str, ftp_config: dict, progress_cb=None, verify=False,
                  max_retries: int = 3) -> dict:
    """
    Upload a backup folder to an FTP/FTPS server using ftplib (stdlib).

    use_tls=True (default) uses explicit TLS (FTPS).  Set to False for plain FTP.
    Recreates the full directory tree under remote_path/<backup_folder_name>/.

    progress_cb(bytes_done, total_bytes, filename) — optional, called per chunk.
    verify — optional, if True, verify uploaded files by comparing MD5 of first 8192 bytes.
    """
    import ftplib

    host        = ftp_config.get("host", "").strip()
    port        = int(ftp_config.get("port", 21))
    username    = (ftp_config.get("username") or ftp_config.get("user", "")).strip()
    password    = _cred_ftp(ftp_config) if _CRED_STORE else (ftp_config.get("password") or ftp_config.get("pass", ""))
    remote_base = (ftp_config.get("remote_path") or ftp_config.get("path", "/backups")).rstrip("/")
    use_tls     = bool(ftp_config.get("use_tls", True))

    if not host:
        return {"ok": False, "error": "FTP host not configured"}
    if not username:
        return {"ok": False, "error": "FTP username not configured"}

    ftp = None
    try:
        if use_tls:
            ftp = ftplib.FTP_TLS(timeout=30)
            ftp.connect(host, port)
            ftp.login(username, password)
            ftp.prot_p()   # enable encrypted data channel
        else:
            ftp = ftplib.FTP(timeout=30)
            ftp.connect(host, port)
            ftp.login(username, password)

        ld       = Path(local_dir)
        uploaded = 0

        # Internal backup metadata — never upload to remote destinations
        _SKIP = {"MANIFEST.json", "BACKUP.sha256"}

        def _ftp_makedirs(remote_dir: str):
            """Navigate or create remote FTP directories."""
            parts = remote_dir.replace("\\", "/").lstrip("/").split("/")
            ftp.cwd("/")
            for part in parts:
                if not part:
                    continue
                try:
                    ftp.cwd(part)
                except ftplib.error_perm:
                    try:
                        ftp.mkd(part)
                        ftp.cwd(part)
                    except ftplib.error_perm:
                        pass  # may already exist; continue

        # Pre-compute total bytes for progress
        _all_files   = [fp for fp in ld.rglob("*") if fp.is_file() and fp.name not in _SKIP and not is_os_junk(fp.name)]
        _total_bytes = sum(fp.stat().st_size for fp in _all_files)
        _bytes_done  = 0
        _FTP_BLOCK   = 8 * 1024 * 1024   # 8 MB — reduces round-trips vs ftplib default 8 KB

        for fp in _all_files:
            rel        = fp.relative_to(ld)
            parts      = list(rel.parts)
            remote_dir = f"{remote_base}/{ld.name}" + (
                ("/" + "/".join(parts[:-1])) if len(parts) > 1 else ""
            )
            _ftp_makedirs(remote_dir)
            _file_base = _bytes_done
            try:
                ftp.cwd("/" + remote_dir.lstrip("/"))
                def _do_upload_ftp():
                    nonlocal _bytes_done
                    _bytes_done = _file_base   # a retry starts the file over
                    if progress_cb:
                        def _count(n):
                            nonlocal _bytes_done
                            _bytes_done += n
                            try:
                                progress_cb(_bytes_done, _total_bytes, fp.name)
                            except Exception:
                                pass
                        with open(fp, "rb") as _raw_f:
                            ftp.storbinary(f"STOR {fp.name}", _CountingReader(_raw_f, _count),
                                           blocksize=_FTP_BLOCK)
                    else:
                        with open(fp, "rb") as f:
                            ftp.storbinary(f"STOR {fp.name}", f, blocksize=_FTP_BLOCK)
                    # Confirm the server stored every byte (best effort: not
                    # every server implements SIZE).  A short file raises, so
                    # the retry re-sends it instead of counting it as uploaded.
                    try:
                        _rsize = ftp.size(fp.name)
                    except (ftplib.error_perm, ftplib.error_reply, ftplib.error_temp):
                        _rsize = None
                    if isinstance(_rsize, int) and _rsize != fp.stat().st_size:
                        raise IOError(
                            f"size mismatch after upload: remote {_rsize} "
                            f"!= local {fp.stat().st_size}")
                _retry_with_backoff(
                    _do_upload_ftp,
                    max_retries=max_retries,
                    label=f"ftp:{rel}",
                )
                if not progress_cb:
                    _bytes_done += fp.stat().st_size
                uploaded += 1
            except Exception as e:
                _bytes_done = _file_base   # failed file: drop its partial count
                logger.warning(f"[ftp] Failed to upload {rel}: {e}")

        proto = "FTPS" if use_tls else "FTP"
        logger.info(f"[ftp] {proto} uploaded {uploaded} file(s) to {host}:{remote_base}/{ld.name}")

        # ── Post-upload verification ──────────────────────────────────────────
        result = {"ok": True, "uploaded": uploaded, "path": f"{remote_base}/{ld.name}"}
        _expected = len(_all_files)
        if _expected > 0 and uploaded == 0:
            # Total failure — reporting ok=True would mask complete data loss.
            result["ok"] = False
            result["error"] = (
                f"All {_expected} file(s) failed to upload to {host} "
                f"— check the log for per-file errors"
            )
        elif _expected > 0 and uploaded != _expected:
            _missing = _expected - uploaded
            logger.warning(
                f"[ftp] Verification warning: expected {_expected} file(s), "
                f"only {uploaded} confirmed uploaded"
            )
            result["warning"] = f"{_missing} file(s) may not have uploaded correctly " \
                               f"({uploaded}/{_expected} confirmed)"

        if verify:
            warnings = []
            for fp in _all_files:
                rel = fp.relative_to(ld)
                parts = list(rel.parts)
                remote_dir = f"{remote_base}/{ld.name}" + (
                    ("/" + "/".join(parts[:-1])) if len(parts) > 1 else ""
                )
                try:
                    ftp.cwd("/" + remote_dir.lstrip("/"))
                    # Size first, exactly like the SFTP verification: it is one
                    # cheap command and the only check that notices a file cut
                    # off after the first 8 KB (the hash below covers only that).
                    # Not every server implements SIZE; then fall through.
                    try:
                        _rsize = ftp.size(fp.name)
                    except (ftplib.error_perm, ftplib.error_reply, ftplib.error_temp):
                        _rsize = None
                    if isinstance(_rsize, int) and _rsize != fp.stat().st_size:
                        warnings.append(
                            f"Size mismatch for {rel}: remote {_rsize} != local {fp.stat().st_size}")
                        continue
                    remote_data = _ftp_read_head(ftp, fp.name, 8192)
                    remote_md5 = hashlib.md5(remote_data)
                    local_md5 = hashlib.md5()
                    with open(str(fp), 'rb') as f:
                        local_md5.update(f.read(8192))
                    if local_md5.hexdigest() != remote_md5.hexdigest():
                        warnings.append(f"MD5 mismatch for {rel}")
                except Exception as e:
                    warnings.append(f"Verification failed for {rel}: {e}")
            if warnings:
                result["warnings"] = warnings

        return result

    except ftplib.all_errors as e:
        return {"ok": False, "error": f"FTP error: {e}"}
    except OSError as e:
        return {"ok": False, "error": f"Network error connecting to {host}:{port}: {e}"}
    except Exception as e:
        return {"ok": False, "error": str(e)}
    finally:
        if ftp:
            try:
                ftp.quit()
            except Exception:
                try:        # quit() failed (dead control connection): free the socket
                    ftp.close()
                except Exception:
                    pass



# ─── HTTPS (webhook / REST upload endpoint) ───────────────────────────────────

def upload_to_https(local_dir: str, https_config: dict, progress_cb=None,
                    max_retries: int = 3) -> dict:
    """
    Upload each file in a backup folder to an HTTPS endpoint via multipart POST.

    Files are streamed in 256 KB chunks — no file is fully loaded into RAM,
    so this works correctly for large backups without any arbitrary size cap.

    Supports Bearer token auth and custom headers.
    verify_ssl=False disables certificate verification (useful for self-signed certs).

    https_config: { url, token, headers(dict), verify_ssl(=true) }

    The server receives multipart/form-data with:
        file       — the binary file content (streamed)
        filename   — relative path inside the backup folder
        backup_dir — the top-level backup folder name

    progress_cb(bytes_done, total_bytes, filename) — optional, called after each file upload.
    """
    import http.client
    import ssl
    import urllib.parse

    _CHUNK = 256 * 1024   # 256 KB streaming chunk
    _CRLF  = b"\r\n"
    _SKIP  = {"MANIFEST.json", "BACKUP.sha256"}

    url        = https_config.get("url", "").strip()
    token      = https_config.get("token", "").strip()
    extra_hdrs = https_config.get("headers", {}) or {}
    verify_ssl = bool(https_config.get("verify_ssl", True))

    if not url:
        return {"ok": False, "error": "HTTPS upload URL not configured"}

    ssl_ctx = ssl.create_default_context()
    if not verify_ssl:
        ssl_ctx.check_hostname = False
        ssl_ctx.verify_mode    = ssl.CERT_NONE

    parsed    = urllib.parse.urlparse(url)
    host      = parsed.netloc
    # Always POST to /backup/upload regardless of whatever trailing path the
    # user may have appended to the configured URL.  Strip any trailing slash
    # from the configured path and append the canonical upload sub-path.
    _base_path = parsed.path.rstrip("/")
    path_qs    = _base_path + "/backup/upload"
    use_https  = parsed.scheme.lower() == "https"

    ld           = Path(local_dir)
    uploaded     = 0
    errors       = []
    _all_files   = [fp for fp in ld.rglob("*") if fp.is_file() and fp.name not in _SKIP and not is_os_junk(fp.name)]
    _total_bytes = sum(fp.stat().st_size for fp in _all_files)
    _bytes_done  = 0

    def _stream_multipart(conn, fp: Path, rel: str) -> int:
        """Stream one file as multipart/form-data.  Returns HTTP status code."""
        boundary  = "----BackupSysBoundary" + os.urandom(8).hex()
        file_size = fp.stat().st_size

        preamble = b""
        for k, v in {"filename": rel, "backup_dir": ld.name}.items():
            preamble += f"--{boundary}".encode() + _CRLF
            preamble += f'Content-Disposition: form-data; name="{k}"'.encode() + _CRLF
            preamble += _CRLF
            preamble += str(v).encode() + _CRLF
        preamble += f"--{boundary}".encode() + _CRLF
        preamble += f'Content-Disposition: form-data; name="file"; filename="{fp.name}"'.encode() + _CRLF
        preamble += b"Content-Type: application/octet-stream" + _CRLF
        preamble += _CRLF

        epilogue  = _CRLF + f"--{boundary}--".encode() + _CRLF
        total_len = len(preamble) + file_size + len(epilogue)

        hdrs = {
            "Content-Type":   f"multipart/form-data; boundary={boundary}",
            "Content-Length": str(total_len),
        }
        if token:
            hdrs["Authorization"] = f"Bearer {token}"
        hdrs.update(extra_hdrs)

        conn.putrequest("POST", path_qs)
        for k, v in hdrs.items():
            conn.putheader(k, v)
        conn.endheaders()

        conn.send(preamble)
        with open(fp, "rb") as fh:
            while True:
                chunk = fh.read(_CHUNK)
                if not chunk:
                    break
                conn.send(chunk)
        conn.send(epilogue)

        resp = conn.getresponse()
        resp.read()   # drain so connection can be reused
        return resp.status

    for fp in _all_files:
        rel = str(fp.relative_to(ld)).replace("\\", "/")
        try:
            def _do_https_upload(_fp=fp, _rel=rel):
                conn = (
                    http.client.HTTPSConnection(host, context=ssl_ctx, timeout=120)
                    if use_https
                    else http.client.HTTPConnection(host, timeout=120)
                )
                try:
                    status = _stream_multipart(conn, _fp, _rel)
                finally:
                    conn.close()   # a failed attempt used to leak its socket
                if status not in (200, 201, 202, 204):
                    raise OSError(f"HTTP {status}")
                return status
            _retry_with_backoff(
                _do_https_upload,
                max_retries=max_retries,
                label=f"https:{rel}",
            )
            uploaded    += 1
            _bytes_done += fp.stat().st_size
            if progress_cb:
                try:
                    progress_cb(_bytes_done, _total_bytes, fp.name)
                except Exception:
                    pass
        except Exception as e:
            errors.append(f"{rel}: {e}")

    if errors:
        logger.warning(f"[https] {len(errors)} file(s) failed to upload: {errors[:5]}")

    ok = uploaded > 0 or (uploaded == 0 and not _all_files)
    logger.info(f"[https] Uploaded {uploaded} file(s) to {url}")
    return {
        "ok":       ok,
        "uploaded": uploaded,
        "errors":   errors[:20],
        "path":     url,
    }


def upload_to_rclone(local_dir: str, rclone_config: dict, progress_cb=None,
                     max_retries: int = 3) -> dict:
    """
    Upload a backup folder to an rclone remote using the installed rclone CLI.

    rclone_config: { remote, path }
    progress_cb(bytes_done, total_bytes, filename) — optional, called from rclone stderr lines.
    """
    remote_name = (rclone_config.get("remote") or rclone_config.get("remote_name", "")).strip()
    remote_path = (rclone_config.get("path") or rclone_config.get("remote_path", "/backups")).strip()
    if not remote_name:
        return {"ok": False, "error": "Rclone remote name not configured"}

    try:
        check = subprocess.run(["rclone", "version"], capture_output=True, text=True, timeout=15, **_NO_WINDOW)
        if check.returncode != 0:
            return {"ok": False, "error": "rclone not installed or not available in PATH"}
    except FileNotFoundError:
        return {"ok": False, "error": "rclone not installed or not available in PATH"}
    except Exception as e:
        return {"ok": False, "error": f"Failed to run rclone: {e}"}

    dest = f"{remote_name}:{remote_path}" if remote_path else f"{remote_name}:"
    cmd = ["rclone", "copy", str(Path(local_dir)), dest, "--progress"]
    # Never mirror OS-generated junk (Thumbs.db, desktop.ini, .DS_Store, …) —
    # keeps rclone destinations consistent with the other uploaders / the
    # filesystem sync path.  Case-insensitive so "Thumbs.db" is caught too.
    for _jx in ("Thumbs.db", "ehthumbs.db", "ehthumbs_vista.db",
                "desktop.ini", ".DS_Store", "thumbcache_*.db", "._*"):
        cmd += ["--exclude", _jx]
    if os.name == "nt":
        # ensure rclone uses POSIX-like paths internally when passed a Windows path
        cmd[2] = str(Path(local_dir))

    stderr_lines = []
    def _do_rclone():
        nonlocal stderr_lines
        stderr_lines = []
        try:
            proc = subprocess.Popen(cmd, stderr=subprocess.PIPE, text=True, bufsize=1, **_NO_WINDOW)
        except FileNotFoundError:
            raise RuntimeError("rclone not installed or not available in PATH")
        if proc.stderr:
            for line in proc.stderr:
                stderr_lines.append(line.rstrip("\n"))
                if progress_cb:
                    try:
                        progress_cb(0, None, line.rstrip("\n"))
                    except Exception:
                        pass
        proc.wait(timeout=3600)
        if proc.returncode != 0:
            raise RuntimeError("rclone copy failed: " + "\n".join(stderr_lines[-10:]))

    try:
        _retry_with_backoff(
            _do_rclone,
            max_retries=max_retries,
            label=f"rclone:{dest}",
        )
    except Exception as e:
        return {"ok": False, "error": str(e)}

    # rclone doesn't expose exact per-file success count here, just assume success if exit 0
    return {"ok": True, "uploaded": "rclone", "path": dest}


# ─── Remote free-space check ──────────────────────────────────────────────────
# Used by backup_engine.py before starting an upload to ensure the remote
# destination has enough room.  Each transport is queried with its own protocol
# where a reliable method exists; others fall through gracefully so a failed
# space check never silently blocks a valid backup.

def check_remote_free_space(dest_type: str, cfg: dict, needed_bytes: int) -> dict:
    """Check free space on a remote backup destination before uploading.

    Args:
        dest_type:    One of: sftp, ftp, ftps, rclone, cloud, https
        cfg:          Full config dict (same structure as the watch/global config).
        needed_bytes: Estimated bytes the backup will consume on the remote.

    Returns:
        {
            "ok":    bool   — True = enough space (or check not supported),
            "free":  int    — free bytes on remote (-1 = unknown),
            "error": str    — human-readable message when ok=False,
            "skipped": bool — True = transport doesn't support space queries,
        }
    """
    _OK     = {"ok": True,  "free": -1, "error": "", "skipped": True}
    _needed = max(int(needed_bytes * 1.1), 1)  # add 10 % headroom

    # ── SFTP — statvfs() ──────────────────────────────────────────────────────
    if dest_type == "sftp":
        sftp_cfg     = cfg.get("dest_sftp", {})
        host         = sftp_cfg.get("host", "").strip()
        port         = int(sftp_cfg.get("port", 22))
        username     = (sftp_cfg.get("username") or sftp_cfg.get("user", "")).strip()
        # Same lookup as upload_to_sftp(): with the password in the OS keyring
        # the config value is blank and this check used to fail to log in.
        password     = _cred_sftp(sftp_cfg) if _CRED_STORE else (sftp_cfg.get("password") or sftp_cfg.get("pass", ""))
        key_path     = (sftp_cfg.get("key_path") or sftp_cfg.get("keyfile", "")).strip()
        key_pass     = sftp_cfg.get("key_passphrase") or sftp_cfg.get("key_pass", "")
        remote_path  = (sftp_cfg.get("remote_path") or sftp_cfg.get("path", "/")).rstrip("/") or "/"

        if not host or not username:
            return _OK  # not configured — let the upload itself report the error

        try:
            import paramiko
            transport, _hk_err = _connect_verified(paramiko, host, port, sftp_cfg)
            if transport is None:
                # Never send credentials to an unverified server.  The upload
                # itself will report the host-key problem.
                logger.warning("[space-check] SFTP skipped: %s", _hk_err)
                return _OK
            try:
                if key_path and Path(key_path).exists():
                    for key_cls in (paramiko.RSAKey, paramiko.Ed25519Key, paramiko.ECDSAKey):
                        try:
                            pkey = key_cls.from_private_key_file(key_path, password=key_pass or None)
                            transport.auth_publickey(username, pkey)
                            break
                        except Exception:
                            continue
                else:
                    transport.auth_password(username, password)

                if not transport.is_authenticated():
                    return _OK

                sftp = paramiko.SFTPClient.from_transport(transport)
                try:
                    try:
                        stat = sftp.statvfs(remote_path)
                        free = stat.f_bavail * stat.f_frsize
                    except (AttributeError, IOError):
                        # Server doesn't support statvfs — fall back to root
                        try:
                            stat = sftp.statvfs("/")
                            free = stat.f_bavail * stat.f_frsize
                        except Exception:
                            return _OK
                finally:
                    sftp.close()
            finally:
                # Any failure above (auth, channel, statvfs) used to leave the
                # verified transport - and its thread/socket - open.
                transport.close()

            if free < _needed:
                return {
                    "ok":      False,
                    "free":    free,
                    "error":   (
                        f"SFTP remote has insufficient space. "
                        f"Need ~{_human_size(_needed)}, only {_human_size(free)} free on {host}."
                    ),
                    "skipped": False,
                }
            return {"ok": True, "free": free, "error": "", "skipped": False}

        except ImportError:
            return _OK  # paramiko not installed; upload will catch the error
        except Exception as e:
            logger.warning("[space-check] SFTP statvfs failed (non-fatal): %s", e)
            return _OK

    # ── FTP / FTPS — AVBL command (RFC draft extension) ──────────────────────
    if dest_type in ("ftp", "ftps"):
        ftp_cfg     = cfg.get("dest_ftp", {})
        host        = ftp_cfg.get("host", "").strip()
        port        = int(ftp_cfg.get("port", 21))
        username    = (ftp_cfg.get("username") or ftp_cfg.get("user", "")).strip()
        password    = _cred_ftp(ftp_cfg) if _CRED_STORE else (ftp_cfg.get("password") or ftp_cfg.get("pass", ""))
        use_tls     = bool(ftp_cfg.get("use_tls", dest_type == "ftps"))

        if not host:
            return _OK
        try:
            import ftplib
            ftp_cls = ftplib.FTP_TLS if use_tls else ftplib.FTP
            with ftp_cls(timeout=15) as ftp:
                ftp.connect(host, port, timeout=15)
                # AVBL (and PBSZ/PROT) are refused before login (530), so the
                # check never ran and always fell through as "unsupported".
                ftp.login(username, password)
                if use_tls:
                    ftp.prot_p()
                # AVBL is a non-standard but widely supported extension
                try:
                    resp = ftp.sendcmd("AVBL")
                    free = int(resp.split()[-1])
                    if free < _needed:
                        return {
                            "ok":      False,
                            "free":    free,
                            "error":   (
                                f"FTP remote has insufficient space. "
                                f"Need ~{_human_size(_needed)}, only {_human_size(free)} free on {host}."
                            ),
                            "skipped": False,
                        }
                    return {"ok": True, "free": free, "error": "", "skipped": False}
                except Exception:
                    return _OK  # AVBL not supported by this server
        except Exception as e:
            logger.warning("[space-check] FTP AVBL check failed (non-fatal): %s", e)
            return _OK

    # ── rclone — `rclone about <remote>: --json` ─────────────────────────────
    if dest_type == "rclone":
        rclone_cfg  = cfg.get("dest_rclone", {})
        remote_name = (rclone_cfg.get("remote") or rclone_cfg.get("remote_name", "")).strip()
        if not remote_name:
            return _OK
        try:
            import subprocess, json as _json
            result = subprocess.run(
                ["rclone", "about", f"{remote_name}:", "--json"],
                capture_output=True, text=True, timeout=30, **_NO_WINDOW,
            )
            if result.returncode != 0:
                return _OK  # rclone about not supported for this remote
            info = _json.loads(result.stdout)
            free = info.get("free", -1)
            if free == -1:
                return _OK  # remote doesn't report free space
            free = int(free)
            if free < _needed:
                return {
                    "ok":      False,
                    "free":    free,
                    "error":   (
                        f"rclone remote '{remote_name}' has insufficient space. "
                        f"Need ~{_human_size(_needed)}, only {_human_size(free)} free."
                    ),
                    "skipped": False,
                }
            return {"ok": True, "free": free, "error": "", "skipped": False}
        except FileNotFoundError:
            return _OK  # rclone not installed
        except Exception as e:
            logger.warning("[space-check] rclone about failed (non-fatal): %s", e)
            return _OK

    # All other types (https, cloud/gdrive) — no standard way to query
    return _OK


def _human_size(n: int) -> str:
    """Human-readable byte size (duplicated here so transport_utils is self-contained)."""
    try:
        n = max(0, n or 0)
    except TypeError:
        n = 0
    for unit in ("B", "KB", "MB", "GB", "TB"):
        # Compare the ROUNDED value: 1048575 B is 1023.999 KB, which printed as
        # "1024.0 KB" instead of "1.0 MB".
        if n < 1024 and (unit == "B" or round(n, 1) < 1024):
            return f"{n:.1f} {unit}" if unit != "B" else f"{int(n)} B"
        n /= 1024
    return f"{n:.1f} PB"


# ─── Google Drive quota ───────────────────────────────────────────────────────

def get_gdrive_quota(cloud_config: dict) -> dict:
    """Fetch Google Drive storage quota for the connected account.

    Calls the Drive API v3 /about endpoint.  Silently refreshes the access
    token if needed (same logic used in upload_to_gdrive).

    Returns:
        {
            "ok":         bool,
            "limit":      int   — total storage in bytes (-1 = unlimited),
            "usage":      int   — total bytes used across all Google products,
            "drive_used": int   — bytes used specifically in Drive (excl. Trash),
            "free":       int   — limit - usage  (-1 when limit is unknown),
            "error":      str,
        }
    """
    import urllib.request as _ur, json as _json

    access_token  = cloud_config.get("access_token", "").strip()
    refresh_token = cloud_config.get("refresh_token", "").strip()
    client_id     = cloud_config.get("client_id", "").strip()
    client_secret = cloud_config.get("client_secret", "").strip()

    if not access_token:
        return {"ok": False, "limit": -1, "usage": -1, "drive_used": -1, "free": -1,
                "error": "No access token — connect Google Drive first."}

    def _fetch(token: str) -> dict:
        req = _ur.Request(
            "https://www.googleapis.com/drive/v3/about?fields=storageQuota",
            headers={"Authorization": f"Bearer {token}"},
        )
        with _ur.urlopen(req, timeout=15) as resp:
            return _json.loads(resp.read())

    def _refresh() -> str | None:
        if not (refresh_token and client_id and client_secret):
            return None
        import urllib.parse
        data = urllib.parse.urlencode({
            "client_id":     client_id,
            "client_secret": client_secret,
            "refresh_token": refresh_token,
            "grant_type":    "refresh_token",
        }).encode()
        try:
            req = _ur.Request("https://oauth2.googleapis.com/token", data=data)
            tokens = _json.loads(_ur.urlopen(req, timeout=15).read())
            return tokens.get("access_token", "")
        except Exception:
            return None

    try:
        try:
            data = _fetch(access_token)
        except Exception:
            # Token may be expired — try a silent refresh
            new_token = _refresh()
            if not new_token:
                raise
            data = _fetch(new_token)

        sq = data.get("storageQuota", {})
        limit      = int(sq["limit"])      if "limit"      in sq else -1
        usage      = int(sq["usage"])      if "usage"      in sq else -1
        drive_used = int(sq.get("usageInDrive", 0))
        free       = (limit - usage) if (limit != -1 and usage != -1) else -1

        return {
            "ok":         True,
            "limit":      limit,
            "usage":      usage,
            "drive_used": drive_used,
            "free":       free,
            "error":      "",
        }

    except Exception as e:
        return {"ok": False, "limit": -1, "usage": -1, "drive_used": -1, "free": -1,
                "error": str(e)}


# ─── Test-connection helpers ──────────────────────────────────────────────────
# Used by desktop_app.py "Test Connection" buttons — centralises auth logic here
# so it stays in sync with the actual upload functions above.

def test_sftp_connection(sftp_config: dict) -> dict:
    """
    Verify SFTP credentials and list the remote_path directory.
    Tries RSA → Ed25519 → ECDSA key auth, then password auth — same order as
    upload_to_sftp() so the test result always matches backup behaviour.
    Returns { ok: bool, message: str }.
    """
    try:
        import paramiko
    except ImportError:
        return {"ok": False, "message": "paramiko not installed — run: pip install paramiko"}

    host       = sftp_config.get("host", "").strip()
    port       = int(sftp_config.get("port", 22))
    username   = (sftp_config.get("username") or sftp_config.get("user", "")).strip()
    password   = _cred_sftp(sftp_config) if _CRED_STORE else (sftp_config.get("password") or sftp_config.get("pass", ""))
    key_path   = (sftp_config.get("key_path") or sftp_config.get("keyfile", "")).strip()
    key_pass   = sftp_config.get("key_passphrase") or sftp_config.get("key_pass", "")
    remote_dir = (sftp_config.get("remote_path") or sftp_config.get("path", "/")).rstrip("/") or "/"

    if not host:
        return {"ok": False, "message": "SFTP host not configured"}
    if not username:
        return {"ok": False, "message": "SFTP username not configured"}

    transport = None
    try:
        # Same verification as upload_to_sftp(), so the test result always
        # matches what a real backup will do.
        transport, _hk_err = _connect_verified(paramiko, host, port, sftp_config)
        if transport is None:
            return {"ok": False, "message": _hk_err}

        if key_path and Path(key_path).exists():
            pkey = None
            _needs_passphrase = False
            for key_cls in (paramiko.RSAKey, paramiko.Ed25519Key, paramiko.ECDSAKey):
                try:
                    pkey = key_cls.from_private_key_file(key_path, password=key_pass or None)
                    break
                except paramiko.ssh_exception.PasswordRequiredException:
                    _needs_passphrase = True
                    break  # key loaded but needs a passphrase — no point trying other types
                except paramiko.SSHException:
                    continue
            if pkey is None:
                if _needs_passphrase:
                    return {"ok": False, "message": f"Private key is passphrase-protected — set key_passphrase in your SFTP config: {key_path}"}
                return {"ok": False, "message": f"Could not load private key (unsupported format or wrong passphrase): {key_path}"}
            transport.auth_publickey(username, pkey)
        else:
            if not password:
                return {"ok": False, "message": "SFTP password (or key_path) not configured"}
            transport.auth_password(username, password)

        if not transport.is_authenticated():
            return {"ok": False, "message": "Authentication failed"}

        sftp    = paramiko.SFTPClient.from_transport(transport)
        entries = sftp.listdir(remote_dir)
        sftp.close()
        return {"ok": True, "message": f"✅ Connected to {host}:{port}  |  {len(entries)} item(s) in {remote_dir}"}

    except paramiko.AuthenticationException as e:
        return {"ok": False, "message": f"Authentication failed: {e}"}
    except paramiko.SSHException as e:
        return {"ok": False, "message": f"SSH error: {e}"}
    except OSError as e:
        return {"ok": False, "message": f"Network error: {e}"}
    except Exception as e:
        return {"ok": False, "message": str(e)}
    finally:
        try:
            if transport:
                transport.close()
        except Exception:
            pass


def test_ftp_connection(ftp_config: dict) -> dict:
    """
    Verify FTP/FTPS credentials and list the remote_path directory.
    Returns { ok: bool, message: str }.
    """
    import ftplib

    host     = ftp_config.get("host", "").strip()
    port     = int(ftp_config.get("port", 21))
    username = (ftp_config.get("username") or ftp_config.get("user", "")).strip()
    password = _cred_ftp(ftp_config) if _CRED_STORE else (ftp_config.get("password") or ftp_config.get("pass", ""))
    rpath    = (ftp_config.get("remote_path") or ftp_config.get("path", "/")).strip() or "/"
    use_tls  = bool(ftp_config.get("use_tls", True))

    if not host:
        return {"ok": False, "message": "FTP host not configured"}

    ftp = None
    try:
        if use_tls:
            ftp = ftplib.FTP_TLS(timeout=10)
            ftp.connect(host, port)
            ftp.login(username, password)
            ftp.prot_p()
        else:
            ftp = ftplib.FTP(timeout=10)
            ftp.connect(host, port)
            ftp.login(username, password)

        ftp.cwd(rpath)
        entries = ftp.nlst()
        proto   = "FTPS" if use_tls else "FTP"
        return {"ok": True, "message": f"✅ {proto} connected to {host}:{port}  |  {len(entries)} item(s) in {rpath}"}

    except ftplib.all_errors as e:
        return {"ok": False, "message": f"FTP error: {e}"}
    except OSError as e:
        return {"ok": False, "message": f"Network error: {e}"}
    except Exception as e:
        return {"ok": False, "message": str(e)}
    finally:
        if ftp:
            try:
                ftp.quit()
            except Exception:
                try:        # quit() failed (dead control connection): free the socket
                    ftp.close()
                except Exception:
                    pass



def test_https_connection(https_config: dict) -> dict:
    """
    Verify HTTPS endpoint reachability via HEAD request.
    Returns { ok: bool, message: str }.
    """
    import urllib.request
    import urllib.error
    import ssl

    url        = https_config.get("url", "").strip()
    token      = https_config.get("token", "").strip()
    verify_ssl = bool(https_config.get("verify_ssl", True))

    if not url:
        return {"ok": False, "message": "HTTPS URL not configured"}

    ctx = ssl.create_default_context()
    if not verify_ssl:
        ctx.check_hostname = False
        ctx.verify_mode    = ssl.CERT_NONE

    try:
        req = urllib.request.Request(url, method="HEAD")
        if token:
            req.add_header("Authorization", f"Bearer {token}")
        with urllib.request.urlopen(req, context=ctx, timeout=10) as resp:
            code = resp.getcode()
        return {"ok": True, "message": f"✅ Endpoint reachable (HTTP {code})"}
    except urllib.error.HTTPError as e:
        # 4xx/5xx means the server responded — HEAD is often rejected on upload endpoints
        if e.code in (400, 401, 403, 405, 422):
            return {"ok": True, "message": f"✅ Server reachable (HTTP {e.code} — normal for HEAD on upload endpoints)"}
        return {"ok": False, "message": f"HTTP {e.code}: {e.reason}"}
    except urllib.error.URLError as e:
        return {"ok": False, "message": f"URL error: {e.reason}"}
    except Exception as e:
        return {"ok": False, "message": str(e)}


def test_rclone_connection(rclone_config: dict) -> dict:
    """
    Verify that rclone is installed and the configured remote:path is reachable.
    Returns { ok: bool, message: str }.
    """
    remote_name = (rclone_config.get("remote") or rclone_config.get("remote_name", "")).strip()
    remote_path = (rclone_config.get("path") or rclone_config.get("remote_path", "/backups")).strip()
    if not remote_name:
        return {"ok": False, "message": "Rclone remote name not configured"}

    try:
        check = subprocess.run(["rclone", "version"], capture_output=True, text=True, timeout=15, **_NO_WINDOW)
        if check.returncode != 0:
            return {"ok": False, "message": "rclone not installed or not available in PATH"}
    except FileNotFoundError:
        return {"ok": False, "message": "rclone not installed or not available in PATH"}
    except Exception as e:
        return {"ok": False, "message": f"Failed to run rclone: {e}"}

    dest = f"{remote_name}:{remote_path}" if remote_path else f"{remote_name}:"
    try:
        proc = subprocess.run(["rclone", "lsd", dest], capture_output=True, text=True, timeout=30, **_NO_WINDOW)
        if proc.returncode == 0:
            return {"ok": True, "message": f"✅ rclone can access {dest}"}
        return {"ok": False, "message": proc.stderr.strip() or proc.stdout.strip() or f"Failed to list {dest}"}
    except Exception as e:
        return {"ok": False, "message": str(e)}


def cleanup_rclone_backups(rclone_cfg: dict, retention_days: int, watch_id: str = None) -> dict:
    """
    DISABLED: previously removed expired folders from an rclone remote. Now a no-op.

    rclone_cfg: { remote | remote_name, path | remote_path }
    retention_days: integer days of retention (<=0 = noop)
    watch_id: optional prefix filter — only folders starting with this prefix are considered
    """
    # DISABLED (no-delete policy): BackupSys never deletes files, so no
    # `rclone purge` is ever issued.  Expired remote folders must be removed manually.
    logger.warning("[no-delete] cleanup_rclone_backups called — deletion is disabled; nothing removed")
    return {"ok": True, "deleted": 0, "freed_bytes": 0, "remote_count": 0, "disabled": True}


def cleanup_remote_backups(cfg: dict, retention_days: int, watch_id: str = None) -> dict:
    """
    Generic remote cleanup dispatcher. For transports that don't support remote
    retention (https, cloud) this is a noop and returns ok=True deleted=0.
    """
    dest_type = (cfg.get("dest_type") or "local").lower()
    if dest_type == "local":
        return {"ok": True, "deleted": 0}
    if dest_type in ("https", "cloud"):
        return {"ok": True, "deleted": 0}
    if dest_type == "rclone":
        rclone_cfg = cfg.get("dest_rclone") or cfg
        return cleanup_rclone_backups(rclone_cfg, retention_days, watch_id=watch_id)
    # Other remote transports: not supported — noop
    return {"ok": True, "deleted": 0}


def test_gdrive_connection(cloud_config: dict) -> dict:
    """
    Verify a Google Drive connection by checking the saved access token against
    Google's tokeninfo endpoint.  If the token is within 5 minutes of expiry (or
    already invalid), a silent refresh is attempted using the refresh token.

    cloud_config keys (all optional — falls back to QSettings values):
        access_token   — current OAuth access token
        refresh_token  — OAuth refresh token used for silent renewal
        client_id      — Google OAuth client ID
        client_secret  — Google OAuth client secret

    Returns { ok: bool, detail: str }  where detail is a human-readable message
    shown directly in the UI (e.g. "Connected · expires in 58 min" or the error).
    """
    import urllib.request as _ur
    import urllib.parse
    import json as _json

    access_token  = (cloud_config.get("access_token")  or "").strip()
    refresh_token = (cloud_config.get("refresh_token") or "").strip()
    client_id     = (cloud_config.get("client_id")     or "").strip()
    client_secret = (cloud_config.get("client_secret") or "").strip()

    if not access_token:
        return {"ok": False, "detail": "No access token — connect Google Drive first"}

    def _check_token(token: str):
        """Hit tokeninfo; return (ok, expires_in_seconds, error_str)."""
        try:
            req  = _ur.Request(
                f"https://www.googleapis.com/oauth2/v1/tokeninfo?access_token={token}"
            )
            resp = _ur.urlopen(req, timeout=10)
            info = _json.loads(resp.read())
            exp  = int(info.get("expires_in", 0))
            return True, exp, None
        except Exception as exc:
            return False, 0, str(exc)

    def _refresh(r_token: str, c_id: str, c_secret: str):
        """Attempt a silent token refresh; return new access_token or None."""
        if not (r_token and c_id and c_secret):
            return None
        try:
            data = urllib.parse.urlencode({
                "client_id":     c_id,
                "client_secret": c_secret,
                "refresh_token": r_token,
                "grant_type":    "refresh_token",
            }).encode()
            resp   = _ur.urlopen(
                _ur.Request("https://oauth2.googleapis.com/token", data=data), timeout=15
            )
            tokens = _json.loads(resp.read())
            return tokens.get("access_token") or None
        except Exception:
            return None

    ok, expires_in, err = _check_token(access_token)

    if ok and expires_in >= 300:
        mins = expires_in // 60
        return {"ok": True, "detail": f"Connected · token valid, expires in {mins} min"}

    if ok and expires_in < 300:
        # Token about to expire — try silent refresh
        new_token = _refresh(refresh_token, client_id, client_secret)
        if new_token:
            return {"ok": True, "detail": "Connected · token refreshed successfully"}
        return {
            "ok": False,
            "detail": f"Token expires in {expires_in}s and could not be refreshed — reconnect Google Drive",
        }

    # Token is invalid — try silent refresh before reporting failure
    new_token = _refresh(refresh_token, client_id, client_secret)
    if new_token:
        return {"ok": True, "detail": "Connected · token was expired but refreshed successfully"}

    return {
        "ok": False,
        "detail": f"Token invalid and refresh failed — reconnect Google Drive ({err or 'unknown error'})",
    }


# ─── DOWNLOAD FUNCTIONS (pull a remote *source* folder to a local temp dir) ────

def _unsafe_remote_name(name) -> bool:
    """True if a file/folder name sent by a REMOTE server is not a plain name.

    The name is joined onto a local folder.  A hostile or compromised server
    could send "../../x" (escape the folder) or an absolute path / drive name
    (os.path.join then DISCARDS the local folder), so the download would
    overwrite files anywhere this app can write.
    """
    if not isinstance(name, str) or not name or name in (".", ".."):
        return True
    if "\x00" in name or "/" in name:
        return True
    if os.sep in name or (os.altsep and os.altsep in name):
        return True
    if os.name == "nt" and ":" in name:        # drive letter / alternate data stream
        return True
    # Win32 strips trailing dots and spaces from a path component, so a name of
    # nothing but dots/spaces ("...", ".. ") can collapse to ".." (or to an
    # empty name) once Windows normalises the joined path.
    if os.name == "nt" and not name.strip(" ."):
        return True
    return False


def download_from_sftp(remote_dir: str, local_dest: str, sftp_config: dict,
                        progress_cb=None) -> dict:
    """
    Download a backup folder recursively from SFTP to local_dest.
    Preserves folder structure.
    Returns { status: "ok"|"error", downloaded: int, error: str|None }

    progress_cb(downloaded: int, filename: str) — called after each file is saved.
    """
    try:
        import paramiko
    except ImportError:
        return {"status": "error", "downloaded": 0, "error": "paramiko not installed"}

    host       = sftp_config.get("host", "").strip()
    port       = int(sftp_config.get("port", 22))
    username   = (sftp_config.get("username") or sftp_config.get("user", "")).strip()
    password   = _cred_sftp(sftp_config) if _CRED_STORE else (sftp_config.get("password") or sftp_config.get("pass", ""))
    key_path   = (sftp_config.get("key_path") or sftp_config.get("keyfile", "")).strip()
    key_pass   = sftp_config.get("key_passphrase") or sftp_config.get("key_pass") or ""

    if not host:
        return {"status": "error", "downloaded": 0, "error": "SFTP host not configured"}
    if not username:
        return {"status": "error", "downloaded": 0, "error": "SFTP username not configured"}

    transport = None
    sftp = None
    downloaded = 0

    try:
        _WIN_SIZE = 33 * 1024 * 1024
        _PKT_SIZE = 32 * 1024

        # Previously this path never verified the server at all.
        transport, _hk_err = _connect_verified(
            paramiko, host, port, sftp_config,
            window_size=_WIN_SIZE, packet_size=_PKT_SIZE)
        if transport is None:
            return {"status": "error", "downloaded": 0, "error": _hk_err}

        if key_path and Path(key_path).exists():
            pkey = None
            for key_cls in (paramiko.RSAKey, paramiko.Ed25519Key, paramiko.ECDSAKey):
                try:
                    pkey = key_cls.from_private_key_file(key_path, password=key_pass or None)
                    break
                except paramiko.ssh_exception.PasswordRequiredException:
                    return {"status": "error", "downloaded": 0, "error": "Key passphrase required"}
                except paramiko.SSHException:
                    # Not this key type (e.g. an Ed25519 key offered to RSAKey):
                    # try the next class, like upload_to_sftp does.  Without this
                    # only RSA keys could ever be used for a remote source.
                    continue
            if not pkey:
                return {"status": "error", "downloaded": 0, "error": "Could not load private key"}
            transport.auth_publickey(username, pkey)
        else:
            transport.auth_password(username, password)

        sftp = paramiko.SFTPClient.from_transport(transport)
        Path(local_dest).mkdir(parents=True, exist_ok=True)

        import stat as _stat
        failures: list = []

        def _download_dir(remote_path, local_path):
            nonlocal downloaded
            Path(local_path).mkdir(parents=True, exist_ok=True)
            try:
                items = sftp.listdir_attr(remote_path)
            except Exception as e:
                logger.warning(f"[sftp] Failed to list {remote_path}: {e}")
                failures.append(f"{remote_path}: {e}")
                return
            for item in items:
                if _unsafe_remote_name(item.filename):
                    logger.warning(f"[sftp] Refusing unsafe remote name {item.filename!r} in {remote_path}")
                    failures.append(f"{remote_path}: unsafe file name {item.filename!r}")
                    continue
                remote_item = f"{remote_path}/{item.filename}".replace("//", "/")
                local_item = os.path.join(local_path, item.filename)
                mode = item.st_mode
                if mode is not None and _stat.S_ISDIR(mode):
                    _download_dir(remote_item, local_item)
                elif mode is not None and _stat.S_ISLNK(mode):
                    # The local scan skips symlinks too; a dangling one must
                    # not make every backup of this source fail.
                    logger.info(f"[sftp] Skipping symlink {remote_item}")
                else:
                    try:
                        sftp.get(remote_item, local_item)
                        downloaded += 1
                        if progress_cb:
                            try:
                                progress_cb(downloaded, item.filename)
                            except Exception:
                                pass
                    except Exception as e:
                        logger.warning(f"[sftp] Failed to download {remote_item}: {e}")
                        failures.append(f"{remote_item}: {e}")
                        try:        # never leave a truncated file to be backed up
                            os.remove(local_item)
                        except OSError:
                            pass

        _download_dir(remote_dir, local_dest)
        if failures:
            # The backup compares this folder with the previous snapshot, so a
            # file that failed to download would look DELETED at the source (and
            # be removed from a sync destination).  Fail the run instead.
            return {"status": "error", "downloaded": downloaded,
                    "error": f"{len(failures)} remote item(s) could not be downloaded, "
                             f"e.g. {failures[0]}"}
        return {"status": "ok", "downloaded": downloaded, "error": None}

    except paramiko.AuthenticationException as e:
        return {"status": "error", "downloaded": 0, "error": f"SFTP auth failed: {e}"}
    except Exception as e:
        return {"status": "error", "downloaded": 0, "error": f"SFTP error: {e}"}
    finally:
        try:
            if sftp:
                sftp.close()
        except Exception:
            pass        # must not skip transport.close() below
        try:
            if transport:
                transport.close()
        except Exception:
            pass


def download_from_ftp(remote_dir: str, local_dest: str, ftp_config: dict,
                       progress_cb=None) -> dict:
    """
    Download a backup folder recursively from FTP/FTPS to local_dest.
    Returns { status: "ok"|"error", downloaded: int, error: str|None }

    progress_cb(downloaded: int, filename: str) — called after each file is saved.
    """
    try:
        from ftplib import FTP, FTP_TLS, all_errors
    except ImportError:
        return {"status": "error", "downloaded": 0, "error": "ftplib not available"}

    host       = ftp_config.get("host", "").strip()
    port       = int(ftp_config.get("port", 21))
    username   = (ftp_config.get("username") or ftp_config.get("user", "")).strip()
    password   = _cred_ftp(ftp_config) if _CRED_STORE else (ftp_config.get("password") or ftp_config.get("pass", ""))
    use_tls    = ftp_config.get("use_tls", True)

    if not host:
        return {"status": "error", "downloaded": 0, "error": "FTP host not configured"}
    if not username:
        return {"status": "error", "downloaded": 0, "error": "FTP username not configured"}

    ftp = None
    downloaded = 0

    try:
        FTP_Class = FTP_TLS if use_tls else FTP
        ftp = FTP_Class()
        ftp.connect(host, port, timeout=30)
        ftp.login(username, password)
        if use_tls:
            ftp.prot_p()

        Path(local_dest).mkdir(parents=True, exist_ok=True)

        failures: list = []

        def _download_dir(remote_path, local_path):
            nonlocal downloaded
            Path(local_path).mkdir(parents=True, exist_ok=True)
            try:
                ftp.cwd(remote_path)
                here = ftp.pwd()
                items = list(ftp.mlsd())
            except Exception as e:
                logger.warning(f"[ftp] Failed to list {remote_path}: {e}")
                failures.append(f"{remote_path}: {e}")
                return
            for name, facts in items:
                if name in (".", ".."):
                    continue
                if _unsafe_remote_name(name):
                    logger.warning(f"[ftp] Refusing unsafe remote name {name!r} in {remote_path}")
                    failures.append(f"{remote_path}: unsafe file name {name!r}")
                    continue
                # Build the child path from the ABSOLUTE cwd: a relative
                # remote_dir would be re-resolved against the already
                # changed directory when recursing ("a/b" -> "a/a/b").
                remote_item = f"{here}/{name}".replace("//", "/")
                local_item = os.path.join(local_path, name)
                ftype = (facts.get("type") or "").lower()
                if ftype in ("cdir", "pdir"):
                    continue
                if ftype == "dir":
                    _download_dir(remote_item, local_item)
                    # The recursion left the session in the sub-folder; the
                    # RETR below is relative to the CURRENT directory, so
                    # files listed after a folder were fetched from the wrong
                    # place (wrong contents or a failed download).
                    try:
                        ftp.cwd(here)
                    except Exception as e:
                        failures.append(f"{remote_path}: {e}")
                        return
                elif ftype not in ("file", ""):
                    logger.info(f"[ftp] Skipping {ftype} entry {remote_item}")
                else:
                    try:
                        with open(local_item, "wb") as local_fh:
                            ftp.retrbinary(f"RETR {name}", local_fh.write)
                        downloaded += 1
                        if progress_cb:
                            try:
                                progress_cb(downloaded, name)
                            except Exception:
                                pass
                    except Exception as e:
                        logger.warning(f"[ftp] Failed to download {name}: {e}")
                        failures.append(f"{remote_item}: {e}")
                        try:        # never leave a truncated file to be backed up
                            os.remove(local_item)
                        except OSError:
                            pass

        _download_dir(remote_dir, local_dest)
        if failures:
            return {"status": "error", "downloaded": downloaded,
                    "error": f"{len(failures)} remote item(s) could not be downloaded, "
                             f"e.g. {failures[0]}"}
        return {"status": "ok", "downloaded": downloaded, "error": None}

    except Exception as e:
        return {"status": "error", "downloaded": 0, "error": f"FTP error: {e}"}
    finally:
        if ftp:
            try:
                ftp.quit()
            except Exception:
                try:
                    ftp.close()
                except Exception:
                    pass


def _unc_already_accessible(unc_path: str) -> bool:
    """
    Check if a UNC path is already accessible via Windows session credentials
    (i.e. the user already authenticated via Explorer or net use).
    Only works on Windows.
    """
    if os.name != "nt":
        return False
    try:
        return os.path.exists(unc_path)
    except Exception:
        return False

