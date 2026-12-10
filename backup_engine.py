def _is_gdrive_ready(config):
    """Return True if config is for Google Drive and has an access token."""
    return config and config.get("provider") == "gdrive" and bool(config.get("access_token"))
import os
import io
import uuid
import shutil
import hashlib
import json
import time
import threading
import queue
import collections
import concurrent.futures
import difflib
import fnmatch
import subprocess
import sys
import logging
logger = logging.getLogger(__name__)

# Suppress console/PowerShell pop-up windows on Windows
_WIN_NO_WINDOW = subprocess.CREATE_NO_WINDOW if sys.platform == "win32" else 0
from datetime import datetime, timedelta
from pathlib import Path
from typing import Callable, Dict, List, Optional, Tuple, Union
from i18n import tr

# Optional encryption support
try:
    from cryptography.fernet import Fernet
    CRYPTO_AVAILABLE = True
except ImportError:
    CRYPTO_AVAILABLE = False

# Check whether the hazmat sub-package (AES-GCM) is functional.
# Some installations have a broken kdf/ciphers sub-package despite Fernet working.
try:
    from cryptography.hazmat.primitives.ciphers.aead import AESGCM as _AESGCM_TEST
    _AESGCM_TEST(b"\x00" * 32)  # basic sanity check
    HAZMAT_AVAILABLE = True
    del _AESGCM_TEST
except Exception:
    HAZMAT_AVAILABLE = False

# Optional transport/notification helpers
try:
    from transport_utils import (
        upload_to_sftp, upload_to_ftp, upload_to_https, upload_to_rclone,
        download_from_sftp, download_from_ftp,
        check_remote_free_space,
    )
    TRANSPORT_AVAILABLE = True
except ImportError:
    TRANSPORT_AVAILABLE = False

try:
    from notification_utils import (
        send_email_notification, send_webhook_notification, build_backup_email,
        outcome_of as _outcome_of, should_notify as _should_notify,
    )
    NOTIFICATIONS_AVAILABLE = True
except ImportError:
    NOTIFICATIONS_AVAILABLE = False

MAX_EDIT_BYTES   = 5 * 1024 * 1024   # 5 MB – files larger than this refuse to open in editor
# FERNET_MAX_BYTES: 200 MB was the old Fernet limit. AES-GCM streaming has no file size limit.


def _ensure_writable(path) -> None:
    """Remove read-only flag from *path* if it exists.

    On Windows, network sources often have the read-only attribute set, and
    shutil.copystat() faithfully mirrors it onto the destination.  A
    subsequent backup run then fails with [Errno 13] Permission denied
    when trying to open that file for writing.  Clearing the flag before
    opening for write prevents this without altering the source.
    """
    try:
        p = os.fspath(path)
        if os.path.exists(p):
            current = os.stat(p).st_mode
            import stat as _stat
            if not (current & _stat.S_IWRITE):
                os.chmod(p, current | _stat.S_IWRITE)
    except (OSError, AttributeError):
        pass  # Non-fatal — let the open() below surface the real error


def _unc_host(path: str) -> str:
    """Return the lowercase hostname from a UNC path, or '' if not UNC.

    Examples:
        '\\\\192.168.254.108\\share\\dir' → '192.168.254.108'
        'C:\\foo'                         → ''
    """
    p = path.replace("/", "\\")
    if not p.startswith("\\\\"):
        return ""
    parts = p.lstrip("\\").split("\\")
    return parts[0].lower() if parts else ""


class _CaseFoldDict(dict):
    """dict keyed by relative path that compares keys case-insensitively.

    Windows file systems ignore case; the per-file stat() lookups this replaces
    did too, so a destination listing must not turn "Report.xlsx" vs
    "report.xlsx" into a "missing" file that is copied again.
    """

    @staticmethod
    def _k(key):
        return key.lower() if isinstance(key, str) else key

    def __setitem__(self, key, value):
        super().__setitem__(self._k(key), value)

    def __getitem__(self, key):
        return super().__getitem__(self._k(key))

    def __contains__(self, key):
        return super().__contains__(self._k(key))

    def get(self, key, default=None):
        return super().get(self._k(key), default)


# ── Parallel folder listing for network (UNC) trees ───────────────────────────
# Listing a share over SMB is bound by LATENCY, not bandwidth: one request per
# folder, sent one after the other.  On a 58 000-file / 5 000-folder share that
# is minutes of pure waiting for the source scan and again for the destination
# listing.  Several folders are therefore listed at the same time.  Only the
# os.scandir() call itself runs on the helper threads; every decision about the
# entries (exclusions, symlinks, stats, callbacks, counters) is still made one
# entry at a time on the calling thread, so the callers need no locking.
NET_LIST_WORKERS = 8          # folders listed at the same time on a UNC path
_NET_LIST_LOOKAHEAD = 8       # queued listings per worker (bounds memory)
SCAN_HEARTBEAT_SEC = 30       # a long scan / listing logs "still scanning" this often
NET_LIST_STALL_SEC = 900       # one folder listing this long without ANY answer = dead SMB link


class ScanStalledError(RuntimeError):
    """A network folder listing never answered (dead SMB connection).

    Deliberately NOT an OSError: _walk_tree treats an OSError as "unreadable
    folder" and carries on, which for a source scan would make the files below
    it look deleted.  A stalled link must fail the run instead (the backup then
    reports the error and auto-retry can try again) - before this, such a run
    sat on "Scanning" / "Checking destination" for days.
    """


def _is_unc_path(path) -> bool:
    """True for a network path: a UNC path (also the extended UNC form) or //server/share."""
    s = str(path).replace("/", "\\")
    if s.startswith("\\\\?\\UNC\\"):
        return True
    return s.startswith("\\\\") and not s.startswith("\\\\?\\")


def _list_workers(path) -> int:
    """How many folders may be listed at the same time below *path*."""
    return max(1, int(NET_LIST_WORKERS)) if _is_unc_path(path) else 1


class _DirLister:
    """Small pool of DAEMON threads that run os.scandir() ahead of the walk.

    Daemon on purpose: a listing stuck on a dead SMB connection must never keep
    the process from exiting (concurrent.futures.ThreadPoolExecutor threads are
    joined at interpreter exit).
    """

    def __init__(self, workers: int):
        self._q: "queue.Queue" = queue.Queue()
        self._n = workers
        for i in range(workers):
            threading.Thread(target=self._run, name=f"dir-lister-{i}",
                             daemon=True).start()

    def _run(self) -> None:
        while True:
            item = self._q.get()
            if item is None:
                return
            path, fut = item
            if not fut.set_running_or_notify_cancel():
                continue
            try:
                with os.scandir(path) as it:
                    fut.set_result(list(it))
            except BaseException as e:          # delivered to the walker
                fut.set_exception(e)

    def submit(self, path: str) -> "concurrent.futures.Future":
        fut: "concurrent.futures.Future" = concurrent.futures.Future()
        self._q.put((path, fut))
        return fut

    def close(self) -> None:
        """Drop listings that have not started and let the threads end."""
        try:
            while True:
                item = self._q.get_nowait()
                if item is not None:
                    item[1].cancel()
        except queue.Empty:
            pass
        for _ in range(self._n):
            self._q.put(None)


def _walk_tree(root, handle, cancel_event=None, workers: int = 1) -> None:
    """Visit every folder below *root*, listing up to *workers* of them at once.

    ``handle(dir_path, rel_prefix, entries)`` is called on THIS thread, one
    folder at a time, with the os.DirEntry list of that folder (``None`` when it
    could not be listed).  It returns the sub-folders to visit next as
    ``(path, rel_prefix)`` pairs.  Folders are visited breadth-first.
    Cancel is honoured even while a listing is stuck (waits are 1 s slices).
    """
    lister = _DirLister(workers) if workers > 1 else None
    limit = workers * _NET_LIST_LOOKAHEAD if lister else 1
    todo = collections.deque([(str(root), "")])
    inflight: "collections.deque" = collections.deque()
    try:
        while todo or inflight:
            if cancel_event is not None and cancel_event.is_set():
                raise InterruptedError("Backup cancelled by user")
            while todo and len(inflight) < limit:
                p, pre = todo.popleft()
                inflight.append((p, pre, lister.submit(p) if lister else None))
            p, pre, fut = inflight.popleft()
            entries = None
            try:
                if fut is not None:
                    # done()/wait() instead of result(timeout=): a TimeoutError
                    # raised by the listing itself (ETIMEDOUT is an OSError)
                    # must not be mistaken for "still waiting".
                    _wait_t0 = time.monotonic()
                    while not fut.done():
                        concurrent.futures.wait([fut], timeout=1.0)
                        if cancel_event is not None and cancel_event.is_set():
                            raise InterruptedError("Backup cancelled by user")
                        if (NET_LIST_STALL_SEC > 0
                                and time.monotonic() - _wait_t0 > NET_LIST_STALL_SEC):
                            logger.error(
                                f"[walk] listing of {p!r} has not answered for "
                                f"{NET_LIST_STALL_SEC}s - giving up (SMB connection lost?)")
                            raise ScanStalledError(tr(
                                "Listing '{path}' did not answer for {minutes} minutes - "
                                "the network connection to the share seems to be lost.",
                                path=p, minutes=NET_LIST_STALL_SEC // 60))
                    entries = fut.result()
                else:
                    with os.scandir(p) as it:
                        entries = list(it)
            except InterruptedError:
                # InterruptedError IS an OSError: without this clause the
                # "unreadable folder" handler below swallowed a Cancel that
                # arrived while the LAST listing was awaited.  The loop then
                # ended normally and the half-finished tree was returned as a
                # complete scan (= every unseen file looks deleted).
                raise
            except OSError:
                entries = None            # unreadable / vanished folder
            todo.extend(handle(p, pre, entries) or ())
    finally:
        if lister is not None:
            lister.close()


def _index_dest_tree(root, cancel_event=None, with_mtime: bool = False,
                     label: str = "destination", progress=None) -> dict:
    """Index every file below *root* as {relative_path: size} (or (size, mtime)).

    FIX (backup sits on "Backing up..." for a very long time before the first
    byte is copied): the sync-mode destination checks used one stat() PER
    SOURCE FILE (same-host shares) or rglob + is_file() + stat() per file (other
    shares).  Over a 100 Mbps SMB link that is one network round trip per file
    - 90 000+ of them - with no progress and no way to see what is happening.
    os.scandir() returns size and mtime with the directory listing, so this
    costs ONE request per folder, honours Cancel, and logs a heartbeat.

    *progress*, if given, is called as ``progress(files_so_far, folders_so_far)``
    about once a second.  FIX: this walk of the DESTINATION (56 000+ files on a
    NAS / USB disk) runs right after the source scan and reported nothing, so
    the UI stayed on its last "Scanning 58657 files" line, which looked like a
    frozen scan for hours while the destination was being listed.
    """
    index = _CaseFoldDict() if os.name == "nt" else {}
    t0 = time.time()
    state = {"last_log": t0, "last_ui": 0.0, "n_dirs": 0}

    def _handle(d, prefix, entries):
        if entries is None:
            return ()                     # unreadable / vanished folder: treat as empty
        state["n_dirs"] += 1
        subdirs = []
        for e in entries:
            try:
                if e.is_symlink():
                    continue
                if e.is_dir(follow_symlinks=False):
                    if not prefix and e.name == ".backupsys_meta":
                        continue          # our own history stubs, not user data
                    subdirs.append((e.path, prefix + e.name + os.sep))
                elif e.is_file(follow_symlinks=False):
                    st = e.stat(follow_symlinks=False)
                    index[prefix + e.name] = (
                        (st.st_size, st.st_mtime) if with_mtime else st.st_size)
            except OSError:
                continue
        now = time.time()
        if progress is not None and now - state["last_ui"] >= 1.0:
            state["last_ui"] = now
            try:
                progress(len(index), state["n_dirs"])
            except InterruptedError:
                raise
            except Exception:
                pass
        if now - state["last_log"] >= SCAN_HEARTBEAT_SEC:
            state["last_log"] = now
            logger.info(
                f"[sync] {label}: still indexing - {len(index)} file(s) in "
                f"{state['n_dirs']} folder(s) after {now - t0:.0f}s")
        return subdirs

    # Network destination (NAS / USB disk behind SMB): list several folders at once.
    _walk_tree(str(root), _handle, cancel_event, workers=_list_workers(root))
    n_dirs = state["n_dirs"]
    logger.info(
        f"[sync] {label}: indexed {len(index)} file(s) in {n_dirs} folder(s) "
        f"in {time.time() - t0:.1f}s")
    return index


def _server_side_copy(src: str, dst: str, progress_cb=None) -> bool:
    """Attempt a server-side (offloaded) copy using the Windows CopyFileEx API.

    When source and destination are on the same Windows host the OS can issue
    an FSCTL_SRV_COPYCHUNK request so the PC copies the data server-side —
    the bytes never travel over the network to the PC.  This can be 10-100×
    faster than the Python read→write loop for large files on a LAN.

    progress_cb, if given, is called as progress_cb(bytes_transferred, total_bytes)
    from the CopyFileEx native callback so the UI gets real byte-level progress
    even during server-side offload (no Python chunk loop → no per-chunk cb).

    Returns True if the offloaded copy succeeded, False if it is unavailable
    or failed (caller should fall back to the normal chunked copy).

    Tries ctypes first (no external deps), then pywin32 as fallback.
    Safe to call when neither is available — returns False immediately.
    """
    if os.name != "nt":
        return False

    # ── Attempt 1: ctypes (built into Python — no pywin32 required) ──────────
    try:
        import ctypes
        import ctypes.wintypes

        COPY_FILE_NO_BUFFERING = 0x00001000
        PROGRESS_CONTINUE = 0

        # Define the native callback type for CopyFileExW
        _PROGRESS_ROUTINE = ctypes.WINFUNCTYPE(
            ctypes.wintypes.DWORD,   # return DWORD (PROGRESS_CONTINUE=0)
            ctypes.c_int64,          # TotalFileSize      (LARGE_INTEGER)
            ctypes.c_int64,          # TotalBytesTransferred
            ctypes.c_int64,          # StreamSize
            ctypes.c_int64,          # StreamBytesTransferred
            ctypes.wintypes.DWORD,   # dwStreamNumber
            ctypes.wintypes.DWORD,   # dwCallbackReason
            ctypes.wintypes.HANDLE,  # hSourceFile
            ctypes.wintypes.HANDLE,  # hDestinationFile
            ctypes.c_void_p,         # lpData
        )

        kernel32 = ctypes.windll.kernel32
        kernel32.CopyFileExW.restype  = ctypes.wintypes.BOOL
        kernel32.CopyFileExW.argtypes = [
            ctypes.c_wchar_p,
            ctypes.c_wchar_p,
            ctypes.c_void_p,                       # progress routine (nullable)
            ctypes.c_void_p,                       # lpData
            ctypes.POINTER(ctypes.wintypes.BOOL),  # pbCancel
            ctypes.wintypes.DWORD,                 # dwCopyFlags
        ]

        _cb_func = None
        if progress_cb is not None:
            def _raw_cb(total_size, total_transferred, stream_size,
                        stream_transferred, stream_num, reason,
                        h_src, h_dst, data):
                try:
                    progress_cb(int(total_transferred), int(total_size))
                except Exception:
                    pass
                return PROGRESS_CONTINUE

            _cb_func = _PROGRESS_ROUTINE(_raw_cb)

        pb_cancel = ctypes.wintypes.BOOL(False)
        ret = kernel32.CopyFileExW(
            src, dst,
            _cb_func,
            None,
            ctypes.byref(pb_cancel),
            COPY_FILE_NO_BUFFERING,
        )
        if ret:
            return True
        # Non-zero means success; zero means failure — fall through to pywin32
        err = ctypes.get_last_error()
        logger.debug(f"[server-copy] CopyFileExW via ctypes failed (err={err}) — trying pywin32")
    except Exception as _ct_err:
        logger.debug(f"[server-copy] ctypes CopyFileExW unavailable ({_ct_err}) — trying pywin32")

    # ── Attempt 2: pywin32 (optional install) ─────────────────────────────────
    try:
        import win32file
        COPY_FILE_NO_BUFFERING = 0x00001000

        def _progress_routine(total_size, total_transferred, stream_size,
                              stream_transferred, stream_num, reason,
                              h_src, h_dst, data):
            try:
                progress_cb(int(total_transferred), int(total_size))
            except Exception:
                pass
            return 0  # PROGRESS_CONTINUE

        _routine = _progress_routine if progress_cb is not None else None

        win32file.CopyFileEx(src, dst, _routine, None, False, COPY_FILE_NO_BUFFERING)
        return True
    except ImportError:
        logger.debug("[server-copy] pywin32 not installed — server-side copy unavailable")
        return False
    except Exception as _w32_err:
        logger.debug(f"[server-copy] win32file.CopyFileEx failed ({_w32_err})")
        return False


def _parallel_copy_files(
    entries: list,
    src_root,
    dst_root,
    cancel_event=None,
    progress_cb=None,
    total_files: int = 0,
    total_bytes: int = 0,
    chunk_size: int = 16 * 1024 * 1024,
    max_workers: int = 4,
) -> tuple:
    """Copy a list of file entries in parallel using a thread pool.

    Used as the fast fallback when robocopy is unavailable for UNC→UNC
    copies where the Python serial loop is the bottleneck.  4 concurrent
    streams typically 3-4× the throughput of a single-threaded loop on a
    Gigabit LAN because read latency is hidden by overlapping I/O.

    Skips files that already exist in the destination with a matching size
    (seed-skip) — avoids re-copying when the user pre-populated the dest
    or a previous backup already wrote the file.

    Returns (files_copied, bytes_done, failed_entries) where bytes_done counts
    both seed-skipped and freshly-copied bytes.
    Thread-safe progress reporting via a lock-protected counter.
    """
    import concurrent.futures as _cf
    import threading as _th

    _lock        = _th.Lock()
    _copied      = [0]
    _bytes_done  = [0]
    _skipped     = [0]
    _failed      = []

    def _copy_one(entry):
        if cancel_event is not None and cancel_event.is_set():
            return
        src_file  = src_root / entry["path"]
        dest_file = dst_root / entry["path"]
        src_size  = entry.get("size", 0)
        try:
            # ── Seed-skip: if dest already has same-size file, skip copy ──────
            if dest_file.exists():
                try:
                    _dst_st = dest_file.stat()
                    if _dst_st.st_size == src_size and src_size > 0:
                        logger.debug(
                            f"[parallel-copy] seed-skip '{entry['path']}' "
                            f"— dest already has matching size ({src_size:,} bytes)"
                        )
                        with _lock:
                            _skipped[0] += 1
                            _bytes_done[0] += src_size
                            if progress_cb:
                                try:
                                    progress_cb(
                                        _copied[0] + _skipped[0], total_files or 1,
                                        "\x00verify\x00" + entry["path"],
                                        _bytes_done[0], total_bytes,
                                    )
                                except Exception:
                                    pass
                        return
                except OSError:
                    pass  # can't stat dest → fall through to copy

            dest_file.parent.mkdir(parents=True, exist_ok=True)
            with open(str(src_file), "rb", buffering=chunk_size) as f_in, \
                 open(str(dest_file), "wb", buffering=chunk_size) as f_out:
                while True:
                    if cancel_event is not None and cancel_event.is_set():
                        return
                    chunk = f_in.read(chunk_size)
                    if not chunk:
                        break
                    f_out.write(chunk)
                    with _lock:
                        _bytes_done[0] += len(chunk)
                        if progress_cb:
                            try:
                                progress_cb(
                                    _copied[0] + _skipped[0], total_files or 1,
                                    entry["path"],
                                    _bytes_done[0], total_bytes,
                                )
                            except Exception:
                                pass
            with _lock:
                _copied[0] += 1
                if progress_cb:
                    try:
                        progress_cb(
                            _copied[0] + _skipped[0], total_files or 1,
                            entry["path"],
                            _bytes_done[0], total_bytes,
                        )
                    except Exception:
                        pass
        except Exception as _e:
            logger.warning(f"[parallel-copy] failed for {entry['path']}: {_e}")
            with _lock:
                _failed.append(entry)

    with _cf.ThreadPoolExecutor(max_workers=max_workers) as pool:
        list(pool.map(_copy_one, entries))

    if _skipped[0]:
        logger.info(
            f"[parallel-copy] {_skipped[0]} file(s) already in destination — skipped "
            f"({_skipped[0]} of {total_files} total)"
        )

    return _copied[0], _bytes_done[0], _failed


def _robocopy_file(
    src: str,
    dst: str,
    cancel_event=None,
    progress_cb=None,
    copied_files: int = 0,
    total_files: int = 0,
    bytes_done_offset: int = 0,
    total_bytes: int = 0,
) -> bool:
    """Copy a single file using robocopy (built into every modern Windows).

    robocopy uses native Windows I/O, unbuffered large-file mode (/J), and
    can trigger server-side copy on Windows PCs that support it — often
    significantly faster than Python's read/write loop for large files.

    Returns True on success, False if robocopy is unavailable or failed.
    Progress is polled by watching the destination file size grow.
    """
    if os.name != "nt":
        return False
    try:
        src_p = Path(src)
        dst_p = Path(dst)

        proc = subprocess.Popen(
            [
                "robocopy",
                str(src_p.parent),
                str(dst_p.parent),
                src_p.name,
                "/J",       # unbuffered I/O — faster for large files
                "/COPY:DAT",# copy Data, Attributes, Timestamps
                "/R:0",     # no retries on failure
                "/W:0",     # no wait between retries
                "/NP",      # no progress % in stdout
                "/NFL",     # no file list
                "/NDL",     # no dir list
                "/NJH",     # no job header
                "/NJS",     # no job summary
            ],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            creationflags=_WIN_NO_WINDOW,
        )

        # Poll dest size for progress while robocopy runs
        while proc.poll() is None:
            if cancel_event is not None and cancel_event.is_set():
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except Exception:
                    pass
                return False
            if progress_cb is not None:
                try:
                    written = dst_p.stat().st_size if dst_p.exists() else 0
                    progress_cb(
                        copied_files, total_files or 1, src_p.name,
                        bytes_done_offset + written, total_bytes,
                    )
                except Exception:
                    pass
            time.sleep(0.25)

        rc = proc.returncode if proc.returncode is not None else proc.wait()
        # robocopy exit codes: 0=nothing to copy (match), 1=copied OK,
        # 2=extra files in dest (not an error for us), 3=0+2 combo.
        # Codes >= 8 mean at least one file failed.
        return rc is not None and rc < 8
    except FileNotFoundError:
        # robocopy not found (very old Windows or stripped image)
        return False
    except Exception as _rb_err:
        logger.debug(f"[robocopy] failed ({_rb_err})")
        return False


# Windows limits a command line to 32,767 characters.  A folder with thousands of
# changed files used to be passed to ONE robocopy call, which either failed to
# start (command too long) or sent the whole folder to the slow Python fallback.
# File names are therefore split over several calls of at most this many
# characters / names each.
_RC_MAX_CMD_CHARS = 8000
_RC_MAX_FILES_PER_CALL = 500
# After this many robocopy calls in a row fail, stop trying robocopy for the
# rest of the run (the share is probably gone) and let the caller's fallback
# copy the remainder instead of burning R:2 /W:3 retries on every chunk.
_RC_MAX_CONSECUTIVE_FAILURES = 5
# robocopy /J (unbuffered I/O) is meant for very large files.  When source and
# destination are shares on the SAME server, buffered CopyFileEx lets Windows
# hand the copy to the server (SMB copy offload) so the data does not have to
# travel through this PC's 100 Mbps link twice; /J is thought to prevent that.
# Set to True to restore /J for same-host copies.
_RC_UNBUFFERED_SAME_HOST = False
# Log a warning when a robocopy call prints nothing for this long (seconds).
_RC_STALL_WARN_S = 600


def _parse_rc_size(text: str) -> int:
    """Bytes from robocopy's size column: "1234", "1,234" or "1.5 g" (no /BYTES)."""
    import re
    t = (text or "").strip().replace(",", "")
    if not t:
        return 0
    if t.isdigit():
        return int(t)
    m = re.fullmatch(r"(\d+(?:\.\d+)?)\s*([kmgt])", t, re.IGNORECASE)
    if not m:
        return 0
    return int(float(m.group(1)) * 1024 ** ("kmgt".index(m.group(2).lower()) + 1))


def _split_rc_items(items: list):
    """Yield lists of (filename, entry) whose names fit one robocopy command line."""
    chunk, chars = [], 0
    for item in items:
        cost = len(item[0]) + 3          # separator + possible quotes
        if chunk and (chars + cost > _RC_MAX_CMD_CHARS
                      or len(chunk) >= _RC_MAX_FILES_PER_CALL):
            yield chunk
            chunk, chars = [], 0
        chunk.append(item)
        chars += cost
    if chunk:
        yield chunk


def _robocopy_dir(
    src: str,
    dst: str,
    cancel_event=None,
    progress_cb=None,
    total_files: int = 0,
    total_bytes: int = 0,
    files_to_copy: list = None,
    size_hints: list = None,
    failed_entries: list = None,
    unbuffered: bool = True,
) -> tuple:
    """Copy an entire directory tree using robocopy.

    When both *src* and *dst* are UNC paths on the same Windows host robocopy
    can negotiate server-side copy so the data stays on the same machine —
    order-of-magnitude faster than Python's read→write loop for UNC→UNC.

    If *files_to_copy* is provided (incremental mode), only those specific
    files are copied — robocopy is called once per unique subdirectory that
    contains changed files, passing explicit filenames so unchanged files
    are left untouched.

    If *files_to_copy* is None or empty (full backup), robocopy copies the
    entire tree in one shot with /E /MT:8.

    Progress is driven by parsing robocopy's stdout line-by-line so the UI
    updates in real time as each file is copied — no polling lag.

    Returns (success: bool, files_copied: int, bytes_copied: int).
    files_copied/bytes_copied reflect what robocopy actually processed,
    which may exceed the pre-computed total when the scan was incomplete.

    Incremental mode keeps going when one folder (or one slice of a long file
    list) fails: the entries that could not be copied are appended to
    *failed_entries* (if given) and success is False, but every other folder is
    still copied.  The caller then only has to redo the failed entries by
    another method instead of redoing the whole run the slow way.
    """
    if os.name != "nt":
        return False, 0, 0

    dst_path = Path(dst)

    # Build a size lookup from files_to_copy for byte-accurate progress.
    # Keys are normalised relative paths (backslash, no leading slash).
    # For full-backup mode files_to_copy is None but size_hints carries the
    # same data — populate the map from whichever is available so the UI
    # shows real byte progress instead of staying on "Preparing...".
    _size_map: dict = {}
    _basename_map: dict = {}   # filename-only lookup for full-backup robocopy output
    _hint_source = files_to_copy or size_hints or []
    for e in _hint_source:
        _k = e["path"].replace("/", "\\").lstrip("\\")
        _sz = e.get("size", 0)
        _size_map[_k] = _sz
        # Robocopy's /E full-tree run prints only the bare filename, not the
        # relative path.  Index by basename so _read_stdout can still look up
        # the size even for files nested inside subdirectories.
        _bn = _k.split("\\")[-1]
        _basename_map[_bn] = _basename_map.get(_bn, 0) + _sz

    # Per-folder size index, built ONCE.  _read_stdout used to rebuild it from
    # the whole hint list for every robocopy call (O(files) per call).
    _hint_by_dir: dict = {}
    _all_hint_sizes: list = []
    for e in (files_to_copy or size_hints or []):
        _rel = e["path"].replace("/", "\\")
        _pp = Path(_rel)
        _hint_by_dir.setdefault(str(_pp.parent), []).append((_pp.name, e.get("size", 0)))
        _all_hint_sizes.append(e.get("size", 0))

    # State of the destination-size progress poll.  Shared by every robocopy
    # call of this _robocopy_dir run, so a "disable" decision sticks (it used to
    # be reset for every call, i.e. once per folder).  The poll is only switched
    # on for the one-shot full-tree copy into an EMPTY destination - see below.
    _poll_state = {"enabled": False, "last": time.time(), "gap": 2.0, "bytes": 0}

    # Shared counters — accumulated across all _run_robocopy calls so the
    # caller gets the true count even when total_files/total_bytes were 0
    # (e.g. scan timed out or returned an incomplete snapshot).
    _rc_files = [0]
    _rc_bytes = [0]

    def _run_robocopy(cmd: list, dir_prefix: str = "", names=None) -> bool:
        """Run a robocopy command, parse stdout for real-time progress.

        dir_prefix: relative subdir prefix for incremental multi-dir runs,
                    used to look up sizes in _size_map.
        names:      set of file names passed on this command line (size queue).
        """
        try:
            proc = subprocess.Popen(
                cmd,
                stdout=subprocess.PIPE,
                stderr=subprocess.DEVNULL,
                creationflags=_WIN_NO_WINDOW,
                text=True,
                encoding="utf-8",
                errors="replace",
                bufsize=1,          # line-buffered
            )
        except FileNotFoundError:
            raise                       # robocopy itself is missing: caller gives up on it
        except OSError as _spawn_err:   # e.g. command line too long
            logger.warning(f"[robocopy] could not start robocopy: {_spawn_err}")
            return False

        _last_output = [time.time()]      # last time robocopy printed anything

        def _read_stdout():
            """Read robocopy stdout lines and update progress counters.

            Robocopy emits two kinds of output lines (when /NP is absent):

            1. Intra-file percentage lines:
                   "        0%"   "       16%"  ...  "      100%"
               These arrive BEFORE the filename line and give real-time
               byte-level progress inside a large file.

            2. Completion lines (one per copied file):
                   "\t    10485760\ttestfile"
               The middle tab-separated field is the file size in bytes
               as reported by robocopy itself — more reliable than our
               pre-scan _size_map lookup.

            Strategy: on a percentage line credit fractional bytes so the
            bar moves smoothly; on a completion line parse robocopy's own
            size and add the remaining bytes not yet credited.
            """
            import re as _re
            _pct_re = _re.compile(r'^(\d+(?:\.\d+)?)%$')

            # Per-file running state
            _cur_size      = [0]   # size of file currently being transferred
            _cur_credited  = [0]   # bytes already emitted via % lines this file
            _cur_fname     = [""]  # best-known filename (for progress label)
            _in_pct_block  = [False]
            # robocopy prints the file name line BEFORE its percentage lines
            # (name-first) in a log / pipe; an older assumption here was the
            # opposite (percentages first).  Both orders must give the same byte
            # total.  In name-first order the file stays "open" until the next
            # name line (or the end of output) so its % lines credit THAT file
            # and the remainder is credited once when it is finished.  Crediting
            # the full size on the name line AND again from the % lines counted
            # every byte twice (a 30 GB backup reported 60 GB).
            _open_file     = [False]
            _open_name     = [""]
            _open_pct_max  = [0.0]

            # Size queue: ordered list of expected file sizes so percentage
            # lines can be attributed before the filename is printed.
            # For incremental runs we know the exact order; for full-backup
            # it is approximate but still far better than zero.
            if dir_prefix:
                _size_queue = [sz for (nm, sz) in _hint_by_dir.get(dir_prefix, [])
                               if names is None or nm in names]
            else:
                _size_queue = list(_all_hint_sizes)

            def _start_next_file():
                _cur_size[0]    = _size_queue.pop(0) if _size_queue else 0
                _cur_credited[0] = 0

            def _emit_progress(name):
                if progress_cb is None:
                    return
                try:
                    progress_cb(_rc_files[0], total_files or 1, name,
                                _rc_bytes[0], total_bytes)
                except Exception:
                    pass

            def _finish_open_file():
                """Close the file opened by a name-first line: credit what the
                % lines did not, count it once, report progress."""
                if not _open_file[0]:
                    return
                _open_file[0] = False
                remaining = _cur_size[0] - _cur_credited[0]
                if remaining > 0:
                    _rc_bytes[0] += remaining
                _cur_credited[0] = 0
                _rc_files[0] += 1
                _emit_progress(_open_name[0])

            for raw_line in proc.stdout:
                _last_output[0] = time.time()
                line = raw_line.strip()
                if not line:
                    continue
                _skip_prefixes = (
                    "----------", "ROBOCOPY", "Started", "Source",
                    "Dest", "Files", "Dirs", "Options", "Waiting",
                    "ERROR", "WARNING", "New Dir", "*EXTRA",
                    "Newer", "Older", "same", "Tweaked",
                    "Existing Dir", "Lonely", "Changed", "Junction",
                )
                if any(line.startswith(p) for p in _skip_prefixes):
                    continue

                m = _pct_re.match(line)
                if m:
                    # ── Robocopy intra-file percentage line ─────────────
                    pct = float(m.group(1)) / 100.0
                    if _open_file[0]:
                        # name-first order: these lines belong to the file whose
                        # name line was just seen (its size is already known)
                        _open_pct_max[0] = max(_open_pct_max[0], pct * 100.0)
                    elif not _in_pct_block[0]:
                        _in_pct_block[0] = True
                        _start_next_file()
                    if _cur_size[0] > 0:
                        target = int(_cur_size[0] * pct)
                        delta  = target - _cur_credited[0]
                        if delta > 0:
                            _rc_bytes[0]     += delta
                            _cur_credited[0] += delta
                            if progress_cb is not None:
                                try:
                                    progress_cb(
                                        _rc_files[0],
                                        total_files or 1,
                                        _cur_fname[0],
                                        _rc_bytes[0],
                                        total_bytes,
                                    )
                                except Exception:
                                    pass
                    continue

                # ── Completion / filename line ───────────────────────────
                parts = line.split("\t")
                fname = parts[-1].strip() if parts else line
                if not fname:
                    _in_pct_block[0] = False
                    continue

                # Skip directory summary lines — robocopy prints these to
                # report how many files it processed per directory, e.g.:
                #   "\t                   2\tD:\test\"
                # After strip()+split("\t"), fname becomes "D:\test\" (ends
                # with backslash).  These are NOT copied files and must not
                # increment _rc_files.  Same applies to forward-slash paths.
                if fname.endswith("\\") or fname.endswith("/"):
                    logger.debug(f"[robocopy-stdout] SKIPPED dir-summary line: {line!r}")
                    _in_pct_block[0] = False
                    continue

                # A new name line ends the previous file of a name-first block.
                _finish_open_file()
                _cur_fname[0] = fname

                # Parse robocopy's own reported byte count (middle field).
                # Format: "\t    SIZE\tFILENAME"  (SIZE may be "1.0 g" without /BYTES)
                _reported_size = 0
                if len(parts) >= 3:
                    _reported_size = _parse_rc_size(parts[-2])

                # Fall back to pre-scan map only when robocopy didn't print size
                if _reported_size > 0:
                    _fsz = _reported_size
                else:
                    _rel_key = (dir_prefix + "\\" + fname).lstrip("\\") if dir_prefix and dir_prefix != "." else fname
                    _fsz = _size_map.get(_rel_key, _size_map.get(fname, _basename_map.get(fname, 0)))

                if _in_pct_block[0]:
                    # Percentage lines came first (percent-first order): part of
                    # this file is already credited; credit the rest and count it.
                    _in_pct_block[0] = False
                    remaining = _fsz - _cur_credited[0]
                    if remaining > 0:
                        _rc_bytes[0] += remaining
                    _cur_size[0]    = _fsz
                    _cur_credited[0] = 0
                    _rc_files[0]   += 1
                    _emit_progress(fname)
                else:
                    # Name first: the % lines that follow belong to this file.
                    # Its bytes are credited from them and the rest when it ends
                    # (next name line / end of output) - never both in full.
                    _open_file[0]    = True
                    _open_name[0]    = fname
                    _open_pct_max[0] = 0.0
                    _cur_size[0]     = _fsz
                    _cur_credited[0] = 0

                if cancel_event is not None and cancel_event.is_set():
                    proc.terminate()
                    raise InterruptedError("Backup cancelled by user")

            # End of output: the last file of a name-first block is done - unless
            # its percentage lines stopped short of 100 % (process died / cancelled).
            if _open_file[0] and (_open_pct_max[0] == 0.0 or _open_pct_max[0] >= 100.0):
                _finish_open_file()
        _reader = threading.Thread(target=_read_stdout, daemon=True)
        _reader.start()

        # Wait for process, checking cancel every 0.25s.
        # Also poll destination file sizes to emit real progress for the UI —
        # robocopy with /MT:8 suppresses per-file percentage lines entirely
        # (they only appear in single-threaded mode), so the _read_stdout thread
        # gets no data until each file finishes.  For a single 10 GB file that
        # means the UI shows "Copying…" with zero progress for 20+ minutes.
        #
        # Fix: every 0.25 s, walk the destination and sum file sizes.  The delta
        # from the last poll is the bytes robocopy wrote in that interval — emit
        # it as a progress callback so the bar, speed, and ETA stay live.
        # The poll walks the DESTINATION with scandir.  That is only affordable (and
        # only meaningful) for the one-shot full-tree copy into an empty destination;
        # see _poll_state["enabled"].  For per-folder copies it is never enabled:
        # on a destination that already holds ~90k files every robocopy call (one
        # per folder) started another walk of the whole share over SMB, and the
        # walk counted files that were already there, so the bar sat near 100 %
        # from the first second.  robocopy's own stdout drives progress there.
        _poll_fname = [files_to_copy[0]["path"] if files_to_copy else ""]
        _POLL_WALK_BUDGET_S = 5.0

        def _sum_dir_bytes(root_dir):
            """Sum file sizes below *root_dir*; None if it ran out of time or was cancelled.

            The walk used to be impossible to interrupt: on a big share it held
            this loop (and Cancel) for minutes.  It now checks the clock and
            cancel_event between directory entries.
            """
            deadline = time.time() + _POLL_WALK_BUDGET_S
            total = 0
            seen = 0
            stack = [str(root_dir)]
            while stack:
                d = stack.pop()
                try:
                    with os.scandir(d) as it:
                        for e in it:
                            seen += 1
                            if seen % 100 == 0 and (
                                time.time() > deadline
                                or (cancel_event is not None and cancel_event.is_set())
                            ):
                                return None
                            try:
                                if e.is_dir(follow_symlinks=False):
                                    stack.append(e.path)
                                elif e.is_file(follow_symlinks=False):
                                    total += e.stat(follow_symlinks=False).st_size
                            except OSError:
                                pass
                except OSError:
                    pass
                if time.time() > deadline or (cancel_event is not None and cancel_event.is_set()):
                    return None
            return total

        def _poll_dest_progress():
            """Sum sizes of all files in dst_path and emit progress (full-tree mode only).

            Must not push bytes_done to >= total_bytes: only _read_stdout may declare
            the copy finished, otherwise the UI flashes "100% Finalizing" and jumps back.
            """
            if progress_cb is None or not _poll_state["enabled"]:
                return
            if time.time() - _poll_state["last"] < _poll_state["gap"]:
                return
            try:
                _t0 = time.time()
                total_written = _sum_dir_bytes(dst_path)
                now = time.time()
                _poll_state["last"] = now
                if total_written is None:
                    # Too slow (or cancelled): stop polling for the rest of this run.
                    _poll_state["enabled"] = False
                    logger.info("[robocopy-dir] destination walk exceeded "
                                f"{_POLL_WALK_BUDGET_S:.0f}s - dest-size progress poll disabled")
                    return
                # Spend at most ~10% of wall-time walking the destination.
                _poll_state["gap"] = max(2.0, (now - _t0) * 10)
                if total_written <= _poll_state["bytes"]:
                    return
                _poll_state["bytes"] = total_written
                _capped = min(total_written, max(0, total_bytes - 1)) if total_bytes > 0 else total_written
                try:
                    progress_cb(
                        _rc_files[0],
                        total_files or 1,
                        _poll_fname[0],
                        _capped,
                        total_bytes,
                    )
                except Exception:
                    pass
            except Exception:
                pass

        while proc.poll() is None:
            if cancel_event is not None and cancel_event.is_set():
                proc.terminate()
                try:
                    proc.wait(timeout=3)
                except Exception:
                    pass
                _reader.join(timeout=2)
                return False
            # Wait for the process, waking every 0.25 s for the Cancel check.  This
            # used to be time.sleep(0.25): a per-folder backup makes one robocopy
            # call per folder, and each call then sat idle up to 250 ms after
            # robocopy had already exited (thousands of folders = many minutes).
            # wait() returns the moment the process ends.
            try:
                proc.wait(timeout=0.25)
            except subprocess.TimeoutExpired:
                pass
            # A silent robocopy for a long time means a stuck SMB request or a
            # very slow file.  Say so in the log instead of looking frozen.
            if time.time() - _last_output[0] >= _RC_STALL_WARN_S:
                _last_output[0] = time.time()
                logger.warning(
                    f"[robocopy] no output for {_RC_STALL_WARN_S // 60} min "
                    f"(still running; folder {dir_prefix or '<tree>'!r}) - "
                    f"slow link, a very large file, or a stuck SMB request")
            # Emit dest-size progress so UI shows live MB/s + ETA even with /MT
            _poll_dest_progress()

        _reader.join(timeout=5)
        rc = proc.returncode if proc.returncode is not None else proc.wait()
        # robocopy exit codes: 0=no-op/match, 1=copied OK, 2=extra in dest,
        # 3=0+2 combo, 4=mismatched, 8+=failure.  <8 is success for our purposes.
        _rc_ok = rc is not None and rc < 8
        if not _rc_ok:
            logger.warning(
                f"[robocopy] exited with code {rc} "
                f"(>=8 means at least one file failed; check Windows Event Log "
                f"or re-run manually: robocopy \"{src}\" \"{dst}\" /E /LOG:rc_debug.txt). "
                f"Common SMB causes: code 8=permission/ACL error (try /COPY:D), "
                f"code 16=serious error (SMB session dropped), "
                f"code 32=share access violation."
            )
        return _rc_ok

    try:
        dst_path.mkdir(parents=True, exist_ok=True)

        # ── Incremental mode: only copy specific changed files ─────────────
        if files_to_copy:
            # Group changed files by their parent directory (relative to src root)
            # so we can call robocopy once per directory rather than once per file.
            # A directory with a very long file list is split over several calls
            # (command-line length limit) - see _split_rc_items().
            from collections import defaultdict
            _dir_files: dict = defaultdict(list)     # rel_dir -> [(filename, entry)]
            for entry in files_to_copy:
                rel = entry["path"].replace("/", "\\")
                _dir_files[str(Path(rel).parent)].append((Path(rel).name, entry))

            _failed: list = []
            _consecutive_failures = 0
            _gave_up = False
            _hb_last = time.time()
            _dir_total = len(_dir_files)
            _dir_i = 0
            for rel_dir, items in _dir_files.items():
                _dir_i += 1
                src_dir = src if rel_dir == "." else str(Path(src) / rel_dir)
                dst_dir = dst if rel_dir == "." else str(dst_path / rel_dir)
                for chunk in _split_rc_items(items):
                    if _gave_up:
                        _failed.extend(e for _n, e in chunk)
                        continue
                    names = [n for n, _e in chunk]
                    cmd = [
                        "robocopy", src_dir, dst_dir,
                        *names,
                        *(["/J"] if unbuffered else []),
                        "/COPY:DAT",
                        "/R:2", "/W:3",
                        "/NJH", "/NJS",   # keep /NFL removed so filenames appear in stdout
                    ]
                    _files_before, _bytes_before = _rc_files[0], _rc_bytes[0]
                    if _run_robocopy(cmd, dir_prefix=rel_dir, names=set(names)):
                        _consecutive_failures = 0
                        if time.time() - _hb_last >= 60:
                            _hb_last = time.time()
                            logger.info(
                                f"[robocopy-dir] progress: folder {_dir_i}/{_dir_total}, "
                                f"{_rc_files[0]} file(s), {_human_size(_rc_bytes[0])} copied so far")
                        continue
                    if cancel_event is not None and cancel_event.is_set():
                        return False, _rc_files[0], _rc_bytes[0]
                    # One folder failed: remember its files, keep going with the
                    # others.  Counters are rolled back because the caller will
                    # copy these files again (no double counting).
                    _rc_files[0], _rc_bytes[0] = _files_before, _bytes_before
                    _failed.extend(e for _n, e in chunk)
                    _consecutive_failures += 1
                    logger.warning(
                        f"[robocopy_dir] folder {rel_dir!r}: robocopy failed for "
                        f"{len(chunk)} file(s) - continuing with the remaining folders"
                    )
                    if _consecutive_failures >= _RC_MAX_CONSECUTIVE_FAILURES:
                        _gave_up = True
                        logger.warning(
                            f"[robocopy_dir] {_consecutive_failures} robocopy calls in a "
                            f"row failed - not trying robocopy for the remaining files"
                        )
            if failed_entries is not None:
                failed_entries.extend(_failed)
            return (not _failed), _rc_files[0], _rc_bytes[0]

        # Destination-size poll: only for this one-shot full-tree copy, and only when
        # the destination is empty (so the bytes found there are bytes THIS run wrote).
        try:
            with os.scandir(dst) as _it:
                _poll_state["enabled"] = next(_it, None) is None
        except OSError:
            _poll_state["enabled"] = False
        _poll_state["last"] = time.time()

        # ── Full backup mode: copy entire tree in one shot ──────────────────
        cmd = [
            "robocopy",
            src,
            dst,
            "/E",        # copy subdirectories including empty ones
            "/XD", ".backupsys_meta",  # never copy our internal history-stub folder
            *(["/J"] if unbuffered else []),  # unbuffered I/O (see _RC_UNBUFFERED_SAME_HOST)
            "/COPY:DAT", # copy Data, Attributes, Timestamps
            "/MT:4",     # 4 threads — /MT:8 suppresses per-file % progress lines;
                         # /MT:4 balances throughput with progress visibility.
                         # Dest-size polling in the wait loop provides live progress
                         # regardless, but fewer threads = more % lines on older Windows.
            "/R:2",      # 2 retries on failure
            "/W:3",      # 3-second wait between retries
            "/NJH",      # no job header
            "/NJS",      # no job summary
            # intentionally no /NP and no /NFL so filenames appear in stdout
        ]
        ok = _run_robocopy(cmd)
        # ── Cancel check: if user pressed Cancel during robocopy, stop immediately.
        # _run_robocopy returns False for both failure AND cancel — distinguish here
        # so we don't start the next retry after a deliberate user cancellation.
        if not ok and cancel_event is not None and cancel_event.is_set():
            return False, _rc_files[0], _rc_bytes[0]
        if not ok:
            # ── Retry 1: without /MT:4 and /J — some SMB server configurations
            # WD) rejects concurrent writes or unbuffered I/O via robocopy.
            # Single-threaded + buffered is slower but far more compatible.
            # NOTE: counters are NOT reset so the UI progress bar does not jump
            # back to 0% — it continues from where the previous attempt left off.
            logger.warning(
                "[robocopy_dir] full-tree copy failed with /MT:4 /J — retrying "
                "without multi-threading and unbuffered I/O (SMB compatibility mode)"
            )
            cmd_compat = [
                "robocopy",
                src,
                dst,
                "/E",
                "/XD", ".backupsys_meta",  # never copy our internal history-stub folder
                "/COPY:DAT",
                "/R:2",
                "/W:3",
                "/NJH",
                "/NJS",
                # /J and /MT omitted — broadest SMB compatibility
            ]
            ok = _run_robocopy(cmd_compat)
            # Cancel check before Retry 2
            if not ok and cancel_event is not None and cancel_event.is_set():
                return False, _rc_files[0], _rc_bytes[0]
            if ok:
                logger.info("[robocopy_dir] retry (compat mode) succeeded")
            else:
                # ── Retry 2: data-only copy, no attributes/timestamps ────────────
                # Some SMB server configurations (especially SMB1/2) reject
                # NTFS attribute/timestamp propagation via robocopy — exit code 8+.
                # /COPY:D copies data only (no ACLs, no attributes, no timestamps).
                # /XO skips files that are the same age or older in the destination
                # so already-correct files aren't re-copied.
                # /IPG:1 adds a 1ms inter-packet gap to reduce SMB congestion.
                # NOTE: counters are NOT reset — progress bar continues from current
                # position instead of resetting to 0% for a third time.
                logger.warning(
                    "[robocopy_dir] compat-mode retry also failed — trying data-only "
                    "copy (/COPY:D /XO) for maximum SMB compatibility"
                )
                cmd_dataonly = [
                    "robocopy",
                    src,
                    dst,
                    "/E",
                    "/XD", ".backupsys_meta",  # never copy our internal history-stub folder
                    "/COPY:D",   # data only — no attrs/timestamps (widest SMB compat)
                    "/XO",       # exclude older files in destination (skip already-copied)
                    "/R:3",
                    "/W:5",
                    "/IPG:1",    # 1 ms inter-packet gap — reduces SMB2 congestion
                    "/NJH",
                    "/NJS",
                ]
                ok = _run_robocopy(cmd_dataonly)
                if ok:
                    logger.info("[robocopy_dir] data-only retry succeeded")
                else:
                    logger.warning(
                        "[robocopy_dir] all robocopy modes failed — "
                        "falling back to Python per-file copy loop. "
                        "Check Logs for robocopy exit codes. "
                        "Tip: run 'robocopy \"" + src + "\" \"" + dst + "\" /E /LOG:rc_debug.txt' "
                        "manually to see the full error."
                    )
        return ok, _rc_files[0], _rc_bytes[0]

    except FileNotFoundError:
        return False, 0, 0
    except Exception as _rb_err:
        logger.debug(f"[robocopy_dir] failed ({_rb_err})")
        return False, 0, 0


def _resolve_compress_level(compress) -> int:
    """Resolve compression parameter to gzip level (0-9).
    
    Args:
        compress: bool or int - False/0 = off, True = level 6, 1-9 = gzip level
        
    Returns:
        int: gzip compression level (0 = no compression, 1-9 = gzip levels)
    """
    if not compress:
        return 0
    if compress is True:
        return 6
    if isinstance(compress, int):
        return max(0, min(9, compress))  # clamp to valid range
    return 0  # fallback for unexpected types


class BackupThrottler:
    """Limit backup I/O to prevent system overload.

    Designed to be called per-chunk (inside the read/write loop), not per-file.
    Uses a sliding 1-second window so each window resets cleanly — no debt
    carries over from previous windows, preventing the 'giant sleep' bug that
    occurred when a large file reset bytes_sent to a non-zero value.
    
    Supports optional time-based schedule: each window can have different limits.
    """
    def __init__(self, max_mbps: float = 100.0, schedule: list = None):
        self.max_mbps = max_mbps
        self.schedule = schedule or []  # List of {"start": "HH:MM", "end": "HH:MM", "max_mbps": float}
        self.max_bytes_per_sec = int(max_mbps * 1024 * 1024)
        self.window_start  = time.time()
        self.window_bytes  = 0

    def _get_current_limit(self) -> int:
        """Get current bandwidth limit in bytes/sec, checking schedule windows."""
        if not self.schedule:
            return self.max_bytes_per_sec
        
        now = time.strftime("%H:%M")
        for window in self.schedule:
            try:
                start = window.get("start", "")
                end = window.get("end", "")
                if start and end and self._time_in_range(now, start, end):
                    return int(float(window.get("max_mbps") or 0.0) * 1024 * 1024)
            except (AttributeError, TypeError, ValueError):
                # A hand-edited / null schedule entry must not abort a running
                # backup (this is called for every copied chunk): ignore it.
                continue
        return self.max_bytes_per_sec
    
    def _time_in_range(self, current: str, start: str, end: str) -> bool:
        """Check if current time (HH:MM) is within start-end range."""
        def to_minutes(t):
            h, m = map(int, t.split(":"))
            return h * 60 + m
        current_min, start_min, end_min = to_minutes(current), to_minutes(start), to_minutes(end)
        if start_min <= end_min:
            return start_min <= current_min <= end_min
        else:
            return current_min >= start_min or current_min <= end_min

    def throttle(self, bytes_copied: int):
        """Call after writing each chunk.  Thread-safe for single-writer use."""
        current_limit = self._get_current_limit()
        if current_limit <= 0:
            return  # unlimited

        self.window_bytes += bytes_copied
        elapsed = time.time() - self.window_start

        # How long *should* it have taken to send window_bytes at our limit?
        expected = self.window_bytes / current_limit
        wait = expected - elapsed
        if wait > 0:
            time.sleep(wait)

        # Reset window every second so debt never accumulates across windows.
        # This is the critical fix: old code used bytes_sent = bytes_copied
        # (carrying the full window debt forward), which caused the next small
        # file to sleep for tens of minutes.
        if (time.time() - self.window_start) >= 1.0:
            self.window_start = time.time()
            self.window_bytes = 0


# ─── Path helpers ─────────────────────────────────────────────────────────────

def _fix_path(path: str) -> str:
    """
    Normalise paths so the engine works on both native Windows and
    Git-Bash / WSL style paths.
    """
    import re
    m = re.match(r'^/([a-zA-Z])(/.*)?$', path)
    if m:
        drive = m.group(1).upper()
        rest  = (m.group(2) or "").replace("/", "\\")
        return f"{drive}:{rest}" if rest else f"{drive}:\\"
    m2 = re.match(r'^([a-zA-Z]):/(.*)$', path)
    if m2:
        drive = m2.group(1).upper()
        rest  = m2.group(2).replace("/", "\\")
        return f"{drive}:\\{rest}"
    # Preserve UNC network paths (\\server\\share or //server/share).
    if path.startswith('\\\\') or path.startswith('//'):
        return path.replace('/', '\\')
    # Normalize double-backslashes that may come from JS string escaping
    if '\\\\' in path:
        path = path.replace('\\\\', '\\')
    return path


def _is_excluded(rel_path: str, abs_path: Path, patterns: List[str]) -> bool:
    """Return True if the file should be excluded from the backup.

    Patterns prefixed with '!' are include-only (whitelist) rules.
    When at least one '!'-prefixed pattern is present the function operates in
    *whitelist mode*: a file is excluded unless its name or relative path
    matches at least one include pattern (fnmatch rules apply).

    In the absence of any '!' patterns the function operates in the normal
    *blacklist mode*: a file is excluded when its name, relative path, or any
    path component matches any of the given patterns.

    This mirrors the logic in watcher.py so that the file-system watcher and
    the backup engine always agree on which files are in scope.
    """
    # Same parsing as the watcher (handlers.base.include_only_patterns): junk
    # entries (null / numbers in a hand-edited config.json) are ignored instead
    # of raising on every file, and a bare "!" is not an include rule (it used to
    # switch on whitelist mode with nothing matching = every file excluded).
    patterns = [p for p in (patterns or ()) if isinstance(p, str)]
    # Whitespace around a rule is ignored, exactly like the watcher does
    # (handlers.base.include_only_excluded strips every rule): "!*.docx " used to be
    # reported by the watcher but never matched here, so the change was queued and
    # the file was never copied.
    include_only = [p[1:].strip() for p in patterns if p.startswith("!") and p[1:].strip()]
    exclude_only = [p      for p in patterns if not p.startswith("!")]

    if include_only:
        # Whitelist mode — exclude the file unless it matches an include rule.
        # A rule that is exactly the file's NAME also counts, whatever
        # characters it holds: fnmatch reads "report[1].xlsx" as a character
        # class (it matches "report1.xlsx", never the file of that name), so a
        # file the user named literally was reported by the watcher
        # (handlers.base.include_only_excluded compares plain names literally)
        # but never backed up.
        _name_n = os.path.normcase(abs_path.name)
        return not any(
            fnmatch.fnmatch(abs_path.name, pat) or fnmatch.fnmatch(rel_path, pat)
            or os.path.normcase(pat.strip()) == _name_n
            for pat in include_only
        )

    # Normal blacklist mode — unchanged behaviour.
    parts = Path(rel_path).parts
    for pat in exclude_only:
        pat = pat.rstrip("/\\") or pat   # folder-style "dir/" patterns
        if fnmatch.fnmatch(rel_path, pat):              return True
        if fnmatch.fnmatch(abs_path.name, pat):         return True
        if any(fnmatch.fnmatch(p, pat) for p in parts): return True
        # Path-style pattern ("sub/dir", "cache/*"): it names a FOLDER, so also
        # match it against every ancestor folder of the file.  Matching only the
        # whole relative path let every file below such a folder get backed up
        # (and the watcher now agrees: handlers/base.py _is_excluded).
        if "/" in pat or "\\" in pat:
            _pat_n = pat.replace("\\", "/")
            for _i in range(1, len(parts)):
                if fnmatch.fnmatch("/".join(parts[:_i]), _pat_n):
                    return True
    return False


def backup_folder_suffix(watch_name: str) -> str:
    """The ``__<name>`` tail of every backup folder ``run_backup`` creates for a watch.

    Backup folders are named ``<YYYYmmdd_HHMMSS_ffffff>__<safe_name>`` where
    ``safe_name`` replaces every non-alphanumeric character of the watch name
    with ``_``.  Keep this in sync with run_backup().
    """
    return "__" + "".join(c if c.isalnum() else "_" for c in (watch_name or ""))


def watch_backup_dirs(destination, watch_name: str) -> list:
    """Backup folders of ONE watch below *destination*, newest first.

    Matches the whole ``__<safe_name>`` tail, not a substring: the chart and
    the CLI used to match ``safe_name in folder_name``, so the watch "docs" also
    picked up the folders of "my_docs" and "docs2" (and a watch with an empty or
    numeric name matched the timestamp of EVERY folder), mixing other watches'
    sizes into its storage chart.  Never raises: an unreadable destination
    yields ``[]``.
    """
    # <date>_<time>[_<microseconds>] + "__" + safe_name, and nothing else: an
    # "endswith" test alone still matched "20261028_082739__my__docs" for "docs".
    import re
    pattern = re.compile(r"\d{8}_\d{6}(?:_\d+)?" + re.escape(backup_folder_suffix(watch_name)))
    try:
        found = [d for d in Path(destination).iterdir()
                 if pattern.fullmatch(d.name) and d.is_dir()]
    except OSError:
        return []
    return sorted(found, key=lambda d: d.name, reverse=True)


def _canon_win_path(p: str) -> str:
    """Path with '/' separators, no extended-length prefix and no trailing '/'."""
    q = (p or "").strip().replace("\\", "/")
    if q[:8].lower() == "//?/unc/":
        q = "//" + q[8:]
    elif q[:4] in ("//?/", "//./"):
        q = q[4:]
    return q.rstrip("/") if len(q) > 3 else q


def _is_windows_abs_rule(pat: str) -> bool:
    """A Windows drive path (D:\\x, D:/x) or a UNC path (\\\\host\\share)."""
    q = (pat or "").strip()
    if len(q) >= 3 and q[0].isalpha() and q[1] == ":" and q[2] in "\\/":
        return True
    return q.startswith("\\\\") or q.startswith("//")


def _is_absolute_rule(pat: str) -> bool:
    """True for a full path.  On Windows a rule starting with a single "/" or "\\"
    is a rooted pattern, not a full path, so only drive and UNC paths count there;
    elsewhere a path starting with "/" is a full path too."""
    q = (pat or "").strip()
    return _is_windows_abs_rule(q) or (os.name != "nt" and q.startswith("/"))


def describe_exclude_problem(problem, source_root) -> str:
    """English text for a problem returned by normalize_exclude_patterns (log use)."""
    kind, rule = problem
    if kind == "source":
        return f"'{rule}' is the source folder itself - ignored (it would exclude everything)."
    return (f"'{rule}' is not inside the source folder '{source_root}', so it will not "
            f"exclude anything. Write the folder as a path below the source folder "
            f"(for example 'Projects\\Old').")


def normalize_exclude_patterns(patterns, source_root) -> tuple:
    """Turn full-path exclusion rules into rules relative to the source folder.

    Exclusion rules are matched against the path BELOW the source folder, so a
    full path such as ``D:\\backups\\test2`` never matched anything (silently).
    Returns ``(patterns, problems)`` where each problem is ``(kind, rule)`` with
    kind ``"outside"`` or ``"source"`` (see describe_exclude_problem):

      * a drive / UNC path inside the source becomes the relative rule
        (``D:\\backups\\test2`` with source ``D:/backups`` -> ``test2``), compared
        case-insensitively and ignoring ``/`` vs ``\\``;
      * a full path OUTSIDE the source is kept as typed and reported: it cannot
        exclude anything;
      * the source folder itself is dropped and reported;
      * everything else (names, wildcards, relative paths, ``!`` include-only
        rules) is returned unchanged, in the same order, without duplicates.
    """
    out: list = []
    warnings: list = []
    root = _canon_win_path(str(source_root or ""))
    for raw in (patterns or []):
        # A null / bool / list in a hand-edited config.json is junk.  str() used
        # to turn ``null`` into the rule "None", which silently excluded every
        # file or folder really named "None" (_is_excluded ignores such entries
        # for the same reason).  Numbers keep their old meaning ("2024").
        if isinstance(raw, bool) or not isinstance(raw, (str, int, float)):
            continue
        pat = raw if isinstance(raw, str) else str(raw)
        if not pat.strip() or pat.startswith("!") or not _is_absolute_rule(pat):
            if pat not in out:
                out.append(pat)
            continue
        full = _canon_win_path(pat)
        if not root:
            if pat not in out:
                out.append(pat)
            continue
        # Windows paths compare case-insensitively; POSIX paths do not.
        _f = str.lower if _is_windows_abs_rule(pat) else (lambda x: x)
        if _f(full) == _f(root):
            warnings.append(("source", pat.strip()))
            continue
        # A drive root ("D:/") or "/" already ends with the separator; adding
        # another one made every rule under such a source look "outside".
        _prefix = root if root.endswith("/") else root + "/"
        if _f(full).startswith(_f(_prefix)):
            rel = full[len(_prefix):].strip("/")
            if "\\" in pat:
                rel = rel.replace("/", "\\")
            if rel not in out:
                out.append(rel)
            continue
        warnings.append(("outside", pat.strip()))
        if pat not in out:
            out.append(pat)
    return out, warnings


def safe_path(requested: str, allowed_roots: List[str]) -> Optional[str]:
    """
    Resolve *requested* and verify it lives under one of the *allowed_roots*.
    Returns the resolved absolute path string, or None if path traversal detected.

    Fix #1: Case-insensitive comparison on Windows (os.name == "nt").
    Use this for every file editor API to prevent directory traversal attacks.
    """
    # Reject obviously malicious paths
    if not requested or any(c in requested for c in ('\x00', '\r', '\n')):
        return None
    
    try:
        resolved = Path(_fix_path(requested)).resolve()
        for root in allowed_roots:
            try:
                root_resolved = Path(_fix_path(root)).resolve()
                # Fix #1 — case-insensitive on Windows
                if os.name == "nt":
                    res_str  = str(resolved).lower()
                    root_str = str(root_resolved).lower()
                    if res_str == root_str or res_str.startswith(root_str.rstrip(os.sep) + os.sep):
                        return str(resolved)
                else:
                    resolved.relative_to(root_resolved)
                    return str(resolved)
            except ValueError:
                continue
        return None
    except Exception:
        return None


# ─── Hashing ──────────────────────────────────────────────────────────────────

def hash_file(path: str, cancel_event=None) -> str:
    """SHA-256 hash of a single file.  Returns '' on any I/O error.

    cancel_event: optional threading.Event — if set, raises InterruptedError
    between chunks so large-file hashing on slow/network drives can be aborted
    immediately without waiting for the full file to be read.
    """
    h = hashlib.sha256()
    try:
        with open(path, "rb") as f:
            chunk_count = 0
            for chunk in iter(lambda: f.read(65536), b""):
                h.update(chunk)
                # Check cancel every 16 chunks (~1 MB) so we don't slow down
                # fast local hashing while still responding quickly on large
                # network files where each chunk takes real time.
                chunk_count += 1
                if chunk_count % 16 == 0 and cancel_event is not None and cancel_event.is_set():
                    raise InterruptedError("Backup cancelled by user")
        return h.hexdigest()
    except InterruptedError:
        raise  # propagate cancel — do not swallow
    except (IOError, OSError):
        return ""


def _dest_already_identical(src_file: Path, dest_file: Path) -> bool:
    """Return True if *dest_file* already exists and has the same size as
    *src_file*.

    Size-only comparison (no mtime) is intentional: SMB shares sometimes
    report timestamps with timezone offsets or precision differences that make
    mtime checks unreliable even when files are identical.  For the seeding
    use-case (user pre-populated the backup destination before adding the
    watch) a matching size is a strong enough signal to skip the re-copy.
    Files whose content changed but size stayed the same are an edge case that
    the next incremental run will catch via the snapshot hash diff.
    """
    try:
        if not dest_file.exists():
            return False
        return src_file.stat().st_size == dest_file.stat().st_size
    except OSError:
        return False


# Fix #3 — exclude MANIFEST.json so the directory hash stays stable after
# the manifest is written during run_backup().
# MANIFEST.json.enc (the encrypted manifest written for encrypted backups) is
# also excluded: run_backup computes BACKUP.sha256 from the data files BEFORE
# the manifest is written, so including the encrypted manifest in validate's
# recomputed hash made every encrypted backup report valid=False.
EXCLUDE = {"BACKUP.sha256", "MANIFEST.json", "MANIFEST.json.enc"}

# Temporary names used while rotating an encryption key (see
# rotate_encryption_key).  They never belong to the backup's content hash.
_ROTATE_STAGE_SUFFIX = ".rotate-stage"
_ROTATE_OLD_SUFFIX   = ".rotate-old"


def _is_hashed_backup_file(fp) -> bool:
    """True if *fp* is part of the backup content covered by BACKUP.sha256."""
    return (fp.is_file() and fp.name not in EXCLUDE
            and not fp.name.endswith((_ROTATE_STAGE_SUFFIX, _ROTATE_OLD_SUFFIX)))


class _HashingWriter:
    """Wraps a writable file-like object and computes SHA-256 over every byte
    that flows through it.  Used so gzip/other writers can stream bytes to disk
    while we hash them in a single pass — no second read of the output file.

    Usage::

        with open(dest, 'wb') as raw:
            hw = _HashingWriter(raw)
            with gzip.open(hw, 'wb') as gz:
                # ... write chunks ...
        digest = hw.hexdigest()
    """

    def __init__(self, f):
        self._f = f
        self._h = hashlib.sha256()

    def write(self, data: bytes) -> int:
        self._h.update(data)
        return self._f.write(data)

    def hexdigest(self) -> str:
        return self._h.hexdigest()

    def fileno(self):
        # Explicitly raise UnsupportedOperation so callers (e.g. gzip.open)
        # that probe for a real file descriptor fall back to the write() path
        # instead of trying to use the underlying fd directly, which causes
        # [Errno 22] Invalid argument on Windows.
        raise io.UnsupportedOperation("fileno")

    # Forward every other attribute access to the underlying file object so
    # gzip.GzipFile (and anything else) can call flush(), tell(), etc. normally.
    def __getattr__(self, name):
        return getattr(self._f, name)


def hash_directory(path: str) -> str:
    """Composite SHA-256 of all files in a directory (sorted for determinism).
    Excludes BACKUP.sha256 and MANIFEST.json (Fix #3).

    Safety: Depth is measured relative to the backup root, not the absolute
    path, so deep system paths like C:\\Users\\john\\... don't trigger the
    guard prematurely. Only genuine symlink loops (40+ levels deep inside the
    folder) are skipped.
    """
    h = hashlib.sha256()
    root = Path(path)
    if not root.exists():
        return ""

    # Count depth relative to the backup root, not absolute path
    _root_depth = path.count(os.sep)

    # Sort by the relative-path string (the order run_backup() writes
    # BACKUP.sha256 in), not by Path component order - see validate_backup().
    for rel, fp in sorted((str(_f.relative_to(root)), _f) for _f in root.rglob("*")
                          if _is_hashed_backup_file(_f)):
        # Guard against deep symlink loops only
        if str(fp).count(os.sep) - _root_depth > 40:
            continue
        h.update(rel.encode())
        h.update(hash_file(str(fp)).encode())
    return h.hexdigest()


# ─── Snapshot ─────────────────────────────────────────────────────────────────

def _flush_smb_dir_cache(path: str) -> None:
    """Force Windows SMB client to flush its directory-listing cache for *path*.

    Background: the Windows SMB2 client caches FIND_FIRST2 (directory listing)
    responses for several seconds.  When a remote machine deletes a file, the
    local SMB client may continue to serve the stale cached listing for up to
    ~10-30 s, depending on the SMB negotiation parameters.
    os.scandir() reads from this cache, so build_snapshot() sees the file as
    still present and diff_snapshots() reports no deletion.

    Strategy (three-layer approach, most aggressive first):

    Layer 1 — NtQueryDirectoryFile with RestartScan=True:
        Opens a directory handle and calls NtQueryDirectoryFile with the
        RestartScan flag set. This forces the SMB2 client to send a fresh
        QUERY_DIRECTORY request to the SMB server, bypassing any client-side
        directory cache. The server must respond with live data.
        This is the most reliable method for defeating both client-side AND
        some server-side caches on Windows/SMB hosts.

    Layer 2 — FindFirstFileExW with FIND_FIRST_EX_NO_BUFFERING:
        Uses the no-buffering flag which tells Windows to bypass its internal
        directory cache and go directly to the filesystem/network.

    Layer 3 — FindFirstFileW (original fallback):
        The original approach. Forces a FIND_FIRST2 SMB request but may still
        hit Windows client-side cache on some configurations.

    This is a no-op on non-Windows platforms and on local (non-UNC) paths.
    """
    if os.name != "nt":
        return
    norm = path.replace("/", "\\")
    if not norm.startswith("\\\\"):
        return  # local path — SMB cache not involved

    _flushed_via = "none"
    try:
        import ctypes
        import ctypes.wintypes as wt
        kernel32 = ctypes.windll.kernel32
        ntdll    = ctypes.windll.ntdll
        kernel32.CreateFileW.restype = wt.HANDLE   # so INVALID_HANDLE_VALUE compares correctly

        # ── Layer 1: NtQueryDirectoryFile with RestartScan ────────────────
        # Open directory handle, then call NtQueryDirectoryFile with
        # RestartScan=True to force server to re-enumerate from scratch.
        try:
            FILE_LIST_DIRECTORY        = 0x0001
            FILE_SHARE_READ            = 0x00000001
            FILE_SHARE_WRITE           = 0x00000002
            FILE_SHARE_DELETE          = 0x00000004
            OPEN_EXISTING              = 3
            FILE_FLAG_BACKUP_SEMANTICS = 0x02000000
            INVALID_HANDLE_VALUE       = ctypes.c_void_p(-1).value

            hDir = kernel32.CreateFileW(
                norm.rstrip("\\"),
                FILE_LIST_DIRECTORY,
                FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                None,
                OPEN_EXISTING,
                FILE_FLAG_BACKUP_SEMANTICS,
                None,
            )
            if hDir != INVALID_HANDLE_VALUE:
                try:
                    # FILE_DIRECTORY_INFORMATION class = 1
                    buf_size = 65536
                    buf = ctypes.create_string_buffer(buf_size)

                    class IO_STATUS_BLOCK(ctypes.Structure):
                        _fields_ = [("Status", ctypes.c_long),
                                    ("Information", ctypes.c_size_t)]

                    io_status = IO_STATUS_BLOCK()

                    # Call with RestartScan=True — forces SMB QUERY_DIRECTORY
                    # with SL_RESTART_SCAN flag, bypassing all caches.
                    status = ntdll.NtQueryDirectoryFile(
                        hDir,           # FileHandle
                        None,           # Event
                        None,           # ApcRoutine
                        None,           # ApcContext
                        ctypes.byref(io_status),  # IoStatusBlock
                        buf,            # FileInformation
                        buf_size,       # Length
                        1,              # FileInformationClass = FileDirectoryInformation
                        False,          # ReturnSingleEntry
                        None,           # FileName filter (None = all)
                        True,           # RestartScan — KEY FLAG
                    )
                    if status == 0 or status == 0x80000006:  # STATUS_NO_MORE_FILES is also ok
                        _flushed_via = "NtQueryDirectoryFile_RestartScan"
                finally:
                    kernel32.CloseHandle(hDir)
        except Exception:
            pass

        # ── Layer 2: FindFirstFileExW with FIND_FIRST_EX_NO_BUFFERING ────
        if _flushed_via == "none":
            try:
                class _WIN32_FIND_DATAW(ctypes.Structure):
                    _fields_ = [
                        ("dwFileAttributes",    wt.DWORD),
                        ("ftCreationTime",      ctypes.c_ulonglong),
                        ("ftLastAccessTime",    ctypes.c_ulonglong),
                        ("ftLastWriteTime",     ctypes.c_ulonglong),
                        ("nFileSizeHigh",       wt.DWORD),
                        ("nFileSizeLow",        wt.DWORD),
                        ("dwReserved0",         wt.DWORD),
                        ("dwReserved1",         wt.DWORD),
                        ("cFileName",           ctypes.c_wchar * 260),
                        ("cAlternateFileName",  ctypes.c_wchar * 14),
                    ]

                find_data = _WIN32_FIND_DATAW()
                pattern   = norm.rstrip("\\") + "\\*"
                # FIND_FIRST_EX_NO_BUFFERING = 0x2 — bypass client-side cache
                FIND_FIRST_EX_NO_BUFFERING = 0x2
                FindExInfoBasic = 1
                FindExSearchNameMatch = 0
                handle = kernel32.FindFirstFileExW(
                    pattern,
                    FindExInfoBasic,
                    ctypes.byref(find_data),
                    FindExSearchNameMatch,
                    None,
                    FIND_FIRST_EX_NO_BUFFERING,
                )
                INVALID = ctypes.c_void_p(-1).value
                if handle != INVALID:
                    kernel32.FindClose(handle)
                    _flushed_via = "FindFirstFileExW_NO_BUFFERING"
            except Exception:
                pass

        # ── Layer 3: FindFirstFileW (original fallback) ───────────────────
        if _flushed_via == "none":
            try:
                class _WIN32_FIND_DATAW2(ctypes.Structure):
                    _fields_ = [
                        ("dwFileAttributes",    wt.DWORD),
                        ("ftCreationTime",      ctypes.c_ulonglong),
                        ("ftLastAccessTime",    ctypes.c_ulonglong),
                        ("ftLastWriteTime",     ctypes.c_ulonglong),
                        ("nFileSizeHigh",       wt.DWORD),
                        ("nFileSizeLow",        wt.DWORD),
                        ("dwReserved0",         wt.DWORD),
                        ("dwReserved1",         wt.DWORD),
                        ("cFileName",           ctypes.c_wchar * 260),
                        ("cAlternateFileName",  ctypes.c_wchar * 14),
                    ]
                find_data2 = _WIN32_FIND_DATAW2()
                pattern2   = norm.rstrip("\\") + "\\*"
                handle2    = kernel32.FindFirstFileW(pattern2, ctypes.byref(find_data2))
                INVALID2   = ctypes.c_void_p(-1).value
                if handle2 != INVALID2:
                    kernel32.FindClose(handle2)
                    _flushed_via = "FindFirstFileW"
            except Exception:
                pass

        logger.info(
            f"[flush_smb_dir_cache] path={path!r} method_used={_flushed_via!r} "
            f"— NtQueryDirectoryFile RestartScan forces server re-enumeration"
        )

    except Exception:
        pass  # never let a cache-flush failure break the poll loop

# Public alias — watcher.py references this without the leading underscore.
# The private _flush_smb_dir_cache name is kept for internal use; this alias
# ensures the AttributeError (and silent swallow) bug is fixed without
# renaming the private function throughout the codebase.
flush_smb_dir_cache = _flush_smb_dir_cache


def _fast_path_changes(root, changed_paths) -> Optional[set]:
    """Root-relative paths for build_snapshot's changed-files fast path, or None.

    The watcher emits absolute paths; build_snapshot works with paths relative to
    *root*.  None means "do not use the fast path, walk the whole tree", because
    patching the previous snapshot would give a wrong result when a flagged path

      * is not below *root* - a remote source's "remote_tick" row carries the
        REMOTE path while the scan runs on a freshly downloaded temp folder, and
        a UNC / mapped-drive / 8.3 spelling of the root does not match either.
        Such a path used to be joined onto the root (an absolute path wins), so
        a file outside the source landed in the snapshot under its absolute
        path, and a remote source never saw any change at all;
      * is an existing FOLDER (deleted and put back): the files inside it are
        unknown here, and the folder itself used to be added as a file.
    """
    root_str = str(root).rstrip("/\\").replace("/", os.sep)
    out = set()
    for cp in changed_paths or ():
        if not cp or not isinstance(cp, str):
            continue
        c = cp.replace("/", os.sep)
        # normcase = lower-casing on Windows only: a case-sensitive file system
        # must not treat a sibling folder "src" as being inside "Src".
        if os.path.normcase(c).startswith(os.path.normcase(root_str) + os.sep):
            c = c[len(root_str) + 1:]
        elif os.path.isabs(c) or os.path.splitdrive(c)[0] or c.startswith(os.sep):
            return None
        if not c or c == "." or ".." in c.split(os.sep):
            return None
        try:
            if os.path.isdir(os.path.join(str(root), c)):
                return None
        except OSError:
            pass
        out.add(c)
    return out or None


def build_snapshot(
    path: str,
    previous: Optional[Dict] = None,
    exclude_patterns: Optional[List[str]] = None,
    timeout_sec: int = 300,
    scan_cb: Optional[Callable] = None,
    cancel_event=None,
    changed_paths: Optional[List[str]] = None,
    skipped_symlinks: Optional[List[str]] = None,
    excluded_stats: Optional[dict] = None,
    partial_ok: bool = True,
) -> Dict[str, dict]:
    """
    Walk *path* and return a snapshot dict:
        { relative_path: { hash, size, mtime } }

    Improvements:
    - Reuses previous snapshot entries when mtime + size are unchanged
    - Timeout protection for network shares
    - Unix: uses signal.alarm()
    - Windows: uses thread timeout
    - changed_paths fast-path: when the watcher provides the exact set of
      changed/added/deleted relative paths, skip the full rglob and instead
      start from the previous snapshot, re-stat only changed files, and
      remove any deleted ones. Falls back to full scan if previous is absent.
    """

    import os
    import signal
    import threading
    from pathlib import Path

    path = _fix_path(path)
    root = Path(path)

    if not root.exists():
        return {}

    # FIX: when the Windows thread-timeout below gave up on a scan, the worker
    # thread kept walking (up to 2 h on UNC paths) and kept competing with the
    # copy for the SMB link.  Every cancel check in the scan now also looks at
    # this private event, which the timeout handler sets.
    _abandon_scan = threading.Event()
    _caller_cancel = cancel_event

    class _ScanStop:
        @staticmethod
        def is_set() -> bool:
            return _abandon_scan.is_set() or (
                _caller_cancel is not None and _caller_cancel.is_set())

    cancel_event = _ScanStop()

    # Network/UNC paths are slow to enumerate — give them much more time.
    # 300s (5 min) is too short for large network shares.
    _norm = path.replace("/", "\\")
    if _norm.startswith("\\\\") and timeout_sec <= 300:
        timeout_sec = 7200  # 2 hours for network paths

    # -------------------------------------------------
    # Internal scanning logic
    # -------------------------------------------------
    # result_container is declared here (outside _do_scan) so that both the
    # Windows thread-timeout path and the Unix SIGALRM path can access it,
    # and so _do_scan can write partial results for the timeout handler.
    result_container: dict = {}

    def _do_scan() -> Dict[str, dict]:

        snapshot: Dict[str, dict] = {}
        result_container["data"] = snapshot  # live reference — partial results visible on timeout

        # On first backup there is no previous snapshot, so every file would
        # need to be hashed here — but run_backup copies every file anyway
        # and computes hashes inline during copy (backfilling the snapshot).
        # Skipping hashing here avoids reading each file twice on large/network
        # sources and cuts first-backup scan time to a fast directory walk only.
        _first_backup = not previous

        # For UNC/SMB sources, flush the Windows SMB client directory cache
        # before scanning so we pick up files added from other machines that
        # the local SMB client may still be caching as absent.  The flush is
        # a lightweight NtQueryDirectoryFile RestartScan call on the root; each
        # os.scandir() in _walk below opens its own enumeration handle which
        # also bypasses the per-directory cache at the OS level.
        if not changed_paths and str(path).startswith("\\\\"):
            try:
                _flush_smb_dir_cache(str(path))
            except Exception:
                pass

        # ── Watcher fast-path ─────────────────────────────────────────────
        # When the watcher has tracked exactly which files changed, skip the
        # expensive rglob and instead patch the previous snapshot in-place:
        #   1. Start from a copy of the previous snapshot (all unchanged files
        #      are inherited for free — no I/O needed).
        #   2. Re-stat every path the watcher flagged as changed/added/deleted.
        #   3. Remove entries whose file no longer exists on disk (deletions).
        # This turns an O(all files) scan into an O(changed files) scan.
        # We fall back to the full rglob if no previous snapshot exists (first
        # backup) or if changed_paths is None/empty (scheduled full-scan).
        # The fast path is only taken when every flagged path can be mapped to a
        # file below the root (see _fast_path_changes); otherwise the tree is
        # walked in full, which is always correct.
        _fast_set = (_fast_path_changes(root, changed_paths)
                     if changed_paths and previous and not root.is_file() else None)
        if _fast_set is not None:
            snapshot.update(previous)  # inherit all unchanged entries
            changed_set = _fast_set
            _gone = set()       # paths that no longer exist and were not known files
            for rel in changed_set:
                if cancel_event is not None and cancel_event.is_set():
                    raise InterruptedError("Backup cancelled by user")
                fp = root / rel
                if scan_cb:
                    try:
                        scan_cb(rel)
                    except InterruptedError:
                        raise
                    except Exception:
                        logger.debug("[suppressed] Exception ignored near: try: |                         scan_cb(rel) |                     except Interru", exc_info=True)
                        pass
                if not fp.exists() or fp.is_symlink():
                    # File was deleted — remove from snapshot.  If it was not a
                    # known file it may be a deleted FOLDER (the watcher records
                    # the folder itself when it cannot list its files): the
                    # files below it must go too.
                    if snapshot.pop(rel, None) is None:
                        _gone.add(rel)
                    continue
                if exclude_patterns and _is_excluded(rel, fp, exclude_patterns):
                    snapshot.pop(rel, None)
                    continue
                try:
                    st = fp.stat()
                    snapshot[rel] = {"hash": "", "size": st.st_size, "mtime": st.st_mtime}
                except (IOError, OSError, PermissionError):
                    snapshot.pop(rel, None)
            if _gone:
                # One pass over the snapshot (each key checked against its own
                # ancestors) instead of one prefix scan per deleted path.
                for _k in list(snapshot):
                    _parts = _k.split(os.sep)
                    if any(os.sep.join(_parts[:_i]) in _gone
                           for _i in range(1, len(_parts))):
                        del snapshot[_k]
            return snapshot

        # -------------------------
        # Single File Case
        # -------------------------
        if root.is_file():
            try:
                stat = root.stat()
                _prev_entry = previous.get(root.name) if previous else None
                if (_prev_entry
                        and _prev_entry.get("mtime") == stat.st_mtime
                        and _prev_entry.get("size") == stat.st_size):
                    # Unchanged since the last backup: keep the entry WITH its
                    # backfilled hash (same reuse as the directory scan).  A
                    # fresh hash="" entry differs from the stored real hash in
                    # diff_snapshots, so an unchanged single-file source was
                    # re-copied as "modified" on every incremental run.
                    snapshot[root.name] = _prev_entry
                else:
                    snapshot[root.name] = {
                        # Always skip hashing during scan — copy phase backfills it.
                        "hash": "",
                        "size": stat.st_size,
                        "mtime": stat.st_mtime,
                    }
            except InterruptedError:
                raise
            except (IOError, OSError, PermissionError):
                pass

            return snapshot

        # -------------------------
        # Directory Walk (os.scandir-based for speed)
        # -------------------------
        # os.scandir returns DirEntry objects whose .stat() is cached from the
        # directory listing — on Windows/UNC this means ONE network request per
        # directory instead of one per file (as rglob + fp.stat() would do).
        # This dramatically speeds up the scan phase on network shares.
        _scan_state = {"last_beat": time.time(), "t0": time.time(), "dirs": 0}

        def _handle_dir(dir_path, rel_prefix, entries):
            """Process the listing of ONE folder; return its sub-folders.

            Runs on the scan thread only (the listings themselves may be read
            ahead by helper threads on a network share, see _walk_tree), so the
            snapshot, the counters and scan_cb need no locking.
            """
            if entries is None:
                return ()                     # unreadable / vanished folder
            _scan_state["dirs"] += 1
            # Heartbeat: a scan of a big share runs for minutes.  Without a log
            # line it cannot be told apart from a hang (the log showed nothing
            # between "starting" and "finished").
            _now_hb = time.time()
            if _now_hb - _scan_state["last_beat"] >= SCAN_HEARTBEAT_SEC:
                _scan_state["last_beat"] = _now_hb
                logger.info(
                    f"[snapshot] still scanning '{path}' - {len(snapshot)} file(s) in "
                    f"{_scan_state['dirs']} folder(s) after "
                    f"{_now_hb - _scan_state['t0']:.0f}s")
            # FIX: was logger.info with every entry name for EVERY directory of
            # every scan — tens of thousands of log lines per scan on big shares
            # (CPU + disk I/O on the hot path, and customer file names in the log).
            if logger.isEnabledFor(logging.DEBUG):
                logger.debug(
                    f"[snapshot] os.scandir({str(dir_path)!r}) returned "
                    f"{len(entries)} raw entries: "
                    f"{[e.name for e in entries]}"
                )
            subdirs = []
            for entry in entries:
                if cancel_event is not None and cancel_event.is_set():
                    raise InterruptedError("Backup cancelled by user")
                rel = rel_prefix + entry.name if rel_prefix else entry.name
                try:
                    if entry.is_symlink():
                        try:
                            target = os.readlink(entry.path)
                            sym_detail = f" → {target}"
                        except OSError:
                            sym_detail = " (broken symlink)"
                        logger.warning(
                            f"[snapshot] Symlink skipped (not backed up): {rel}{sym_detail}"
                        )
                        if skipped_symlinks is not None:
                            skipped_symlinks.append(rel)
                        continue
                    if entry.is_dir(follow_symlinks=False):
                        # Never descend into our own internal metadata folders.
                        # ".backupsys_meta" holds backup-history stubs that BackupSys
                        # writes into a *destination* root — it is not user data. If a
                        # source tree happens to contain one (e.g. the folder was itself
                        # a backup destination at some point), it must NOT be snapshotted
                        # or copied into the new destination, otherwise every backup run
                        # mirrors a growing pile of stale MANIFEST.json stubs.
                        if entry.name == ".backupsys_meta":
                            continue
                        subdirs.append((entry.path, rel + os.sep))
                        continue
                    if not entry.is_file(follow_symlinks=False):
                        continue
                    if exclude_patterns and _is_excluded(rel, Path(entry.path), exclude_patterns):
                        if excluded_stats is not None:
                            # Counted so the log can say what the rules skipped.
                            excluded_stats["files"] = excluded_stats.get("files", 0) + 1
                            try:
                                excluded_stats["bytes"] = (excluded_stats.get("bytes", 0)
                                                           + entry.stat(follow_symlinks=False).st_size)
                            except OSError:
                                pass
                            _smp = excluded_stats.setdefault("samples", [])
                            if len(_smp) < 3:
                                _smp.append(rel)
                        continue
                    # Use cached stat from scandir — no extra network round-trip
                    st = entry.stat(follow_symlinks=False)
                    if scan_cb:
                        try:
                            scan_cb(rel)
                        except InterruptedError:
                            raise
                        except Exception:
                            pass
                    # Reuse previous entry if mtime+size unchanged (incremental fast path)
                    if (
                        previous
                        and rel in previous
                        and previous[rel].get("mtime") == st.st_mtime
                        and previous[rel].get("size") == st.st_size
                    ):
                        snapshot[rel] = previous[rel]
                        continue
                    snapshot[rel] = {"hash": "", "size": st.st_size, "mtime": st.st_mtime}
                except InterruptedError:
                    raise
                except (IOError, OSError, PermissionError):
                    continue
            return subdirs

        # On a network share several folders are listed at the same time (the
        # scan is bound by SMB round-trip latency); a local path lists one by one.
        _walk_tree(str(root), _handle_dir, cancel_event, workers=_list_workers(path))
        return snapshot

    # -------------------------------------------------
    # WINDOWS TIMEOUT PROTECTION
    # -------------------------------------------------
    if os.name == "nt":

        exception_container = {}

        def _scan():
            try:
                result_container["data"] = _do_scan()
            except Exception as e:
                exception_container["error"] = e

        thread = threading.Thread(target=_scan, daemon=True)
        thread.start()

        thread.join(timeout=timeout_sec)

        if thread.is_alive():
            # Stop the leftover scan, then work on a copy: the thread may still add
            # an entry or two before it notices the stop flag.
            _abandon_scan.set()
            if not partial_ok:
                # A backup must never treat a half-finished scan as the whole
                # share: every file not seen yet would look deleted.
                logger.error(
                    f"[snapshot] Timed out scanning '{path}' after {timeout_sec}s "
                    f"- failing the run instead of using a partial file list")
                raise ScanStalledError(tr(
                    "Scanning '{path}' took longer than {minutes} minutes and was stopped, "
                    "so an incomplete file list is not used.",
                    path=path, minutes=max(1, int(timeout_sec) // 60)))
            partial = result_container.get("data", {})
            partial = dict(partial) if isinstance(partial, dict) else {}
            logger.warning(
                f"[snapshot] Timed out scanning '{path}' after {timeout_sec}s "
                f"— using {len(partial)} partial file(s) found so far "
                f"(background scan stopped)"
            )
            return partial

        if exception_container.get("error"):
            raise exception_container["error"]

        return result_container.get("data", {})

    # -------------------------------------------------
    # UNIX TIMEOUT (SIGALRM)
    # -------------------------------------------------
    else:

        # The alarm must abort the WHOLE scan.  It used to raise TimeoutError,
        # which is an OSError: the scan's own "unreadable folder / file" handlers
        # (``except OSError``) swallowed it, so the timeout silently turned into
        # "skip the folder being listed" and the scan carried on with no timeout
        # left - the rest of that folder then looked deleted.  A BaseException
        # subclass passes through every ``except Exception`` / ``except OSError``.
        class _SnapshotTimeout(BaseException):
            pass

        def _timeout_handler(signum, frame):
            raise _SnapshotTimeout(f"Snapshot scan exceeded {timeout_sec} seconds")

        old_handler = None
        alarm_set = False

        if hasattr(signal, "SIGALRM") and timeout_sec > 0:
            try:
                old_handler = signal.signal(signal.SIGALRM, _timeout_handler)
                signal.alarm(timeout_sec)
                alarm_set = True
            except Exception:
                alarm_set = False

        try:
            return _do_scan()

        except _SnapshotTimeout:
            # Same contract as the Windows thread-timeout branch above.
            if not partial_ok:
                # A backup must never treat a half-finished (or empty) scan as
                # the whole share: every file not seen yet would look deleted.
                logger.error(
                    f"[snapshot] Timed out scanning '{path}' after {timeout_sec}s "
                    f"- failing the run instead of using a partial file list")
                raise ScanStalledError(tr(
                    "Scanning '{path}' took longer than {minutes} minutes and was stopped, "
                    "so an incomplete file list is not used.",
                    path=path, minutes=max(1, int(timeout_sec) // 60)))
            partial = result_container.get("data", {})
            partial = dict(partial) if isinstance(partial, dict) else {}
            logger.warning(
                f"[snapshot] Timed out scanning '{path}' after {timeout_sec}s "
                f"- using {len(partial)} partial file(s) found so far"
            )
            return partial

        finally:
            if alarm_set:
                signal.alarm(0)
                if old_handler:
                    signal.signal(signal.SIGALRM, old_handler)


def diff_snapshots(old: Dict, new: Dict, max_deletes: Optional[int] = None, size_only: bool = False) -> List[dict]:
    """Compare two snapshots and return a list of change records.

    max_deletes: optional cap on the number of "deleted" entries returned.
    The default (None) records EVERY deletion.  A cap used to default to 500,
    but the caller replaces the baseline snapshot with the new one right
    afterwards, so any deletion beyond the cap was never reported by a later
    run either: emptying a folder of 700 files left 200 of them recorded
    nowhere (no delete marker / history row, and a restore chain resurrected
    them).  Walking the old snapshot is cheap; only pass a cap when the result
    is used for display and the dropped entries do not matter.

    size_only: when True and both hashes are empty, treat a file as modified
    only when its *size* differs — mtime is ignored entirely.  Use this for
    destination-folder poll watches where robocopy may preserve the source
    file's original mtime, causing spurious "modified" events on every poll
    cycle even though the file has not actually changed.
    """

    changes = []

    # Added / modified — always check every new file (usually tiny set)
    for rel, meta in new.items():
        if rel not in old:
            changes.append({
                "type": "added",
                "path": rel,
                "old_hash": None,
                "new_hash": meta["hash"],
                "size": meta["size"],
            })
        elif old[rel]["hash"] != meta["hash"] or (
            # Fix: when both hashes are "" (file was seed-skipped on a previous
            # first backup and its hash was never backfilled), fall back to
            # mtime+size comparison so changed files are not silently missed.
            # Without this, diff_snapshots would compare "" == "" → not modified,
            # and incremental backups would never copy changed files again.
            #
            # Note: FAT-based SMB shares have ~2-second mtime precision
            # and Python's stat().st_mtime can return slightly different float
            # values for the same unchanged file across network calls.  Use a 2-second
            # tolerance so a file whose mtime shifts by <2 s (but size stays the
            # same) is NOT treated as modified.  This prevents the 10 GB re-copy
            # loop seen with robocopy-backed sync-mode watches on SMB sources.
            #
            # size_only=True: destination-folder poll watches use robocopy which
            # preserves the source mtime; each os.stat() over SMB can return a
            # slightly different float for the same file, making mtime unreliable.
            # When size_only is set we ignore mtime entirely and only flag genuine
            # size differences, eliminating the perpetual "modified" spam on dest
            # watches when the actual file content has not changed.
            old[rel]["hash"] == "" and meta["hash"] == "" and (
                old[rel].get("size") != meta.get("size") or
                (not size_only and abs((old[rel].get("mtime") or 0.0) - (meta.get("mtime") or 0.0)) > 2.0)
            )
        ):
            changes.append({
                "type": "modified",
                "path": rel,
                "old_hash": old[rel]["hash"],
                "new_hash": meta["hash"],
                "size": meta["size"],
            })

    # Deleted — every path in the old snapshot that is gone from the new one
    deleted_changes = []
    delete_count = 0
    for rel, meta in old.items():
        if rel not in new:
            if max_deletes is not None and delete_count >= max_deletes:
                break
            deleted_changes.append({
                "type": "deleted",
                "path": rel,
                "old_hash": meta["hash"],
                "new_hash": None,
                "size": meta["size"],
            })
            delete_count += 1

    # Return deletions FIRST so the history timeline is correct when both a
    # deletion and an addition are detected in the same poll cycle.
    # (e.g. a coworker deletes testfile_10gb.dat and adds IMG_0019.pdf — the
    # deletion happened first and should appear first in the history log.)
    return deleted_changes + changes


# ─── BackupIndex ──────────────────────────────────────────────────────────────

class BackupIndex:
    """
    In-memory cache of all backup manifests so list_backups() doesn't
    re-scan the disk on every API call (which gets slow with many backups).

    Invalidated whenever a backup is created or deleted.
    Thread-safe via a single lock.
    """
    _instance = None
    _lock = threading.Lock()

    # Seconds a cached listing is trusted.  invalidate() only runs when THIS
    # process finishes a backup, so without an expiry the cache never noticed
    # anything else: a share that was offline on the first call stayed "empty"
    # until the next backup, and backup folders deleted by hand (old backups
    # are removed manually) kept being listed - the integrity scheduler then
    # validated a folder that no longer existed and raised a false FAILED alert.
    CACHE_TTL_SECONDS = 30.0

    def __new__(cls):
        if cls._instance is None:
            cls._instance = super().__new__(cls)
            cls._instance._cache: Dict[str, list] = {}   # destination → sorted backups
            cls._instance._dirty: set = set()
            cls._instance._loaded_at: Dict[str, float] = {}   # destination → time.monotonic()
            # destination → number of invalidate() calls.  get() rebuilds outside
            # the lock; if an invalidate() lands meanwhile the rebuilt listing
            # is already stale and must not be cached (the dirty flag it
            # cleared would otherwise be lost for a whole CACHE_TTL_SECONDS).
            cls._instance._gen: Dict[str, int] = {}
        return cls._instance

    def _norm(self, destination: str) -> str:
        """
        Return a canonical cache key for *destination* so that paths that
        refer to the same directory but differ only in slash style
        (e.g. ``D:/backups`` vs ``D:\\backups``) always map to the same
        entry.  This prevents a stale-cache bug where run_backup() calls
        invalidate() with a backslash path (after _fix_path) while
        list_backups() is called from desktop_app with a forward-slash path
        from config.json, causing the cache to never be invalidated and
        always returning an empty list for the "backups" watch.
        """
        try:
            return str(Path(_fix_path(destination)).resolve())
        except Exception:
            return destination

    def invalidate(self, destination: str):
        with self._lock:
            _k = self._norm(destination)
            self._dirty.add(_k)
            self._gen[_k] = self._gen.get(_k, 0) + 1

    def get(self, destination: str, watch_id: Optional[str] = None) -> List[dict]:
        destination = self._norm(destination)
        with self._lock:
            _age = time.monotonic() - self._loaded_at.get(destination, float("-inf"))
            if (destination not in self._dirty and destination in self._cache
                    and _age < self.CACHE_TTL_SECONDS):
                backups = self._cache.get(destination, [])
                if watch_id:
                    return [b for b in backups if b.get("watch_id") == watch_id]
                return list(backups)
            self._dirty.discard(destination)
            _gen_seen = self._gen.get(destination, 0)

        # Rebuild outside the lock so other threads aren't blocked during disk I/O
        dest = Path(destination)
        backups = []
        if dest.exists():
            # Collect all directories to scan: top-level versioned dirs +
            # sync-mode metadata dirs inside .backupsys_meta subfolders.
            _scan_dirs = []
            for d in dest.iterdir():
                if not d.is_dir():
                    continue
                if d.name == ".backupsys_meta":
                    # Sync-mode metadata: each sub-subfolder is one backup run
                    try:
                        for _sd in d.iterdir():
                            if _sd.is_dir():
                                _scan_dirs.append(_sd)
                    except Exception:
                        pass
                else:
                    _scan_dirs.append(d)
            for d in sorted(_scan_dirs, key=lambda p: p.name, reverse=True):
                manifest_p = d / "MANIFEST.json"
                if not manifest_p.exists():
                    continue
                try:
                    with open(manifest_p, encoding="utf-8-sig") as f:
                        m = json.load(f)
                except Exception:
                    continue
                if not isinstance(m, dict):
                    continue    # "null" / "[]" in a damaged manifest must not break the listing
                m["backup_dir"]  = str(d)
                hp = d / "BACKUP.sha256"
                try:
                    m["backup_hash"] = hp.read_text(encoding="utf-8").split()[0] if hp.exists() else "N/A"
                except (OSError, ValueError, IndexError):
                    m["backup_hash"] = "N/A"   # unreadable/empty hash file must not hide the whole backup
                if "status" not in m:
                    m["status"] = "success" if m.get("files_copied", 0) > 0 else "failed"
                backups.append(m)

        with self._lock:
            if self._gen.get(destination, 0) != _gen_seen:
                # Invalidated while we were reading the disk: serve this result
                # once but leave the entry dirty so the next call re-reads.
                self._dirty.add(destination)
            elif dest.exists():
                self._cache[destination] = backups
                self._loaded_at[destination] = time.monotonic()
            else:
                # Missing / unreachable destination: do not remember "no
                # backups" - the share may simply be offline right now.
                self._cache.pop(destination, None)
                self._loaded_at.pop(destination, None)

        if watch_id:
            return [b for b in backups if b.get("watch_id") == watch_id]
        return list(backups)


    def get_by_id(self, destination: str, backup_id: str) -> Optional[Tuple[str, dict]]:
        for b in self.get(destination):
            if b.get("backup_id") == backup_id:
                return b["backup_dir"], b
        return None

    def get_watch_ids(self, destination: str) -> List[dict]:
        """Return distinct watches that have at least one backup."""
        seen: Dict[str, str] = {}
        for b in self.get(destination):
            wid = b.get("watch_id")
            if wid and wid not in seen:
                seen[wid] = b.get("watch_name", wid)
        return [{"id": k, "name": v} for k, v in seen.items()]

    def get_watch_disk_usage(self, destination: str, watch_id: str) -> int:
        """Return total disk bytes used by all backups for a watch.
        Uses manifest's stored total_size_bytes when available (avoids re-scan).
        """
        total = 0
        for b in self.get(destination, watch_id):
            manifest_bytes = b.get("total_size_bytes", 0)
            if manifest_bytes:
                total += manifest_bytes
            else:
                bd = b.get("backup_dir")
                if bd:
                    total += _safe_size(bd)
        return total


_backup_index = BackupIndex()


# ─── Backup ───────────────────────────────────────────────────────────────────

def _safe_size(path: str) -> int:
    p = Path(path)
    if not p.exists():
        return 0
    if p.is_file():
        try:
            return p.stat().st_size
        except Exception:
            return 0
    total = 0
    for f in p.rglob("*"):
        if f.is_file():
            try:
                total += f.stat().st_size
            except Exception:
                logger.debug('[suppressed] Exception ignored.', exc_info=True)
                pass
    return total


def _human_size(n) -> str:
    if not n or n < 0:
        return "0 B"
    n = int(n)
    for unit in ("B", "KB", "MB", "GB"):
        # Compare the ROUNDED value: 1048575 B is 1023.999 KB, which printed
        # as "1024.0 KB" instead of "1.0 MB".
        if n < 1024 and (unit == "B" or round(n, 1) < 1024):
            # Bytes are whole numbers — no decimal needed
            return f"{n} {unit}" if unit == "B" else f"{n:.1f} {unit}"
        n /= 1024
    return f"{n:.1f} TB"

# ─── Encryption helpers ──────────────────────────────────────────────────────

def generate_encryption_key() -> str:
    """Generate a new encryption key (44 characters, URL-safe base64)."""
    if not CRYPTO_AVAILABLE:
        raise RuntimeError("cryptography library not installed")
    return Fernet.generate_key().decode('utf-8')


# ─── Streaming AES-256-GCM encryption (no file-size limit) ───────────────────
#
# File format  (v2, magic = b'BACKENC1'):
#   [8]  magic  b'BACKENC1'
#   [12] nonce_seed   random bytes; per-chunk nonce = seed XOR little-endian chunk index
#   Repeated until EOF:
#     [4]  uint32 LE  length of encrypted chunk (ciphertext + 16-byte GCM tag)
#     [N]  encrypted chunk  (AES-256-GCM, tag appended by hazmat)
#   [4]  uint32 LE  0x00000000  — EOF sentinel
#
# The Fernet key (32 raw bytes from URL-safe base64) is re-derived to an
# AES-256 key via HKDF-SHA256 so the same user-visible key works for both
# legacy Fernet files and new streaming files.
#
# Backward compat:
#   _decrypt_file() sniffs the first 8 bytes:
#     b'BACKENC1' → streaming AES-GCM (this format)
#     anything else → legacy Fernet

_AES_MAGIC   = b"BACKENC1"
_AES_CHUNK   = 1 * 1024 * 1024   # 1 MB plaintext per chunk


def _derive_aes_key(raw_key_bytes: bytes) -> bytes:
    """Derive a 32-byte AES-256 key via HKDF-SHA256 (RFC 5869).

    Uses cryptography.hazmat HKDF when available; falls back to a pure-stdlib
    HKDF implementation so the function works even if the cryptography package's
    kdf sub-package is broken or missing.
    """
    try:
        from cryptography.hazmat.primitives.kdf.hkdf import HKDF
        from cryptography.hazmat.primitives import hashes
        from cryptography.hazmat.backends import default_backend
        return HKDF(
            algorithm=hashes.SHA256(),
            length=32,
            salt=None,
            info=b"BackupSys-AES-GCM-v1",
            backend=default_backend(),
        ).derive(raw_key_bytes)
    except (ImportError, Exception):
        # Pure-stdlib HKDF-SHA256 (RFC 5869) — no external dependencies.
        import hashlib, hmac
        hash_len = 32  # SHA-256 output length
        salt = b"\x00" * hash_len          # HKDF spec: salt defaults to HashLen zeros
        info = b"BackupSys-AES-GCM-v1"
        length = 32
        # Extract
        prk = hmac.new(salt, raw_key_bytes, hashlib.sha256).digest()
        # Expand
        t = b""
        okm = b""
        for i in range(1, -(-length // hash_len) + 1):  # ceil(length / hash_len)
            t = hmac.new(prk, t + info + bytes([i]), hashlib.sha256).digest()
            okm += t
        return okm[:length]


def _validate_key(key: str) -> bytes:
    """Validate and return the 32 raw bytes of an encryption key string."""
    import base64 as _b64
    try:
        raw = _b64.urlsafe_b64decode(key + "==")
        if len(raw) != 32:
            raise ValueError("decoded key must be 32 bytes")
        return raw
    except Exception:
        raise ValueError(
            "Invalid encryption key (must be 44-char URL-safe base64, 32 bytes decoded). "
            "Generate one with: python -c \"from backup_engine import generate_encryption_key; "
            "print(generate_encryption_key())\""
        )


def _remove_partial(path: str) -> None:
    """Best-effort delete of a half-written output file."""
    try:
        if os.path.exists(path):
            os.remove(path)
    except OSError:
        pass


def _encrypt_file(src_path: str, dest_path: str, key: str,
                  cancel_event=None, pause_event=None, throttler=None) -> str:
    """Encrypt a file using streaming AES-256-GCM (or Fernet fallback).

    ``cancel_event`` / ``pause_event`` / ``throttler`` behave as in the plain and
    compressed copy paths: a cancel (also while paused) raises InterruptedError
    between chunks, and the bandwidth limit is applied per chunk.  Whatever fails
    or is cancelled, no partial ciphertext is left at *dest_path* - a truncated
    file there would look like a finished backup copy.

    Processes the source in 1 MB chunks so arbitrarily large files are
    supported with constant ~2 MB RAM overhead.  Returns the SHA-256 hex
    digest of the *ciphertext* written to dest_path.

    Legacy Fernet files written by earlier BackupSys versions are still
    decryptable via _decrypt_file() — only new writes use this format.
    When the hazmat sub-package (AESGCM) is unavailable, falls back to
    Fernet so encryption still works on broken cryptography installs.
    """
    if not CRYPTO_AVAILABLE:
        raise RuntimeError("cryptography library not installed")

    try:
        if not HAZMAT_AVAILABLE:
            raise ImportError("hazmat unavailable, use Fernet fallback")

        import struct
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM

        raw_key  = _validate_key(key)
        aes_key  = _derive_aes_key(raw_key)
        cipher   = AESGCM(aes_key)

        # 12-byte random seed; per-chunk nonce = seed XOR little-endian chunk index
        import os as _os
        nonce_seed = _os.urandom(12)

        out_hash = hashlib.sha256()

        with open(src_path, "rb") as f_in, open(dest_path, "wb") as f_out:
            # Header
            header = _AES_MAGIC + nonce_seed
            f_out.write(header)
            out_hash.update(header)

            chunk_idx = 0
            while True:
                if pause_event is not None and not pause_event.is_set():
                    while not pause_event.is_set():
                        if cancel_event is not None and cancel_event.is_set():
                            raise InterruptedError("Backup cancelled by user")
                        pause_event.wait(timeout=0.25)
                if cancel_event is not None and cancel_event.is_set():
                    raise InterruptedError("Backup cancelled by user")
                plaintext = f_in.read(_AES_CHUNK)
                if not plaintext:
                    break
                if throttler:
                    try:
                        throttler.throttle(len(plaintext))
                    except Exception:
                        logger.debug("[suppressed] throttler failed", exc_info=True)
                # Per-chunk nonce: XOR seed with little-endian index
                idx_bytes = struct.pack("<Q", chunk_idx)[:12].ljust(12, b"\x00")
                nonce = bytes(a ^ b for a, b in zip(nonce_seed, idx_bytes))
                ciphertext = cipher.encrypt(nonce, plaintext, None)  # 16-byte GCM tag appended
                if not isinstance(ciphertext, bytes):
                    raise RuntimeError("AESGCM.encrypt did not return bytes — hazmat may be broken")
                length_field = struct.pack("<I", len(ciphertext))
                f_out.write(length_field)
                out_hash.update(length_field)
                f_out.write(ciphertext)
                out_hash.update(ciphertext)
                chunk_idx += 1

            # EOF sentinel
            eof = struct.pack("<I", 0)
            f_out.write(eof)
            out_hash.update(eof)

        return out_hash.hexdigest()

    except InterruptedError:
        _remove_partial(dest_path)
        raise                       # a cancel is not an encryption failure
    except (ImportError, RuntimeError) as _hazmat_err:
        # Fallback: use Fernet (confirmed working even on broken hazmat installs)
        logger.debug("AES-GCM unavailable (%s); falling back to Fernet encryption", _hazmat_err)
        try:
            _validate_key(key)
            cipher_f = Fernet(key.encode())
            with open(src_path, "rb") as f:
                plaintext = f.read()
            ciphertext_f = cipher_f.encrypt(plaintext)
            h = hashlib.sha256(ciphertext_f).hexdigest()
            with open(dest_path, "wb") as f:
                f.write(ciphertext_f)
            return h
        except Exception as e_fernet:
            _remove_partial(dest_path)
            raise RuntimeError(f"Encryption failed for {Path(src_path).name}: {e_fernet}")

    except Exception as e:
        _remove_partial(dest_path)
        raise RuntimeError(f"Encryption failed for {Path(src_path).name}: {e}")


def _encrypt_bytes(data: bytes, key: str) -> bytes:
    """Encrypt raw bytes with AES-256-GCM (same streaming format as _encrypt_file).

    Used for small in-memory payloads like MANIFEST.json content.
    Returns the complete ciphertext blob (header + chunks + EOF sentinel).
    Falls back to Fernet when hazmat is unavailable.
    """
    if HAZMAT_AVAILABLE:
        import struct
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        import io, os as _os

        raw_key  = _validate_key(key)
        aes_key  = _derive_aes_key(raw_key)
        cipher   = AESGCM(aes_key)
        nonce_seed = _os.urandom(12)

        out = io.BytesIO()
        out.write(_AES_MAGIC + nonce_seed)

        for chunk_idx, offset in enumerate(range(0, len(data), _AES_CHUNK)):
            plaintext = data[offset:offset + _AES_CHUNK]
            idx_bytes = struct.pack("<Q", chunk_idx)[:12].ljust(12, b"\x00")
            nonce     = bytes(a ^ b for a, b in zip(nonce_seed, idx_bytes))
            ciphertext = cipher.encrypt(nonce, plaintext, None)
            out.write(struct.pack("<I", len(ciphertext)))
            out.write(ciphertext)

        out.write(struct.pack("<I", 0))  # EOF sentinel
        return out.getvalue()
    else:
        # Fernet fallback
        _validate_key(key)
        return Fernet(key.encode()).encrypt(data)


def _decrypt_bytes(data: bytes, key: str) -> bytes:
    """Decrypt bytes produced by _encrypt_bytes.

    Supports both streaming AES-256-GCM format and Fernet fallback format.
    Raises RuntimeError if decryption fails.
    """
    _validate_key(key)

    if len(data) >= 8 and data[:8] == _AES_MAGIC:
        # Streaming AES-256-GCM format
        import struct
        from cryptography.hazmat.primitives.ciphers.aead import AESGCM
        import io

        raw_key = _validate_key(key)
        aes_key = _derive_aes_key(raw_key)
        cipher  = AESGCM(aes_key)

        buf = io.BytesIO(data)
        buf.read(8)           # skip magic
        nonce_seed = buf.read(12)

        out = io.BytesIO()
        chunk_idx = 0
        while True:
            len_field = buf.read(4)
            if len(len_field) < 4:
                # The EOF sentinel (length 0) is mandatory.  Silently accepting
                # its absence let a truncated blob (cut at a chunk boundary)
                # decrypt "successfully" to a shorter plaintext.
                raise RuntimeError("encrypted data is truncated (EOF marker missing)")
            clen = struct.unpack("<I", len_field)[0]
            if clen == 0:
                break
            ciphertext = buf.read(clen)
            if len(ciphertext) != clen:
                raise RuntimeError("encrypted data is truncated (incomplete chunk)")
            idx_bytes  = struct.pack("<Q", chunk_idx)[:12].ljust(12, b"\x00")
            nonce      = bytes(a ^ b for a, b in zip(nonce_seed, idx_bytes))
            out.write(cipher.decrypt(nonce, ciphertext, None))
            chunk_idx += 1

        return out.getvalue()
    else:
        # Fernet format (fallback path or legacy)
        return Fernet(key.encode()).decrypt(data)


def _decrypt_file(src_path: str, dest_path: str, key: str) -> None:
    """Decrypt a file.  Auto-detects format: streaming AES-GCM (v2) or legacy/fallback Fernet (v1)."""
    if not CRYPTO_AVAILABLE:
        raise RuntimeError("cryptography library not installed")

    try:
        with open(src_path, "rb") as fh:
            magic = fh.read(8)

        if magic == _AES_MAGIC:
            # ── Streaming AES-256-GCM ─────────────────────────────────────────
            if not HAZMAT_AVAILABLE:
                raise RuntimeError(
                    "This backup was encrypted with AES-GCM but the hazmat "
                    "sub-package is unavailable on this install. "
                    "Please reinstall the cryptography package."
                )
            import struct
            from cryptography.hazmat.primitives.ciphers.aead import AESGCM

            raw_key = _validate_key(key)
            aes_key = _derive_aes_key(raw_key)
            cipher  = AESGCM(aes_key)

            with open(src_path, "rb") as f_in, open(dest_path, "wb") as f_out:
                f_in.read(8)  # skip magic (already read above)
                nonce_seed = f_in.read(12)
                chunk_idx  = 0
                while True:
                    len_field = f_in.read(4)
                    if len(len_field) < 4:
                        # Mandatory EOF sentinel missing -> the file was truncated
                        # (e.g. an interrupted upload cut at a chunk boundary).
                        # Do not hand back a silently shortened plaintext.
                        raise RuntimeError("file is truncated (EOF marker missing)")
                    clen = struct.unpack("<I", len_field)[0]
                    if clen == 0:
                        break   # EOF sentinel
                    ciphertext = f_in.read(clen)
                    if len(ciphertext) != clen:
                        raise RuntimeError("file is truncated (incomplete chunk)")
                    idx_bytes  = struct.pack("<Q", chunk_idx)[:12].ljust(12, b"\x00")
                    nonce      = bytes(a ^ b for a, b in zip(nonce_seed, idx_bytes))
                    plaintext  = cipher.decrypt(nonce, ciphertext, None)
                    f_out.write(plaintext)
                    chunk_idx += 1
        else:
            # ── Fernet (v1 legacy or hazmat-fallback) ─────────────────────────
            _validate_key(key)
            cipher = Fernet(key.encode())
            with open(src_path, "rb") as f:
                ciphertext = f.read()
            plaintext = cipher.decrypt(ciphertext)
            with open(dest_path, "wb") as f:
                f.write(plaintext)

    except Exception as e:
        # Never leave a partially decrypted (or empty) file behind that could be
        # mistaken for a good restore.
        try:
            if os.path.exists(dest_path):
                os.remove(dest_path)
        except OSError:
            pass
        raise RuntimeError(f"Decryption failed for {Path(src_path).name}: {e}")


# ── OS-generated junk files ───────────────────────────────────────────────────
# Files the OS creates automatically (Explorer thumbnail caches, folder-view
# settings, macOS Finder metadata) — no user data.  Skipped on every cloud
# upload so a watch's destinations agree on file count (previously Drive showed
# "5 uploaded" while the SMB dest held 4, the extra being Thumbs.db).
# NOTE: kept in sync with the identical helper in transport_utils.py.  Defined
# locally here because the gdrive uploader must work even when transport_utils
# (and its optional deps) failed to import.
_OS_JUNK_EXACT = {
    "thumbs.db", "ehthumbs.db", "ehthumbs_vista.db",
    "desktop.ini", ".ds_store", "icon\r",
}

def _is_os_junk(name: str) -> bool:
    """True if *name* is an OS-generated junk file that should never be uploaded."""
    n = name.lower()
    if n in _OS_JUNK_EXACT:
        return True
    if n.startswith("thumbcache_") and n.endswith(".db"):
        return True
    if n.startswith("._"):   # macOS AppleDouble resource forks
        return True
    return False


def upload_to_gdrive(local_dir: str, cloud_config: dict, allowed_rel_paths: Optional[set] = None) -> dict:
    """Upload backup folder to Google Drive using OAuth user credentials.

    Reuses existing folders/files rather than creating duplicates on every run.
    Internal backup metadata (MANIFEST.json, BACKUP.sha256) are never uploaded.
    """
    try:
        from google.oauth2.credentials import Credentials
        from googleapiclient.discovery import build
        from googleapiclient.http import MediaFileUpload
    except ImportError:
        return {"ok": False, "error": "google libs not installed — run: pip install google-api-python-client google-auth"}
    try:
        creds = Credentials(
            token=cloud_config.get("access_token"),
            refresh_token=cloud_config.get("refresh_token"),
            token_uri="https://oauth2.googleapis.com/token",
            client_id=cloud_config.get("client_id"),
            client_secret=cloud_config.get("client_secret"),
        )
        folder_id = cloud_config.get("folder_id", "")
        service   = build("drive", "v3", credentials=creds)
        import time as _time
        ld        = Path(local_dir)
        uploaded  = 0
        skipped   = 0   # files already on Drive with matching content (not re-uploaded)
        uploaded_names: List[str] = []   # rel paths actually pushed this run (for History)
        _uploaded_bytes = 0
        _upload_secs    = 0.0

        def _log_upload_speed(name: str, size_bytes: int, secs: float):
            """Record and log throughput so a slow link (SMB read vs Drive HTTP)
            can be diagnosed from the activity log.  Only logs sizeable files to
            avoid spamming the log with tiny screenshots."""
            nonlocal _uploaded_bytes, _upload_secs
            if size_bytes > 0:
                _uploaded_bytes += size_bytes
                _upload_secs    += max(secs, 0.0)
            if size_bytes >= 8 * 1024 * 1024 and secs > 0.05:
                _mbps = (size_bytes / secs) / (1024 * 1024)
                logger.info(
                    f"☁ gdrive: uploaded '{name}' {_human_size(size_bytes)} "
                    f"in {secs:.1f}s = {_mbps:.1f} MB/s"
                )

        # ── Fast requests-based streaming uploader ───────────────────────────
        # googleapiclient uploads through httplib2, whose throughput caps far
        # below the link speed (~1-2 MB/s regardless of bandwidth) and adds ~2s
        # of round-trip overhead per file.  A plain requests streaming PUT
        # saturates the connection.  The googleapiclient path below is kept as
        # an automatic fallback if anything in here fails.
        try:
            import requests as _requests
            from google.auth.transport.requests import Request as _GARequest
            _fast_http = True
        except Exception:
            _fast_http = False

        def _fresh_token() -> str:
            try:
                if not getattr(creds, "valid", False):
                    creds.refresh(_GARequest())
            except Exception:
                logger.debug("[gdrive] token refresh failed", exc_info=True)
            return creds.token or cloud_config.get("access_token", "")

        def _requests_upload(fp: Path, name: str, parent_id: str, existing_id: str = "") -> bool:
            """Stream-upload fp via the Drive resumable protocol using requests.
            Returns True on success; False signals the caller to fall back to the
            (slow) httplib2 path so an upload never silently fails."""
            if not _fast_http:
                return False
            try:
                size = fp.stat().st_size

                def _start(token: str):
                    hdr = {
                        "Authorization": f"Bearer {token}",
                        "Content-Type": "application/json; charset=UTF-8",
                        "X-Upload-Content-Length": str(size),
                    }
                    if existing_id:
                        url  = f"https://www.googleapis.com/upload/drive/v3/files/{existing_id}?uploadType=resumable"
                        body = {}
                        return _requests.patch(url, headers=hdr, data=json.dumps(body), timeout=60)
                    url  = "https://www.googleapis.com/upload/drive/v3/files?uploadType=resumable"
                    body = {"name": name, "parents": [parent_id]}
                    return _requests.post(url, headers=hdr, data=json.dumps(body), timeout=60)

                r = _start(_fresh_token())
                if r.status_code == 401:            # token expired mid-run → refresh once
                    r = _start(_fresh_token())
                # A quota error (403 storageQuotaExceeded) is terminal for this
                # file — the httplib2 fallback would just hit the same wall.
                # Raise so the caller records it as failed and moves on to the
                # next (smaller) file instead of aborting the whole batch.
                if r.status_code == 403 and "storagequota" in (r.text or "").lower():
                    raise RuntimeError(
                        "storageQuotaExceeded: Google Drive storage quota exceeded "
                        "(file does not fit in remaining space)"
                    )
                r.raise_for_status()
                upload_url = r.headers.get("Location")
                if not upload_url:
                    return False

                # Stream the file body in one PUT — requests/urllib3 reads it in
                # chunks and saturates the link (no full-file buffering in RAM).
                with open(fp, "rb") as f:
                    put = _requests.put(
                        upload_url,
                        headers={"Content-Length": str(size)},
                        data=f if size > 0 else b"",
                        timeout=None,
                    )
                if put.status_code == 403 and "storagequota" in (put.text or "").lower():
                    raise RuntimeError(
                        "storageQuotaExceeded: Google Drive storage quota exceeded "
                        "(file does not fit in remaining space)"
                    )
                put.raise_for_status()
                return True
            except Exception as _e:
                # Quota errors are terminal — propagate so the batch skips this
                # file rather than wasting time on the httplib2 fallback.
                if "storagequota" in str(_e).lower():
                    raise
                logger.warning(
                    f"☁ gdrive: fast upload failed for '{name}' ({_e}) "
                    f"— falling back to slow httplib2 path"
                )
                return False

        # Files at/above this size are skipped on a SIZE match alone (no local
        # md5) — hashing many GB every run would itself be slow and defeats the
        # purpose. Smaller files still get a full size+md5 verification.
        _MD5_MAX_BYTES = 256 * 1024 * 1024   # 256 MB

        def _local_md5(path: Path) -> str:
            h = hashlib.md5()
            with open(path, "rb") as f:
                for chunk in iter(lambda: f.read(4 * 1024 * 1024), b""):
                    h.update(chunk)
            return h.hexdigest()

        # Internal backup metadata — never upload to cloud storage
        _SKIP = {"MANIFEST.json", "BACKUP.sha256"}

        # Quote a value for a Drive query string.  The Drive API only accepts
        # single-quoted string literals with '\' and "'" backslash-escaped —
        # repr() emits a DOUBLE-quoted string for names containing an apostrophe
        # (e.g. "John's report.docx"), which the API rejects with a 400 error.
        def _q(value: str) -> str:
            return "'" + str(value).replace("\\", "\\\\").replace("'", "\\'") + "'"

        # Find an existing folder by name under parent, or create it
        def _find_or_create_folder(name: str, parent_id: str) -> str:
            q = (
                f"name = {_q(name)} "
                f"and mimeType = 'application/vnd.google-apps.folder' "
                f"and {_q(parent_id)} in parents "
                f"and trashed = false"
            )
            res = service.files().list(q=q, fields="files(id)", pageSize=1).execute()
            files = res.get("files", [])
            if files:
                return files[0]["id"]
            meta = {
                "name": name,
                "mimeType": "application/vnd.google-apps.folder",
                "parents": [parent_id],
            }
            return service.files().create(body=meta, fields="id").execute()["id"]

        # Threshold above which we use resumable (chunked) uploads.  Below it a
        # simple one-shot upload is faster: resumable adds 2-3 extra HTTP round
        # trips (session init + finalize) that dominate for small files like
        # screenshots.  Large files must stay resumable (a one-shot upload would
        # buffer the whole file in memory) and get an explicit large chunk size
        # to minimise per-chunk round trips.
        _RESUMABLE_THRESHOLD = 32 * 1024 * 1024    # 32 MB
        _UPLOAD_CHUNK        = 100 * 1024 * 1024   # 100 MB (multiple of 256 KB)

        def _media_for(path: str, size: int) -> "MediaFileUpload":
            if size >= _RESUMABLE_THRESHOLD:
                return MediaFileUpload(path, resumable=True, chunksize=_UPLOAD_CHUNK)
            return MediaFileUpload(path, resumable=False)

        # Upload a file — overwrite if it already exists, otherwise create.
        # upload_name lets the caller specify a display name different from fp.name
        # (used when decompressing .gz files so the original filename is preserved).
        def _upload_file(fp: Path, parent_id: str, upload_name: str = "") -> bool:
            """Upload fp to Drive. Returns True if uploaded, False if skipped
            because an identical copy is already there. Skipping unchanged files
            (esp. large ones) is what keeps re-runs fast — mirrors robocopy's
            same-size skip for the SMB path."""
            name  = upload_name or fp.name
            q = (
                f"name = {_q(name)} "
                f"and {_q(parent_id)} in parents "
                f"and trashed = false"
            )
            res = service.files().list(
                q=q, fields="files(id, size, md5Checksum)", pageSize=1
            ).execute()
            existing = res.get("files", [])

            try:
                _fsize = fp.stat().st_size
            except OSError:
                _fsize = -1

            if existing:
                ex = existing[0]
                try:
                    local_size = fp.stat().st_size
                    remote_size = int(ex.get("size") or -1)
                except (OSError, ValueError):
                    local_size, remote_size = -1, -2  # force upload on stat failure
                if local_size >= 0 and local_size == remote_size:
                    # Size matches. For large files trust it (avoid hashing GBs);
                    # for smaller files also verify md5 for correctness.
                    if local_size >= _MD5_MAX_BYTES:
                        return False  # skip — unchanged large file
                    remote_md5 = ex.get("md5Checksum")
                    if remote_md5 and _local_md5(fp) == remote_md5:
                        return False  # skip — verified identical
                # Content differs (or couldn't verify) → overwrite in place.
                _t0 = _time.monotonic()
                if not _requests_upload(fp, name, parent_id, existing_id=ex["id"]):
                    service.files().update(
                        fileId=ex["id"],
                        media_body=_media_for(str(fp), _fsize),
                    ).execute()
                _log_upload_speed(name, _fsize, _time.monotonic() - _t0)
            else:
                _t0 = _time.monotonic()
                if not _requests_upload(fp, name, parent_id):
                    meta = {"name": name, "parents": [parent_id]}
                    service.files().create(
                        body=meta,
                        media_body=_media_for(str(fp), _fsize),
                        fields="id",
                    ).execute()
                _log_upload_speed(name, _fsize, _time.monotonic() - _t0)
            return True

        # Resolve the top-level watch folder (reuse if exists).
        # Prefer an explicit per-watch folder name (set by the desktop app to the
        # WATCH name) so multiple watches sharing one Drive folder each get their
        # own subfolder instead of colliding on a generic destination basename
        # (e.g. "1").  Falls back to the backup dir's name for other callers.
        top_parent    = folder_id if folder_id else "root"
        _top_name     = (cloud_config.get("gdrive_folder_name") or "").strip() or ld.name
        run_folder_id = _find_or_create_folder(_top_name, top_parent)

        _folder_cache: dict = {"": run_folder_id}

        def _get_or_create_folder(rel_parts):
            path_key  = ""
            parent_id = run_folder_id
            for part in rel_parts:
                path_key = path_key + "/" + part if path_key else part
                if path_key not in _folder_cache:
                    _folder_cache[path_key] = _find_or_create_folder(part, parent_id)
                parent_id = _folder_cache[path_key]
            return parent_id

        import gzip as _gzip
        import tempfile as _tempfile

        # NO-DELETE POLICY: BackupSys never deletes files, so the former upfront
        # sweep that removed pre-existing .gz files from the Google Drive run
        # folder has been removed.

        # Build the iterable of files to upload.
        # If allowed_rel_paths is provided (populated from the backup snapshot),
        # only upload those specific files — this prevents stray folders that happen
        # to exist in the destination (e.g. Monthly/Weekly leftover dirs) from being
        # mirrored to GDrive.  Without the filter, rglob("*") would blindly upload
        # everything, including directories that were never part of this backup.
        if allowed_rel_paths is not None:
            _candidates = []
            for rel_str in allowed_rel_paths:
                fp_candidate = ld / rel_str
                if fp_candidate.is_file():
                    _candidates.append(fp_candidate)
        else:
            _candidates = [fp for fp in ld.rglob("*") if fp.is_file()]

        failed_names: List[str] = []   # files that errored (e.g. too big for quota)
        quota_exceeded = False
        for fp in _candidates:
            # Skip internal metadata, deletion markers, and OS-generated junk
            if fp.name in _SKIP or fp.name.endswith(".DELETED") or _is_os_junk(fp.name):
                continue

            rel       = fp.relative_to(ld)
            parent_id = _get_or_create_folder(list(rel.parts[:-1]))

            # A failure on one file (e.g. a huge file that exceeds the Drive
            # quota) must NOT abort the whole batch — otherwise small files that
            # would fit never get uploaded.  Catch per-file, record, and move on.
            try:
                # Decompress .gz files before uploading so Google Drive/Sheets
                # can open them natively (e.g. "test sheet.xlsx.gz" → "test sheet.xlsx").
                if fp.name.endswith(".gz"):
                    original_name = fp.name[:-3]   # strip .gz suffix
                    tmp_fd, tmp_path = _tempfile.mkstemp(suffix="_" + original_name)
                    os.close(tmp_fd)
                    try:
                        with _gzip.open(str(fp), "rb") as f_in, open(tmp_path, "wb") as f_out:
                            shutil.copyfileobj(f_in, f_out)
                        _did_upload = _upload_file(Path(tmp_path), parent_id, upload_name=original_name)
                    finally:
                        try:
                            os.remove(tmp_path)
                        except OSError:
                            pass
                else:
                    _did_upload = _upload_file(fp, parent_id)
            except Exception as _upl_err:
                failed_names.append(str(rel))
                if "storagequota" in str(_upl_err).lower():
                    quota_exceeded = True
                    logger.warning(
                        f"☁ gdrive: SKIPPED '{rel}' — Drive storage quota exceeded "
                        f"(file too large for remaining space); continuing with other files."
                    )
                else:
                    logger.warning(
                        f"☁ gdrive: SKIPPED '{rel}' — upload error: {_upl_err}; "
                        f"continuing with other files."
                    )
                continue

            if _did_upload:
                uploaded += 1
                # Record the display name that landed on Drive (.gz files are
                # decompressed to their original name before upload).
                uploaded_names.append(
                    str(rel.parent / rel.name[:-3]) if fp.name.endswith(".gz") else str(rel)
                )
            else:
                skipped += 1

        if skipped:
            logger.info(f"☁ gdrive: {uploaded} uploaded, {skipped} skipped (already up-to-date)")
        if failed_names:
            logger.warning(
                f"☁ gdrive: {len(failed_names)} file(s) FAILED to upload"
                + (" — Google Drive storage quota exceeded; free up space, upgrade "
                   "storage, or exclude the large file(s) from this watch"
                   if quota_exceeded else "")
                + f": {', '.join(failed_names[:5])}"
                + (" ..." if len(failed_names) > 5 else "")
            )
        if _uploaded_bytes > 0 and _upload_secs > 0:
            _avg_mbps = (_uploaded_bytes / _upload_secs) / (1024 * 1024)
            logger.info(
                f"☁ gdrive: total {_human_size(_uploaded_bytes)} uploaded in "
                f"{_upload_secs:.1f}s = {_avg_mbps:.1f} MB/s average"
                + ("  ⚠ far below link speed — bottleneck is the Drive HTTP transport, "
                   "not your internet" if _avg_mbps < 5 else "")
            )
        # ok=True as long as at least something got through (or there was simply
        # nothing new to upload). Only a total wipe-out is a hard failure.
        _all_failed = bool(failed_names) and uploaded == 0
        _result = {
            "ok": not _all_failed,
            "uploaded": uploaded,
            "skipped": skipped,
            "uploaded_names": uploaded_names,
            "failed": failed_names,
            "quota_exceeded": quota_exceeded,
            "folder_id": run_folder_id,
        }
        if failed_names:
            _result["error"] = (
                "Google Drive storage quota exceeded"
                if quota_exceeded
                else f"{len(failed_names)} file(s) failed to upload"
            )
        return _result
    except Exception as e:
        return {"ok": False, "error": str(e)}


def download_from_gdrive(cloud_config: dict, local_dest_dir: str) -> dict:
    """Download all backup folders from Google Drive to local directory.

    Downloads all subfolders from the configured folder_id to local_dest_dir.
    Recreates the directory structure locally.
    """
    try:
        from google.oauth2.credentials import Credentials
        from googleapiclient.discovery import build
        from googleapiclient.http import MediaIoBaseDownload
        import io
    except ImportError:
        return {"ok": False, "error": "google libs not installed — run: pip install google-api-python-client google-auth"}
    try:
        creds = Credentials(
            token=cloud_config.get("access_token"),
            refresh_token=cloud_config.get("refresh_token"),
            token_uri="https://oauth2.googleapis.com/token",
            client_id=cloud_config.get("client_id"),
            client_secret=cloud_config.get("client_secret"),
        )
        folder_id = cloud_config.get("folder_id", "")
        service   = build("drive", "v3", credentials=creds)
        ld        = Path(local_dest_dir)
        ld.mkdir(parents=True, exist_ok=True)
        downloaded = 0

        # The root is the folder_id
        root_id = folder_id if folder_id else "root"

        # Recursively download folders and files
        def _download_folder(remote_id: str, local_path: Path):
            nonlocal downloaded
            # List files and folders in this remote folder
            page_token = None
            while True:
                res = service.files().list(
                    q=f"\'{remote_id}\' in parents and trashed = false",
                    fields="nextPageToken, files(id, name, mimeType)",
                    pageToken=page_token
                ).execute()
                for item in res.get("files", []):
                    item_path = local_path / item["name"]
                    if item["mimeType"] == "application/vnd.google-apps.folder":
                        item_path.mkdir(exist_ok=True)
                        _download_folder(item["id"], item_path)
                    else:
                        # Download file
                        request = service.files().get_media(fileId=item["id"])
                        with open(item_path, "wb") as f:
                            downloader = MediaIoBaseDownload(f, request)
                            done = False
                            while not done:
                                status, done = downloader.next_chunk()
                        downloaded += 1
                page_token = res.get("nextPageToken")
                if not page_token:
                    break

        _download_folder(root_id, ld)
        return {"ok": True, "downloaded": downloaded}
    except Exception as e:
        return {"ok": False, "error": str(e)}


# ─── VSS (Volume Shadow Copy Service) ────────────────────────────────────────
# Allows BackupSys to read open/locked files (Outlook PST, browser databases,
# running application databases) by taking a point-in-time snapshot via Windows
# VSS before the backup starts.  Requires Windows and admin privileges.
# Fails gracefully — if VSS is unavailable, backup continues on live files.

def _vss_create_snapshot(volume: str) -> tuple:
    """
    Create a VSS shadow copy of *volume* (e.g. 'C:\\').
    Returns (shadow_id: str, shadow_device_path: str) on success,
    or (None, None) on failure.

    shadow_device_path looks like:
        \\\\?\\GLOBALROOT\\Device\\HarddiskVolumeShadowCopy5\\
    Call _vss_delete_snapshot(shadow_id) after the backup completes.
    """
    if os.name != "nt":
        return None, None
    try:
        import subprocess
        # PowerShell one-liner: create shadow copy, return ID|DeviceObject
        ps_cmd = (
            f'$s=(Get-WmiObject -List Win32_ShadowCopy).Create("{volume}","ClientAccessible");'
            f'$sc=Get-WmiObject Win32_ShadowCopy -Filter "ID=\'$($s.ShadowID)\'";'
            f'Write-Output ($sc.ID + "|" + $sc.DeviceObject)'
        )
        r = subprocess.run(
            ["powershell", "-NonInteractive", "-NoProfile", "-Command", ps_cmd],
            capture_output=True, text=True, timeout=30,
            creationflags=_WIN_NO_WINDOW,
        )
        out = r.stdout.strip()
        if r.returncode == 0 and "|" in out:
            shadow_id, device = out.split("|", 1)
            device = device.strip()
            if not device.endswith("\\"):
                device += "\\"
            logger.info(f"[vss] Shadow copy created: {device}")
            return shadow_id.strip(), device
    except Exception as e:
        logger.warning(
            f"[vss] Shadow copy unavailable: {e}. "
            "Install pywin32 (pip install pywin32) and run as Administrator to enable "
            "VSS support for locked/open files (Outlook PST, browser databases, etc.)."
        )
    return None, None


def _vss_delete_snapshot(shadow_id: str) -> None:
    """Delete a VSS shadow copy by ID (best-effort; never raises)."""
    if not shadow_id or os.name != "nt":
        return
    try:
        import subprocess
        ps_cmd = (
            f'$sc=Get-WmiObject Win32_ShadowCopy -Filter "ID=\'{shadow_id}\'";'
            f'if($sc){{$sc.Delete()}}'
        )
        subprocess.run(
            ["powershell", "-NonInteractive", "-NoProfile", "-Command", ps_cmd],
            capture_output=True, timeout=15,
            creationflags=_WIN_NO_WINDOW,
        )
        logger.debug(f"[vss] Shadow copy deleted: {shadow_id}")
    except Exception as e:
        logger.debug(f"[vss] Failed to delete shadow copy {shadow_id}: {e}")


def _vss_remap_source(source: str, device_path: str) -> str:
    """
    Map a live source path to its equivalent inside the shadow copy.

    Example:
        source      = C:\\Users\\user\\Documents
        device_path = \\\\?\\GLOBALROOT\\Device\\HarddiskVolumeShadowCopy5\\
        result      = \\\\?\\GLOBALROOT\\Device\\HarddiskVolumeShadowCopy5\\Users\\user\\Documents
    """
    p = Path(source)
    # strip drive letter + backslash, e.g. "C:\Users\..." → "Users\..."
    rel = str(p)[len(p.anchor):]
    return device_path + rel


# ─── Remote source download helper ───────────────────────────────────────────

def _download_remote_source(
    source_type: str,
    remote_path: str,
    sftp_cfg:   Optional[dict] = None,
    ftp_cfg:    Optional[dict] = None,
    progress_cb=None,
) -> dict:
    """
    Download a remote source directory to a local temp directory so the backup
    engine can treat it as a plain local path.

    source_type: "sftp" | "ftp" | "ftps"
    remote_path: path on the remote server (e.g. "/home/user/docs")
    sftp_cfg / ftp_cfg: connection credentials dict.

    Returns:
        {
          "ok":         bool,
          "temp_dir":   str,      # caller must rmtree when done; None on failure
          "error":      str|None,
          "downloaded": int,
        }
    """
    import tempfile
    import shutil

    if not TRANSPORT_AVAILABLE:
        return {"ok": False, "temp_dir": None,
                "error": "transport_utils not available (install paramiko / ftplib dependencies)"}

    temp_dir = tempfile.mkdtemp(prefix="backupsys_src_")
    try:
        if source_type == "sftp":
            result = download_from_sftp(remote_path, temp_dir, sftp_cfg or {}, progress_cb=progress_cb)
        elif source_type in ("ftp", "ftps"):
            result = download_from_ftp(remote_path, temp_dir, ftp_cfg or {}, progress_cb=progress_cb)
        else:
            shutil.rmtree(temp_dir, ignore_errors=True)
            return {"ok": False, "temp_dir": None,
                    "error": f"Unknown remote source type: {source_type!r}"}

        if result.get("status") != "ok":
            shutil.rmtree(temp_dir, ignore_errors=True)
            return {"ok": False, "temp_dir": None,
                    "error": result.get("error", "Download failed"),
                    "downloaded": result.get("downloaded", 0)}

        return {"ok": True, "temp_dir": temp_dir,
                "error": None, "downloaded": result.get("downloaded", 0)}

    except Exception as exc:
        shutil.rmtree(temp_dir, ignore_errors=True)
        return {"ok": False, "temp_dir": None, "error": str(exc), "downloaded": 0}


def _notify_run_outcome(result: dict, cloud_config: Optional[Dict],
                        watch_name: str, watch_id: str, ts: str) -> None:
    """Send the run's email / webhook notifications for ANY outcome.

    These used to sit at the end of the success path of run_backup(), so a
    backup that raised (status "failed") or was cancelled never reported
    anything.  The outcome is now decided first and this is called once, after
    the try/except/finally, whatever happened.  Every channel is isolated: one
    broken channel can neither mask the backup result nor block the others.

    NOTE: desktop_app.py manages its own email/webhook notifications and does
    NOT pass email_config / webhook_url through cloud_config; these fire when
    run_backup() is called directly (CLI script, tests) with a populated
    cloud_config dict.
    """
    if not NOTIFICATIONS_AVAILABLE or not cloud_config:
        return
    outcome = _outcome_of(result)

    # ── Email ──────────────────────────────────────────────────────────
    try:
        email_cfg = cloud_config.get("email_config") or {}
        if email_cfg.get("enabled") and _should_notify(email_cfg, result):
            subj, body = build_backup_email(result)
            er = send_email_notification(email_cfg, subj, body)
            if not er["ok"]:
                logger.warning(f"[email] Notification failed: {er['error']}")
    except Exception as e:
        logger.warning(f"[email] Unexpected error sending notification: {e}")

    # ── Webhook ────────────────────────────────────────────────────────
    # Failures always go out; success only with webhook_on_success;
    # cancelled only with webhook_on_cancel.
    try:
        url = cloud_config.get("webhook_url") or ""
        if url:
            send = (
                (outcome == "success"   and cloud_config.get("webhook_on_success", False)) or
                (outcome == "cancelled" and cloud_config.get("webhook_on_cancel", False)) or
                outcome == "failed"
            )
            if send:
                send_webhook_notification(url, {
                    "event":        "backup_complete",
                    "status":       result.get("status", "unknown"),
                    "watch_name":   watch_name,
                    "watch_id":     watch_id,
                    "backup_id":    result.get("id"),
                    "timestamp":    ts,
                    "files_copied": result.get("files_copied", 0),
                    "total_size":   result.get("total_size", "0 B"),
                    "duration_s":   result.get("duration_s", 0),
                    "error":        result.get("error"),
                })
    except Exception as e:
        logger.warning(f"[webhook] Unexpected error sending notification: {e}")


# ─── "a backup is running" flag ───────────────────────────────────────────────
# The watcher's poll threads re-scan whole (UNC) shares every 15-60 s.  While a
# backup is copying over the same link that competes with the copy, so they ask
# is_backup_running() and skip their scan until the backup is done.
#
# The flag is deliberately process-wide: the slow resource is the shared network
# link, so every watch's re-scan should yield, not just the one being backed up.
# Safety net: a run that has been "active" longer than _BACKUP_FLAG_MAX_AGE_S is
# ignored, so a hung backup can never keep the watcher paused forever.
_BACKUP_FLAG_MAX_AGE_S = 12 * 3600
_active_backups: dict = {}                 # token -> time.monotonic() at start
_active_backups_lock = threading.Lock()


def is_backup_running() -> bool:
    """True while a run_backup() call that is not stale is in progress."""
    now = time.monotonic()
    with _active_backups_lock:
        for tok in [t for t, t0 in _active_backups.items()
                    if now - t0 > _BACKUP_FLAG_MAX_AGE_S]:
            del _active_backups[tok]
        return bool(_active_backups)


class backup_running:
    """Context manager: mark a backup as running for the duration of the block."""

    def __enter__(self):
        self._tok = object()
        with _active_backups_lock:
            _active_backups[self._tok] = time.monotonic()
        return self

    def __exit__(self, *exc):
        with _active_backups_lock:
            _active_backups.pop(self._tok, None)
        return False


def _run_user_hook(cmd: str) -> Tuple[int, str]:
    """Run a user-supplied pre/post-backup shell command.  Never raises.

    Returns ``(returncode, stderr_text)``; a command that could not be run at
    all yields ``(-1, "<ExcType>: <message>")``.

    The output is decoded with ``errors="replace"``.  Without it, a hook that
    printed bytes the system code page cannot decode (typical: a script that
    writes UTF-8 on a Japanese/cp932 Windows PC) made ``subprocess.run`` raise
    UnicodeDecodeError.  For the POST hook that happened after the backup had
    already succeeded and escaped run_backup(), so a finished backup was
    reported as an error; for the PRE hook it escaped before the try-block
    that cleans up the temporary remote-source download.
    """
    try:
        proc = subprocess.run(cmd, shell=True, capture_output=True, text=True,
                              errors="replace", creationflags=_WIN_NO_WINDOW)
        return proc.returncode, (proc.stderr or "")
    except Exception as e:
        return -1, f"{type(e).__name__}: {e}"


def _run_backup_impl(
    source: str,
    destination: str,
    watch_id: str,
    watch_name: str,
    storage_type: str,
    previous_snapshot: Optional[Dict] = None,
    incremental: bool = True,
    progress_cb: Optional[Callable[[int, int, str], None]] = None,
    scan_cb: Optional[Callable[[str], None]] = None,
    exclude_patterns: Optional[List[str]] = None,
    encrypt_key: Optional[str] = None,
    compress: Union[bool, int] = False,
    throttler=None,
    cloud_config: Optional[Dict] = None,
    destinations: Optional[List[Dict]] = None,
    triggered_by: Optional[str] = None,
    cancel_event=None,
    pause_event=None,
    sync_mode: bool = False,
    dry_run: bool = False,
    max_file_size_mb: float = 0,
    pre_backup_cmd: str = "",
    post_backup_cmd: str = "",
    verify_after: bool = False,
    changed_paths: Optional[List[str]] = None,
    verify_remote_upload: bool = False,
    source_type: str = "local",             # "local" | "sftp" | "ftp"
    source_sftp_cfg:   Optional[Dict] = None,  # SFTP credentials when source_type="sftp"
    source_ftp_cfg:    Optional[Dict] = None,  # FTP  credentials when source_type="ftp"
    force_robocopy: bool = False,  # override same-host UNC detection and always use robocopy
    dest_scan_cb: Optional[Callable[[int, int], None]] = None,  # (files, folders) while the destination is listed
) -> dict:
    """
    Execute a backup from source → destination.
    progress_cb(copied, total, current_file) is called after each file copy.
    Tracks failed files for reporting.
    GDrive upload result is persisted in MANIFEST.json and returned in result dict.

    dry_run=True: scans source and builds the change list but copies nothing.
                  Returns immediately with status='dry_run' and the full changes list.
    max_file_size_mb: if > 0, skip files larger than this many MB (0 = no limit).
    """
    import gzip
    import shutil as _sh

    started = time.time()
    ts      = datetime.now().isoformat()

    # Resolve compression level for backward compatibility
    compress_level = _resolve_compress_level(compress)

    # ── Sync mode: never compress ──────────────────────────────────────────
    # In sync mode the destination is a direct mirror of the source — files
    # must keep their original names and extensions (e.g. .xlsx, .docx) so
    # they can be opened directly without any extra steps.  Compression
    # would rename files to .xlsx.gz which breaks direct access.
    # GDrive already decompresses on upload, so keeping sync uncompressed
    # gives consistent behaviour both locally and in GDrive.
    if sync_mode and compress_level > 0:
        compress_level = 0
        logger.info(
            f"[backup] '{watch_name}': compression disabled for sync mode "
            f"— files are stored with original extensions for direct access."
        )

    source      = _fix_path(source)
    destination = _fix_path(destination)

    dest_root = Path(destination)
    src_path  = Path(source)

    _bid = _short_id()
    result = {
        "id":            _bid,
        "backup_id":     _bid,
        "watch_id":      watch_id,
        "watch_name":    watch_name,
        "source":        source,
        "destination":   destination,
        "storage":       storage_type,
        "timestamp":     ts,
        "status":        "failed",
        "error":         None,
        "changes":       [],
        "files_changed": 0,
        "files_copied":  0,
        "total_files":   0,
        "total_size":    "0 B",
        "backup_hash":   "",
        "duration_s":    0.0,
        "incremental":   incremental,
        "progress":      0,
        "compressed":    compress_level > 0,
        "encrypted":     bool(encrypt_key),
        "failed_files":  [],
        "skipped_symlinks": [],      # symlinks found in source but not backed up
        "destinations_upload":  [],  # Will be populated if destinations are configured
        "triggered_by":  triggered_by or "auto",
    }

    backup_dir = None

    # VSS and resume state — initialised before the try block so the
    # finally clause can always clean them up safely.
    _vss_shadow_id = None
    _resume_path   = dest_root / f"_resume_{watch_id}.json"

    # ── Remote source: download to a temp dir before processing ───────────────
    # When source_type is "sftp" or "ftp" we fetch the remote
    # directory into a
    # local temp dir and then treat that temp dir as the backup source.  This
    # allows the rest of the engine (snapshot diffing, compression, encryption,
    # VSS, incremental logic) to work without any changes.
    _remote_source_temp: Optional[str] = None
    if source_type in ("sftp", "ftp", "ftps"):
        logger.info(f"[remote-src] Downloading {source_type.upper()} source: {source}")
        _dl = _download_remote_source(
            source_type=source_type,
            remote_path=source,
            sftp_cfg=source_sftp_cfg,
            ftp_cfg=source_ftp_cfg,
            progress_cb=scan_cb,
        )
        if not _dl["ok"]:
            result["error"] = f"Failed to download {source_type.upper()} source: {_dl['error']}"
            return result
        _remote_source_temp = _dl["temp_dir"]
        logger.info(f"[remote-src] Downloaded {_dl['downloaded']} file(s) to {_remote_source_temp}")
        source   = _remote_source_temp
        src_path = Path(source)
        # The watcher's rows for a remote source ("remote_tick") only say "go
        # and look"; their path is the REMOTE path.  The temp folder is a fresh
        # download, so every file in it has to be compared with the previous
        # snapshot - a changed-files scan would find nothing and return the old
        # snapshot, i.e. no remote change would ever be backed up.
        changed_paths = None

    # ── Pre-backup hook ────────────────────────────────────────────────────────
    if pre_backup_cmd:
        _pre_rc, _pre_err = _run_user_hook(pre_backup_cmd)
        if _pre_rc != 0:
            if _remote_source_temp:
                try:
                    _sh.rmtree(_remote_source_temp, ignore_errors=True)
                except Exception:
                    pass
            result["error"] = f"Pre-backup command failed (exit {_pre_rc}): {_pre_err}"
            result["ok"] = False
            return result

    try:
        if not src_path.exists():
            raise FileNotFoundError(f"Source not found: {source}")

        # ── VSS: create a shadow copy so locked/open files can be read ──────
        # Only attempted on Windows, only for local or UNC sources (not SFTP paths),
        # and only for directory sources (not single-file watches).
        # Fails gracefully: if VSS is unavailable the backup continues on live files.
        _effective_source = source
        # VSS shadow copy: local drives only (C:\, D:\ etc.)
        # Path.drive returns the UNC prefix for network paths (e.g. \\server\share),
        # so we must explicitly exclude network sources — VSS only applies to local
        # NTFS volumes and attempting it on a network path wastes time and emits a
        # misleading "shadow copy unavailable" warning.
        _is_unc_source = str(source).startswith("\\\\") or str(source).startswith("//")
        if (os.name == "nt"
                and src_path.is_dir()
                and not str(source).startswith("\\\\?\\")  # not already a shadow path
                and not _is_unc_source                          # skip UNC / SMB sources
                and Path(source).drive):                        # has a local drive letter
            _volume = str(Path(source).drive) + "\\"
            _sid, _sdevice = _vss_create_snapshot(_volume)
            if _sid and _sdevice:
                _vss_shadow_id    = _sid
                _effective_source = _vss_remap_source(source, _sdevice)
                logger.info(f"[vss] Reading from shadow copy: {_effective_source}")
            else:
                logger.warning(
                    "[vss] Shadow copy unavailable — reading from live filesystem. "
                    "Open/locked files (Outlook PST, browser DBs) may be skipped. "
                    "Install pywin32 and run as Administrator to enable VSS."
                )

        safe_name  = "".join(c if c.isalnum() else "_" for c in watch_name)

        # ── Resume: reuse a partial backup dir from a previous interrupted run ──
        _resume_completed: set = set()
        if not sync_mode and _resume_path.exists():
            try:
                _rc      = json.loads(_resume_path.read_text(encoding="utf-8"))
                _rc_dir  = Path(_rc.get("backup_dir", ""))
                if (_rc_dir.exists()
                        and str(_rc_dir.parent).lower() == str(dest_root).lower()):
                    backup_dir          = _rc_dir
                    _resume_completed   = set(_rc.get("completed", []))
                    logger.info(
                        f"[resume] Resuming interrupted backup: {_rc_dir.name} "
                        f"({len(_resume_completed)} file(s) already done)"
                    )
            except Exception as _re:
                logger.debug(f"[resume] Ignoring bad checkpoint: {_re}")
                try:
                    _resume_path.unlink()
                except Exception:
                    logger.debug("[suppressed] Exception ignored while deleting bad checkpoint.", exc_info=True)
                    pass

        if backup_dir is None:
            if sync_mode:
                backup_dir = dest_root
                if not dry_run:
                    backup_dir.mkdir(parents=True, exist_ok=True)
            else:
                backup_dir = dest_root / f"{datetime.now().strftime('%Y%m%d_%H%M%S_%f')}__{safe_name}"
                if not dry_run:
                    backup_dir.mkdir(parents=True, exist_ok=True)

        # ── Auto-exclude backup output folders inside the source ────────────
        # Prevents scanning backup output dirs (e.g. 20240101_123456__name)
        # that were previously written into the watched source folder, and
        # also excludes the destination folder itself if it is inside the source.
        _excl, _excl_warn = normalize_exclude_patterns(exclude_patterns, source)
        for _w in _excl_warn:
            logger.warning(f"[backup] '{watch_name}': exclusion rule "
                           f"{describe_exclude_problem(_w, source)}")
        _dest_nested_top = ""   # dest-inside-source top folder (e.g. "1"); "" if dest is outside source

        # ── Case 1 (CRITICAL): destination nested inside the LIVE source ────────
        # Computed FIRST and in complete isolation, using ONLY the original
        # `source`/`destination` paths.  It must never touch _effective_source:
        # under VSS that is a \\?\GLOBALROOT\Device\HarddiskVolumeShadowCopyN\...
        # device path whose .resolve() can RAISE — and when that raise happened
        # inside the old combined try it aborted this entire block, so the dest
        # exclusion never ran and the destination got copied into itself
        # (D:\share\1 → D:\share\1\1\1\...).  Keeping it standalone guarantees the
        # nested-dest detection always runs even when VSS is active.
        try:
            # Resolve-free, case-insensitive nesting test.  We deliberately do NOT
            # use Path.resolve()+relative_to here: in a frozen / UAC-elevated
            # process on Windows, resolve() can return an extended-length ('\\?\'),
            # 8.3-short, or differently-cased form for source vs destination, which
            # makes relative_to() raise ValueError even when the dest really is
            # inside the source — silently disabling the exclusion and letting the
            # backup copy the destination into itself.  Manual normalisation avoids
            # every one of those traps.
            def _norm_dir(p):
                q = str(p)
                if os.name == "nt":
                    q = q.replace("/", "\\")
                    if q.startswith("\\\\?\\UNC\\"):    # \\?\UNC\server\share -> \\server\share
                        q = "\\\\" + q[8:]
                    elif q.startswith("\\\\?\\"):       # \\?\D:\x -> D:\x
                        q = q[4:]
                q = os.path.abspath(q)
                if q.startswith("\\\\?\\"):         # abspath may re-add it
                    q = q[4:]
                return os.path.normcase(q.rstrip(os.sep))
            _src_n = _norm_dir(source)
            _dst_n = _norm_dir(destination)
            if _dst_n == _src_n or _dst_n.startswith(_src_n + os.sep):
                _rel = _dst_n[len(_src_n):].lstrip(os.sep)
                _dest_nested_top = _rel.split(os.sep)[0] if _rel else ""
                if _dest_nested_top:
                    if _dest_nested_top not in _excl:
                        _excl.append(_dest_nested_top)
                    logger.info(
                        f"[snapshot] Auto-excluding dest subfolder '{_dest_nested_top}' "
                        f"from source scan (dest nested inside source)"
                    )
        except Exception:
            logger.debug('[suppressed] Case-1 dest-nesting check failed.', exc_info=True)

        # ── Case 2: stale backup output dirs (YYYYMMDD_HHMMSS*__<name>) sitting ──
        # directly inside the source folder.  Guarded separately so a failure here
        # can never disable the Case-1 exclusion above.  Uses the live source path.
        try:
            # One shared rule (handlers.base) so the source watcher and this scan
            # skip exactly the same folders: only real backup output
            # (<timestamp>__<name>), never a user folder that merely starts with a date.
            from handlers.base import STALE_BACKUP_DIR_RE as _backup_dir_pat
            for _child in Path(source).iterdir():
                if (_child.is_dir() and _backup_dir_pat.match(_child.name)
                        and _child.name not in _excl):
                    _excl.append(_child.name)
                    logger.info(
                        f"[snapshot] Auto-excluding stale backup folder "
                        f"'{_child.name}' from source scan"
                    )
        except Exception:
            logger.debug('[suppressed] Case-2 stale-dir scan failed.', exc_info=True)

        _scan_t0 = time.time()
        _excl_stats: dict = {}
        new_snapshot = build_snapshot(
            _effective_source,
            previous=previous_snapshot,
            exclude_patterns=_excl,
            scan_cb=scan_cb,
            cancel_event=cancel_event,
            changed_paths=changed_paths,
            skipped_symlinks=result["skipped_symlinks"],
            excluded_stats=_excl_stats,
            partial_ok=False,
        )

        logger.info(
            f"[backup] '{watch_name}': source scan finished - {len(new_snapshot)} "
            f"file(s) in {time.time() - _scan_t0:.0f}s")
        if _excl:
            # Makes it visible whether the rules did anything (a rule that matches
            # nothing used to fail silently).
            if _excl_stats.get("files"):
                logger.info(
                    f"[backup] '{watch_name}': exclusion rules {_excl[:5]!r} skipped "
                    f"{_excl_stats['files']} file(s), {_human_size(_excl_stats.get('bytes', 0))} "
                    f"(e.g. {', '.join(_excl_stats.get('samples', []))})")
            elif not changed_paths:      # a changed-files fast path does not walk the tree
                logger.info(
                    f"[backup] '{watch_name}': exclusion rules {_excl[:5]!r} matched "
                    f"no files in the source")

        # ── Hard filter: drop the nested-destination subtree unconditionally ──
        # The _excl entry above goes through _is_excluded(), which switches to
        # *whitelist mode* and IGNORES all blacklist patterns the moment the
        # watch has any '!'-prefixed include pattern.  In that case '1' would be
        # ignored and the destination would be copied into itself again.  This
        # filter removes any snapshot path at/under the dest subfolder directly,
        # so the recursion cannot happen regardless of exclude-pattern mode.
        if _dest_nested_top:
            _top_lc = _dest_nested_top.lower()
            _pref_bs = _top_lc + "\\"
            _pref_fs = _top_lc + "/"
            _before = len(new_snapshot)
            new_snapshot = {
                _k: _v for _k, _v in new_snapshot.items()
                if not (_k.lower() == _top_lc
                        or _k.lower().startswith(_pref_bs)
                        or _k.lower().startswith(_pref_fs))
            }
            _dropped = _before - len(new_snapshot)
            if _dropped:
                logger.info(
                    f"[snapshot] Hard-dropped {_dropped} nested-destination "
                    f"entrie(s) under '{_dest_nested_top}\\' from the scan "
                    f"(prevents dest-in-source recursion; mode-independent)"
                )

        if incremental and previous_snapshot:
            # Use size_only=True for UNC/SMB sources: robocopy fast-path stores
            # hash="" for all files, so diff falls back to mtime comparison.
            # SMB mtime can drift by more than the 2 s tolerance on every stat()
            # call — this causes every file to appear "modified" on each
            # incremental run, triggering a full re-copy of the entire source.
            # size_only=True ignores mtime entirely and only flags genuine size
            # differences (actual content changes), which is both correct and fast.
            _unc_src = str(source).startswith("\\\\") or str(source).startswith("//")
            changes       = diff_snapshots(previous_snapshot, new_snapshot, size_only=_unc_src)
            files_to_copy = [c for c in changes if c["type"] in ("added", "modified")]

            # ── Sync-mode destination check ───────────────────────────────────
            # diff_snapshots only compares source→source snapshots, so it cannot
            # detect files that were deleted from the *destination* while the
            # source remained unchanged.  In sync mode we want the destination to
            # mirror the source exactly, so we build a {rel: size} index of the
            # destination and find any source files absent from it.
            #
            # Optimisation: when source and destination are on the same Windows host,
            # skip the expensive rglob and instead stat() only the files we know
            # about (from new_snapshot).  One stat() per file vs. a full directory
            # traversal — much faster on large SMB shares.
            #
            # IMPORTANT — watcher fast-path runs (changed_paths is set):
            # build_snapshot()'s changed_paths fast-path returns new_snapshot
            # pre-populated with EVERY previously-known file (inherited unchanged)
            # plus the handful that actually changed — it is NOT limited to just
            # the changed files. Looping over new_snapshot here would therefore
            # stat() every file in the whole share (one network round-trip each)
            # on every small incremental run, turning a 2-file change into a scan
            # of the entire destination — slower than the original full directory
            # walk, and with no UI feedback during it (scan_cb is intentionally
            # not called in this loop), which makes the app look stuck.
            # On these fast runs we only need to check the few files that are
            # actually about to be copied; the comprehensive missing-file
            # self-heal below is skipped here and instead relies on scheduled/
            # full/manual scans (where changed_paths is None) to catch files
            # that were deleted directly from the destination.
            if sync_mode:
                _fast_incremental = bool(changed_paths)
                _dest_index_inc: Dict[str, int] = {}
                _dest_host_inc = _unc_host(str(dest_root))
                _src_host_inc  = _unc_host(str(src_path))
                _same_host_inc = bool(_dest_host_inc and _dest_host_inc == _src_host_inc)
                try:
                    if _fast_incremental:
                        # Only stat() the small set of files this run actually
                        # intends to copy — never the whole destination.
                        for _c in files_to_copy:
                            if cancel_event is not None and cancel_event.is_set():
                                raise InterruptedError("Backup cancelled by user")
                            _dp = dest_root / _c["path"]
                            try:
                                _dest_index_inc[_c["path"]] = _dp.stat().st_size
                            except OSError:
                                pass  # file absent from dest — will be queued for copy
                    else:
                        # One directory listing per folder (not one stat() per
                        # file) - see _index_dest_tree().
                        _dest_index_inc = _index_dest_tree(
                            dest_root, cancel_event,
                            label=f"'{watch_name}' destination check",
                            progress=dest_scan_cb)
                except (InterruptedError, ScanStalledError):
                    # A dead link must fail the run: carrying on would only
                    # stall again in the copy phase.
                    raise
                except Exception as _de:
                    logger.warning(
                        f"[sync] '{watch_name}': destination scan failed ({_de}) "
                        f"— skipping missing-file detection"
                    )
                    _dest_index_inc = None

                if _dest_index_inc is not None:
                    # ── Filter: remove files already correct in destination ──────
                    # diff_snapshots can produce false "modified" entries when the
                    # SMB mtime fluctuates slightly (2-second precision) and the
                    # saved snapshot has hash="" (robocopy fast-path skips hashing).
                    # In sync mode the goal is destination == source; if the dest
                    # already has the file at the right size it is already correct —
                    # no need to re-copy 10 GB just because the mtime drifted 1 s.
                    #
                    # BUG-FIX: this size-only shortcut is ONLY safe where mtime is
                    # known to be unreliable (UNC/SMB sources).  On a local source a
                    # "modified" entry means the mtime really changed, and an edit
                    # that keeps the file size identical (e.g. "flag=true" ->
                    # "flag=fals", a fixed-size DB page, a toggled byte) was being
                    # dropped here, leaving a STALE copy in the destination forever.
                    # So for non-UNC sources "modified" entries are never filtered.
                    _before_filter = len(files_to_copy)
                    files_to_copy = [
                        c for c in files_to_copy
                        if (c.get("type") == "modified" and not _unc_src)
                        or c["path"] not in _dest_index_inc
                        or _dest_index_inc.get(c["path"], -1) != new_snapshot.get(c["path"], {}).get("size", -2)
                    ]
                    _filtered = _before_filter - len(files_to_copy)
                    if _filtered > 0:
                        logger.info(
                            f"[sync] '{watch_name}': {_filtered} file(s) skipped — "
                            f"destination already has the correct size (SMB mtime drift suppressed)"
                        )

                    # The comprehensive "anything else missing from the
                    # destination" self-heal requires knowing the destination
                    # state for EVERY file, which _dest_index_inc only has on
                    # full scans (not on the fast-path above) — running it here
                    # on a fast incremental run would wrongly treat every
                    # uninspected file as missing and re-queue the entire share.
                    if not _fast_incremental:
                        _already_queued = {c["path"] for c in files_to_copy}
                        _dest_missing = [
                            {
                                "type":     "added",
                                "path":     _rel,
                                "new_hash": _meta["hash"],
                                "size":     _meta["size"],
                                "old_hash": None,
                            }
                            for _rel, _meta in new_snapshot.items()
                            if _rel not in _already_queued
                            and (
                                _rel not in _dest_index_inc
                                or _dest_index_inc[_rel] != _meta["size"]
                            )
                        ]
                        if _dest_missing:
                            logger.info(
                                f"[sync] '{watch_name}': {len(_dest_missing)} file(s) missing "
                                f"from destination — queuing for re-copy"
                            )
                            files_to_copy = files_to_copy + _dest_missing
                            changes       = changes + _dest_missing
        else:
            # ── Sync-mode first-backup fast path ─────────────────────────────
            # In sync mode the destination may already be pre-populated (e.g.
            # user seeded the drive or re-added the watch after a reinstall).
            # Instead of queuing all source files and then seed-skipping them
            # one by one in the copy loop (O(n) individual stat calls over the
            # network), we build a {rel: size} index of the destination and diff
            # it against new_snapshot.  Optimisation: when source and destination
            # are on the same Windows host, skip the rglob and stat only the files
            # we know about — order-of-magnitude faster on large shares.
            if sync_mode and not encrypt_key and compress_level == 0:
                _dest_index: Dict[str, tuple] = {}   # rel_path → (size, mtime)
                _dest_host_fb = _unc_host(str(dest_root))
                _src_host_fb  = _unc_host(str(src_path))
                _same_host_fb = bool(_dest_host_fb and _dest_host_fb == _src_host_fb)
                try:
                    # One directory listing per folder (not one stat() per source
                    # file) - see _index_dest_tree().
                    _dest_index = _index_dest_tree(
                        dest_root, cancel_event, with_mtime=True,
                        label=f"'{watch_name}' destination pre-scan",
                        progress=dest_scan_cb)
                except (InterruptedError, ScanStalledError):
                    # NOT "pre-scan failed -> full copy": that would re-copy the
                    # whole share over a link that was just found to be dead.
                    raise
                except Exception as _de:
                    logger.warning(f"[sync] '{watch_name}': destination pre-scan failed ({_de}) — falling back to full copy")
                    _dest_index = {}   # safe fallback: treat dest as empty → copy everything

                if _dest_index:
                    logger.info(
                        f"[sync] '{watch_name}': destination pre-scan found "
                        f"{len(_dest_index)} file(s) — checking which need copying..."
                    )
                elif new_snapshot:
                    logger.warning(
                        f"[sync] '{watch_name}': destination pre-scan found 0 files "
                        f"(dest may be empty, inaccessible, or all stats failed) — "
                        f"all {len(new_snapshot)} source file(s) will be queued for copy. "
                        f"Check Logs (debug) for per-file stat errors."
                    )

                changes = []
                _skipped_seed = []
                for k, v in new_snapshot.items():
                    _src_size = v["size"]
                    _dest_entry = _dest_index.get(k)
                    if _dest_entry is None:
                        # Not found in destination at all
                        logger.debug(f"[sync] '{watch_name}': queuing '{k}' — not found in destination")
                        changes.append({
                            "type":     "added",
                            "path":     k,
                            "new_hash": v["hash"],
                            "size":     _src_size,
                            "old_hash": None,
                        })
                    else:
                        _dest_size, _dest_mtime = _dest_entry
                        # Primary check: size must match exactly.
                        # Secondary check: if sizes differ but mtime matches within
                        # 5 seconds (SMB timestamp precision — bumped from 2s for
                        # UNC-to-UNC where clocks may drift slightly), treat as
                        # identical — catches SMB rounding/timezone quirks.
                        # Edge case: if snapshot returned size=0 for this file
                        # (partial SMB scan / timeout), don't force a re-copy of
                        # a large file that is clearly already present at the
                        # destination — fall back to mtime-only for size=0 entries.
                        _size_ok  = (_src_size > 0 and _dest_size == _src_size)
                        _src_meta = new_snapshot[k]
                        _src_mtime = _src_meta.get("mtime", 0)
                        _mtime_ok = _src_mtime and abs(_dest_mtime - _src_mtime) <= 5
                        _size_unknown = (_src_size == 0 and _dest_size > 0)
                        if _size_ok or _mtime_ok or _size_unknown:
                            _reason = (
                                "size matches" if _size_ok
                                else f"mtime matches within 5s (src={_src_mtime:.0f} dest={_dest_mtime:.0f}, size src={_src_size} dest={_dest_size})"
                                if _mtime_ok
                                else f"snapshot size=0 (partial SMB scan) — dest has {_dest_size:,} bytes, trusting mtime"
                            )
                            logger.debug(f"[sync] '{watch_name}': skipping '{k}' — already in destination ({_reason})")
                            _skipped_seed.append(k)
                            # Fix: stamp the snapshot with the *destination* mtime so
                            # diff_snapshots on the next incremental run compares a stable
                            # value.  Robocopy preserves the source mtime on the dest file,
                            # but os.stat() over a local/UNC path can return a slightly
                            # different float on each call (FAT/SMB 2-second precision).
                            # Without this, both old and new snapshot entries have hash=""
                            # and the mtime fallback in diff_snapshots may detect a spurious
                            # change, re-queuing these already-present files as "modified"
                            # on the very next backup even though nothing actually changed.
                            if k in new_snapshot and _dest_mtime:
                                new_snapshot[k]["mtime"] = _dest_mtime
                        else:
                            logger.info(
                                f"[sync] '{watch_name}': queuing '{k}' — "
                                f"dest size={_dest_size:,} bytes vs src size={_src_size:,} bytes "
                                f"(dest mtime={_dest_mtime:.0f}, src mtime={_src_mtime:.0f})"
                            )
                            changes.append({
                                "type":     "added",
                                "path":     k,
                                "new_hash": v["hash"],
                                "size":     _src_size,
                                "old_hash": None,
                            })

                if _skipped_seed:
                    logger.info(
                        f"[sync] '{watch_name}': {len(_skipped_seed)} file(s) already in "
                        f"destination — skipped: {', '.join(_skipped_seed[:5])}"
                        + (" ..." if len(_skipped_seed) > 5 else "")
                    )
                if changes:
                    logger.info(
                        f"[sync] '{watch_name}': {len(changes)} file(s) need copying "
                        f"({_human_size(sum(c['size'] for c in changes))})"
                    )
            else:
                changes = [
                    {
                        "type":     "added",
                        "path":     k,
                        "new_hash": v["hash"],
                        "size":     v["size"],
                        "old_hash": None,
                    }
                    for k, v in new_snapshot.items()
                ]
            files_to_copy = changes

        # ── Record only real changes in result ───────────────────────────────
        # `changes` is the raw diff_snapshots() output which can include false
        # "modified" entries when both hashes are "" (robocopy fast-path) and
        # the SMB mtime drifts slightly between snapshots.  The dest-size filter
        # above already removed those from files_to_copy (nothing to re-copy),
        # but they were still in `changes` — causing spurious "modified" rows in
        # History and a phantom pending-change count of 1 after backup.
        #
        # Fix: rebuild the reported change list as:
        #   • all entries that are actually queued for copy (files_to_copy), PLUS
        #   • all "deleted" entries from the diff (never filtered by dest-size check).
        # This means History only shows what was genuinely added/modified/deleted.
        _deleted_changes = [c for c in changes if c.get("type") == "deleted"]
        _copy_paths      = {c["path"] for c in files_to_copy}
        # Avoid double-counting: deletions already in files_to_copy are impossible
        # (deleted files are never queued for copy), but guard anyway.
        _extra_deletes   = [c for c in _deleted_changes if c["path"] not in _copy_paths]
        result["changes"] = files_to_copy + _extra_deletes
        total       = len(files_to_copy)

        # ── Size filter — skip files exceeding the per-watch size cap ─────────
        if max_file_size_mb and max_file_size_mb > 0:
            _size_limit = int(max_file_size_mb * 1024 * 1024)
            _skipped_large = [c for c in files_to_copy if c.get("size", 0) > _size_limit]
            files_to_copy  = [c for c in files_to_copy if c.get("size", 0) <= _size_limit]
            if _skipped_large:
                logger.info(
                    f"[backup] '{watch_name}': skipped {len(_skipped_large)} file(s) "
                    f"exceeding {max_file_size_mb:.0f} MB size limit"
                )
                for _sl in _skipped_large:
                    result["failed_files"].append({
                        "path": _sl["path"],
                        "reason": f"Exceeds max_file_size_mb={max_file_size_mb:.0f} MB "
                                  f"(file is {_human_size(_sl.get('size', 0))})",
                    })
            total = len(files_to_copy)

        # ── Dry run — return change list without copying anything ─────────────
        if dry_run:
            result.update({
                "status":        "dry_run",
                "total_files":   len(new_snapshot),
                "files_changed": len([c for c in changes if c["type"] != "unchanged"]),
                "files_to_copy": total,
                "total_size":    _human_size(sum(c.get("size", 0) for c in files_to_copy)),
                "total_size_bytes": sum(c.get("size", 0) for c in files_to_copy),
                "snapshot":      new_snapshot,
                "progress":      100,
            })
            logger.info(
                f"[dry-run] '{watch_name}': {total} file(s) would be copied "
                f"({result['total_size']})"
            )
            return result
        copied      = 0
        logger.info(
            f"[backup] '{watch_name}': {total} file(s) to process — "
            f"sync_mode={sync_mode}, incremental={incremental}, "
            f"encrypt={bool(encrypt_key)}, compress={compress_level}"
        )
        # ── Nothing to copy — destination already up to date ─────────────────
        # Signal the UI immediately so it can show "Up to date" instead of
        # staying frozen on "Preparing… X GB to copy" while we write the manifest.
        if total == 0 and progress_cb:
            try:
                progress_cb(0, 0, "\x00uptodate\x00", 0, 0)
            except Exception:
                pass
        # Byte-level progress tracking for accurate ETA on large files.
        # total_bytes is pre-computed from the change list sizes; bytes_done
        # is incremented as each file finishes so the UI can show MB/s & ETA.
        # NOTE: We intentionally do NOT re-stat size=0 entries here.
        # Doing so fires one network round-trip per file before any copying starts,
        # causing a multi-minute stall on large SMB shares before the first byte
        # is copied.  The rglob scan already captured real sizes via stat();
        # any residual size=0 entries are genuinely empty files or edge cases
        # — the UI handles total_bytes gracefully by showing bytes-copied count.
        total_bytes = sum(c.get("size", 0) for c in files_to_copy)
        bytes_done  = 0

        # Disk space check
        try:
            needed = sum(c.get("size", 0) for c in files_to_copy)
            free   = shutil.disk_usage(destination).free
            if needed > 0 and free < needed * 1.1:
                raise OSError(
                    f"Insufficient disk space. Need ~{_human_size(int(needed * 1.1))}, "
                    f"only {_human_size(free)} available."
                )
        except OSError:
            raise
        except Exception as e:
            print(f"[backup] ⚠ Could not check disk space: {e}", flush=True)

        # Remote free-space check — runs before any files are copied so we
        # abort early rather than failing halfway through a large upload.
        if TRANSPORT_AVAILABLE and storage_type not in ("local", ""):
            try:
                # NOTE: `cloud_config` carries the destination credentials for
                # this run.  check_remote_free_space() safely no-ops (returns
                # skipped=True) when the expected keys are absent, so passing a
                # mismatched/partial config can never wrongly block a backup.
                # (Previously this referenced an undefined `cfg`, which raised
                # NameError on every remote backup and silently disabled the
                # pre-flight space check via the broad except below.)
                _remote_space = check_remote_free_space(storage_type, cloud_config or {}, needed)
                if not _remote_space.get("ok") and not _remote_space.get("skipped"):
                    result["status"] = "failed"
                    result["error"]  = _remote_space["error"]
                    return result
            except Exception as _rsp_err:
                # Non-fatal — log and continue; the upload itself will surface the real error
                print(f"[backup] ⚠ Remote space check error (non-fatal): {_rsp_err}", flush=True)

        # Track hashes of every file actually written to backup_dir.
        # Keys are relative paths matching what validate_backup sees via rglob
        # (e.g. "subdir/file.txt" for plain/encrypt, "subdir/file.txt.gz" for
        # compress, "subdir/file.txt.DELETED" for deletion markers).
        # Using this instead of new_snapshot fixes the incremental case where
        # backup_dir only contains changed files but new_snapshot has all files.
        _files_written_hashes: dict = {}

        # ── Single-file source ──────────────────────────────
        if src_path.is_file():
            class _SingleFileUpToDate(Exception):
                pass
            try:
                if total == 0:
                    # Incremental run and the file is unchanged: nothing to copy
                    # (this branch used to copy it on EVERY run, ignoring the
                    # change list the directory branch honours).
                    raise _SingleFileUpToDate()
                if encrypt_key and CRYPTO_AVAILABLE:
                    _files_written_hashes[src_path.name] = _encrypt_file(source, str(backup_dir / src_path.name), encrypt_key,
                                                                    cancel_event=cancel_event, pause_event=pause_event,
                                                                    throttler=throttler)
                elif compress_level > 0:
                    dest_gz = backup_dir / (src_path.name + '.gz')
                    _ensure_writable(dest_gz)
                    with open(str(dest_gz), 'wb') as _raw_gz:
                        _hw = _HashingWriter(_raw_gz)
                        # Use GzipFile instead of gzip.open() — gzip.open() calls
                        # fileno() on the wrapper which fails on Windows (Errno 22).
                        # GzipFile only needs write(), which _HashingWriter provides.
                        with gzip.GzipFile(fileobj=_hw, mode='wb', compresslevel=compress_level) as f_out:
                            with open(source, 'rb') as f_in:
                                _sh.copyfileobj(f_in, f_out)
                    _files_written_hashes[src_path.name + '.gz'] = _hw.hexdigest()
                else:
                    # Chunked copy — computes source hash inline so we never
                    # need a separate hash_file(src) or hash_file(dest) pass.
                    _h_sf = hashlib.sha256()
                    _dest_sf = backup_dir / src_path.name
                    _ensure_writable(_dest_sf)
                    with open(source, 'rb') as _f_in, open(str(_dest_sf), 'wb') as _f_out:
                        while True:
                            _sf_chunk = _f_in.read(4 * 1024 * 1024)
                            if not _sf_chunk:
                                break
                            _h_sf.update(_sf_chunk)
                            _f_out.write(_sf_chunk)
                    shutil.copystat(source, str(_dest_sf))
                    _sf_hash = _h_sf.hexdigest()
                    _files_written_hashes[src_path.name] = _sf_hash
                    # Backfill snapshot so MANIFEST stores the real hash —
                    # needed both for validate_backup's per-file check and for
                    # future incremental runs that reuse snapshot entries.
                    if src_path.name in new_snapshot:
                        new_snapshot[src_path.name]["hash"] = _sf_hash
                    # Lightweight integrity check: size only (no dest re-read)
                    try:
                        if _dest_sf.stat().st_size != src_path.stat().st_size:
                            logger.warning(f"⚠ Size mismatch for {src_path.name} — file may have changed during backup")
                            result["failed_files"].append({
                                "path": src_path.name,
                                "reason": "Size mismatch — file modified during backup"
                            })
                    except OSError:
                        pass
                copied = 1
            except _SingleFileUpToDate:
                pass
            except (PermissionError, OSError) as e:
                logger.warning(f"⚠ Could not copy {src_path.name}: {e}")
                result["failed_files"].append({"path": src_path.name, "reason": str(e)})

            if progress_cb:
                try:
                    _fsz = src_path.stat().st_size if src_path.exists() else 0
                    progress_cb(1, 1, src_path.name, _fsz, _fsz)
                except InterruptedError:
                    raise
                except Exception:
                    logger.debug("[suppressed] Exception ignored near: _fsz = src_path.stat().st_size if src_path.exists() else 0 |                    ", exc_info=True)
                    pass

        # ── Directory source ───────────────────────────────
        else:
            # Choose chunk size based on source/dest path type.
            # UNC network paths benefit greatly from larger chunks:
            # fewer round-trips per file = much higher effective throughput.
            # Local paths use 4 MB (good balance of memory and speed).
            _src_str    = str(source).replace("/", "\\")
            _dest_str   = str(destination).replace("/", "\\")
            _is_network = _src_str.startswith("\\\\") or _dest_str.startswith("\\\\")
            _CHUNK      = 16 * 1024 * 1024 if _is_network else 4 * 1024 * 1024  # 16 MB for network, 4 MB local

            # Same-host optimisation: when both UNC paths share the same server
            # (e.g. \\PC\share1 → \\PC\share2) we can ask the PC to copy the
            # data internally via the Windows CopyFileEx offload API.  The bytes
            # never traverse the network — order-of-magnitude speed improvement.
            _src_host  = _unc_host(_src_str)
            _dest_host = _unc_host(_dest_str)
            _is_same_host = bool(_src_host and _src_host == _dest_host)

            # ── Whole-directory robocopy fast-path ─────────────────────────────
            # robocopy is faster than Python's copy loop for ALL path combinations:
            #
            #   UNC → UNC (same host): robocopy /MT:8 /J — multi-threaded fast path
            #   UNC → local (D:\):     one network hop, unbuffered /J, 8 threads
            #   local → local:         unbuffered /J + /MT:8 vs Python's serial loop
            #   local → UNC:           same as UNC→local in reverse
            #
            # Requires: Windows, no encryption, no compression, no throttle.
            # Falls back to Python per-file loop if robocopy fails or isn't available.
            #
            # Previously same-host UNC skipped robocopy to try CopyFileEx ODX
            # (FSCTL_SRV_COPYCHUNK server-side copy). However ODX only works when
            # the Windows PC explicitly supports it — most configurations
            # don't. When ODX is absent, CopyFileEx falls back to a single-threaded
            # PC-mediated copy (read UNC → write UNC through PC RAM), which is
            # 10-20× slower than robocopy's /MT:8 /J multi-threaded path.
            # Robocopy is now the default for ALL path types including same-host UNC.
            # CopyFileEx ODX is still attempted per-file in the fallback loop below
            # (when robocopy is unavailable or fails for specific files).
            _use_robocopy = (
                os.name == "nt"
                and not encrypt_key
                and compress_level == 0
                and not throttler
                # Same-host UNC now uses robocopy too — identical treatment to
                # local→UNC or UNC→local paths.  Much faster than single-threaded
                # CopyFileEx when the PC does not support ODX/FSCTL_SRV_COPYCHUNK.
            )
            if _is_same_host and os.name == "nt":
                logger.info(
                    f"[same-host] '{watch_name}': source and destination are on the same "
                    f"Windows host ({_src_host}) — using robocopy /MT:8 /J fast-path "
                    f"(same treatment as all other path types)."
                )
            if _use_robocopy:
                # ── Fast exit: nothing to copy on this incremental run ──────────
                # When the incremental diff + sync-dest filter produced an empty
                # files_to_copy list there is literally nothing to write.  Calling
                # _robocopy_dir with an empty list makes it fall through to the
                # full-tree /E scan, which on UNC→UNC can (a) take minutes just to
                # scan and (b) return a non-zero exit code that triggers the slow
                # Python per-file fallback.  Skip both entirely and go straight to
                # finalisation so the UI shows "Up to date" and the backup
                # completes in milliseconds.
                if not files_to_copy:
                    logger.info(
                        f"[robocopy-dir] '{watch_name}': nothing to copy "
                        f"(files_to_copy empty — incremental diff or sync-mode dest already seeded) — skipping robocopy"
                    )
                    if progress_cb:
                        try:
                            progress_cb(0, 1, "\x00uptodate\x00", 1, 1)
                        except Exception:
                            pass
                    # files_to_copy is already [] — per-file loop will be a no-op
                else:
                    _rc_label = (
                        f"same-host Windows server-side copy ({_src_host})" if _is_same_host
                        else f"{_src_str} → {str(backup_dir)}"
                    )
                    logger.info(
                        f"[robocopy-dir] '{watch_name}': using robocopy fast-path "
                        f"({'/J, ' if (not _is_same_host) or _RC_UNBUFFERED_SAME_HOST else 'buffered, '}"
                        f"{len(files_to_copy)} file(s), {_human_size(total_bytes)}) — {_rc_label}"
                    )
                    backup_dir.mkdir(parents=True, exist_ok=True)
                    # Signal the UI immediately so it shows "Copying…" instead of
                    # staying frozen on "Preparing…" for the entire robocopy run.
                    # Emitted via ui_status (BlockingQueuedConnection) so the worker
                    # blocks until the UI has actually painted the update before
                    # robocopy starts — no sleep needed.
                    if progress_cb:
                        try:
                            progress_cb(0, total or 1, "\x00robocopy\x00", 1, total_bytes or 1)
                        except Exception:
                            pass
                    time.sleep(0.15)
                    # For the size-hint queue: pass the full files_to_copy list so
                    # robocopy's per-file percentage lines can be attributed to the
                    # right file sizes.
                    # Pass an explicit files_to_copy list to robocopy when we
                    # have pre-filtered changes (excludes, max size, changed_paths)
                    # so robocopy doesn't fall back to a full-tree /E scan that
                    # would ignore those filters. Keep the previous behaviour of
                    # using the files list for incremental runs too.
                    # FIX: Always pass the explicit file list to robocopy when we
                    # know exactly which files need copying.  Previously this was only
                    # done for incremental runs, so a first/sync backup called robocopy
                    # with /E (copy entire tree) even when only 2 out of 7 files actually
                    # needed copying — robocopy had no file list and re-copied Thumbs.db
                    # and old MANIFEST files that were already present in the destination.
                    # Now we always pass files_to_copy when it is non-empty, so robocopy
                    # copies only the files that the sync-mode diff identified as missing.
                    _rc_files = files_to_copy if files_to_copy else None

                    _rc_failed_entries: list = []
                    _rc_dir_ok, _rc_dir_files, _rc_dir_bytes = _robocopy_dir(
                        src=_src_str,
                        dst=str(backup_dir),
                        cancel_event=cancel_event,
                        progress_cb=progress_cb,
                        total_files=total,
                        total_bytes=total_bytes,
                        files_to_copy=_rc_files,
                        size_hints=files_to_copy,  # always pass for byte-accurate progress tracking
                        failed_entries=_rc_failed_entries,
                        unbuffered=(not _is_same_host) or _RC_UNBUFFERED_SAME_HOST,
                    )
                    # Partial success: some folders were copied, others failed.  Keep
                    # what robocopy did and redo ONLY the failed files below, instead
                    # of redoing the whole run with the slow Python loop.
                    _rc_partial = (
                        not _rc_dir_ok
                        and bool(_rc_failed_entries)
                        and len(_rc_failed_entries) < len(files_to_copy)
                        and not (cancel_event is not None and cancel_event.is_set())
                    )
                    if _rc_dir_ok or _rc_partial:
                        _failed_ids  = {id(_e) for _e in _rc_failed_entries}
                        _done_entries = [_e for _e in files_to_copy if id(_e) not in _failed_ids]
                        # Use actual counts reported by robocopy stdout parser.
                        # When total==0 (scan returned empty / incomplete snapshot),
                        # _rc_dir_files captures the real number of files robocopy
                        # processed so the log shows the correct count instead of "0".
                        if _rc_partial:
                            _effective_copied = _rc_dir_files
                            _effective_bytes  = _rc_dir_bytes
                            logger.warning(
                                f"[robocopy-dir] '{watch_name}': robocopy copied "
                                f"{len(_done_entries)} file(s); {len(_rc_failed_entries)} file(s) "
                                f"in failed folder(s) will be retried with the fallback copier"
                            )
                        else:
                            _effective_copied = _rc_dir_files if _rc_dir_files > 0 else total
                            _effective_bytes  = _rc_dir_bytes  if _rc_dir_bytes  > 0 else total_bytes
                        logger.info(
                            f"[robocopy-dir] '{watch_name}': robocopy completed successfully "
                            f"({_effective_copied} file(s), {_human_size(_effective_bytes)})"
                        )
                        # Post-copy hashing: compute hashes for files just written by robocopy
                        # so the returned snapshot contains real SHA-256 values even when
                        # the fast-path was used. This keeps incremental runs deterministic
                        # and avoids relying on a later backfill pass.
                        # FIX (backup "freezes at 100% / Finalizing" on slow links):
                        # this loop used to re-read EVERY copied file back from the
                        # destination, one at a time, with no progress and no cancel
                        # check.  On a 100 Mbps SMB link that is a second full copy's
                        # worth of network time spent while the UI sits at 100%.
                        #   * sync mode: the hashes are never used (no BACKUP.sha256 /
                        #     MANIFEST is written, and diff_snapshots() falls back to
                        #     size+mtime for empty hashes), so skip the pass entirely.
                        #   * versioned mode: hashes feed BACKUP.sha256, so keep them,
                        #     but hash in parallel, honour Cancel and log progress.
                        if sync_mode:
                            for entry in _done_entries:
                                _files_written_hashes[entry["path"]] = ""
                            logger.info(
                                f"[robocopy-dir] '{watch_name}': sync mode - post-copy "
                                f"hashing skipped for {len(_done_entries)} file(s)"
                            )
                        else:
                            from concurrent.futures import ThreadPoolExecutor as _TPE
                            _hash_total = len(_done_entries)
                            _hash_done  = [0]
                            _hash_t0    = time.time()
                            _hash_last  = [_hash_t0]

                            def _hash_one(_entry):
                                if cancel_event is not None and cancel_event.is_set():
                                    raise InterruptedError("Backup cancelled by user")
                                _rel = _entry["path"]
                                try:
                                    _h = hash_file(str(backup_dir / _rel), cancel_event=cancel_event)
                                except InterruptedError:
                                    raise
                                except Exception:
                                    _h = ""
                                return _rel, _h

                            logger.info(
                                f"[robocopy-dir] '{watch_name}': hashing {_hash_total} "
                                f"copied file(s) for the integrity manifest"
                            )
                            with _TPE(max_workers=4) as _pool:
                                for rel, h in _pool.map(_hash_one, _done_entries):
                                    _files_written_hashes[rel] = h
                                    if rel in new_snapshot and h:
                                        new_snapshot[rel]["hash"] = h
                                    _hash_done[0] += 1
                                    if time.time() - _hash_last[0] >= 30:
                                        _hash_last[0] = time.time()
                                        logger.info(
                                            f"[robocopy-dir] '{watch_name}': hashed "
                                            f"{_hash_done[0]}/{_hash_total} file(s) "
                                            f"({int(time.time() - _hash_t0)}s)"
                                        )
                        copied     = _effective_copied
                        bytes_done = _effective_bytes
                        if _rc_partial:
                            # Hand only the failed files to the fallback copier below.
                            files_to_copy = list(_rc_failed_entries)
                        else:
                            if progress_cb:
                                try:
                                    # FIX: emit bytes_done == total_bytes so the UI
                                    # formula produces pct=100 → "Finalizing…".
                                    # The dest-size poll caps at (total_bytes - 1) to
                                    # avoid a premature 100% flash mid-copy, but
                                    # robocopy has now fully returned — safe to emit
                                    # the true 100% here so the bar completes.
                                    _final_total = max(total_bytes, bytes_done) or 1
                                    progress_cb(copied, max(total, copied) or 1, "", _final_total, _final_total)
                                except Exception:
                                    pass
                            # Skip the per-file loop entirely
                            files_to_copy = []
                    if not _rc_dir_ok:
                        # If the user cancelled during robocopy, honour it immediately —
                        # do NOT fall through to the Python/parallel copy loop.
                        if cancel_event is not None and cancel_event.is_set():
                            raise InterruptedError("Backup cancelled by user")
                        logger.warning(
                            f"[robocopy-dir] '{watch_name}': robocopy fast-path "
                            f"{'partly failed' if _rc_partial else 'failed'} "
                            f"— falling back to Python per-file copy loop "
                            f"for {len(files_to_copy)} file(s)"
                            + (" (parallel mode: 4 threads)" if _is_same_host and not encrypt_key and compress_level == 0 and not throttler else "")
                        )
                        # ── Parallel copy fast-path (UNC→UNC, no encrypt/compress/throttle) ──
                        # When robocopy fails for a same-host UNC copy, run 4 concurrent
                        # copy threads instead of the serial loop below.  On a Gigabit LAN
                        # this typically 3-4× throughput vs single-threaded Python I/O.
                        if _is_same_host and not encrypt_key and compress_level == 0 and not throttler and files_to_copy:
                            logger.info(
                                f"[parallel-copy] '{watch_name}': using 4-thread parallel "
                                f"copy for UNC→UNC fallback ({len(files_to_copy)} file(s))"
                            )
                            _pc_copied, _pc_bytes, _pc_failed = _parallel_copy_files(
                                entries=files_to_copy,
                                src_root=src_path,
                                dst_root=backup_dir,
                                cancel_event=cancel_event,
                                progress_cb=progress_cb,
                                total_files=total,
                                total_bytes=total_bytes,
                                chunk_size=_CHUNK,
                                max_workers=4,
                            )
                            for entry in files_to_copy:
                                if entry not in _pc_failed:
                                    # Versioned mode: BACKUP.sha256 covers this file, and
                                    # validate_backup() re-hashes it - an empty placeholder
                                    # here made every such backup validate as corrupted.
                                    _pc_h = "" if sync_mode else (hash_file(str(backup_dir / entry["path"])) or "")
                                    _files_written_hashes[entry["path"]] = _pc_h
                                    if _pc_h and entry["path"] in new_snapshot:
                                        new_snapshot[entry["path"]]["hash"] = _pc_h
                            for entry in _pc_failed:
                                result["failed_files"].append({
                                    "path":   entry["path"],
                                    "reason": "parallel copy failed — see log for details",
                                })
                            copied     += _pc_copied
                            bytes_done += _pc_bytes
                            if progress_cb:
                                try:
                                    # FIX: same as robocopy path — emit true 100%
                                    _final_total = max(total_bytes, bytes_done) or 1
                                    progress_cb(copied, max(total, copied) or 1, "", _final_total, _final_total)
                                except Exception:
                                    pass
                            # Skip the serial per-file loop
                            files_to_copy = []

            # ── Emit initial "Copying…" signal before the per-file loop ──────
            # The robocopy fast-path emits a "\x00robocopy\x00" sentinel above so
            # the UI transitions from "Preparing…" to "Copying…" immediately.
            # The per-file CopyFileEx path (same-host UNC) has no equivalent
            # signal, so the UI stays frozen on "Preparing…" until the first
            # file's progress callback fires — which for server-side UNC copies
            # (FSCTL_SRV_COPYCHUNK) may never happen until the file is done.
            # Emitting bytes_done=1 here guarantees the UI moves to "Copying…"
            # the moment the copy loop begins, regardless of callback frequency.
            if files_to_copy and progress_cb:
                try:
                    progress_cb(0, total or 1, files_to_copy[0]["path"], 1, total_bytes or 1)
                except Exception:
                    pass

            for entry in files_to_copy:
                # ── Pause: wait if pause_event is not set, but keep polling
                # cancel_event so a cancel issued while paused takes effect
                # immediately instead of hanging forever behind the pause. ──
                if pause_event is not None and not pause_event.is_set():
                    while not pause_event.is_set():
                        if cancel_event is not None and cancel_event.is_set():
                            raise InterruptedError("Backup cancelled by user")
                        pause_event.wait(timeout=0.25)

                src_file  = src_path / entry["path"]
                dest_file = backup_dir / entry["path"]
                dest_file.parent.mkdir(parents=True, exist_ok=True)

                # ── Resume: skip files already copied in a previous interrupted run ──
                if entry["path"] in _resume_completed and dest_file.exists():
                    copied     += 1
                    bytes_done += entry.get("size", 0)
                    _files_written_hashes[entry["path"]] = hash_file(str(dest_file))
                    continue

                # ── Seed-skip optimisation ──────────────────────────────────
                # In sync mode the dest_file IS the live destination, so if it
                # already matches the source (same size + mtime within 2 s) we
                # can skip the copy entirely.  This is critical when the user
                # pre-seeded the backup drive or re-adds a watch after a
                # reinstall — without this every file would be re-written even
                # though nothing changed.  The optimisation applies to ALL
                # path-based destination types (local, UNC, mounted SFTP,
                # etc.) because the check is purely filesystem-level.
                #
                # Not applied for encrypt/compress because the destination file
                # format differs from the source (we cannot compare sizes).
                # BUG-FIX: a size-only match must NOT skip a genuinely "modified"
                # file on a local source (same-size edits would leave a stale copy).
                # It stays valid for new files (seeding) and for UNC/SMB sources
                # where mtime is unreliable.
                _seed_ok = (
                    entry.get("type") != "modified"
                    or str(source).startswith("\\\\") or str(source).startswith("//")
                )
                if sync_mode and not encrypt_key and compress_level == 0 and _seed_ok:
                    if _dest_already_identical(src_file, dest_file):
                        # Seed-skip: dest already has same-size file — skip re-copy.
                        # Do NOT call hash_file(src_file) here: for network sources
                        # that reads the entire file over the wire just to store a hash,
                        # turning a 0-work skip into a full network read (2 MB/s for 10 GB).
                        # Store "" and let diff_snapshots use mtime+size for change detection;
                        # the next real copy will backfill the hash inline at no extra cost.
                        try:
                            _seed_hash = ""  # skip expensive hash_file read over network
                            if entry["path"] in new_snapshot:
                                new_snapshot[entry["path"]]["hash"] = _seed_hash
                            _files_written_hashes[entry["path"]] = _seed_hash
                        except Exception:
                            pass
                        copied     += 1
                        bytes_done += entry.get("size", 0)
                        if progress_cb:
                            try:
                                # Prefix with sentinel so the UI can show
                                # "Verifying" instead of "Copying" — the file
                                # already exists at the destination unchanged.
                                progress_cb(copied, total or 1,
                                            "\x00verify\x00" + entry["path"],
                                            bytes_done, total_bytes)
                            except InterruptedError:
                                raise
                            except Exception:
                                logger.debug('[suppressed] Exception ignored.', exc_info=True)
                                pass
                        if copied == 1:
                            logger.info(
                                f"[seed-skip] '{watch_name}': destination already has "
                                f"identical files — skipping unchanged (size match). "
                                f"Only new/modified files will be copied."
                            )
                        continue

                # ── Versioned-mode pre-seed optimisation ───────────────────
                # If dest_root already has this file with identical content (same
                # size AND same SHA-256 hash), copy it locally from dest_root to
                # backup_dir instead of re-reading from the source.  The versioned
                # backup still gets a complete copy in backup_dir (correct), but
                # we avoid a slow re-read from a potentially remote/network source.
                # Hash comparison (not size-only) ensures same-size but different-
                # content files are correctly detected and read from source.
                # Only applied on first backup and when no encryption/compression.
                if (not sync_mode and not encrypt_key and compress_level == 0
                        and not previous_snapshot):  # first backup only
                    _preseed_file = dest_root / entry["path"]
                    if _dest_already_identical(src_file, _preseed_file):
                        try:
                            # Hash both files to confirm content truly identical.
                            # Size matched above; this catches same-size/different-content.
                            _preseed_hash = hash_file(str(_preseed_file), cancel_event=cancel_event)
                            _src_hash_ps  = hash_file(str(src_file),      cancel_event=cancel_event)
                            if _preseed_hash and _src_hash_ps and _preseed_hash == _src_hash_ps:
                                # Content confirmed identical — copy locally (fast)
                                dest_file.parent.mkdir(parents=True, exist_ok=True)
                                shutil.copy2(str(_preseed_file), str(dest_file))
                                if entry["path"] in new_snapshot:
                                    new_snapshot[entry["path"]]["hash"] = _preseed_hash
                                _files_written_hashes[entry["path"]] = _preseed_hash
                                copied     += 1
                                bytes_done += entry.get("size", 0)
                                if progress_cb:
                                    try:
                                        progress_cb(copied, total or 1, entry["path"],
                                                    bytes_done, total_bytes)
                                    except InterruptedError:
                                        raise
                                    except Exception:
                                        pass
                                if copied == 1:
                                    logger.info(
                                        f"[preseed] '{watch_name}': destination already has "
                                        f"identical files (size+hash match) — copying locally "
                                        f"instead of re-reading from source."
                                    )
                                continue
                            # Hashes differ — same size, different content.
                            # Fall through to normal source copy so correct file is backed up.
                        except (OSError, PermissionError) as _pe:
                            logger.debug(f"[preseed] Check failed for {entry['path']}: {_pe} — falling back to source read")
                            # Fall through to normal source copy below

                if src_file.exists():
                    try:
                        # Periodic low-disk check every 5 files
                        if copied % 5 == 0:
                            try:
                                free = shutil.disk_usage(destination).free
                                if free < 100 * 1024 * 1024:
                                    raise OSError(f"Critical: Only {_human_size(free)} free at destination")
                            except OSError:
                                raise
                            except Exception:
                                logger.debug("[suppressed] Exception ignored near: if free < 100 * 1024 * 1024: |                                     raise OSError", exc_info=True)
                                pass

                        if encrypt_key and CRYPTO_AVAILABLE:
                            _files_written_hashes[entry["path"]] = _encrypt_file(
                                str(src_file), str(dest_file), encrypt_key,
                                cancel_event=cancel_event, pause_event=pause_event,
                                throttler=throttler)
                        elif compress_level > 0:
                            dest_gz = Path(str(dest_file) + '.gz')
                            dest_gz.parent.mkdir(parents=True, exist_ok=True)
                            # Chunked compress so cancel is checked periodically.
                            # _HashingWriter intercepts every byte gzip writes to disk
                            # so we get the output hash without a second read of dest_gz.
                            _cmp_chunk_bytes = 0
                            _ensure_writable(dest_gz)
                            with open(str(dest_gz), 'wb') as _raw_gz:
                                _hw = _HashingWriter(_raw_gz)
                                # Use GzipFile instead of gzip.open() — gzip.open() calls
                                # fileno() on the wrapper which fails on Windows (Errno 22).
                                # GzipFile only needs write(), which _HashingWriter provides.
                                with gzip.GzipFile(fileobj=_hw, mode='wb', compresslevel=compress_level) as f_out:
                                    with open(str(src_file), 'rb') as f_in:
                                        while True:
                                            # ── Pause: wait if pause_event is not set, but keep polling
                                            # cancel_event so a cancel issued while paused takes effect
                                            # immediately instead of hanging forever behind the pause. ──
                                            if pause_event is not None and not pause_event.is_set():
                                                while not pause_event.is_set():
                                                    if cancel_event is not None and cancel_event.is_set():
                                                        raise InterruptedError("Backup cancelled by user")
                                                    pause_event.wait(timeout=0.25)

                                            chunk = f_in.read(_CHUNK)
                                            if not chunk:
                                                break
                                            f_out.write(chunk)
                                            _cmp_chunk_bytes += len(chunk)
                                            if throttler:
                                                try:
                                                    throttler.throttle(len(chunk))
                                                except Exception:
                                                    logger.debug("[suppressed] Exception ignored near: _cmp_chunk_bytes += len(chunk) |                                             if ", exc_info=True)
                                                    pass
                                            if progress_cb:
                                                try:
                                                    # Clamp so bar never hits 100% mid-copy
                                                    # (file may be larger than snapshot size)
                                                    _cmp_reported = min(bytes_done + _cmp_chunk_bytes,
                                                                        total_bytes - 1) if total_bytes > 0 else bytes_done + _cmp_chunk_bytes
                                                    progress_cb(copied, total or 1, entry["path"],
                                                                _cmp_reported, total_bytes)
                                                except InterruptedError:
                                                    raise
                                                except Exception:
                                                    logger.debug('[suppressed] Exception ignored.', exc_info=True)
                                                    pass
                            dest_file = dest_gz
                            _files_written_hashes[entry["path"] + ".gz"] = _hw.hexdigest()
                            # Use actual bytes read (not snapshot size) so bytes_done
                            # stays accurate even if the file grew since the snapshot.
                            _cmp_actual_size = _cmp_chunk_bytes
                        else:
                            # ── Fast-path hierarchy for same-host UNC copies ─────
                            # Priority: CopyFileEx (ctypes/pywin32) → robocopy → chunked Python
                            #
                            # CopyFileEx: asks the OS to issue FSCTL_SRV_COPYCHUNK so the
                            # Windows server-side copy — bytes stay on the same host.
                            # Now uses ctypes (no pywin32 required), with pywin32 as backup.
                            #
                            # robocopy: Windows built-in tool, unbuffered I/O (/J), can also
                            # trigger server-side copy and has better buffer management than
                            # Python's read→write loop.  Used when CopyFileEx is not available
                            # or the PC doesn't support FSCTL_SRV_COPYCHUNK.
                            #
                            # Chunked Python loop: always available fallback; slowest for
                            # UNC→UNC because every byte travels PC RAM → remote over the network.
                            _used_server_copy  = False
                            _used_robocopy     = False
                            if _is_same_host and not throttler:  # UNC→UNC same-host: use CopyFileEx offload or robocopy (avoids slow Python read→write loop)
                                # ── Step 1: CopyFileEx (ctypes-first, no pywin32 needed) ──
                                # Run in a background thread so cancel_event is honoured
                                # while the native copy proceeds.
                                _ensure_writable(dest_file)
                                import threading as _threading
                                _copy_result = [False]
                                _server_bytes_written = [0]

                                def _native_progress_cb(written, total):
                                    _server_bytes_written[0] = written

                                def _do_server_copy():
                                    _copy_result[0] = _server_side_copy(
                                        str(src_file), str(dest_file),
                                        progress_cb=_native_progress_cb,
                                    )
                                _ct = _threading.Thread(target=_do_server_copy, daemon=True)
                                _ct.start()
                                while _ct.is_alive():
                                    _ct.join(timeout=0.25)
                                    if progress_cb:
                                        try:
                                            _written = _server_bytes_written[0]
                                            if _written == 0:
                                                # CopyFileEx server-side (FSCTL_SRV_COPYCHUNK): the PC
                                                # copies data internally so the progress callback may
                                                # never fire until completion.  Emit the server-copy
                                                # sentinel so the UI shows a pulsing indeterminate bar
                                                # + "Copying… (server-side)" instead of a
                                                # frozen "0.00%" bar.
                                                progress_cb(
                                                    copied, total or 1,
                                                    "\x00smb_copy\x00" + entry["path"],
                                                    0, total_bytes or 1,
                                                )
                                            else:
                                                # CopyFileEx is reporting real byte progress —
                                                # switch to the normal percentage bar.
                                                progress_cb(
                                                    copied, total or 1, entry["path"],
                                                    bytes_done + _written, total_bytes,
                                                )
                                        except InterruptedError:
                                            raise
                                        except Exception:
                                            pass
                                    if cancel_event is not None and cancel_event.is_set():
                                        raise InterruptedError("Backup cancelled by user")
                                _used_server_copy = _copy_result[0]
                                if _used_server_copy:
                                    if copied == 0:
                                        logger.info(
                                            f"[same-host] '{watch_name}': source and destination "
                                            f"are on the same host ({_src_host}) — using "
                                            f"CopyFileEx offload (no pywin32 needed)"
                                        )
                                    _src_hash    = hash_file(str(src_file), cancel_event=cancel_event) or ""
                                    _chunk_bytes = entry.get("size", 0)
                                    try:
                                        shutil.copystat(str(src_file), str(dest_file))
                                    except (PermissionError, OSError):
                                        pass
                                else:
                                    # ── Step 2: robocopy (Windows built-in) ───────────
                                    if copied == 0:
                                        logger.info(
                                            f"[same-host] '{watch_name}': CopyFileEx unavailable "
                                            f"or failed — trying robocopy for UNC-to-UNC copy "
                                            f"(host: {_src_host})"
                                        )
                                    _ensure_writable(dest_file)
                                    _used_robocopy = _robocopy_file(
                                        str(src_file), str(dest_file),
                                        cancel_event=cancel_event,
                                        progress_cb=progress_cb,
                                        copied_files=copied,
                                        total_files=total,
                                        bytes_done_offset=bytes_done,
                                        total_bytes=total_bytes,
                                    )
                                    if _used_robocopy:
                                        if copied == 0:
                                            logger.info(
                                                f"[same-host] '{watch_name}': using robocopy "
                                                f"(unbuffered /J mode) for UNC-to-UNC copy"
                                            )
                                        _src_hash    = hash_file(str(src_file), cancel_event=cancel_event) or ""
                                        _chunk_bytes = entry.get("size", 0)
                                        try:
                                            shutil.copystat(str(src_file), str(dest_file))
                                        except (PermissionError, OSError):
                                            pass
                                    else:
                                        if copied == 0:
                                            logger.warning(
                                                f"[same-host] '{watch_name}': CopyFileEx and robocopy "
                                                f"both unavailable — falling back to Python chunked "
                                                f"copy (slower: data travels PC↔PC over network). "
                                                f"Install pywin32 for server-side copy offload."
                                            )

                            if not _used_server_copy and not _used_robocopy:
                            # Cancellable chunked copy — checks cancel every chunk.
                            # Also computes source SHA-256 inline so we never need
                            # a separate hash_file(src) pass (saves one full read).
                            # Throttling is done per-chunk (inside this loop) so
                            # large files are paced evenly and progress_cb fires
                            # regularly — no multi-minute gaps from a single
                            # post-file throttle call.
                                _h_src = hashlib.sha256()
                                _chunk_bytes = 0  # bytes written so far for this file
                                _ensure_writable(dest_file)
                                # Use explicit large buffer for UNC/network destinations.
                                # Python's default 8 KB buffer causes excessive syscalls
                                # over network — batching at _CHUNK size matches the read size
                                # and maximises throughput on both local and network paths.
                                _write_buf = _CHUNK
                                with open(str(src_file), 'rb', buffering=_CHUNK) as f_in, open(str(dest_file), 'wb', buffering=_write_buf) as f_out:
                                    while True:
                                        # ── Pause: wait if pause_event is not set, but keep polling
                                        # cancel_event so a cancel issued while paused takes effect
                                        # immediately instead of hanging forever behind the pause. ──
                                        if pause_event is not None and not pause_event.is_set():
                                            while not pause_event.is_set():
                                                if cancel_event is not None and cancel_event.is_set():
                                                    raise InterruptedError("Backup cancelled by user")
                                                pause_event.wait(timeout=0.25)

                                        chunk = f_in.read(_CHUNK)
                                        if not chunk:
                                            break
                                        _h_src.update(chunk)
                                        f_out.write(chunk)
                                        _chunk_bytes += len(chunk)
                                        # Throttle per-chunk for smooth, even pacing
                                        if throttler:
                                            try:
                                                throttler.throttle(len(chunk))
                                            except Exception:
                                                logger.debug("[suppressed] Exception ignored near: # Throttle per-chunk for smooth, even pacing |                                  ", exc_info=True)
                                                pass
                                        # Honour cancel request between chunks
                                        if progress_cb:
                                            try:
                                                # Clamp reported bytes so bar never prematurely
                                                # hits 100% mid-copy (file may be larger than
                                                # its snapshot size used in total_bytes).
                                                _reported = min(bytes_done + _chunk_bytes,
                                                                total_bytes - 1) if total_bytes > 0 else bytes_done + _chunk_bytes
                                                progress_cb(copied, total or 1, entry["path"],
                                                            _reported, total_bytes)
                                            except InterruptedError:
                                                raise
                                            except Exception:
                                                logger.debug('[suppressed] Exception ignored.', exc_info=True)
                                                pass
                                _src_hash = _h_src.hexdigest()
                                # Preserve original timestamps (shutil.copy2 behaviour).
                                # Wrapped in its own try/except: SMB sources can raise
                                # PermissionError or OSError when reading metadata (mtime,
                                # permissions) even after the file bytes were written
                                # successfully.  A metadata failure must NOT discard the
                                # successfully written file — only log a warning and continue.
                                # Skip copystat for UNC/network destinations —
                                # the extra metadata round-trip adds latency per file.
                                if not str(dest_file).startswith("\\\\") and not str(dest_file).startswith("//"):
                                    try:
                                        shutil.copystat(str(src_file), str(dest_file))
                                    except (PermissionError, OSError) as _cs_err:
                                        logger.warning(
                                            f"[copystat] '{watch_name}': could not copy metadata "
                                            f"for {entry['path']} ({_cs_err}) — file data was "
                                            f"written successfully; timestamps may differ."
                                        )
                            # Lightweight integrity check: verify dest file size matches
                            # source size. We do NOT re-read the dest file to recompute
                            # its hash — that would double the network traffic on UNC
                            # sources. The src hash was already computed inline during copy.
                            try:
                                _dest_size = Path(str(dest_file)).stat().st_size
                                _src_size  = entry.get("size", 0)
                                if _src_size > 0 and _dest_size != _src_size:
                                    logger.warning(
                                        f"⚠ Size mismatch for {entry['path']} "
                                        f"(src={_src_size}, dest={_dest_size}) — "
                                        f"file may have changed during backup or copy was truncated"
                                    )
                                    # NO-DELETE POLICY: BackupSys never deletes files.  Instead of
                                    # removing the partial/mismatched destination file, rename it
                                    # aside (non-destructive, unique name) so it is not mistaken
                                    # for a valid backup on the next run.
                                    _quarantined = None
                                    try:
                                        _quarantined = f"{dest_file}.partial-{int(time.time())}"
                                        _n = 0
                                        while os.path.exists(_quarantined):
                                            _n += 1
                                            _quarantined = f"{dest_file}.partial-{int(time.time())}-{_n}"
                                        os.rename(str(dest_file), _quarantined)
                                    except OSError as _ul_err:
                                        _quarantined = None
                                        logger.warning(f"[no-delete] Could not rename partial dest file aside: {_ul_err}")
                                    if _quarantined and not sync_mode:
                                        # The renamed partial stays in backup_dir and
                                        # validate_backup() hashes it: record it too,
                                        # otherwise BACKUP.sha256 never matches.
                                        _files_written_hashes[
                                            entry["path"] + _quarantined[len(str(dest_file)):]
                                        ] = hash_file(_quarantined) or ""
                                    result["failed_files"].append({
                                        "path":   entry["path"],
                                        "reason": f"Size mismatch after copy (expected {_src_size}, got {_dest_size}) — "
                                                  + (f"partial file kept as {os.path.basename(_quarantined)}" if _quarantined
                                                     else "partial file left in place (not deleted)"),
                                    })
                                    continue
                            except OSError as _st_err:
                                # dest stat failed — warn but do not discard the file;
                                # the write loop completed without error so the data is likely intact.
                                logger.warning(
                                    f"[integrity] Could not stat dest file {entry['path']} "
                                    f"after copy ({_st_err}) — assuming write was successful"
                                )
                            # Backfill the snapshot with the hash computed during copy.
                            # This is especially important on first backup where build_snapshot
                            # skipped hashing — without this the next backup would re-hash
                            # every file because all hashes would be empty strings.
                            _rel_key = entry["path"]
                            if _rel_key in new_snapshot:
                                new_snapshot[_rel_key]["hash"] = _src_hash
                            _files_written_hashes[entry["path"]] = _src_hash

                        copied     += 1
                        # Use actual bytes written (_chunk_bytes for plain copies) not
                        # the snapshot size estimate — they differ when the source file
                        # changed size on the remote PC during the copy (grew or was truncated).
                        # encrypt/compress paths track bytes differently so fall back to
                        # snapshot size there (same as before).
                        if not encrypt_key and compress_level == 0:
                            bytes_done += _chunk_bytes
                        else:
                            bytes_done += entry.get("size", 0)

                    except InterruptedError:
                        # A user cancel is an OSError subclass: without this it
                        # was logged as "Skipped <file>", recorded as a failed
                        # file, and the loop went on with the next file.
                        raise
                    except (PermissionError, OSError) as e:
                        logger.warning(f"⚠ Skipped {entry['path']}: {e}")
                        result["failed_files"].append({
                            "path": entry["path"],
                            "reason": str(e)
                        })

                if progress_cb:
                    try:
                        pct = int(copied / max(total, 1) * 100) if total > 0 else 0
                        if pct % 10 == 0 and copied > 0:
                            logger.info(f"📦 {watch_name}: {pct}% ({copied}/{total} files)")
                        progress_cb(copied, total or 1, entry["path"], bytes_done, total_bytes)
                    except InterruptedError:
                        raise
                    except Exception:
                        logger.debug('[suppressed] Exception ignored.', exc_info=True)
                        pass

            # ── Emit true 100% now that all files are copied ─────────────────
            # The dest-size poll caps at (total_bytes - 1) throughout the copy
            # to avoid a premature 100% flash.  Now that the per-file loop is
            # done, emit bytes_done == total_bytes so the UI transitions from
            # "99% Copying…" → "100% Finalizing…" immediately.
            if progress_cb and total_bytes > 0:
                try:
                    _loop_final = max(total_bytes, bytes_done) or 1
                    progress_cb(copied, max(total, copied) or 1, "", _loop_final, _loop_final)
                except Exception:
                    pass

            # Write .DELETED markers — only in versioned (non-sync) mode.
            # In sync_mode backup_dir IS the live destination, so writing
            # .DELETED marker files there would pollute it with junk files.
            if not sync_mode:
                for c in changes:
                    if c["type"] == "deleted":
                        marker = backup_dir / (c["path"] + ".DELETED")
                        try:
                            marker.touch()
                            # Include in hash — validate_backup sees these via rglob
                            _files_written_hashes[c["path"] + ".DELETED"] = hash_file(str(marker))
                        except Exception:
                            logger.debug("[suppressed] Exception ignored near: try: |                             marker.touch() |                             ", exc_info=True)
                            pass

        # ── Files that failed to copy must not look "backed up" ──────
        # The caller stores new_snapshot as the baseline for the next
        # incremental run (also after a "partial_failure").  A file that could
        # not be copied but stayed in it - with the source's mtime/size - was
        # "unchanged" next time and was never retried, so it was silently
        # missing from every later backup.  Put back what the previous run
        # knew about it (so it is seen as modified) or drop it (seen as added).
        _failed_keys = {ff.get("path") for ff in result.get("failed_files", [])
                        if isinstance(ff, dict) and ff.get("path")}
        if _failed_keys:
            _prev = previous_snapshot or {}
            for _fk in _failed_keys:
                if _fk in new_snapshot:
                    if _fk in _prev:
                        new_snapshot[_fk] = _prev[_fk]
                    else:
                        del new_snapshot[_fk]

        # ── Integrity hash ───────────────────
        # Build the directory hash from _files_written_hashes — the set of files
        # actually written to backup_dir during this run.  This is correct for
        # both full backups (all files) and incremental backups (only changed
        # files + .DELETED markers), and matches exactly what validate_backup
        # computes via rglob.  Using new_snapshot was wrong for incrementals:
        # it contains ALL source files, but backup_dir only holds changed ones.
        #
        # In sync mode the hash is never written to disk (BACKUP.sha256 is
        # skipped to avoid polluting the live destination), so we skip the
        # expensive hash_directory() fallback entirely — it would re-scan the
        # whole destination over the network for no benefit.
        if sync_mode:
            backup_hash = ""
        else:
            _bh = hashlib.sha256()
            _any_hash = False
            for _rel in sorted(_files_written_hashes.keys()):
                # An unreadable file (hash "") is still hashed by validate_backup()
                # as rel + "", so it must be part of the stored hash too.
                _fhash = _files_written_hashes.get(_rel, "") or ""
                _bh.update(_rel.encode())
                _bh.update(_fhash.encode())
                _any_hash = True
            # Fall back to full disk scan only when nothing was tracked at all
            # (e.g. every file failed to copy — extremely rare edge case).
            backup_hash = _bh.hexdigest() if _any_hash else hash_directory(str(backup_dir))

        # In sync mode backup_dir IS the live destination — skip writing internal
        # metadata files (BACKUP.sha256, MANIFEST.json) there so they do not
        # pollute the user's backed-up files.
        if not sync_mode:
            hash_file_path = backup_dir / "BACKUP.sha256"
            try:
                with open(hash_file_path, "w", encoding="utf-8") as f:
                    f.write(f"{backup_hash}  {backup_dir.name}\n")
                with open(hash_file_path, encoding="utf-8") as f:
                    stored = f.read().split()[0]
                    if stored != backup_hash:
                        raise RuntimeError("BACKUP.sha256 hash mismatch after write")
            except (IOError, RuntimeError) as e:
                raise RuntimeError(f"BACKUP.sha256 was not written correctly: {e}")

        # Reported size = the actual on-disk size of the files written THIS run,
        # measured from the destination.  _files_written_hashes holds exactly the
        # set of uniquely-written paths (populated in every copy path: robocopy,
        # parallel, per-file, encrypt, compress), so summing each one's dest size
        # is immune to double-counting.
        #
        # Previously this used the running `bytes_done` counter, which could bill
        # the same file's bytes twice — robocopy /R retries re-emit a file's
        # completion line, and the stdout parser can overlap %-progress credits
        # with the completion credit — so a single 10 GB file was reported as
        # 20 GB.  Measuring the destination is authoritative: it can't double
        # count, it still reflects a mid-copy truncation (we stat the real file),
        # and it reports 0 when nothing was copied (empty written set) — the two
        # cases the byte counter was meant to handle.
        def _written_dest_bytes() -> int:
            # FIX: this used to stat every written file one by one; on a share with
            # tens of thousands of files over SMB that is minutes of silent
            # "Finalizing...".  Stat in parallel instead (same result).
            _rels = [r for r in _files_written_hashes if not r.endswith(".DELETED")]
            # (deletion tombstones are markers, not payload)

            def _sz(_wrel):
                try:
                    return (backup_dir / _wrel).stat().st_size
                except OSError:
                    return 0
            if len(_rels) < 200:
                return sum(_sz(r) for r in _rels)
            from concurrent.futures import ThreadPoolExecutor as _TPE2
            with _TPE2(max_workers=8) as _p2:
                return sum(_p2.map(_sz, _rels))

        if compress_level > 0:
            total_size = _safe_size(str(backup_dir))
        else:
            _written = _written_dest_bytes()
            # Fall back to the byte counter only if the scan found nothing yet
            # bytes were genuinely copied (defensive — e.g. a copy path that
            # didn't register its path in _files_written_hashes).
            total_size = _written if (_written > 0 or copied == 0) else bytes_done
        duration       = round(time.time() - started, 2)
        throughput_mbs = (total_size / (1024 * 1024)) / max(duration, 0.1) if duration > 0 else 0

        # Calculate compression ratio
        compression_ratio = 0.0
        if compress_level > 0:
            uncompressed_est = sum(c.get("size", 0) for c in changes)
            actual_size = total_size  # already computed above for compress case
            if uncompressed_est > 0:
                compression_ratio = round((1 - actual_size / uncompressed_est) * 100, 1)

        # ── Remote destination upload ──────────────────────────────────────────
        # Handles multiple destinations: cloud (GDrive), sftp, ftp, https.
        def _upload_to_destination(backup_dir_path: str, dest_config: dict, progress_cb, allowed_rel_paths=None) -> dict:
            """Upload backup to a single destination."""
            dest_type = dest_config.get("_dest_type", "")
            if dest_type == "gdrive":
                provider = dest_config.get("provider", "gdrive")
                if _is_gdrive_ready(dest_config):
                    return upload_to_gdrive(backup_dir_path, dest_config, allowed_rel_paths=allowed_rel_paths)
                else:
                    return {"ok": False, "error": f"Not connected  use the Connect button for {provider}"}
            elif dest_type == "sftp" and TRANSPORT_AVAILABLE:
                sftp_cfg = dest_config.get("sftp_config") or dest_config
                return upload_to_sftp(backup_dir_path, sftp_cfg, progress_cb=progress_cb)
            elif dest_type == "ftp" and TRANSPORT_AVAILABLE:
                ftp_cfg = dest_config.get("ftp_config") or dest_config
                return upload_to_ftp(backup_dir_path, ftp_cfg, progress_cb=progress_cb)
            elif dest_type == "ftps" and TRANSPORT_AVAILABLE:
                ftp_cfg = dict(dest_config.get("ftp_config") or dest_config)
                ftp_cfg["use_tls"] = True
                return upload_to_ftp(backup_dir_path, ftp_cfg, progress_cb=progress_cb)
            elif dest_type == "https" and TRANSPORT_AVAILABLE:
                https_cfg = dest_config.get("https_config") or dest_config
                return upload_to_https(backup_dir_path, https_cfg, progress_cb=progress_cb)
            elif dest_type == "rclone" and TRANSPORT_AVAILABLE:
                rclone_cfg = dest_config.get("rclone_config") or dest_config
                return upload_to_rclone(backup_dir_path, rclone_cfg, progress_cb=progress_cb)
            else:
                return {"ok": False, "error": f"Unsupported destination type: {dest_type}"}

        def _upload_progress(bytes_done, total_bytes, filename):
            if progress_cb:
                try:
                    # Tag with \x00upload\x00 prefix so the UI can distinguish
                    # a real cloud upload from a single-file local/SMB copy.
                    # (The old heuristic current==1 and total==1 was a false
                    # positive for any backup that has exactly one file.)
                    progress_cb(0, total or 1, "\x00upload\x00" + (filename or ""), bytes_done, total_bytes)
                except Exception:
                    logger.debug("[suppressed] Exception ignored near: def _upload_progress(bytes_done, total_bytes, filename): |             if progre", exc_info=True)
                    pass

        # Build the set of relative paths that legitimately belong to this backup.
        # Derived from new_snapshot (the full source file list), adjusted for
        # compression (dest files get a .gz suffix when compress_level > 0).
        # Passing this to upload_to_gdrive prevents stray folders/files that happen
        # to exist in the backup destination (e.g. Monthly/Weekly dirs left over
        # from a different tool) from being mirrored to GDrive.
        _backup_rel_paths: Optional[set] = None
        if new_snapshot:
            # Encryption wins over compression in the copy phase (the file is
            # written under its plain name, no ".gz"), so only add the suffix
            # when the files really were gzipped.  Otherwise the allow-list
            # matched nothing and nothing was uploaded for encrypt + compress.
            if compress_level > 0 and not (encrypt_key and CRYPTO_AVAILABLE):
                _backup_rel_paths = {k + ".gz" for k in new_snapshot.keys()}
            else:
                _backup_rel_paths = set(new_snapshot.keys())

        cloud_upload_results = []
        cloud_upload_result = None

        # Skip cloud upload entirely when nothing was copied — avoids unnecessary
        # network round-trips (token refresh + folder listing) on every scheduled
        # backup that finds no changes, which was making each run feel slow.
        _skip_upload = (copied == 0 and not sync_mode)
        if _skip_upload:
            logger.info(f"☁ Skipping cloud upload for {watch_name} — no files copied")

        if not _skip_upload and destinations:
            # Multi-destination mode
            for dest in destinations:
                dest_type = dest.get("dest_type")
                dest_config = dest.get("config", {})
                dest_config["_dest_type"] = dest_type
                logger.info(f" Uploading to {dest_type}: {watch_name}")
                upload_result = _upload_to_destination(str(backup_dir), dest_config, _upload_progress, allowed_rel_paths=_backup_rel_paths)
                cloud_upload_results.append({"dest_type": dest_type if dest_type != "cloud" else "gdrive", **upload_result})
        elif not _skip_upload:
            # Legacy single destination mode
            cloud_upload_result = None
            _dest_type = (cloud_config or {}).get("_dest_type", "") or storage_type

            if _dest_type == "gdrive" and cloud_config:
                provider = cloud_config.get("provider", "gdrive")
                logger.info(f" Uploading backup to gdrive ({provider}): {watch_name}")
                if _is_gdrive_ready(cloud_config):
                    cloud_upload_result = upload_to_gdrive(str(backup_dir), cloud_config, allowed_rel_paths=_backup_rel_paths)
                else:
                    cloud_upload_result = {"ok": False, "error": f"Not connected  use the Connect button for {provider}"}

            elif _dest_type == "sftp" and TRANSPORT_AVAILABLE:
                sftp_cfg = (cloud_config or {}).get("sftp_config") or cloud_config or {}
                logger.info(f"📡 Uploading backup via SFTP: {watch_name}")
                cloud_upload_result = upload_to_sftp(str(backup_dir), sftp_cfg,
                                                     progress_cb=_upload_progress,
                                                     verify=verify_remote_upload)

            elif _dest_type == "ftp" and TRANSPORT_AVAILABLE:
                ftp_cfg = (cloud_config or {}).get("ftp_config") or cloud_config or {}
                logger.info(f"📡 Uploading backup via FTP: {watch_name}")
                cloud_upload_result = upload_to_ftp(str(backup_dir), ftp_cfg,
                                                    progress_cb=_upload_progress,
                                                    verify=verify_remote_upload)

            elif _dest_type == "ftps" and TRANSPORT_AVAILABLE:
                ftp_cfg = dict((cloud_config or {}).get("ftp_config") or cloud_config or {})
                ftp_cfg["use_tls"] = True  # enforce TLS for FTPS
                logger.info(f"📡 Uploading backup via FTPS: {watch_name}")
                cloud_upload_result = upload_to_ftp(str(backup_dir), ftp_cfg,
                                                    progress_cb=_upload_progress,
                                                    verify=verify_remote_upload)


            elif _dest_type == "https" and TRANSPORT_AVAILABLE:
                https_cfg = (cloud_config or {}).get("https_config") or cloud_config or {}
                logger.info(f"📡 Uploading backup via HTTPS: {watch_name}")
                cloud_upload_result = upload_to_https(str(backup_dir), https_cfg,
                                                      progress_cb=_upload_progress)

            elif _dest_type == "rclone" and TRANSPORT_AVAILABLE:
                rclone_cfg = (cloud_config or {}).get("rclone_config") or cloud_config or {}
                logger.info(f"📡 Uploading backup via rclone: {watch_name}")
                cloud_upload_result = upload_to_rclone(str(backup_dir), rclone_cfg,
                                                       progress_cb=_upload_progress)

            if cloud_upload_result:
                cloud_upload_results.append({"dest_type": _dest_type, **cloud_upload_result})

        # Report failures
        for res in cloud_upload_results:
            if not res.get("ok", False):
                logger.warning(f"⚠ Remote upload failed ({res.get('dest_type', '?')}): {res.get('error', 'Unknown error')}")
            else:
                logger.info(f"☁ Remote upload complete ({res.get('dest_type', '?')}): {res.get('uploaded', '?')} files uploaded")
                # Surface post-upload checksum warnings
                warn_list = list(res.get("warnings") or res.get("verify_warnings") or [])
                # upload_to_sftp / upload_to_ftp report "N file(s) may not have
                # uploaded" in the singular key; it was never surfaced, so a
                # partly failed upload looked like a clean one.
                if res.get("warning"):
                    warn_list.insert(0, res["warning"])
                if warn_list:
                    for w_msg in warn_list:
                        logger.warning(f"⚠ Remote verify ({res.get('dest_type', '?')}): {w_msg}")
                    # Bubble warnings up so the UI can display them
                    res["verify_warnings"] = warn_list

        result["destinations_upload"] = cloud_upload_results

        # ── Write MANIFEST (now includes cloud_upload_result) ────────
        manifest = {
            "backup_id":          result["id"],
            "watch_id":           watch_id,
            "watch_name":         watch_name,
            "source":             source,
            "timestamp":          ts,
            "status":             "success",
            "incremental":        incremental,
            "compressed":         compress,
            "encrypted":          bool(encrypt_key),
            "compression_ratio":  compression_ratio,
            "files_copied":       copied,
            "changes":            changes,
            "snapshot":           new_snapshot,
            "duration_s":         duration,
            "throughput_mbs":     round(throughput_mbs, 2),
            "total_size_bytes":   total_size,
            "failed_files":       result.get("failed_files", []),
            "skipped_symlinks":   result.get("skipped_symlinks", []),
            "destinations_upload": cloud_upload_results,  # NEW: persisted in manifest
            "triggered_by":       triggered_by or "auto",
        }

        # In sync mode, backup_dir IS the live destination — we cannot write
        # MANIFEST.json there as it would pollute the user's backed-up files.
        # Instead, write a lightweight manifest stub into a hidden metadata
        # subfolder (.backupsys_meta) so the app can track backup history,
        # show the last-backup time, and count backups correctly.
        if sync_mode:
            try:
                _meta_dir = dest_root / ".backupsys_meta"
                _meta_dir.mkdir(parents=True, exist_ok=True)
                # Hide the metadata folder so it doesn't clutter the user's view
                # in Windows Explorer.  Works on Windows (SMB share or local); is a
                # no-op on Linux/Mac targets where FILE_ATTRIBUTE_HIDDEN has no meaning.
                try:
                    import ctypes as _ct
                    _ct.windll.kernel32.SetFileAttributesW(
                        str(_meta_dir),
                        0x02 | 0x04,  # FILE_ATTRIBUTE_HIDDEN | FILE_ATTRIBUTE_SYSTEM
                    )
                except Exception:
                    pass  # Non-Windows host or permission denied — silently ignore
                # Use timestamp as subfolder name (same convention as versioned mode)
                _sync_manifest_dir = _meta_dir / datetime.now().strftime("%Y%m%d_%H%M%S_%f")
                _sync_manifest_dir.mkdir(parents=True, exist_ok=True)
                _SYNC_KEYS = {
                    "backup_id", "watch_id", "watch_name", "source",
                    "timestamp", "status", "incremental", "compressed",
                    "encrypted", "files_copied", "duration_s",
                    "throughput_mbs", "total_size_bytes", "triggered_by",
                }
                _sync_stub = {k: v for k, v in manifest.items() if k in _SYNC_KEYS}
                _sync_stub["sync_mode"] = True
                _sync_stub["backup_dir"] = str(_sync_manifest_dir)
                _sync_manifest_path = _sync_manifest_dir / "MANIFEST.json"
                with open(_sync_manifest_path, "w", encoding="utf-8") as _f:
                    json.dump(_sync_stub, _f, indent=2)
                logger.debug(f"[sync] Wrote metadata stub to {_sync_manifest_path}")
            except Exception as _sm_err:
                logger.warning(f"[sync] Could not write metadata stub: {_sm_err}")

        if not sync_mode:
            manifest_path = backup_dir / "MANIFEST.json"

            if encrypt_key and CRYPTO_AVAILABLE:
                # ── Encrypted manifest ────────────────────────────────────────
                # Write the full manifest (including file paths and per-file
                # hashes in "snapshot" and "changes") as an encrypted blob so
                # that anyone with access to the backup destination cannot read
                # the directory tree of a supposedly encrypted backup.
                try:
                    manifest_json = json.dumps(manifest, indent=2).encode()
                    enc_blob = _encrypt_bytes(manifest_json, encrypt_key)
                    enc_path = backup_dir / "MANIFEST.json.enc"
                    enc_path.write_bytes(enc_blob)
                except Exception as _enc_err:
                    logger.warning("Could not encrypt MANIFEST — falling back to plaintext: %s", _enc_err)
                    with open(manifest_path, "w", encoding="utf-8") as f:
                        json.dump(manifest, f, indent=2)
                else:
                    # Write a lightweight stub so BackupIndex (and old clients)
                    # can still enumerate backups without the encryption key.
                    # Sensitive fields (snapshot, changes) are intentionally omitted.
                    _STUB_KEYS = {
                        "backup_id", "watch_id", "watch_name", "source",
                        "timestamp", "status", "incremental", "compressed",
                        "encrypted", "compression_ratio", "files_copied",
                        "duration_s", "throughput_mbs", "total_size_bytes",
                        "triggered_by",
                    }
                    stub = {k: v for k, v in manifest.items() if k in _STUB_KEYS}
                    stub["__note"] = (
                        "Sensitive fields (file paths, per-file hashes) are stored "
                        "in MANIFEST.json.enc — decrypt with the watch encryption key."
                    )
                    with open(manifest_path, "w", encoding="utf-8") as f:
                        json.dump(stub, f, indent=2)
            else:
                with open(manifest_path, "w", encoding="utf-8") as f:
                    json.dump(manifest, f, indent=2)

            # Verify MANIFEST (always check the plaintext file — stub or full)
            try:
                with open(manifest_path, encoding="utf-8") as f:
                    json.load(f)
            except (json.JSONDecodeError, IOError) as e:
                raise RuntimeError(f"MANIFEST.json was not written correctly — backup is corrupted: {e}")

        # ── Update result dict with all final stats ──────────────────
        # Determine final status: if there were files to copy but none succeeded,
        # report "partial_failure" instead of "success" so the caller can surface
        # this clearly to the user (e.g. all files hit OSError/PermissionError).
        _final_status = "success"
        if total > 0 and copied == 0 and result.get("failed_files"):
            _final_status = "partial_failure"
        elif total > 0 and 0 < copied < total and result.get("failed_files"):
            _final_status = "partial_failure"

        result.update({
            "status":            _final_status,
            "files_changed":     len([c for c in changes if c["type"] != "unchanged"]),
            "files_copied":      copied,
            "total_files":       len(new_snapshot),
            "total_size":        _human_size(total_size),
            "total_size_bytes":  total_size,
            "backup_hash":       backup_hash,
            "backup_dir":        str(backup_dir),
            "duration_s":        duration,
            "throughput_mbs":    round(throughput_mbs, 2),
            "compression_ratio": compression_ratio,
            "snapshot":          new_snapshot,
            "progress":          100,
            "cloud_upload":      cloud_upload_result,
        })

        _sym_count = len(result.get("skipped_symlinks", []))
        if _sym_count:
            logger.warning(
                f"⚠ '{watch_name}': {_sym_count} symlink(s) were skipped and are NOT included "
                f"in this backup. Check the log for the full list or review the backup result's "
                f"'skipped_symlinks' field."
            )

        logger.info(
            f"✅ Backup complete: {watch_name} | {_human_size(total_size)} | "
            f"{throughput_mbs:.1f} MB/s | {duration}s"
            + (" | compressed" if compress else "")
        )

    except InterruptedError:
        result["error"]      = "Backup cancelled by user"
        result["status"]     = "cancelled"
        result["duration_s"] = round(time.time() - started, 2)
        # Save resume checkpoint so the next run can continue where we left off.
        if backup_dir is not None and not sync_mode and Path(backup_dir).exists():
            try:
                _resume_path.write_text(
                    json.dumps({
                        "backup_dir": str(backup_dir),
                        "completed":  list(_resume_completed),
                    }),
                    encoding="utf-8",
                )
                logger.info(f"[resume] Checkpoint saved — next run will resume from {backup_dir.name}")
            except Exception as _ce:
                logger.debug(f"[resume] Could not save checkpoint: {_ce}")
        logger.warning(f"⚠ Backup cancelled: {watch_name}")

    except Exception as e:
        import traceback
        logger.error(f"❌ Backup failed for {watch_name}: {e}\n{traceback.format_exc()}")
        result["error"]      = str(e)
        result["status"]     = "failed"
        result["duration_s"] = round(time.time() - started, 2)
        # Save resume checkpoint for recoverable failures (disk full, network drop).
        if backup_dir is not None and not sync_mode and Path(backup_dir).exists():
            try:
                _resume_path.write_text(
                    json.dumps({
                        "backup_dir": str(backup_dir),
                        "completed":  list(_resume_completed),
                    }),
                    encoding="utf-8",
                )
                logger.info(f"[resume] Checkpoint saved after failure — next run will resume")
            except Exception:
                logger.debug('[suppressed] Exception ignored.', exc_info=True)
                pass
        elif backup_dir is not None and Path(backup_dir).exists():
            # NO-DELETE POLICY: BackupSys never deletes files — keep the partial folder.
            logger.warning(f"[no-delete] Backup failed; partial backup folder kept (not deleted): {backup_dir}")

    finally:
        # Always clean up the VSS shadow copy, even on success or exception.
        if _vss_shadow_id:
            _vss_delete_snapshot(_vss_shadow_id)
        # Clean up the remote-source temp dir downloaded earlier.
        if _remote_source_temp:
            try:
                import shutil as _sh
                _sh.rmtree(_remote_source_temp, ignore_errors=True)
            except Exception:
                logger.debug("[suppressed] Exception ignored near: if _remote_source_temp: |             try: |                 import shutil as _s", exc_info=True)
                pass
        # On success: remove any stale resume checkpoint for this watch.
        if result.get("status") == "success":
            try:
                if _resume_path.exists():
                    _resume_path.unlink()
            except Exception:
                logger.debug('[suppressed] Exception ignored.', exc_info=True)
                pass
        _backup_index.invalidate(destination)

    # ── Notifications (all outcomes: success / failed / cancelled) ─────────────
    _notify_run_outcome(result, cloud_config, watch_name, watch_id, ts)

    # ── Post-backup hook ───────────────────────────────────────────────────────
    if post_backup_cmd:
        _post_rc, _post_err = _run_user_hook(post_backup_cmd)
        if _post_rc != 0:
            logger.warning(f"Post-backup command failed (exit {_post_rc}): {_post_err}")

    # ── Post-backup verification (re-hash the finished backup) ──────────────
    result["verify_errors"] = []
    result["verify_ok"]     = None
    result["verify_report"] = None
    if verify_after and result.get("status") == "success":
        try:
            logger.info(f"[verify] Starting integrity verification for '{watch_name}'…")
            _vt0 = time.time()
            vr = validate_backup(result.get("backup_dir", str(backup_dir)))
            vr["duration_s"] = round(time.time() - _vt0, 2)
            _v_ok = bool(vr.get("valid")) and bool(vr.get("manifest_ok", True))
            _v_errs = list(vr.get("corrupted_files", [])) + list(vr.get("missing_files", []))
            if not _v_ok and not _v_errs and vr.get("error"):
                _v_errs = [str(vr["error"])]
            result["verify_ok"]     = _v_ok
            result["verify_errors"] = _v_errs
            result["verify_report"] = vr
            if _v_ok:
                logger.info(
                    f"[verify] ✅ '{watch_name}': backup integrity verified "
                    f"in {vr['duration_s']}s"
                )
            else:
                logger.warning(
                    f"[verify] ⚠ '{watch_name}': verification failed — "
                    f"{len(vr.get('corrupted_files', []))} corrupt, "
                    f"{len(vr.get('missing_files', []))} missing; "
                    f"error={vr.get('error')}"
                )
        except Exception as _ve:
            result["verify_errors"] = [f"Verification exception: {_ve}"]
            result["verify_ok"]     = False

    return result


import functools as _functools


@_functools.wraps(_run_backup_impl)
def run_backup(*args, **kwargs):
    """Run one backup (see _run_backup_impl) and flag it as running meanwhile."""
    with backup_running():
        return _run_backup_impl(*args, **kwargs)


def export_backup_zip(backup_dir: str, tmp_dir: str) -> dict:
    """Package a backup directory into a zip file for download."""
    bd = Path(backup_dir)
    if not bd.exists():
        return {"ok": False, "error": "Backup directory not found"}
    try:
        ts   = datetime.now().strftime("%Y%m%d_%H%M%S")
        name = f"backup_{bd.name}_{ts}"
        zip_base = Path(tmp_dir) / name
        shutil.make_archive(str(zip_base), "zip", str(bd.parent), bd.name)
        zip_path = zip_base.with_suffix(".zip")
        return {"ok": True, "path": str(zip_path), "filename": f"{name}.zip"}
    except Exception as e:
        return {"ok": False, "error": str(e)}

# ─── Backup size estimator ─────────────────────────────────────────────────────

def estimate_backup_size(
    source: str,
    exclude_patterns: Optional[List[str]] = None,
    previous_snapshot: Optional[Dict] = None,
    max_file_size_mb: float = 0,
    cancel_event=None,
) -> dict:
    """
    Walk *source* and estimate how many bytes a backup would transfer.

    If *previous_snapshot* is supplied (incremental mode) only changed/new files
    are counted.  Returns::

        {
          "total_files":    int,   # files that would be backed up
          "skipped_files":  int,   # files skipped by size or exclude rules
          "total_bytes":    int,   # raw bytes of files to copy
          "total_human":    str,   # human-readable (e.g. "1.4 GB")
          "incremental":    bool,
          "new_files":      int,
          "changed_files":  int,
          "deleted_files":  int,   # only meaningful in incremental mode
          "error":          str | None,
        }
    """
    result: dict = {
        "total_files":   0,
        "skipped_files": 0,
        "total_bytes":   0,
        "total_human":   "0 B",
        "incremental":   previous_snapshot is not None,
        "new_files":     0,
        "changed_files": 0,
        "deleted_files": 0,
        "error":         None,
    }

    try:
        src = Path(_fix_path(source))
        if not src.exists():
            result["error"] = f"Source not found: {source}"
            return result

        excl, _ = normalize_exclude_patterns(exclude_patterns, source)
        max_bytes = int(max_file_size_mb * 1024 * 1024) if max_file_size_mb > 0 else 0

        # Build current file → mtime/size map without full hashing (fast)
        current: dict[str, dict] = {}
        if src.is_file():
            st = src.stat()
            current[src.name] = {"mtime": st.st_mtime, "size": st.st_size}
        else:
            # os.scandir walk instead of Path.rglob + is_file() + stat(): on Windows
            # the DirEntry carries the size/mtime from the directory listing, so
            # this costs one request per FOLDER instead of two per FILE (the old
            # walk did a network round trip per file on SMB shares).
            _stack = [(str(src), "")]
            while _stack:
                _dir, _prefix = _stack.pop()
                if cancel_event and cancel_event.is_set():
                    result["error"] = "Cancelled"
                    return result
                try:
                    with os.scandir(_dir) as _it:
                        _entries = list(_it)
                except OSError:
                    continue
                for _e in _entries:
                    if cancel_event and cancel_event.is_set():
                        result["error"] = "Cancelled"
                        return result
                    rel = _prefix + _e.name
                    try:
                        if _e.is_dir(follow_symlinks=False):
                            _stack.append((_e.path, rel + os.sep))
                            continue
                        if not _e.is_file():
                            continue
                    except OSError:
                        continue
                    if _is_excluded(rel, Path(_e.path), excl):
                        result["skipped_files"] += 1
                        continue
                    try:
                        st = _e.stat()
                    except OSError:
                        result["skipped_files"] += 1
                        continue
                    if max_bytes and st.st_size > max_bytes:
                        result["skipped_files"] += 1
                        continue
                    current[rel] = {"mtime": st.st_mtime, "size": st.st_size}

        if previous_snapshot:
            prev = previous_snapshot
            for rel, info in current.items():
                if rel not in prev:
                    result["new_files"]    += 1
                    result["total_files"]  += 1
                    result["total_bytes"]  += info["size"]
                elif (info["mtime"] != prev[rel].get("mtime")
                      or info["size"] != prev[rel].get("size")):
                    result["changed_files"] += 1
                    result["total_files"]   += 1
                    result["total_bytes"]   += info["size"]
            result["deleted_files"] = sum(
                1 for r in prev if r not in current
            )
        else:
            for rel, info in current.items():
                result["total_files"] += 1
                result["total_bytes"] += info["size"]

        result["total_human"] = _human_size(result["total_bytes"])

    except Exception as exc:
        result["error"] = str(exc)

    return result


# ─── Validation ───────────────────────────────────────────────────────────────

def validate_backup(backup_dir: str) -> dict:
    """
    Re-hash the backup directory and compare against stored BACKUP.sha256.
    Also verifies per-file hashes against the manifest snapshot.
    """
    backup_dir = _fix_path(backup_dir)
    bd         = Path(backup_dir)
    result: dict = {
        "valid":           False,
        "stored_hash":     None,
        "computed_hash":   None,
        "missing_files":   [],
        "corrupted_files": [],
        "manifest_ok":     False,
        "error":           None,
    }

    try:
        hash_file_p = bd / "BACKUP.sha256"
        manifest_p  = bd / "MANIFEST.json"

        if not hash_file_p.exists():
            result["error"] = "BACKUP.sha256 not found"
            return result

        _hash_txt = hash_file_p.read_text(encoding="utf-8").split()
        if not _hash_txt:
            result["error"] = "BACKUP.sha256 is empty"
            return result
        stored_hash           = _hash_txt[0]
        result["stored_hash"] = stored_hash

        if manifest_p.exists():
            try:
                with open(manifest_p, encoding="utf-8-sig") as f:
                    manifest = json.load(f)
            except json.JSONDecodeError:
                result["error"] = "MANIFEST.json is corrupted (invalid JSON)"
                result["manifest_ok"] = False
                return result
            except Exception as e:
                result["error"] = f"Could not read MANIFEST.json: {e}"
                result["manifest_ok"] = False
                return result

            snap      = manifest.get("snapshot", {})
            is_enc    = manifest.get("encrypted", False)
            for entry in manifest.get("changes", []):
                if entry["type"] in ("added", "modified"):
                    rel       = entry["path"]
                    fp        = bd / rel
                    fp_gz     = bd / (rel + '.gz')
                    actual_fp = fp if fp.exists() else (fp_gz if fp_gz.exists() else None)

                    if not actual_fp:
                        result["missing_files"].append(rel)
                    elif snap.get(rel) and not fp_gz.exists() and not is_enc:
                        # Skip per-file hash check for:
                        #   compressed — gz bytes differ from plaintext hash
                        #   encrypted  — ciphertext bytes differ from plaintext hash
                        # Both are covered by the overall BACKUP.sha256 check below.
                        actual = hash_file(str(actual_fp))
                        if actual and actual != snap[rel].get("hash", actual):
                            result["corrupted_files"].append(rel)

            result["manifest_ok"] = (
                len(result["missing_files"]) == 0
                and len(result["corrupted_files"]) == 0
            )

        h = hashlib.sha256()
        # Order by the relative-path STRING, exactly like run_backup() does when
        # it writes BACKUP.sha256: sorting Path objects compares component-wise
        # and disagrees with string order ("docs/a.txt" vs "docs.txt",
        # "a-b/x" vs "a/x"), which made such backups validate as corrupted.
        for rel, fp in sorted((str(_f.relative_to(bd)), _f) for _f in bd.rglob("*")
                              if _is_hashed_backup_file(_f)):
            h.update(rel.encode())
            h.update(hash_file(str(fp)).encode())
        computed                = h.hexdigest()
        result["computed_hash"] = computed
        result["valid"]         = (computed == stored_hash)

    except Exception as e:
        result["error"] = str(e)

    return result


# ─── Stats ────────────────────────────────────────────────────────────────────

def get_watch_stats(destination: str, watch_id: str) -> dict:
    """Return aggregate stats for a single watch target."""
    backups       = list_backups(destination, watch_id)
    total         = len(backups)
    success       = sum(1 for b in backups if b.get("status") == "success")
    cancelled     = sum(1 for b in backups if b.get("status") == "cancelled")
    total_copied  = sum(b.get("files_copied", 0) for b in backups)
    last_ts       = backups[0].get("timestamp") if backups else None
    disk_bytes    = _backup_index.get_watch_disk_usage(destination, watch_id)
    
    # FIX: Safely calculate fail count (don't assume all keys exist)
    fail_count    = 0
    for b in backups:
        status = b.get("status", "unknown")
        if status not in ("success", "cancelled"):
            fail_count += 1
    
    return {
        "total_backups":      total,
        "success_count":      success,
        "fail_count":         fail_count,
        "cancelled_count":    cancelled,
        "total_files_copied": total_copied,
        "last_backup":        last_ts,
        "disk_usage_bytes":   disk_bytes,
        "disk_usage_human":   _human_size(disk_bytes),
    }


def get_watch_size_human(destination: str, watch_id: str) -> str:
    """Quick human-readable disk usage for a watch."""
    return _human_size(_backup_index.get_watch_disk_usage(destination, watch_id))


# ─── Lookup helpers ───────────────────────────────────────────────────────────

def get_backup_by_id(destination: str, backup_id: str) -> Optional[Tuple[str, dict]]:
    """
    Find a backup by ID using the in-memory index (fast).
    Falls back to disk scan if cache miss.
    """
    result = _backup_index.get_by_id(destination, backup_id)
    if result:
        return result
    dest = Path(destination)
    if not dest.exists():
        return None
    for d in dest.iterdir():
        if not d.is_dir():
            continue
        mp = d / "MANIFEST.json"
        if not mp.exists():
            continue
        try:
            with open(mp, encoding="utf-8-sig") as f:
                m = json.load(f)
            if m.get("backup_id") == backup_id:
                return str(d), m
        except Exception:
            logger.debug('[suppressed] Exception ignored.', exc_info=True)
            pass
    return None


def list_backups(destination: str, watch_id: Optional[str] = None) -> List[dict]:
    """
    Return sorted list of backup manifests.
    Uses in-memory index for O(1) repeated calls.
    """
    return _backup_index.get(destination, watch_id)

def browse_backup_contents(backup_dir: str) -> dict:
    """
    List all files inside a backup directory.
    Returns a dict: { files: [{path, size_human}], deleted: [path], total: N }
    """
    bd = Path(backup_dir)
    if not bd.exists():
        return {"error": "Backup directory not found", "files": [], "deleted": [], "total": 0}

    manifest_p = bd / "MANIFEST.json"
    files = []
    deleted = []

    if manifest_p.exists():
        try:
            with open(manifest_p, "r", encoding="utf-8") as f:
                manifest = json.load(f)
            for entry in manifest.get("changes", []):
                etype = entry.get("type", "")
                rel   = entry.get("path", "")
                if etype == "deleted":
                    deleted.append(rel)
                elif etype in ("added", "modified"):
                    fp    = bd / rel
                    fp_gz = bd / (rel + '.gz')
                    if fp.exists():
                        size = fp.stat().st_size
                    elif fp_gz.exists():
                        size = entry.get("size", 0)  # show original pre-compression size
                    else:
                        size = entry.get("size", 0)
                    files.append({"path": rel, "size_human": _human_size(size)})
        except Exception as e:
            return {"error": str(e), "files": [], "deleted": [], "total": 0}
    else:
        # No manifest — just list raw files
        for fp in sorted(bd.rglob("*")):
            if fp.is_file() and fp.name not in ("MANIFEST.json", "BACKUP.sha256"):
                rel = str(fp.relative_to(bd))
                files.append({"path": rel, "size_human": _human_size(fp.stat().st_size)})

    files.sort(key=lambda x: x["path"])
    return {"files": files, "deleted": deleted, "total": len(files)}


# ─── Read file safely ─────────────────────────────────────────────────────────

def read_file_safe(path: str) -> dict:
    """
    Read a text file with a size guard.
    Returns { content, name, path, hash, size, lines } or raises ValueError.
    """
    path = _fix_path(path)
    p    = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"File not found: {path}")
    size = p.stat().st_size
    if size > MAX_EDIT_BYTES:
        raise ValueError(
            f"File too large to edit in browser ({_human_size(size)}). "
            f"Limit is {_human_size(MAX_EDIT_BYTES)}."
        )
    content = p.read_text(encoding="utf-8", errors="replace")
    return {
        "path":    str(p),
        "name":    p.name,
        "content": content,
        "hash":    hash_file(str(p)),
        "size":    size,
        "lines":   content.count("\n") + 1,
    }


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _short_id() -> str:
    """Full UUID4 hex for zero collision risk."""
    return uuid.uuid4().hex  # 32 chars, no truncation


# ─── Encryption Key Rotation ──────────────────────────────────────────────────

def rotate_encryption_key(backup_dir, old_key, new_key, progress_cb=None):
    """
    Rotate the encryption key for an encrypted backup directory — all or nothing.

    The engine stores encrypted *data* files under their ORIGINAL relative path
    (no .enc suffix); only the manifest carries the .enc suffix
    (MANIFEST.json.enc).  This function therefore rotates the data files listed
    in the manifest's change list — not files matched by a "*.enc" glob, which
    would catch only the manifest and silently leave every data file encrypted
    with the old key (corrupting the backup).

    A backup whose files are split between two keys is worse than a failed
    rotation (nobody can tell which file needs which key), so the work is done
    in three phases and a failure in the first two changes nothing:

      1. STAGE + VERIFY: load the manifest with the old key; for every data
         file write a re-encrypted copy next to it (<name>.rotate-stage), then
         decrypt that copy with the NEW key and compare it with the plaintext.
         Any failure (wrong old key, disk full, verification mismatch) deletes
         every staged copy and returns with the backup untouched.
      2. SWAP: each original is renamed to <name>.rotate-old and its staged
         copy renamed into place; then BACKUP.sha256; the manifest goes LAST.
         If any rename fails, every swap done so far is reverted.
      3. COMMIT: the .rotate-old originals are deleted.

    Needs temporary free space of about the size of the backup (the staged
    copies).  If the process is killed during phase 2, the originals remain as
    *.rotate-old files; a later rotation refuses to run until those have been
    restored or removed (renaming one back over its target undoes the swap).

    progress_cb(rel_path, idx, total) is called for progress updates if provided.
    Returns: {ok: bool, files_rotated: int, errors: list[, warnings: list]}.
    A plaintext backup returns ok=False with not_encrypted=True (nothing to do).
    On failure files_rotated is 0 and the backup is unchanged (unless the
    errors say a rollback itself failed).
    """
    import tempfile
    backup_dir = _fix_path(backup_dir)
    bd = Path(backup_dir)
    errors: list = []

    def _fail(*msgs):
        return {"ok": False, "files_rotated": 0, "errors": list(msgs)}

    enc_manifest_path = bd / "MANIFEST.json.enc"
    manifest_path     = bd / "MANIFEST.json"
    manifest_encrypted = enc_manifest_path.exists()

    # ── 0. Refuse to run over the remains of an interrupted rotation ─────────
    try:
        interrupted = [p for p in bd.rglob("*") if p.name.endswith(_ROTATE_OLD_SUFFIX)]
    except Exception:
        interrupted = []
    if interrupted:
        return _fail(
            "An earlier key rotation of this backup was interrupted. The original "
            f"file(s) were kept as '*{_ROTATE_OLD_SUFFIX}' (e.g. {interrupted[0]}). "
            "Rename each one back to its original name (dropping the suffix, "
            "replacing the file there) and delete leftover "
            f"'*{_ROTATE_STAGE_SUFFIX}' files, then rotate again.")

    # ── 1. Load the authoritative manifest (with the file list) ──────────────
    if manifest_encrypted:
        try:
            manifest = json.loads(_decrypt_bytes(enc_manifest_path.read_bytes(), old_key))
        except Exception as e:
            return _fail("Could not decrypt MANIFEST.json.enc with the old key "
                         f"(wrong key or corrupted backup): {e}")
    else:
        try:
            with open(manifest_path, "r", encoding="utf-8") as f:
                manifest = json.load(f)
        except Exception as e:
            return _fail(f"Failed to load manifest: {e}")

    snap = manifest.get("snapshot", {})

    # Guard: a plaintext backup has no ciphertext to rotate.  Detect it via the
    # absence of an encrypted manifest AND a falsy "encrypted" flag, and report
    # clearly instead of failing later with a misleading "wrong key" decrypt error.
    if not manifest_encrypted and not manifest.get("encrypted"):
        r = _fail("This backup is not encrypted — there is nothing to rotate.")
        r["not_encrypted"] = True
        return r

    rel_paths, _seen = [], set()
    for entry in manifest.get("changes", []):
        if entry.get("type") in ("added", "modified"):
            rp = entry.get("path", "")
            if rp and rp not in _seen:
                _seen.add(rp)
                rel_paths.append(rp)

    def _rm(p):
        try:
            if p and os.path.exists(p):
                os.remove(p)
            return True
        except Exception:
            logger.debug("[rotate] could not remove %s", p, exc_info=True)
            return False

    # ── 2. Phase 1: stage every file under the new key and verify it ─────────
    stage_paths: list = []     # every staged file created (for cleanup)
    staged: list = []          # (rel_path, data_file, stage_path, new_hash)
    total = len(rel_paths)
    stage_error = None
    for idx, rel_path in enumerate(rel_paths):
        data_file = bd / rel_path
        if not data_file.is_file():
            # Listed in the manifest but absent on disk (e.g. an incremental
            # backup only stores changed files) — nothing to rotate here.
            if progress_cb:
                try: progress_cb(rel_path, idx + 1, total)
                except Exception: logger.debug("[rotate] progress_cb raised", exc_info=True)
            continue
        # The staged copy lives NEXT TO the target, not in %TEMP%: os.replace()
        # cannot move a file between volumes on Windows (WinError 17).
        stage = str(data_file.with_name(data_file.name + _ROTATE_STAGE_SUFFIX))
        tmp_plain = tmp_check = None
        try:
            _rm(stage)                           # stale copy from a killed run
            with tempfile.NamedTemporaryFile(delete=False) as t:
                tmp_plain = t.name
            _decrypt_file(str(data_file), tmp_plain, old_key)
            stage_paths.append(stage)
            new_hash = _encrypt_file(tmp_plain, stage, new_key)
            # Prove the new ciphertext opens with the NEW key and yields the
            # same bytes before anything is replaced.
            with tempfile.NamedTemporaryFile(delete=False) as t:
                tmp_check = t.name
            _decrypt_file(stage, tmp_check, new_key)
            h_plain = hash_file(tmp_plain)
            if not h_plain or h_plain != hash_file(tmp_check):
                raise ValueError("verification failed: the re-encrypted copy does "
                                 "not decrypt to the original content")
            staged.append((rel_path, data_file, stage, new_hash))
        except Exception as e:
            stage_error = f"{rel_path}: {e}"
        finally:
            _rm(tmp_plain)
            _rm(tmp_check)
        if stage_error:
            break
        if progress_cb:
            try: progress_cb(rel_path, idx + 1, total)
            except Exception: logger.debug("[rotate] progress_cb raised", exc_info=True)

    # Prepare the new manifest (still nothing replaced).
    manifest_stage = None
    if stage_error is None:
        for rel_path, _df, _st, new_hash in staged:
            if rel_path in snap:
                snap[rel_path]["hash"] = new_hash
        manifest_target = enc_manifest_path if manifest_encrypted else manifest_path
        manifest_stage = str(manifest_target.with_name(manifest_target.name + _ROTATE_STAGE_SUFFIX))
        try:
            payload = json.dumps(manifest, indent=2).encode()
            if manifest_encrypted:
                blob = _encrypt_bytes(payload, new_key)
                if json.loads(_decrypt_bytes(blob, new_key)) != manifest:
                    raise ValueError("verification failed: manifest does not round-trip")
                payload = blob
            Path(manifest_stage).write_bytes(payload)
            stage_paths.append(manifest_stage)
        except Exception as e:
            stage_error = f"manifest: {e}"

    if stage_error is not None:
        for p in stage_paths:
            _rm(p)
        return _fail(stage_error,
                     "No file was changed: the backup is exactly as it was and "
                     "still uses the old key.")

    # ── 3. Phase 2: swap into place; revert everything if any step fails ─────
    swapped: list = []         # (target, old_copy) already swapped

    def _swap(target: Path, stage_path: str):
        old = None
        if target.exists():
            old = target.with_name(target.name + _ROTATE_OLD_SUFFIX)
            os.replace(str(target), str(old))
            swapped.append((target, old))
        os.replace(stage_path, str(target))

    try:
        for _rel, data_file, stage, _h in staged:
            _swap(data_file, stage)

        # BACKUP.sha256 covers the new ciphertext of every data file.
        hash_file_path = bd / "BACKUP.sha256"
        if hash_file_path.exists():
            _bh = hashlib.sha256()
            for _rel_s, fp in sorted((str(_f.relative_to(bd)), _f) for _f in bd.rglob("*")
                                     if _is_hashed_backup_file(_f)):
                _bh.update(_rel_s.encode())
                _bh.update(hash_file(str(fp)).encode())
            sha_stage = str(hash_file_path.with_name(hash_file_path.name + _ROTATE_STAGE_SUFFIX))
            Path(sha_stage).write_text(f"{_bh.hexdigest()}  {bd.name}\n", encoding="utf-8")
            stage_paths.append(sha_stage)
            _swap(hash_file_path, sha_stage)

        # The manifest is switched LAST: it is what tells a reader which key.
        _swap(manifest_target, manifest_stage)
    except Exception as e:
        failed_restore = []
        for target, old in reversed(swapped):
            try:
                os.replace(str(old), str(target))
            except Exception as re_err:
                failed_restore.append(f"{old} -> {target}: {re_err}")
        for p in stage_paths:
            _rm(p)
        msgs = [f"Key rotation failed while replacing files ({e}). "
                "Changes were reverted."]
        if failed_restore:
            msgs = [f"Key rotation failed while replacing files ({e}) AND the "
                    "revert was incomplete. Rename these '*"
                    f"{_ROTATE_OLD_SUFFIX}' originals back by hand:"] + failed_restore
        return _fail(*msgs)

    # ── 4. Phase 3: commit — drop the superseded originals ───────────────────
    warnings = []
    for _target, old in swapped:
        if not _rm(str(old)):
            warnings.append(f"Could not delete {old}; delete it manually.")
    result = {"ok": True, "files_rotated": len(staged), "errors": []}
    if warnings:
        result["warnings"] = warnings
    return result


# ─── Cleanup helpers (preview + delete old backups) ──────────────────────────
def preview_cleanup(backups_dir: str, retention_days: int, watch_id: str = None) -> dict:
    """
    Return a preview of backup folders that would be deleted under the
    given retention policy. Result contains a `to_delete` list of folder paths.
    """
    p = Path(backups_dir)
    # Use local time, not UTC: backup timestamps are written with
    # datetime.now().isoformat() (naive local time) in run_backup(), so the
    # age comparison below must also be in local time.  Mixing utcnow() with a
    # local timestamp skewed every age by the UTC offset, which could prune
    # backups up to a whole day early or late depending on the timezone.
    now = datetime.now()
    to_delete = []
    if not p.exists() or not p.is_dir():
        return {"to_delete": []}

    for child in p.iterdir():
        if not child.is_dir():
            continue
        manifest = child / "MANIFEST.json"
        if not manifest.exists():
            continue
        try:
            data = json.loads(manifest.read_text(encoding="utf-8"))
            mid = data.get("watch_id")
            ts = data.get("timestamp")
            if watch_id and mid != watch_id:
                continue
            if not ts:
                continue
            try:
                dt = datetime.fromisoformat(ts)
            except Exception:
                continue
            age_days = (now - dt).days
            if age_days > int(retention_days):
                to_delete.append(str(child))
        except Exception:
            continue
    return {"to_delete": to_delete}


def cleanup_old_backups(backups_dir: str, retention_days: int, watch_id: str = None) -> dict:
    """
    DISABLED (no-delete policy): BackupSys never deletes files, so this no longer
    removes anything.  Old backup folders must be removed manually.
    Returns keys: ok, deleted (count), freed_bytes (int), freed_human (str).
    """
    logger.warning("[no-delete] cleanup_old_backups called — deletion is disabled; nothing removed")
    deleted = 0
    freed = 0

    def _human_size(n: int) -> str:
        for unit in ("B", "KB", "MB", "GB", "TB"):
            if n < 1024 and (unit == "B" or round(n, 1) < 1024):
                return f"{n:.1f} {unit}" if unit != "B" else f"{n} B"
            n /= 1024
        return f"{n:.1f} PB"

    return {"ok": True, "deleted": deleted, "freed_bytes": freed, "freed_human": _human_size(freed)}