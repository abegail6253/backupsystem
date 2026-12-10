import os
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Callable, Dict, List, Optional
import logging

# Seconds between checks while the initial poll snapshot waits for a running backup.
_BASELINE_DEFER_POLL_S = 5.0
_BASELINE_STALL_RETRY_S = 60.0     # wait before retaking a baseline whose scan stalled
# UNC poll re-scan time limit (seconds): starts at the minimum, doubles after a
# timeout, and follows 3x the real duration of a scan that finishes.
_POLL_SCAN_TIMEOUT_MIN_S = 60
_POLL_SCAN_TIMEOUT_MAX_S = 1800
# Seconds between checks while the initial poll snapshot waits for an offline share.
_BASELINE_OFFLINE_RETRY_S = 10.0
# A poll scan that took longer than this makes the poll rest in proportion to it
# (see _poll_rest_after_scan): a share that needs 2 minutes to list must not be
# re-walked every 15 s, or the scan runs ~90 % of the time and starves the backup.
_POLL_SCAN_REST_FROM_S = 10.0
_POLL_SCAN_REST_FACTOR = 2.0
_POLL_SCAN_REST_MAX_S = 600
logger = logging.getLogger(__name__)

# Only ONE poll snapshot (initial baseline or re-scan) runs at a time, process-wide.
# Two watches = source + backup destination of each = 4 poll threads; at start-up
# (and on every 15 s tick) they all walked their share at once, on top of the
# backup's own scan, over the same SMB link.  Each walk then ran several times
# slower, hit the scan time limit and was thrown away (observed: the same
# "scan timed out after 60s" for days).  Taking turns lets each one finish.
_POLL_SCAN_GATE = threading.Lock()


def _acquire_poll_scan_gate(stop_event) -> bool:
    """Wait for the poll-scan slot.  False if the watch was stopped meanwhile."""
    while not stop_event.is_set():
        if _POLL_SCAN_GATE.acquire(timeout=1.0):
            return True
    return False


def _poll_rest_after_scan(scan_seconds: float) -> int:
    """Extra seconds to wait before the next poll scan, given how long this one took."""
    if scan_seconds < _POLL_SCAN_REST_FROM_S:
        return 0
    return int(min(_POLL_SCAN_REST_MAX_S, scan_seconds * _POLL_SCAN_REST_FACTOR))


# Per-cycle poll diagnostics must stay bounded no matter how big the share is.
# They used to list EVERY tracked file on EVERY completed poll scan: on a
# 58 000-file share that is one 6 MB INFO line plus ~37 000 WARNING lines per
# cycle (measured: ~8 MB of log, 2 s of CPU) - the 10 MB rotating log was
# overwritten several times per cycle, so a diagnosis of a long-running problem
# found only the last few minutes.  A share up to _POLL_DIAG_FULL_MAX_FILES
# files keeps the full per-file view; bigger ones log changed files only.
_POLL_DIAG_FULL_MAX_FILES = 200
_POLL_DIAG_MAX_LINES = 50          # per-file lines per cycle when over the limit
_POLL_DIAG_LIST_ITEMS = 20         # (type, path) pairs shown in one summary line
_OFFICE_EXTS_DIAG = frozenset({'.xlsx', '.xls', '.docx', '.doc', '.pptx',
                               '.ppt', '.xlsm', '.xlsb', '.docm', '.pptm'})


def _fmt_changes(changes, limit: int = _POLL_DIAG_LIST_ITEMS) -> str:
    """Short, bounded text for a list of change records (log lines)."""
    shown = [(c.get("type"), c.get("path")) for c in changes[:limit]]
    more = len(changes) - len(shown)
    return f"{shown}" + (f" ... and {more} more" if more > 0 else "")


def _poll_office_diag(snap: dict, new_snap: dict, changes: list) -> list:
    """(rel, old_meta, new_meta, status) rows to log for Office files this cycle.

    Small share (<= _POLL_DIAG_FULL_MAX_FILES files): every Office file, changed
    or not - the original diagnostic for missed .xlsx modifications.
    Big share: only the Office files that changed, found in O(changes) instead
    of by sorting and scanning every tracked file.
    """
    by_path = {c["path"]: c.get("type") for c in changes}
    if len(snap) + len(new_snap) <= _POLL_DIAG_FULL_MAX_FILES:
        rels = sorted(set(snap) | set(new_snap))
    else:
        rels = sorted(by_path)
    rows = []
    for rel in rels:
        if os.path.splitext(rel)[1].lower() not in _OFFICE_EXTS_DIAG:
            continue
        old, new = snap.get(rel), new_snap.get(rel)
        if old is None and new is None and rel not in by_path:
            continue
        rows.append((rel, old, new, (by_path.get(rel) or "UNCHANGED").upper()))
    return rows


class _CancelOnStopOrBackup:
    """cancel_event stand-in: set when the watch stops OR a backup starts.

    A poll scan that is already walking when a backup begins used to carry on
    (the pause check only runs BEFORE a scan starts), competing with the backup
    for the SMB link until it finished or timed out.
    """

    def __init__(self, stop_event, backup_running_fn):
        self._stop = stop_event
        self._bk = backup_running_fn
        self._next = 0.0
        self._bk_seen = False

    def is_set(self) -> bool:
        if self._stop.is_set():
            return True
        if self._bk_seen:
            return True
        now = time.monotonic()
        if now >= self._next:
            self._next = now + 1.0
            try:
                self._bk_seen = bool(self._bk())
            except Exception:
                self._bk_seen = False
        return self._bk_seen

    def set(self) -> None:
        self._stop.set()

    @property
    def backup_started(self) -> bool:
        return self._bk_seen and not self._stop.is_set()

# ── UNC change-notify helpers (pure, so they can be unit-tested off Windows) ──
# ReadDirectoryChangesW fails with ERROR_INVALID_PARAMETER (87) when the buffer
# is larger than 64 KB and the directory is on a network share (documented).
UNC_NOTIFY_BUF_SIZE = 64 * 1024

_ERR_INVALID_HANDLE    = 6
_ERR_INVALID_PARAMETER = 87
_ERR_OPERATION_ABORTED = 995
_ERR_NOTIFY_ENUM_DIR   = 1022


def classify_notify_read(ok, nbytes: int, err: int) -> str:
    """What to do after one synchronous ReadDirectoryChangesW call.

    "data"      - records are in the buffer: parse them.
    "overflow"  - the server dropped notifications: reopen the handle.  A
                  synchronous call that SUCCEEDS with 0 bytes is how Windows
                  reports this, and so is error 1022.
    "stop"      - the handle was closed or cancelled (995 / 6): leave the loop.
    "bad_param" - error 87: the call itself is invalid (e.g. buffer too big for
                  a network path).  Reopening cannot help, so do not treat it
                  as an overflow.
    "retry"     - any other failure: wait and call again.

    ``err`` is only meaningful when ``ok`` is false.  Before this was split out,
    the branch for 995/87/6 was unreachable: ``nbytes`` is reset to 0 before each
    call, so every failed call was routed to the overflow path.
    """
    if ok:
        return "data" if nbytes > 0 else "overflow"
    if err == _ERR_NOTIFY_ENUM_DIR:
        return "overflow"
    if err in (_ERR_OPERATION_ABORTED, _ERR_INVALID_HANDLE):
        return "stop"
    if err == _ERR_INVALID_PARAMETER:
        return "bad_param"
    return "retry"


def _path_exists(path: str) -> bool:
    """os.path.exists that never raises (a dead share can raise OSError)."""
    try:
        return os.path.exists(path)
    except OSError:
        return False


def scan_means_share_offline(old_snap, new_snap, root_exists=None, path: str = "") -> bool:
    """True when an EMPTY scan result only means the share/folder is unreachable.

    backup_engine.build_snapshot returns {} for a root that does not exist, so
    "offline" and "empty" look the same.  Diffing such a scan against a real
    baseline reports every file as deleted (and the reverse - an empty baseline
    taken while offline - reports every file as added once the share returns).
    Only checked when the scan is empty and the baseline is not, so a healthy
    scan costs no extra filesystem call.
    """
    if new_snap or not old_snap:
        return False
    exists = root_exists if root_exists is not None else _path_exists
    return not exists(path)


class NotifyHandleGuard:
    """Owns the directory handle of one UNC notify thread.

    The thread blocks inside a synchronous ReadDirectoryChangesW, so setting a
    stop event alone does not wake it: it kept running (and kept its handle on
    the share open) until the next change.  stop() cancels the pending call from
    another thread instead.  The handle is reopened after an overflow, so
    reopen / close / cancel are serialised by one lock: a cancel can never hit a
    handle that is being closed or has just been replaced.

    The Windows calls are injected (``cancel_io`` / ``close_handle``) so the
    ordering logic is testable on any OS.
    """

    def __init__(self, cancel_io: Callable, close_handle: Callable):
        self._cancel_io = cancel_io
        self._close_handle = close_handle
        self._lock = threading.Lock()
        self._handle = None

    def set(self, handle) -> None:
        with self._lock:
            self._handle = handle

    def close(self) -> None:
        """Close the current handle (idempotent)."""
        with self._lock:
            h, self._handle = self._handle, None
            if h is not None:
                self._close_handle(h)

    def cancel(self) -> bool:
        """Cancel the blocked read on the current handle.  True if one existed."""
        with self._lock:
            if self._handle is None:
                return False
            try:
                self._cancel_io(self._handle)
            except Exception:
                logger.debug("[unc_notify] CancelIoEx failed", exc_info=True)
            return True

    def stop_thread(self, thread, timeout: float = 2.0, step: float = 0.1) -> bool:
        """Cancel until *thread* exits (True) or *timeout* passes (False).

        Cancelling repeatedly closes the window where the thread is between two
        reads: CancelIoEx finds nothing to cancel then, and the next read would
        block again.
        """
        deadline = time.monotonic() + timeout
        while thread.is_alive():
            self.cancel()
            thread.join(step)
            if time.monotonic() >= deadline:
                break
        return not thread.is_alive()

# Import config_manager for persistent history
try:
    import config_manager
except ImportError:
    config_manager = None

# Pending change buffer per watch_id
_pending: Dict[str, List[dict]] = {}


def _pending_without(bucket, path, dest=None, event_type=None):
    """Rows of *bucket* not superseded by a new event (see handlers.base)."""
    from handlers.base import pending_without
    return pending_without(bucket, path, dest, event_type)


# Watch ids whose pending queue overflowed (rows were dropped, see
# handlers.base.MAX_PENDING_PER_WATCH).  The queue is then NOT a complete list of
# what changed, so callers must not use it for a "changed files only" scan.
# Guarded by _lock; cleared together with the queue.
_pending_overflow: set = set()
_lock = threading.Lock()

# Rows handed to a running (or failed) backup by WatcherManager.begin_backup().
# watch_id -> { token: {"rows": [...], "overflow": bool} }, tokens ascending.
# They are still "pending" - get_pending() / pending_count() / pending_overflowed()
# include them - until commit_backup() confirms a successful backup that covered
# them.  Rows that arrive WHILE the backup runs go to the live queue (_pending)
# and survive the commit: the old "clear everything when the backup finishes"
# threw away every change made during a long backup, and the next changed-files
# scan then never looked at those files.  Guarded by _lock.
_inflight: Dict[str, Dict[int, dict]] = {}
_backup_token_seq: int = 0

# Safety net for the changed-files fast path.  That path trusts the pending
# queue completely, so a change the observer never reported (a dropped SMB
# notification, an event lost while the app was not running, a watcher restart)
# would be skipped forever.  A complete scan is therefore forced when the last
# SUCCESSFUL one is older than this (and once after every app start).
# config.json: "full_scan_interval_hours" (0 turns the safety net off).
DEFAULT_FULL_SCAN_INTERVAL_HOURS = 24.0


def full_scan_interval_seconds(cfg) -> float:
    """Seconds between forced full scans from *cfg* (0 = never force one).

    Tolerates a missing / hand-edited value: anything that is not a
    non-negative number falls back to the default instead of raising.
    """
    try:
        hours = float((cfg or {}).get("full_scan_interval_hours",
                                      DEFAULT_FULL_SCAN_INTERVAL_HOURS))
    except (TypeError, ValueError, AttributeError):
        hours = DEFAULT_FULL_SCAN_INTERVAL_HOURS
    if hours != hours or hours < 0:          # NaN or negative
        hours = DEFAULT_FULL_SCAN_INTERVAL_HOURS
    return hours * 3600.0


def _cap_pending_locked(watch_id: str) -> None:
    """Enforce handlers.base.MAX_PENDING_PER_WATCH on one queue.

    The caller holds _lock.  The watchdog handlers already capped the queue;
    the UNC-notify, poll and remote-tick writers did not, so on a busy share
    that nobody drained it grew without bound.  Dropped rows are flagged in
    _pending_overflow so the backup falls back to a full scan.
    """
    from handlers.base import MAX_PENDING_PER_WATCH
    q = _pending.get(watch_id)
    if q is not None and len(q) > MAX_PENDING_PER_WATCH:
        _pending[watch_id] = q[-MAX_PENDING_PER_WATCH:]
        _pending_overflow.add(watch_id)

# Per-path SMB session snapshot cache.
# Keyed by normalised lowercase path.  Written whenever watchdog captures a live
# NetSessionEnum snapshot; read by the unc_poll snapshot-borrow in desktop_app.py
# when the watchdog entry has not yet arrived in _pending (race where unc_poll
# dispatches attribution before watchdog's on_change fires).
# Format: { path_lower: (capture_timestamp_float, smb_sessions_snapshot_list) }
# Entries expire after _PATH_SNAP_TTL_S seconds.
_path_smb_snapshot: Dict[str, tuple] = {}
_path_smb_snapshot_lock = threading.Lock()
_PATH_SNAP_TTL_S = 30   # discard snapshots older than this

# Optional suppression hook registered by desktop_app.
# Signature: (watch_id: str, event_type: str, path: str) -> bool
# When it returns True the event is suppressed: NOT persisted to history.json
# and NOT forwarded to on_change.  This lets desktop_app block destination-
# watcher noise (backup writes, unc_poll duplicates) at the lowest level so
# nothing leaks into the on-disk history file.
_history_persist_suppressor: Optional[Callable] = None

# ── SMB Session Cache ────────────────────────────────────────────────────────
# Problem: when a coworker opens a share at 8am and deletes a file at 7pm,
# their Event 4624 (Network Logon) is 11 hours old — outside any practical
# time-window query. NetSessionEnum at deletion time also returns nothing
# because the session may have closed instantly after the delete.
#
# Solution: poll NetSessionEnum every 60 seconds for each watched UNC host and
# keep a rolling 24-hour history of who had sessions open, timestamped.  When
# a deletion fires, _get_session_at_time() scans the cache for the entry whose
# timestamp is closest to (and before) the deletion time, ignoring own-machine
# entries.  This gives correct attribution even for sessions opened hours ago.
#
# Structure: { host: [(timestamp_utc, [{"username":..,"machine":..,"ip":..}])] }
# The list is kept in reverse-chronological order (newest first).
# Max age: 24 hours.  Poll interval: 60 seconds.
_smb_session_cache: Dict[str, list] = {}       # host -> [(ts, [sessions])]
_smb_session_cache_lock = threading.Lock()
_smb_session_poll_threads: Dict[str, threading.Thread] = {}
_smb_session_poll_stops:   Dict[str, threading.Event]  = {}
_SMB_SESSION_CACHE_MAX_AGE_S  = 86400   # 24 hours
_SMB_SESSION_POLL_INTERVAL_S  = 60      # poll every 60 seconds


def _smb_session_cache_push(host: str, sessions: list) -> None:
    """Append a timestamped snapshot to the cache for *host*, pruning entries older than 24h."""
    import time as _t_sc
    now_ts = _t_sc.time()  # use time.time() — datetime.utcnow().timestamp() mis-applies TZ offset
    cutoff = now_ts - _SMB_SESSION_CACHE_MAX_AGE_S
    with _smb_session_cache_lock:
        bucket = _smb_session_cache.setdefault(host, [])
        bucket.insert(0, (now_ts, sessions))
        # Prune old entries (list is newest-first so we can break early)
        while bucket and bucket[-1][0] < cutoff:
            bucket.pop()


def get_recent_idle_history(host: str, ip: str, event_ts: float,
                             own_host: str = "", own_ip: str = "",
                             max_snapshots: int = 5) -> list:
    """
    Return a list of (timestamp, idle_time) tuples for the given client IP,
    taken from the most recent *max_snapshots* cache entries before event_ts.
    Useful for detecting persistent-monitor behaviour (idle oscillates near 0)
    vs genuine write (first drop to 0 after a long idle stretch).
    Returns newest-first.
    """
    with _smb_session_cache_lock:
        bucket = list(_smb_session_cache.get(host, []))

    if not bucket:
        return []

    own_host_lower = own_host.lower()
    result = []
    for ts, sessions in bucket:
        if ts > event_ts + 5:
            continue
        if event_ts - ts > _SMB_SESSION_CACHE_MAX_AGE_S:
            break
        for s in sessions:
            m = (s.get("machine") or "").lower()
            sip = s.get("ip") or ""
            if own_host_lower and m == own_host_lower:
                continue
            if own_ip and sip == own_ip:
                continue
            if sip == ip:
                result.append((ts, s.get("idle_time")))
                break
        if len(result) >= max_snapshots:
            break
    return result  # newest-first



def get_cached_session_at_time(host: str, event_ts: float,
                                own_host: str = "", own_ip: str = "") -> list:
    """
    Return the session list from the cache entry whose timestamp is closest
    to *event_ts* (unix UTC float) and at most 24h before it.
    Own-machine sessions are excluded using *own_host* / *own_ip*.
    Returns [] if nothing is found.
    """
    with _smb_session_cache_lock:
        bucket = list(_smb_session_cache.get(host, []))  # shallow copy under lock

    if not bucket:
        return []

    # Find the snapshot taken closest to (and at most 24h before) event_ts.
    # bucket is newest-first.
    best_ts, best_sessions = None, []
    for ts, sessions in bucket:
        if ts > event_ts + 5:        # snapshot taken after the event — skip
            continue
        if event_ts - ts > _SMB_SESSION_CACHE_MAX_AGE_S:
            break                    # too old
        best_ts, best_sessions = ts, sessions
        break                        # newest qualifying entry wins

    if best_ts is None:
        return []

    own_host_lower = own_host.lower()
    result = []
    for s in best_sessions:
        m = (s.get("machine") or "").lower()
        ip = s.get("ip") or ""
        if own_host_lower and m == own_host_lower:
            continue
        if own_ip and ip == own_ip:
            continue
        result.append(s)
    return result


def start_smb_session_poller(host: str, smb_audit_cfg: dict,
                              own_host: str = "", own_ip: str = "") -> None:
    """
    Start a background thread that polls NetSessionEnum for *host* every 60s
    and stores results in _smb_session_cache.  Safe to call multiple times for
    the same host — only one thread per host is started.
    """
    # Check, register the stop event and publish the thread under ONE lock hold:
    # two watches on the same host starting together used to both pass the
    # check, and the second overwrote the first one's stop event (its thread
    # could then never be stopped).  A thread that was told to stop but has not
    # exited yet does not count as running.
    with _smb_session_cache_lock:
        _cur = _smb_session_poll_threads.get(host)
        _cur_stop = _smb_session_poll_stops.get(host)
        # ident is None while a thread is created but not started yet.
        if (_cur is not None and (_cur.is_alive() or _cur.ident is None)
                and not (_cur_stop is not None and _cur_stop.is_set())):
            return   # already running
        stop_evt = threading.Event()
        _smb_session_poll_stops[host] = stop_evt
        t = threading.Thread(target=lambda: _poll_loop(),
                             name=f"smb-sess-poll-{host}", daemon=True)
        _smb_session_poll_threads[host] = t

    def _poll_loop():
        import socket as _sp_sock
        _nse_fn = _get_net_session_enum_fn("[smb_session_poller] ")
        _nas_user = (smb_audit_cfg or {}).get("username", "")
        _nas_pass = (smb_audit_cfg or {}).get("password", "")
        _ipc_connected = False
        logger.info(f"[smb_session_poller] Started for host={host!r} poll_interval={_SMB_SESSION_POLL_INTERVAL_S}s")
        # FIX: Run an immediate poll before the first 60s sleep so the session
        # cache is populated right away.  Previously the poller slept 60s first,
        # leaving the cache empty for the first minute.  If a coworker added
        # files within that window, Step0b found raw=0 and fell back to the
        # local machine owner — misattributing the event to this PC.
        _first_iteration = True
        while True:
            if not _first_iteration:
                if stop_evt.wait(timeout=_SMB_SESSION_POLL_INTERVAL_S):
                    break   # stop requested
            _first_iteration = False
            if stop_evt.is_set():
                break
            try:
                # Ensure IPC$ auth so NetSessionEnum returns remote sessions
                if not _ipc_connected and _nas_user and _nas_pass:
                    try:
                        import win32net as _wn_p, win32netcon as _wnc_p
                        _wn_p.NetUseAdd(None, 1, {
                            "remote": f"\\\\{host}\\IPC$",
                            "username": _nas_user, "password": _nas_pass,
                            "domainname": "", "asg_type": getattr(_wnc_p, "USE_IPC", 3),
                        })
                        _ipc_connected = True
                    except Exception:
                        pass   # may already be connected; continue anyway

                if _nse_fn is None:
                    _nse_fn = _get_net_session_enum_fn("[smb_session_poller] ")
                if _nse_fn is None:
                    stop_evt.wait(timeout=300)  # no pywin32 — back off
                    continue

                raw = []
                try:
                    raw = _nse_fn(host)
                except Exception as _e_poll:
                    logger.debug(f"[smb_session_poller] NetSessionEnum failed: {_e_poll!r}")
                    continue

                own_h = own_host.lower()
                sessions = []
                for _s in raw:
                    _client = (_s.get("client_name") or "").lstrip("\\").lower()
                    _uname  = _s.get("user_name") or _s.get("username") or ""
                    if not _client or not _uname:
                        continue
                    try:
                        _cip = _sp_sock.gethostbyname(_client)
                    except Exception:
                        _cip = _client
                    if own_h and _client == own_h:
                        continue
                    if own_ip and _cip == own_ip:
                        continue
                    sessions.append({
                        "username": _uname,
                        "machine":  _client,
                        "ip":       _cip,
                        "idle_time":  _s.get("idle_time"),   # preserve for monitor-detection
                        "active_time": _s.get("active_time"),
                    })

                _smb_session_cache_push(host, sessions)
                if sessions:
                    logger.debug(
                        f"[smb_session_poller] {host!r}: cached {len(sessions)} session(s): "
                        f"{[s['machine'] for s in sessions]}"
                    )
            except Exception as _outer:
                logger.debug(f"[smb_session_poller] Unexpected error: {_outer!r}")

        logger.info(f"[smb_session_poller] Stopped for host={host!r}")

    t.start()


def stop_smb_session_poller(host: str) -> None:
    """Stop the background session poller for *host* if running."""
    evt = _smb_session_poll_stops.get(host)
    if evt:
        evt.set()

# ── NetSessionEnum calling-convention probe cache ────────────────────────────
# win32net.NetSessionEnum signature varies across pywin32 builds.  Known forms:
#
#   String-server variants (server = UNC host string):
#     (server, client, level, resume)  — 4-arg with client ""
#     (server, client, level)          — 3-arg with client ""
#     (server, client, level, resume)  — 4-arg with client None
#     (server, client, level)          — 3-arg with client None
#     (server, level, resume)          — 3-arg, no client arg
#     (server, level)                  — 2-arg, no client arg
#
#   None-server variants (server = None → queries via the already-established
#   IPC$ connection; some pywin32 builds require this form):
#     (None, client, level, resume)
#     (None, client, level)
#     (None, None, level, resume)
#     (None, None, level)
#     (None, level, resume)
#     (None, level)
#
# The error "'str' object cannot be interpreted as an integer" means the build
# expects an integer where it's receiving a string — typically because the
# client arg ("" / None) is being interpreted as the level slot, or because the
# server slot must be None rather than a host string.
#
# We probe once per process, cache the working lambda, and reuse it everywhere.
# Probing with None-server variants is safe: no network I/O is attempted when
# server=None (queries the local machine's session table via IPC$).
_net_session_enum_fn = None          # cached callable or False if unavailable
_net_session_enum_lock = threading.Lock()

def _get_net_session_enum_fn(log_prefix: str = ""):
    """
    Return a callable f(host) -> list[dict] that calls NetSessionEnum for the
    given host, trying every known signature variant until one doesn't raise
    TypeError.  The working variant is cached for the process lifetime.

    Returns None if win32net is unavailable or all variants fail.

    Probe strategy
    ──────────────
    String-server variants probe with "localhost" as the host; any exception
    other than TypeError means the signature is accepted (host unreachable /
    access denied is fine — we only need the calling convention).

    None-server variants (server=None) probe with a direct call; they query the
    local machine's IPC$ session table, which is safe and produces no TypeError
    if the variant is accepted.

    For None-server variants the returned callable still accepts a host argument
    (for API compatibility) but always passes None as the server — the real
    session routing is determined by which IPC$ connection is already
    authenticated (via NetUseAdd) at call time.
    """
    global _net_session_enum_fn
    if _net_session_enum_fn is not None:
        return _net_session_enum_fn if _net_session_enum_fn is not False else None
    with _net_session_enum_lock:
        if _net_session_enum_fn is not None:
            return _net_session_enum_fn if _net_session_enum_fn is not False else None
        try:
            import win32net as _wn
        except ImportError:
            logger.info(f"{log_prefix}win32net not available — NetSessionEnum disabled")
            _net_session_enum_fn = False
            return None

        def _make_str_caller(fn):
            """Caller for string-server variants: passes host as-is."""
            def _call(host):
                raw = fn(host)
                return (raw[0] if isinstance(raw, tuple) else raw) or []
            _call._is_host_aware = True   # actually queries the remote host
            return _call

        def _make_none_caller(fn):
            """Caller for None-server variants: ignores host, always uses None."""
            def _call(_host):
                raw = fn()
                return (raw[0] if isinstance(raw, tuple) else raw) or []
            _call._is_host_aware = True   # routes via IPC$ NetUseAdd to the host
            return _call

        # ── String-server candidates (probe with "localhost") ──────────────
        _probe_host = "localhost"
        _str_candidates = [
            ("(server, \"\", level, resume)", lambda h: _wn.NetSessionEnum(h, "", 10, 0)),
            ("(server, \"\", level)",          lambda h: _wn.NetSessionEnum(h, "", 10)),
            ("(server, None, level, resume)", lambda h: _wn.NetSessionEnum(h, None, 10, 0)),
            ("(server, None, level)",         lambda h: _wn.NetSessionEnum(h, None, 10)),
            ("(server, level, resume)",       lambda h: _wn.NetSessionEnum(h, 10, 0)),
            ("(server, level)",               lambda h: _wn.NetSessionEnum(h, 10)),
        ]
        for _label, _fn in _str_candidates:
            try:
                _fn(_probe_host)
                logger.info(
                    f"{log_prefix}NetSessionEnum probe: string-server variant {_label!r} accepted "
                    f"(cached for process lifetime)"
                )
                _net_session_enum_fn = _make_str_caller(_fn)
                return _net_session_enum_fn
            except TypeError:
                logger.debug(
                    f"{log_prefix}NetSessionEnum probe: string-server variant {_label!r} "
                    f"→ TypeError (wrong signature)"
                )
            except Exception as _e:
                logger.info(
                    f"{log_prefix}NetSessionEnum probe: string-server variant {_label!r} accepted "
                    f"(non-TypeError on probe: {_e!r}) — cached for process lifetime"
                )
                _net_session_enum_fn = _make_str_caller(_fn)
                return _net_session_enum_fn

        # ── None-server candidates (probe by calling directly) ─────────────
        # These variants pass None as the server, which instructs win32net to
        # query via the already-established IPC$ connection (NetUseAdd target).
        _none_candidates = [
            ("(None, \"\", level, resume)", lambda: _wn.NetSessionEnum(None, "", 10, 0)),
            ("(None, \"\", level)",          lambda: _wn.NetSessionEnum(None, "", 10)),
            ("(None, None, level, resume)", lambda: _wn.NetSessionEnum(None, None, 10, 0)),
            ("(None, None, level)",         lambda: _wn.NetSessionEnum(None, None, 10)),
            ("(None, level, resume)",       lambda: _wn.NetSessionEnum(None, 10, 0)),
            ("(None, level)",               lambda: _wn.NetSessionEnum(None, 10)),
        ]
        for _label, _fn in _none_candidates:
            try:
                _fn()
                logger.info(
                    f"{log_prefix}NetSessionEnum probe: None-server variant {_label!r} accepted "
                    f"(cached for process lifetime — SMB sessions routed via IPC$ NetUseAdd)"
                )
                _net_session_enum_fn = _make_none_caller(_fn)
                return _net_session_enum_fn
            except TypeError:
                logger.debug(
                    f"{log_prefix}NetSessionEnum probe: None-server variant {_label!r} "
                    f"→ TypeError (wrong signature)"
                )
            except Exception as _e:
                logger.info(
                    f"{log_prefix}NetSessionEnum probe: None-server variant {_label!r} accepted "
                    f"(non-TypeError on probe: {_e!r}) — cached for process lifetime"
                )
                _net_session_enum_fn = _make_none_caller(_fn)
                return _net_session_enum_fn

        # ── No-server candidates: first arg IS the level ───────────────────
        # Some pywin32 builds expose no server slot at all — passing any
        # non-integer (str or None) as the first arg raises
        # "'X' object cannot be interpreted as an integer".
        # In this form the function queries the local machine's session table.
        _noserver_candidates = [
            ("(\"\" , level, resume)", lambda: _wn.NetSessionEnum("", 10, 0)),
            ("(\"\" , level)",         lambda: _wn.NetSessionEnum("", 10)),
            ("(level, resume)",        lambda: _wn.NetSessionEnum(10, 0)),
            ("(level,)",               lambda: _wn.NetSessionEnum(10)),
        ]

        def _make_noserver_caller(fn):
            """Caller for no-server variants: always calls with fixed args, ignores host."""
            def _call(_host):
                raw = fn()
                return (raw[0] if isinstance(raw, tuple) else raw) or []
            _call._is_host_aware = False  # queries local session table only — NOT remote
            return _call

        for _label, _fn in _noserver_candidates:
            try:
                _fn()
                logger.info(
                    f"{log_prefix}NetSessionEnum probe: no-server variant {_label!r} accepted "
                    f"(cached for process lifetime — queries local IPC$ session table)"
                )
                _net_session_enum_fn = _make_noserver_caller(_fn)
                return _net_session_enum_fn
            except TypeError:
                logger.debug(
                    f"{log_prefix}NetSessionEnum probe: no-server variant {_label!r} "
                    f"→ TypeError (wrong signature)"
                )
            except Exception as _e:
                logger.info(
                    f"{log_prefix}NetSessionEnum probe: no-server variant {_label!r} accepted "
                    f"(non-TypeError on probe: {_e!r}) — cached for process lifetime"
                )
                _net_session_enum_fn = _make_noserver_caller(_fn)
                return _net_session_enum_fn

        logger.warning(
            f"{log_prefix}NetSessionEnum probe: ALL 16 variants "
            f"(6 string-server + 6 None-server + 4 no-server) "
            f"raised TypeError — this pywin32 build may not support NetSessionEnum. "
            f"Who-did-it tracking will use Windows Security Event Log and SMB session enumeration."
        )
        _net_session_enum_fn = False
        return None


def register_history_persist_suppressor(fn: Optional[Callable]) -> None:
    """Register (or clear) the suppression hook.  Called by desktop_app."""
    global _history_persist_suppressor
    _history_persist_suppressor = fn


# ── History-defer flag ───────────────────────────────────────────────────────
# When desktop_app is running, it handles history persistence AFTER attribution
# (user/machine/IP enrichment).  Setting this flag tells the watcher to skip
# its own save_history() calls so the on-disk file isn't polluted with
# attribution-less entries that appear as duplicates in the History window.
_defer_history_to_app: bool = False

def set_defer_history_to_app(enabled: bool) -> None:
    """Called by desktop_app at startup to disable watcher-level history saves."""
    global _defer_history_to_app
    _defer_history_to_app = enabled


# ── Module-level watcher-manager ref (set by desktop_app) ─────────────────
_registered_watcher_manager = None

def register_watcher_manager(mgr) -> None:
    """Called by desktop_app to register its WatcherManager instance so
    module-level helpers (e.g. reset_watch_snapshot) can reach it."""
    global _registered_watcher_manager
    _registered_watcher_manager = mgr


def reset_watch_snapshot(watch_id: str) -> None:
    """Signal the poll thread for *watch_id* to discard its current snapshot
    and rebuild on the next cycle.  Used by the ~$ lock-file deletion guard
    in desktop_app to force re-detection of Office saves that were missed due
    to SMB CHANGE_NOTIFY buffer overflow.
    Silently does nothing if the manager is not registered or watch_id unknown.
    """
    mgr = _registered_watcher_manager
    if mgr is None:
        return
    try:
        # Wake the __unc_poll thread so the snap-reset is processed promptly.
        _unc_poll_wakeup = mgr._snap_reset_events.get(watch_id + "__wakeup")
        if _unc_poll_wakeup is not None:
            _unc_poll_wakeup.set()
        # Also signal the main snap-reset event.
        mgr.reset_snapshot(watch_id)
    except Exception:
        pass

try:
    from watchdog.observers import Observer
    from watchdog.events import FileSystemEventHandler, FileSystemEvent
    WATCHDOG_AVAILABLE = True
except ImportError:
    WATCHDOG_AVAILABLE = False

try:
    from backup_engine import _safe_size
except ImportError:
    def _safe_size(path: str) -> int:
        try:
            p = Path(path)
            return p.stat().st_size if p.is_file() else 0
        except Exception:
            return 0


# ─── Watchdog handler ────────────────────────────────────────────────────────

if WATCHDOG_AVAILABLE:
    class _Handler(FileSystemEventHandler):
        """Routes watchdog events to the appropriate per-type handler.

        Each event type lives in its own module under handlers/:
          on_created  → handlers/add_handler.py    (AddEventHandler)
          on_deleted  → handlers/delete_handler.py (DeleteEventHandler)
          on_modified → handlers/modify_handler.py (ModifyEventHandler)
          on_moved    → handlers/rename_handler.py (RenameEventHandler)

        Shared pipeline (SMB snapshot, suppression hook, pending queue,
        history persistence) lives in handlers/base.py (BaseEventHandler).
        """

        def __init__(self, watch_id: str, on_change: Optional[Callable] = None, exclude_patterns: Optional[List[str]] = None, smb_audit_cfg: Optional[dict] = None, root: Optional[str] = None, single_file: Optional[bool] = None):
            super().__init__()
            # Lazy import avoids circular dependency: handlers/base.py imports
            # watcher at call-time; importing handlers here (inside the guarded
            # class body) means neither side triggers the other at module load.
            from handlers.add_handler    import AddEventHandler
            from handlers.delete_handler import DeleteEventHandler
            from handlers.modify_handler import ModifyEventHandler
            from handlers.rename_handler import RenameEventHandler

            _args = (watch_id, on_change, exclude_patterns, smb_audit_cfg, root)
            self._add_handler = AddEventHandler(*_args, single_file=single_file)
            # The four handlers share one known-file index (see base.FileIndex).
            _idx = self._add_handler.index
            self._del_handler = DeleteEventHandler(*_args, index=_idx, single_file=single_file)
            self._mod_handler = ModifyEventHandler(*_args, index=_idx, single_file=single_file)
            self._ren_handler = RenameEventHandler(*_args, index=_idx, single_file=single_file)

        def _dispatch(self, handler, event: FileSystemEvent) -> None:
            """Run one handler and keep the observer thread alive if it fails.

            watchdog calls these callbacks from its dispatcher thread and does
            not catch exceptions: one error in ANY handler ended that thread,
            so the watch silently stopped reporting every later change until
            the periodic dead-observer check restarted it (and the changes in
            between were lost).  Log the failure and carry on with the next
            event instead.
            """
            try:
                handler.handle(event)
            except Exception:
                logger.exception(
                    f"[watchdog] handler {type(handler).__name__} failed on "
                    f"{getattr(event, 'event_type', '?')} "
                    f"{getattr(event, 'src_path', '?')!r} - event skipped, "
                    f"watch keeps running (watch_id={getattr(handler, 'watch_id', None)!r})")
                # The event was NOT recorded.  The changed-files fast path is
                # built only from the pending queue, so a silently dropped event
                # means that file is never backed up (until the periodic full
                # scan).  Every other place that loses rows flags this; the
                # known-file index may also lack / still list the file, so a
                # later folder delete must not trust it either.
                try:
                    handler._flag_queue_incomplete(
                        f"{type(handler).__name__} failed on "
                        f"{getattr(event, 'src_path', '?')!r}")
                    handler._flag_index_incomplete(
                        f"{type(handler).__name__} failed on "
                        f"{getattr(event, 'src_path', '?')!r}")
                except Exception:
                    logger.debug("[watchdog] could not flag the queue incomplete",
                                 exc_info=True)

        def on_modified(self, event: FileSystemEvent):
            self._dispatch(self._mod_handler, event)

        def on_created(self, event: FileSystemEvent):
            self._dispatch(self._add_handler, event)

        def on_deleted(self, event: FileSystemEvent):
            self._dispatch(self._del_handler, event)

        def on_moved(self, event: FileSystemEvent):
            self._dispatch(self._ren_handler, event)

        def close(self) -> None:
            """Stop background work (folder-expansion timers) of all handlers."""
            for h in (self._add_handler, self._del_handler,
                      self._mod_handler, self._ren_handler):
                try:
                    h.close()
                except Exception:
                    pass


# ─── Watcher manager ─────────────────────────────────────────────────────────

class WatcherManager:
    """Manages watchdog observers (or polling threads) for multiple watch targets."""

    # Seconds to wait after the last file-change event before firing the callback.
    # Prevents flooding the UI when an editor auto-saves many files in quick succession.
    DEBOUNCE_DELAY: float = 2.0
    # Seconds between restart attempts of a watch whose restart failed.
    RESTART_RETRY_INTERVAL: float = 30.0

    def __init__(self):
        self._observers:        Dict[str, object]            = {}
        self._event_handlers:   Dict[str, object]            = {}  # watch_id -> _Handler
        self._poll_threads:     Dict[str, threading.Thread]  = {}
        self._poll_stop_events: Dict[str, threading.Event]   = {}
        self._debounce_timers:  Dict[str, threading.Timer]   = {}
        self._debounce_lock     = threading.Lock()
        self._running = True
        self._watches:          Dict[str, str]               = {}  # watch_id -> path
        # Per-poll-thread event: set by reset_snapshot() to tell the thread
        # to rebuild its snapshot baseline on the next iteration instead of
        # diffing against a stale pre-backup snapshot.
        self._snap_reset_events: Dict[str, threading.Event] = {}
        # Full-scan safety net (see full_scan_interval_seconds).  Both guarded
        # by _lock.  _last_full_scan: watch_id -> time.monotonic() of the last
        # backup that scanned the whole tree AND succeeded.  _full_scan_tokens:
        # begin_backup() token -> watch_id for backups started as full scans.
        self._last_full_scan: Dict[str, float] = {}
        self._full_scan_tokens: Dict[int, str] = {}
        # Real-time UNC change-notify threads (Windows ReadDirectoryChangesW).
        # These replace the 15s poll for UNC paths — they fire within ~1 second
        # of any change, regardless of which client made it.
        self._unc_notify_threads:    Dict[str, threading.Thread] = {}
        self._unc_notify_stop_events: Dict[str, threading.Event] = {}
        self._unc_notify_guards:     Dict[str, NotifyHandleGuard] = {}
        # unc_key -> {"mode": "starting"|"realtime"|"poll-only"|"stopped",
        #             "reason", "since", "overflows", "last_overflow"}.  Lets the
        # app show that real-time detection has degraded without reading logs.
        self._unc_notify_status:     Dict[str, dict] = {}
        # Watches whose restart after a dead observer FAILED (e.g. the share was
        # still offline): watch_id -> monotonic time of the next retry.  Without
        # this the dead observer entry was already gone, so check_and_restart_dead
        # never saw the watch again and it stayed dead after the share came back.
        self._restart_wanted: Dict[str, float] = {}
        # watch_id -> host whose SMB session poller (start_smb_session_poller) the
        # watch uses.  The poller is shared per host and keeps the credentials of
        # the watch that started it, so it must be stopped when the LAST watch on
        # that host stops - otherwise it runs for the life of the process and a
        # restarted watch with changed SMB credentials silently keeps using the
        # old ones (start_smb_session_poller returns early while one is running).
        self._smb_poller_hosts: Dict[str, str] = {}

    def _smb_poller_acquire(self, watch_id: str, host: str) -> None:
        """Remember that *watch_id* relies on the session poller of *host*."""
        if host:
            with _lock:
                self._smb_poller_hosts[watch_id] = host

    def _smb_poller_release(self, watch_id: str) -> None:
        """Forget *watch_id*'s poller; stop the poller when no other watch uses it."""
        with _lock:
            host = self._smb_poller_hosts.pop(watch_id, None)
            still_used = host is not None and host in self._smb_poller_hosts.values()
        if host and not still_used:
            stop_smb_session_poller(host)

    # ── Debounce helper ───────────────────────────────────────────────────────

    def _make_debounced_callback(
        self,
        watch_id: str,
        on_change: Optional[Callable],
    ) -> Optional[Callable]:
        """
        Wrap *on_change* so that rapid bursts of events are collapsed into a
        single call fired DEBOUNCE_DELAY seconds after the **last** event.

        The raw event is still stored in the pending buffer immediately (so
        pending_count() stays accurate); only the UI/application callback is
        debounced.

        IMPORTANT: debounce is keyed on (watch_id, path, event_type) NOT just
        watch_id.  Keying on watch_id alone caused a critical bug: when Windows
        fires ADDED + MODIFIED almost simultaneously for the same newly-written
        file, the MODIFIED event would cancel the ADDED timer, so only MODIFIED
        was ever delivered.  This broke spurious-modified suppression because
        the ADDED pre-stamp was never set, and MODIFIED was recorded as a
        genuine edit instead of being suppressed.
        """
        if on_change is None:
            return None

        def _debounced(wid: str, entry: dict):
            # Key on (watch_id, path, type, dest) so different event types for
            # the same file are debounced independently and both fire.  The
            # destination is part of the key because a "renamed" row's path is
            # the OLD name: two renames from the same old name (a.txt -> b.txt,
            # then a new a.txt -> c.txt) must not cancel each other's callback.
            _path_key = (entry.get("path") or "").lower()
            _type_key = entry.get("type") or ""
            _dest_key = (entry.get("dest") or "").lower()
            _db_key   = (wid, _path_key, _type_key, _dest_key)
            with self._debounce_lock:
                existing = self._debounce_timers.pop(_db_key, None)
                if existing is not None:
                    existing.cancel()

                def _fire():
                    with self._debounce_lock:
                        self._debounce_timers.pop(_db_key, None)
                    # Check the suppression hook before forwarding to the app
                    # callback — identical to the poll paths (see the two call
                    # sites in _start_polling).  The real-time detectors
                    # (watchdog Observer + unc_notify CHANGE_NOTIFY) both flow
                    # through this debounced callback; without this check the
                    # backup engine's OWN writes to a destination folder (e.g.
                    # copying testfile_10gb.dat into \\host\share\test4) were
                    # delivered as spurious added/modified history rows, because
                    # only the poll path honored _dest_event_suppressed.
                    if _history_persist_suppressor is not None:
                        try:
                            if _history_persist_suppressor(
                                wid, entry.get("type"), entry.get("path")
                            ):
                                logger.debug(
                                    f"[watcher] real-time event SUPPRESSED by hook: "
                                    f"watch_id={wid!r} type={entry.get('type')!r} "
                                    f"path={entry.get('path')!r} "
                                    f"— event dropped before on_change (see "
                                    f"[_dest_event_suppressed] log above for reason)"
                                )
                                return
                        except Exception:
                            pass
                    try:
                        on_change(wid, entry)
                    except Exception:
                        pass

                t = threading.Timer(self.DEBOUNCE_DELAY, _fire)
                t.daemon = True
                self._debounce_timers[_db_key] = t
                t.start()

        return _debounced

    # ── public API ────────────────────────────────────────────────────────────

    @staticmethod
    def _is_unc_path(path: str) -> bool:
        """Return True if *path* is a UNC network path (\\\\host\\share or //host/share)."""
        norm = path.replace("\\", "/")
        return norm.startswith("//")

    @staticmethod
    def _unc_host(path: str) -> str:
        """Extract the host portion from a UNC path, e.g. '\\\\192.168.1.1\\share' → '192.168.1.1'."""
        norm = path.replace("\\", "/").lstrip("/")
        return norm.split("/")[0] if norm else ""

    def start(self, watch_id: str, path: str, on_change: Optional[Callable] = None, exclude_patterns: Optional[List[str]] = None, interval_min: int = 0, source_type: str = "local", smb_audit_cfg: Optional[dict] = None) -> bool:
        if watch_id in self._observers or watch_id in self._poll_threads:
            return True

        p = Path(path)

        logger.info(
            f"[watcher.start] Starting watch: watch_id={watch_id!r} path={path!r} "
            f"source_type={source_type!r} interval_min={interval_min}"
        )

        # Remote sources (sftp/ftp) can't be watched by watchdog — fall back
        # to interval polling immediately instead of probing path existence.
        if source_type in ("sftp", "ftp", "ftps"):
            logger.info(
                f"[watcher] Remote source ({source_type}) — using interval polling for: {path}"
            )
            self._start_polling(watch_id, path, on_change, exclude_patterns,
                                interval_min=interval_min, source_type=source_type,
                                smb_audit_cfg=smb_audit_cfg)
            return True

        if not p.exists():
            return False

        # For single files, watch the parent directory but filter to only that file
        _single_file = p.is_file()
        if _single_file:
            _target_filename = p.name
            path = str(p.parent)
            if exclude_patterns is None:
                exclude_patterns = []
            # Exclude everything that isn't the target file
            exclude_patterns = [pat for pat in exclude_patterns]  # copy
            if f"!{_target_filename}" not in exclude_patterns:
                exclude_patterns.append(f"!{_target_filename}")

        # A rule written as a full path (D:\backups\test2) never matched: rules
        # are matched below the watched folder.  Same conversion the backup uses,
        # so the watcher and the backup always agree on what is excluded.
        if exclude_patterns:
            try:
                from backup_engine import (normalize_exclude_patterns as _norm_excl,
                                           describe_exclude_problem as _desc_excl)
                exclude_patterns, _excl_warn = _norm_excl(exclude_patterns, path)
                for _w in _excl_warn:
                    logger.warning(f"[watcher.start] watch_id={watch_id!r}: exclusion rule "
                                   f"{_desc_excl(_w, path)}")
            except Exception:
                logger.debug("[suppressed] exclude-pattern normalisation failed.", exc_info=True)

        is_unc = self._is_unc_path(path)

        if WATCHDOG_AVAILABLE:
            handler = None
            try:
                debounced = self._make_debounced_callback(watch_id, on_change)
                handler  = _Handler(watch_id, debounced, exclude_patterns=exclude_patterns, smb_audit_cfg=smb_audit_cfg, root=path,
                                     single_file=_single_file)
                observer = Observer()
                # Single-file watch: parent dir only, so same-named files in
                # subfolders are not reported as the target.
                observer.schedule(handler, path, recursive=not p.is_file())
                observer.start()
                self._observers[watch_id] = observer
                self._event_handlers[watch_id] = handler
                logger.info(f"[watcher.start] watchdog Observer started for watch_id={watch_id!r} path={path!r}")

                # FIX: For UNC/network paths, watchdog's ReadDirectoryChangesW only
                # fires for changes made through THIS machine's SMB connection.
                # Deletions (and other changes) performed directly on the remote host
                # are invisible to watchdog.  Run a supplemental snapshot-diff poll
                # alongside the observer so we catch remote-originated deletions.
                if is_unc:
                    logger.info(
                        f"[watcher] UNC path detected — starting real-time SMB2 "
                        f"CHANGE_NOTIFY watcher for: {path}"
                    )
                    # Try real-time ReadDirectoryChangesW first — fires within
                    # ~100-500 ms for changes from ANY SMB client (including
                    # coworkers on other machines).
                    # FIX: pass the DEBOUNCED callback into unc_notify (not the
                    # raw on_change).  Without debounce, unc_notify calls on_change
                    # directly for both ADDED and MODIFIED (which Windows fires
                    # simultaneously when a coworker creates a file).  The two events
                    # race; MODIFIED can win before the ADDED pre-stamp is set →
                    # MODIFIED passes spurious-suppression and is recorded as a real
                    # edit instead of being dropped.  The 2 s debounce gives the
                    # ADDED thread time to set the pre-stamp so the MODIFIED thread
                    # sees it and suppresses itself correctly.
                    # Pass the BASE watch_id — _start_unc_notify appends the
                    # "__unc_notify" suffix itself.  Passing it pre-suffixed
                    # registered the thread under "<id>__unc_notify__unc_notify"
                    # while _stop_unc_notify() looks up "<id>__unc_notify", so the
                    # notify thread (and its open SMB directory handle) was never
                    # stopped on stop()/restart() and kept emitting events for a
                    # stopped watch.  _callback_id strips exactly one suffix, so
                    # event routing is unchanged.
                    notify_ok = self._start_unc_notify(
                        watch_id, path,
                        self._make_debounced_callback(watch_id, on_change),
                        exclude_patterns,
                        single_file=_single_file,
                    )
                    if not notify_ok:
                        logger.warning(
                            f"[watcher] Real-time UNC notify unavailable for {path} "
                            f"— falling back to 15s supplemental poll"
                        )
                    # FIX: ALWAYS run a 15s snapshot-diff poll alongside unc_notify,
                    # even when the notify thread starts successfully.
                    # ReadDirectoryChangesW silently drops notifications when the SMB
                    # buffer overflows (ERROR_NOTIFY_ENUM_DIR) — which happens
                    # whenever robocopy floods the queue during a backup copy.
                    # Any change (e.g. a coworker deleting a file) that occurs
                    # during the overflow storm is lost with no recovery mechanism.
                    # The supplemental poll catches those missed events by diffing
                    # snapshots every 15 s, independent of notify health.
                    self._start_polling(
                        watch_id + "__unc_poll", path, on_change,
                        exclude_patterns,
                        interval_min=0,
                        source_type="local",
                        smb_audit_cfg=smb_audit_cfg,
                    )
                    if notify_ok:
                        logger.info(
                            f"[watcher] UNC path: real-time notify active + 15s "
                            f"snapshot-diff poll running as overflow safety net for: {path}"
                        )

                # ── SMB Session Cache poller ───────────────────────────────────
                # For UNC paths, start a background thread that polls
                # NetSessionEnum every 60s and caches the results with timestamps.
                # This lets _get_editor_info attribute deletions even when the
                # actor's 4624 Network Logon event is hours old and outside any
                # practical time-window query (e.g. session opened at 8am,
                # deletion at 7pm).
                if is_unc:
                    import socket as _wstart_sock
                    _unc_smb_host = ""
                    try:
                        _unc_smb_host = self._unc_host(path)
                    except Exception:
                        pass
                    if _unc_smb_host and smb_audit_cfg:
                        try:
                            _wstart_own_host = _wstart_sock.gethostname().lower()
                            _wstart_own_ip   = _wstart_sock.gethostbyname(_wstart_own_host)
                        except Exception:
                            _wstart_own_host = ""
                            _wstart_own_ip   = ""
                        start_smb_session_poller(
                            _unc_smb_host, smb_audit_cfg,
                            own_host=_wstart_own_host,
                            own_ip=_wstart_own_ip,
                        )
                        self._smb_poller_acquire(watch_id, _unc_smb_host)
                        logger.info(
                            f"[watcher] SMB session cache poller started for host={_unc_smb_host!r} "
                            f"(poll every {_SMB_SESSION_POLL_INTERVAL_S}s, 24h history)"
                        )
                else:
                    # ── BUG-FIX: local-path-as-SMB-share also needs a session poller ──
                    # A watch on a local drive path (e.g. D:\testshare) can still be
                    # reached by coworkers over the network if the folder is shared.
                    # _get_editor_info() redirects such local paths through the UNC
                    # SMB-audit pipeline using THIS machine's own IP as the "host",
                    # and relies on get_cached_session_at_time(own_ip, ...) to find
                    # the real remote actor (Step0b). But that cache is ONLY ever
                    # populated by start_smb_session_poller() — which, before this
                    # fix, was only ever called for genuine UNC watches (is_unc=True).
                    # For local watches it was never started at all, so the cache
                    # stayed permanently empty (raw=0), Step0b always fell through,
                    # and attribution fell back to the local win32security owner
                    # lookup — which always reports the share OWNER (this PC), never
                    # the coworker who actually wrote the file over SMB.
                    # Fix: start a poller keyed on our OWN ip/hostname so genuine
                    # remote NetSessionEnum entries get cached for local shares too.
                    import socket as _wstart_lsock
                    try:
                        _wstart_local_host = _wstart_lsock.gethostname().lower()
                        _wstart_local_ip   = _wstart_lsock.gethostbyname(_wstart_local_host)
                    except Exception:
                        _wstart_local_host = ""
                        _wstart_local_ip   = ""
                    if _wstart_local_ip:
                        # No SMB credentials are needed to enumerate sessions on our
                        # OWN machine — NetSessionEnum(own_host) works locally without
                        # IPC$ auth, unlike querying a *remote* host's session table.
                        start_smb_session_poller(
                            _wstart_local_ip, smb_audit_cfg or {},
                            own_host=_wstart_local_host,
                            own_ip=_wstart_local_ip,
                        )
                        self._smb_poller_acquire(watch_id, _wstart_local_ip)
                        logger.info(
                            f"[watcher] LOCAL-SHARE SMB session cache poller started for "
                            f"own_host={_wstart_local_host!r} own_ip={_wstart_local_ip!r} "
                            f"path={path!r} (poll every {_SMB_SESSION_POLL_INTERVAL_S}s) — "
                            f"needed so coworkers writing to this locally-shared folder "
                            f"can be attributed instead of falling back to the folder owner."
                        )
                    else:
                        logger.warning(
                            f"[watcher] LOCAL-SHARE SMB session poller NOT started for "
                            f"path={path!r} — could not resolve own hostname/IP. "
                            f"Coworker writes to this folder may be misattributed to the "
                            f"local owner until this is resolved."
                        )

                return True
            except Exception as _start_err:
                logger.warning(
                    f"[watcher] watchdog start failed for {path!r}: {_start_err!r} "
                    f"— falling back to polling"
                )
                # The observer may already be running; stop and forget it so we
                # don't end up with an observer AND a poll thread (duplicates).
                _half = self._observers.pop(watch_id, None)
                if _half is not None:
                    try:
                        _half.stop()
                    except Exception:
                        pass
                # ...and its handler (timers + background index thread).
                _half_eh = self._event_handlers.pop(watch_id, None) or handler
                if _half_eh is not None:
                    try:
                        _half_eh.close()
                    except Exception:
                        pass
                self._stop_unc_notify(watch_id)

        logger.warning(
            f"[watcher] watchdog unavailable — polling every 60s for: {path}"
        )
        self._start_polling(watch_id, path, on_change, exclude_patterns, interval_min=interval_min, source_type=source_type, smb_audit_cfg=smb_audit_cfg)
        return True

    def add_watch(self, watch_id: str, path: str) -> bool:
        """Add a watch for the given path. Returns True if successfully started."""
        if watch_id in self._watches:
            return True  # already watching
        if self.start(watch_id, path):
            self._watches[watch_id] = path
            return True
        return False

    def remove_watch(self, watch_id: str):
        """Remove a watch."""
        self.stop(watch_id)
        self._watches.pop(watch_id, None)

    def flush(self, watch_id: str) -> List[dict]:
        """Return pending events for the watch and clear the buffer."""
        pending = self.get_pending(watch_id)
        self.clear_pending(watch_id)
        return pending

    def stop(self, watch_id: str):
        self._restart_wanted.pop(watch_id, None)
        # Nobody watched this folder from now until a restart: changes made in
        # that gap are not in the pending queue, so the next backup must scan
        # everything (see full_scan_due).
        with _lock:
            self._last_full_scan.pop(watch_id, None)
            # A full-scan backup that is still running holds a token that
            # commit_backup() would turn into a fresh "last full scan" - but
            # its scan may have passed files before this gap, so it cannot
            # vouch for changes made while nobody watched.  Forget the token.
            for _t in [t for t, w in self._full_scan_tokens.items()
                       if w == watch_id]:
                del self._full_scan_tokens[_t]
        if watch_id in self._observers:
            try:
                self._observers[watch_id].stop()
                self._observers[watch_id].join(timeout=2)
            except Exception:
                pass
            del self._observers[watch_id]

        # Cancel the handler's delayed folder-expansion timers: they would
        # otherwise fire after the watch is gone and refill its pending queue.
        _eh = self._event_handlers.pop(watch_id, None)
        if _eh is not None:
            try:
                _eh.close()
            except Exception:
                pass

        if watch_id in self._poll_stop_events:
            self._poll_stop_events[watch_id].set()
            del self._poll_stop_events[watch_id]
        self._poll_threads.pop(watch_id, None)
        self._snap_reset_events.pop(watch_id, None)

        # Also stop the supplemental UNC poll thread if one was started
        _unc_poll_id = watch_id + "__unc_poll"
        if _unc_poll_id in self._poll_stop_events:
            self._poll_stop_events[_unc_poll_id].set()
            del self._poll_stop_events[_unc_poll_id]
        self._poll_threads.pop(_unc_poll_id, None)
        self._snap_reset_events.pop(_unc_poll_id, None)

        # Also stop the real-time UNC notify thread if one was started
        self._stop_unc_notify(watch_id)

        # ...and the shared SMB session poller if this was its last watch.
        self._smb_poller_release(watch_id)

        # Cancel any pending debounce timers for this watch.  Timers are keyed
        # by (watch_id, path, type) tuples, so popping by the bare watch_id
        # (the old code) never matched and stopped watches kept firing.
        self._cancel_debounce_timers(watch_id)

        with _lock:
            _pending.pop(watch_id, None)
            _pending_overflow.discard(watch_id)
            _inflight.pop(watch_id, None)

    def restart(self, watch_id: str, path: str, on_change: Optional[Callable] = None, exclude_patterns: Optional[List[str]] = None, source_type: str = "local", interval_min: int = 0, smb_audit_cfg: Optional[dict] = None) -> bool:
        self.stop(watch_id)
        ok = self.start(watch_id, path, on_change, exclude_patterns, interval_min=interval_min, source_type=source_type, smb_audit_cfg=smb_audit_cfg)
        if ok:
            # stop() threw the queue away and nothing was watched in between:
            # whatever changed meanwhile is unknown, so the next backup must not
            # trust a "changed files only" list built from what arrives now.
            self._mark_queue_incomplete(watch_id)
        return ok

    def _mark_queue_incomplete(self, watch_id: str) -> None:
        """Make the next backup of *watch_id* scan everything (see pending_overflowed)."""
        with _lock:
            _pending_overflow.add(watch_id)

    def _cancel_debounce_timers(self, watch_id: str) -> None:
        """Cancel every debounce timer belonging to *watch_id* (and its
        __unc_notify / __unc_poll / __dest companions' base id exactly)."""
        with self._debounce_lock:
            for key in [k for k in self._debounce_timers
                        if isinstance(k, tuple) and k and k[0] == watch_id]:
                t = self._debounce_timers.pop(key, None)
                if t is not None:
                    t.cancel()

    def stop_all(self):
        self._running = False
        for wid in list(self._observers.keys()) + list(self._poll_threads.keys()):
            self.stop(wid)

    def get_pending(self, watch_id: str) -> List[dict]:
        """Rows not yet confirmed as backed up: in-flight batches, then live rows."""
        with _lock:
            return self._all_rows_locked(watch_id)

    @staticmethod
    def _all_rows_locked(watch_id: str) -> List[dict]:
        rows: List[dict] = []
        for batch in _inflight.get(watch_id, {}).values():
            rows.extend(batch["rows"])
        rows.extend(_pending.get(watch_id, []))
        return rows

    def pending_overflowed(self, watch_id: str) -> bool:
        """True if rows of *watch_id*'s pending queue were dropped (queue full).

        The remaining rows are then only a subset of the real changes: do not
        use them as the exact set of changed files.
        """
        with _lock:
            return (watch_id in _pending_overflow
                    or any(b["overflow"] for b in _inflight.get(watch_id, {}).values()))

    def get_all_pending(self) -> Dict[str, List[dict]]:
        with _lock:
            out = {}
            for wid in set(_pending) | set(_inflight):
                rows = self._all_rows_locked(wid)
                if rows:
                    out[wid] = rows
            return out

    def begin_backup(self, watch_id: str):
        """Hand the pending rows of *watch_id* to a backup that is about to start.

        Returns ``(token, rows, overflowed)``: every row not yet confirmed as
        backed up (earlier failed backups' rows included) and whether any rows
        were dropped, in which case *rows* is not the full list of changes and
        the backup must scan everything.  The live queue is emptied atomically,
        so a change that arrives after this call is NOT part of the returned
        rows and is kept by commit_backup().

        Pass *token* to commit_backup() when the backup succeeded.  Do nothing
        if it failed or was cancelled: the rows stay pending and the next
        backup gets them again.
        """
        global _backup_token_seq
        from handlers.base import MAX_PENDING_PER_WATCH
        with _lock:
            _backup_token_seq += 1
            token = _backup_token_seq
            live = _pending.pop(watch_id, [])
            live_over = watch_id in _pending_overflow
            _pending_overflow.discard(watch_id)
            batches = _inflight.setdefault(watch_id, {})
            batches[token] = {"rows": live, "overflow": live_over}
            # Repeated failed backups must not grow this without bound.
            if sum(len(b["rows"]) for b in batches.values()) > MAX_PENDING_PER_WATCH:
                merged = [r for b in batches.values() for r in b["rows"]]
                batches.clear()
                batches[token] = {"rows": merged[-MAX_PENDING_PER_WATCH:],
                                  "overflow": True}
            rows = self._all_rows_locked(watch_id)
            overflowed = any(b["overflow"] for b in batches.values())
        return token, rows, overflowed

    def full_scan_due(self, watch_id: str, interval_s: float) -> bool:
        """True if the next backup of *watch_id* must scan everything.

        That is the case when no full scan has succeeded since the app started,
        or the last one is older than *interval_s*.  ``interval_s <= 0``
        disables the safety net.
        """
        if not interval_s or interval_s <= 0:
            return False
        with _lock:
            last = self._last_full_scan.get(watch_id)
        return last is None or time.monotonic() - last >= interval_s

    def note_scan_mode(self, watch_id: str, token: Optional[int], full: bool) -> None:
        """Remember whether the backup holding *token* scans the whole tree.

        Counted only when commit_backup() later confirms the backup succeeded:
        a failed or cancelled run verified nothing.
        """
        if token is None:
            return
        with _lock:
            # Tokens of earlier backups that never committed (failed runs).
            for t in [t for t, w in self._full_scan_tokens.items()
                      if w == watch_id and t <= token]:
                del self._full_scan_tokens[t]
            if full:
                self._full_scan_tokens[token] = watch_id

    def commit_backup(self, watch_id: str, token: Optional[int] = None):
        """A backup that started with begin_backup() *token* succeeded.

        Forgets the rows it (and any earlier, failed backup) was given.  Rows
        that arrived since begin_backup() stay pending.  With ``token=None``
        (no begin_backup was done) this is the old clear_pending().
        """
        if token is None:
            self.clear_pending(watch_id)
            return
        with _lock:
            if self._full_scan_tokens.pop(token, None) is not None:
                self._last_full_scan[watch_id] = time.monotonic()
            batches = _inflight.get(watch_id)
            if batches:
                for t in [t for t in batches if t <= token]:
                    del batches[t]
                if not batches:
                    _inflight.pop(watch_id, None)
        self._signal_snapshot_reset(watch_id)

    def clear_pending(self, watch_id: str):
        with _lock:
            _pending.pop(watch_id, None)
            _pending_overflow.discard(watch_id)
            _inflight.pop(watch_id, None)
        self._signal_snapshot_reset(watch_id)

    def _signal_snapshot_reset(self, watch_id: str):
        # Always reset the snapshot baseline for all poll threads (main, __unc_notify, __unc_poll)
        for poll_id in (watch_id, watch_id + "__unc_notify", watch_id + "__unc_poll"):
            evt = self._snap_reset_events.get(poll_id)
            if evt is not None:
                evt.set()
                logger.debug(
                    f"[watcher] clear_pending: snap_reset_event SET for poll_id={poll_id!r} "
                    f"(triggered by backup completion for watch_id={watch_id!r}) — "
                    f"NOTE: __unc_poll thread will receive but intentionally ignore this signal"
                )

    def reset_snapshot(self, watch_id: str):
        """Signal the poll thread for *watch_id* (and its __unc_notify companion,
        if any) to discard its current snapshot and rebuild from the live
        filesystem on the next iteration.
        NOTE: the __unc_poll thread is intentionally excluded — its baseline
        must survive backup completion so it can catch deletions that occurred
        during the notify overflow window."""
        for poll_id in (watch_id, watch_id + "__unc_notify"):
            evt = self._snap_reset_events.get(poll_id)
            if evt is not None:
                evt.set()

    def is_watching(self, watch_id: str) -> bool:
        return watch_id in self._observers or watch_id in self._poll_threads

    def pending_count(self, watch_id: str) -> int:
        with _lock:
            return (len(_pending.get(watch_id, []))
                    + sum(len(b["rows"]) for b in _inflight.get(watch_id, {}).values()))

    def check_and_restart_dead(
        self,
        watch_id: str,
        path: str,
        on_change=None,
        exclude_patterns=None,
        interval_min: int = 0,
        source_type: str = "local",
        smb_audit_cfg: Optional[dict] = None,
    ) -> bool:
        """
        Check if the observer for *watch_id* has died (e.g. network share went
        offline) and restart it if so.  Safe to call on every timer tick.
        Returns True if a restart was performed.
        """
        obs = self._observers.get(watch_id)
        dead = obs is not None and not obs.is_alive()
        retry = False
        if not dead and watch_id in self._restart_wanted:
            if self.is_watching(watch_id):
                self._restart_wanted.pop(watch_id, None)
            else:
                retry = time.monotonic() >= self._restart_wanted[watch_id]
        if not (dead or retry):
            return False
        if dead:
            logger.warning(
                f"[watcher] Observer for '{watch_id}' died — restarting (path: {path})"
            )
            # Clean up the dead observer without joining (it's already dead)
            try:
                obs.stop()
            except Exception:
                pass
            del self._observers[watch_id]
            # Retire the dead observer's event handler too.  start() below
            # creates a NEW handler and overwrites _event_handlers[watch_id];
            # the old one was never closed, so its folder-expansion timers
            # kept firing into this watch's pending queue and its known-file
            # index (a full tree walk) was never released.
            _old_eh = self._event_handlers.pop(watch_id, None)
            if _old_eh is not None:
                try:
                    _old_eh.close()
                except Exception:
                    pass
            # Cancel any stale debounce timers
            self._cancel_debounce_timers(watch_id)
        # Restart with the SAME settings the watch was originally started with
        ok = self.start(watch_id, path, on_change, exclude_patterns, interval_min,
                        source_type=source_type, smb_audit_cfg=smb_audit_cfg)
        if ok:
            self._restart_wanted.pop(watch_id, None)
            # Nothing was watched while the observer was dead (share offline):
            # the queue misses those changes, so the next backup scans everything.
            self._mark_queue_incomplete(watch_id)
        else:
            # Still unavailable (share offline): try again later.
            self._restart_wanted[watch_id] = time.monotonic() + self.RESTART_RETRY_INTERVAL
        return bool(ok)

    # ── internal ──────────────────────────────────────────────────────────────

    # ── Real-time UNC change notification (Windows only) ─────────────────────

    def _start_unc_notify(
        self,
        watch_id: str,
        path: str,
        on_change: Optional[Callable],
        exclude_patterns: Optional[List[str]] = None,
        single_file: bool = True,
    ) -> bool:
        """Start a real-time ReadDirectoryChangesW watcher for a UNC path.

        ``single_file``: the watch is one file (``path`` is its parent folder).
        Only then does a plain "!name" include rule match solely in the root;
        on a folder watch it matches at any depth, like the backup engine.

        WHY THIS IS NEEDED
        ──────────────────
        Watchdog's Observer uses ReadDirectoryChangesW internally, but it opens
        the directory handle with GENERIC_READ access tied to THIS machine's SMB
        session.  The SMB server only sends CHANGE_NOTIFY responses for changes that
        flow through that specific session — so deletions by a different SMB
        client (your coworker's machine) are never signalled.

        FIX: Open the directory ourselves with FILE_SHARE_DELETE in the share
        flags and FILE_LIST_DIRECTORY access.  This tells the SMB server to include
        this handle in its "notify all sessions" list.  Combined with
        ReadDirectoryChangesW(watchSubtree=True), we receive instant SMB2
        CHANGE_NOTIFY messages for ANY client's changes — additions, deletions,
        renames — within ~100-500 ms of when they happen.

        Returns True if the thread started successfully (Windows + path OK),
        False if unavailable (non-Windows, path gone, etc.).  The caller falls
        back to the 15s poll when this returns False.
        """
        import os as _os
        if _os.name != "nt":
            return False

        unc_key = watch_id + "__unc_notify"
        _existing = self._unc_notify_threads.get(unc_key)
        if _existing is not None:
            if _existing.is_alive():
                return True  # already running
            # The thread ended on its own (gave up / error): start a fresh one
            # instead of reporting a dead thread as "already running".
            self._unc_notify_threads.pop(unc_key, None)
            self._unc_notify_stop_events.pop(unc_key, None)
            self._unc_notify_guards.pop(unc_key, None)

        stop_evt = threading.Event()
        self._unc_notify_stop_events[unc_key] = stop_evt
        def _set_status(**kw) -> None:
            cur = dict(self._unc_notify_status.get(unc_key) or {})
            cur.update(kw)
            self._unc_notify_status[unc_key] = cur

        self._unc_notify_status[unc_key] = {
            "mode": "starting", "reason": "", "overflows": 0, "last_overflow": None,
            "since": datetime.now().isoformat(),
        }

        _excl = exclude_patterns or []

        def _unc_excl(path_str: str) -> bool:
            """Exclusion check - same rules as BaseEventHandler._is_excluded."""
            _p = Path(path_str)
            from handlers.base import (include_only_patterns, include_only_excluded,
                                       is_download_temp, blacklist_excluded,
                                       is_app_owned, is_dest_watch_id)
            if is_download_temp(path_str):
                return True   # half-downloaded files: same rule as BaseEventHandler
            # Match against the path below the watch root only, so a parent
            # folder named like a pattern can't silence the whole watch.
            try:
                _parts = _p.relative_to(Path(path)).parts
            except Exception:
                _parts = _p.parts
            # Folders the backup never reads (not for a destination watch).
            if not is_dest_watch_id(watch_id) and is_app_owned(_parts):
                return True
            if not _excl:
                return False
            _inc_only = include_only_patterns(_excl)
            if _inc_only:
                # Same rules as BaseEventHandler / backup_engine (globs such as
                # "*.docx" match at any depth; plain names only in the root).
                return include_only_excluded(_parts, _inc_only,
                                             top_level_literals=single_file)
            # One shared implementation: this thread used to carry its own copy
            # that lacked the ancestor-folder rule for path-style patterns.
            return blacklist_excluded(_p.name, _parts, _excl)

        # Use the same _callback_id logic as the poll thread so events are
        # recorded under the real watch_id, not the "__unc_notify" variant.
        _UNC_SUFFIX = "__unc_notify"
        _callback_id = watch_id[: -len(_UNC_SUFFIX)] if watch_id.endswith(_UNC_SUFFIX) else watch_id

        # FIX: Pass a reference to _snap_reset_events into the thread closure
        # so that on buffer overflow the notify thread can wake the supplemental
        # poll immediately and recover any missed deletions/changes.
        _snap_reset_events_ref = self._snap_reset_events

        def _notify_thread():
            guard = None   # created below (needs ctypes)
            try:
                import ctypes
                import ctypes.wintypes as wt

                kernel32 = ctypes.windll.kernel32
                # Without a pointer-sized restype a failed CreateFileW returns the
                # 32-bit value -1, which never equals INVALID_HANDLE_VALUE
                # (0xFFFF...FFFF on 64-bit), so open failures went undetected.
                kernel32.CreateFileW.restype = wt.HANDLE
                kernel32.CancelIoEx.argtypes = [wt.HANDLE, ctypes.c_void_p]
                kernel32.CancelIoEx.restype = wt.BOOL
                guard = NotifyHandleGuard(
                    cancel_io=lambda h: kernel32.CancelIoEx(h, None),
                    close_handle=kernel32.CloseHandle,
                )
                self._unc_notify_guards[unc_key] = guard

                # ── Constants ────────────────────────────────────────────────
                FILE_LIST_DIRECTORY        = 0x0001
                FILE_SHARE_READ            = 0x00000001
                FILE_SHARE_WRITE           = 0x00000002
                FILE_SHARE_DELETE          = 0x00000004   # ← key: tells SMB server to notify all sessions
                OPEN_EXISTING              = 3
                FILE_FLAG_BACKUP_SEMANTICS = 0x02000000   # required to open a directory
                FILE_FLAG_OVERLAPPED       = 0x40000000
                INVALID_HANDLE_VALUE       = ctypes.c_void_p(-1).value

                FILE_NOTIFY_CHANGE_FILE_NAME  = 0x00000001
                FILE_NOTIFY_CHANGE_DIR_NAME   = 0x00000002
                FILE_NOTIFY_CHANGE_LAST_WRITE = 0x00000010
                FILE_NOTIFY_CHANGE_SIZE       = 0x00000008
                NOTIFY_FILTER = (
                    FILE_NOTIFY_CHANGE_FILE_NAME
                    | FILE_NOTIFY_CHANGE_DIR_NAME
                    | FILE_NOTIFY_CHANGE_LAST_WRITE
                    | FILE_NOTIFY_CHANGE_SIZE
                )

                # FILE_NOTIFY_INFORMATION action codes
                ACTION_ADDED    = 1
                ACTION_REMOVED  = 2
                ACTION_MODIFIED = 3
                ACTION_RENAMED_OLD = 4
                ACTION_RENAMED_NEW = 5

                ACTION_MAP = {
                    ACTION_ADDED:       "added",
                    ACTION_REMOVED:     "deleted",
                    ACTION_MODIFIED:    "modified",
                    ACTION_RENAMED_OLD: "renamed",
                    ACTION_RENAMED_NEW: None,   # skip — paired with RENAMED_OLD
                }

                # 64 KB is the documented maximum for a network path: a larger
                # buffer makes the call fail with ERROR_INVALID_PARAMETER (87).
                # A robocopy flood can still overflow it; overflow is handled
                # explicitly below and the supplemental poll is the safety net.
                BUF_SIZE   = UNC_NOTIFY_BUF_SIZE
                buf        = ctypes.create_string_buffer(BUF_SIZE)
                bytes_ret  = wt.DWORD(0)

                ERROR_NOTIFY_ENUM_DIR = 1022  # buffer overflow — must reopen handle

                def _open_handle():
                    h = kernel32.CreateFileW(
                        path,
                        FILE_LIST_DIRECTORY,
                        FILE_SHARE_READ | FILE_SHARE_WRITE | FILE_SHARE_DELETE,
                        None,
                        OPEN_EXISTING,
                        FILE_FLAG_BACKUP_SEMANTICS,   # synchronous — simpler than OVERLAPPED
                        None,
                    )
                    return h

                hDir = _open_handle()
                if hDir == INVALID_HANDLE_VALUE:
                    err = ctypes.GetLastError()
                    logger.warning(
                        f"[unc_notify] CreateFileW failed for {path} "
                        f"(error {err}) — falling back to poll"
                    )
                    _set_status(mode="poll-only", reason=f"open failed (error {err})")
                    return
                guard.set(hDir)
                if stop_evt.is_set():
                    # stop() ran before the guard existed: nothing could cancel us.
                    self._unc_notify_guards.pop(unc_key, None)
                    return
                _set_status(mode="realtime", reason="")

                logger.info(f"[unc_notify] Real-time SMB2 CHANGE_NOTIFY active for: {path}")

                # Exponential backoff state for ERROR_NOTIFY_ENUM_DIR reopen loop.
                # When a same-host robocopy backup is running it floods the SMB
                # CHANGE_NOTIFY buffer continuously; reopening the handle immediately
                # causes hundreds of reopen/overflow cycles per minute (visible in
                # logs as endless "Buffer overflow … reopening" pairs).  Backing off
                # exponentially reduces server hammering and log noise while the backup
                # is in progress, then resets once the handle stays stable.
                _overflow_backoff   = 0.5   # current wait before next reopen (seconds)
                _OVERFLOW_BACKOFF_MAX = 30.0  # cap — max 30s between reopen attempts
                _OVERFLOW_BACKOFF_RESET_AFTER = 60.0  # reset backoff after 60s of stability
                _OVERFLOW_COUNT      = 0      # consecutive overflow counter
                _OVERFLOW_GIVE_UP_AT = 20     # give up unc_notify after this many consecutive overflows
                import time as _time_mod
                _last_overflow_ts = 0.0  # monotonic time of last overflow

                # OLD half of a rename waiting for its NEW half.  Kept across reads:
                # the two records can land in different ReadDirectoryChangesW buffers.
                prev_old_name = ""

                def _emit(_etype: str, _path: str, _dest: Optional[str] = None) -> None:
                    """Queue one event (and call back), unless its path is excluded."""
                    if _unc_excl(_path):
                        logger.debug(f"[unc_notify] EXCLUDED: {_path!r} — dropping event")
                        return
                    entry = {
                        "type":             _etype,
                        "path":             _path,
                        "dest":             _dest,
                        "timestamp":        datetime.now().isoformat(),
                        "size":             0,
                        "detection_source": "unc_notify",
                    }
                    if _etype == "deleted":
                        logger.warning(
                            f"[unc_notify] Detected DELETION: {_path!r} "
                            f"(watch_id={_callback_id!r} overflow_count={_OVERFLOW_COUNT})"
                        )
                    else:
                        logger.info(f"[unc_notify] Detected {_etype.upper()}: {_path!r} (watch_id={_callback_id!r})")
                    with _lock:
                        bucket = _pending.setdefault(_callback_id, [])
                        _pending[_callback_id] = _pending_without(bucket, _path, _dest, _etype)
                        _pending[_callback_id].append(entry)
                        _cap_pending_locked(_callback_id)
                    if on_change:
                        try:
                            on_change(_callback_id, entry)
                        except Exception as cb_err:
                            logger.warning(f"[unc_notify] callback error: {cb_err}")

                def _emit_rename(_old: str, _new: str) -> None:
                    """A paired OLD/NEW rename.  Same rules as RenameEventHandler."""
                    from handlers.base import is_download_temp as _is_dl_tmp
                    if not _old:
                        _emit("added", _new)         # NEW half without an OLD half
                        return
                    _old_x, _new_x = _unc_excl(_old), _unc_excl(_new)
                    if _old_x and _new_x:
                        return
                    if _new_x:
                        _emit("deleted", _old)       # renamed into an excluded name
                    elif _old_x:
                        # temp name -> real name (atomic save / finished download)
                        _emit("added" if _is_dl_tmp(_old) else "modified", _new)
                    else:
                        _emit("renamed", _old, _new)

                while not stop_evt.is_set():
                    # Reset backoff + overflow counter if the handle has been stable long enough.
                    if _last_overflow_ts and (_time_mod.monotonic() - _last_overflow_ts) > _OVERFLOW_BACKOFF_RESET_AFTER:
                        if _OVERFLOW_COUNT > 0:
                            logger.info(f"[unc_notify] Handle stable for {_OVERFLOW_BACKOFF_RESET_AFTER}s — resetting overflow counter (was {_OVERFLOW_COUNT})")
                        _overflow_backoff = 0.5
                        _last_overflow_ts = 0.0
                        _OVERFLOW_COUNT   = 0

                    bytes_ret.value = 0
                    ok = kernel32.ReadDirectoryChangesW(
                        hDir,
                        buf,
                        BUF_SIZE,
                        True,          # watchSubtree
                        NOTIFY_FILTER,
                        ctypes.byref(bytes_ret),
                        None,          # lpOverlapped — synchronous call
                        None,          # lpCompletionRoutine
                    )
                    if stop_evt.is_set():
                        break

                    _err = ctypes.GetLastError() if not ok else 0
                    _verdict = classify_notify_read(ok, bytes_ret.value, _err)
                    if _verdict != "data":
                        err = _err

                        if _verdict == "overflow":
                            # Buffer overflow — the SMB server dropped our CHANGE_NOTIFY
                            # subscription.  We must close and reopen the handle
                            # to re-register.  This happens when a same-host robocopy
                            # backup floods the notification queue for the source share.
                            #
                            # Use exponential backoff so we don't hammer the SMB server with
                            # hundreds of reopen attempts per minute while the backup
                            # is running.  The backoff doubles on each consecutive
                            # overflow and resets after _OVERFLOW_BACKOFF_RESET_AFTER
                            # seconds of handle stability.
                            logger.warning(
                                f"[unc_notify] Buffer overflow (ERROR_NOTIFY_ENUM_DIR) "
                                f"for {path} — reopening handle in {_overflow_backoff:.1f}s"
                            )
                            guard.close()
                            _st = self._unc_notify_status.get(unc_key) or {}
                            _set_status(overflows=int(_st.get("overflows", 0)) + 1,
                                        last_overflow=datetime.now().isoformat())

                            # Wake the poll thread for a normal diff via the dedicated
                            # __wakeup event (NOT snap_reset_event, which would destroy
                            # the pre-deletion baseline).
                            # Rate-limit: only signal once per 12s to avoid an infinite
                            # overflow→wakeup→flush→overflow tight loop during robocopy.
                            import time as _t
                            _now_overflow = _t.monotonic()
                            _last_wakeup_sent = getattr(_notify_thread, '_last_wakeup_sent', 0.0)
                            if (_now_overflow - _last_wakeup_sent) >= 12.0:
                                _notify_thread._last_wakeup_sent = _now_overflow
                                try:
                                    _unc_poll_wakeup = _snap_reset_events_ref.get(
                                        _callback_id + "__unc_poll__wakeup"
                                    )
                                    if _unc_poll_wakeup is not None:
                                        _unc_poll_wakeup.set()
                                        logger.debug("[unc_notify] Sent wakeup signal to poll thread (overflow recovery)")
                                except Exception:
                                    pass
                            else:
                                logger.debug(
                                    f"[unc_notify] Overflow wakeup suppressed — "
                                    f"last sent {_now_overflow - _last_wakeup_sent:.1f}s ago (rate-limit 12s)"
                                )

                            stop_evt.wait(_overflow_backoff)
                            if stop_evt.is_set():
                                return

                            # Advance backoff (doubles each time, capped).
                            _last_overflow_ts  = _time_mod.monotonic()
                            _overflow_backoff  = min(_overflow_backoff * 2, _OVERFLOW_BACKOFF_MAX)
                            _OVERFLOW_COUNT   += 1

                            # If this SMB server cannot sustain a CHANGE_NOTIFY subscription
                            # (constant overflows even when idle), stop trying.
                            # The 15s snapshot-diff poll is the safety net and will
                            # catch all deletions on its own.
                            if _OVERFLOW_COUNT >= _OVERFLOW_GIVE_UP_AT:
                                logger.warning(
                                    f"[unc_notify] {_OVERFLOW_COUNT} consecutive buffer overflows "
                                    f"for {path} — this SMB server cannot maintain a stable CHANGE_NOTIFY "
                                    f"subscription. Disabling unc_notify; the 15s poll will "
                                    f"handle all change detection."
                                )
                                _set_status(mode="poll-only",
                                            reason=f"gave up after {_OVERFLOW_COUNT} consecutive overflows")
                                return

                            hDir = _open_handle()
                            if hDir == INVALID_HANDLE_VALUE:
                                logger.warning(f"[unc_notify] Reopen failed for {path} — giving up")
                                _set_status(mode="poll-only", reason="reopen failed after overflow")
                                return
                            guard.set(hDir)
                            if stop_evt.is_set():
                                guard.close()
                                return
                            logger.info(
                                f"[unc_notify] Handle reopened — real-time detection restored for: {path} "
                                f"(overflow #{_OVERFLOW_COUNT})"
                            )
                            continue

                        if _verdict == "stop":
                            # 995 = ERROR_OPERATION_ABORTED (handle closed by stop)
                            # 6   = ERROR_INVALID_HANDLE
                            break
                        if _verdict == "bad_param":
                            # 87 = ERROR_INVALID_PARAMETER: reopening cannot fix a
                            # call the server rejects.  Say so (it used to be logged
                            # as an "overflow") and leave detection to the poll.
                            logger.warning(
                                f"[unc_notify] ReadDirectoryChangesW rejected its "
                                f"parameters (error 87, buffer={BUF_SIZE} bytes) for "
                                f"{path} - disabling unc_notify; the 15s poll will "
                                f"handle change detection."
                            )
                            guard.close()
                            _set_status(mode="poll-only",
                                        reason="ReadDirectoryChangesW rejected its parameters (error 87)")
                            return
                        logger.warning(f"[unc_notify] ReadDirectoryChangesW error {err} — retrying")
                        stop_evt.wait(1)
                        continue

                    # ── Parse FILE_NOTIFY_INFORMATION records ────────────────
                    offset = 0
                    while offset < bytes_ret.value:
                        try:
                            next_offset  = ctypes.c_ulong.from_buffer_copy(buf, offset).value
                            action       = ctypes.c_ulong.from_buffer_copy(buf, offset + 4).value
                            fname_len    = ctypes.c_ulong.from_buffer_copy(buf, offset + 8).value
                            fname_bytes  = buf.raw[offset + 12: offset + 12 + fname_len]
                            fname        = fname_bytes.decode("utf-16-le", errors="replace")
                        except Exception:
                            break

                        full_path = str(Path(path) / fname)
                        logger.debug(f"[unc_notify] Raw event: action={action} fname={fname!r} full_path={full_path!r}")
                        if action == ACTION_RENAMED_OLD:
                            if prev_old_name:
                                _emit("deleted", prev_old_name)   # its NEW half never came
                            prev_old_name = full_path
                        elif action == ACTION_RENAMED_NEW:
                            # Pair with the OLD half.  This used to sit under an
                            # "etype is not None" test that is always False for
                            # RENAMED_NEW (ACTION_MAP -> None), so the branch was
                            # dead: renames were queued with dest=None and the new
                            # name was never picked up by the changed-files backup.
                            _old_name, prev_old_name = prev_old_name, ""
                            _emit_rename(_old_name, full_path)
                        else:
                            if prev_old_name:
                                _emit("deleted", prev_old_name)
                                prev_old_name = ""
                            _etype = ACTION_MAP.get(action)
                            if _etype is not None:
                                _emit(_etype, full_path)

                        if next_offset == 0:
                            break
                        offset += next_offset

                guard.close()
                _set_status(mode="stopped", reason="")
                logger.info(f"[unc_notify] Stopped for: {path}")

            except Exception as exc:
                logger.warning(f"[unc_notify] Fatal error for {path}: {exc} — falling back to poll")
                _set_status(mode="poll-only", reason=f"fatal error: {exc}")
            finally:
                # Every exit path (return / break / error) releases the handle.
                if guard is not None:
                    try:
                        guard.close()
                    except Exception:
                        pass

        t = threading.Thread(target=_notify_thread, daemon=True, name=f"unc-notify-{watch_id}")
        t.start()
        self._unc_notify_threads[unc_key] = t

        # Give the thread 0.5 s to open the handle.  If it exits immediately
        # (handle open failed), fall back to poll.
        t.join(timeout=0.5)
        if not t.is_alive():
            self._unc_notify_stop_events.pop(unc_key, None)
            self._unc_notify_threads.pop(unc_key, None)
            self._unc_notify_guards.pop(unc_key, None)
            logger.warning(f"[unc_notify] Thread exited immediately for {path} — will use poll fallback")
            return False

        return True

    def _stop_unc_notify(self, watch_id: str):
        """Stop the real-time UNC notify thread for watch_id (if running)."""
        unc_key = watch_id + "__unc_notify"
        evt = self._unc_notify_stop_events.pop(unc_key, None)
        if evt:
            evt.set()
        thread = self._unc_notify_threads.pop(unc_key, None)
        guard = self._unc_notify_guards.pop(unc_key, None)
        self._unc_notify_status.pop(unc_key, None)
        # The thread is blocked inside ReadDirectoryChangesW: setting the event
        # does not wake it.  Cancel the call so it exits now, releases its
        # directory handle and cannot overlap with a restarted watch.
        if thread is not None and guard is not None and thread is not threading.current_thread():
            if not guard.stop_thread(thread, timeout=2.0):
                logger.warning(f"[unc_notify] thread for {watch_id!r} did not stop within 2s")

    def get_unc_notify_status(self, watch_id: str) -> Optional[dict]:
        """Real-time detection status of a UNC watch, or None if it has no notify thread.

        ``mode`` is "realtime", "poll-only" (degraded: ``reason`` says why),
        "starting" or "stopped"; ``overflows`` counts buffer overflows since the
        thread started.
        """
        st = self._unc_notify_status.get(watch_id + "__unc_notify")
        return dict(st) if st else None

    def _start_polling(self, watch_id: str, path: str, on_change: Optional[Callable], exclude_patterns: Optional[List[str]] = None, interval_min: int = 0, source_type: str = "local", smb_audit_cfg: Optional[dict] = None):
        """Simple polling fallback — checks mtimes every 60 seconds.
        For remote source types (sftp/ftp) build_snapshot is skipped and the
        poll just fires on_change every interval so the daemon re-downloads and
        re-diffs on each tick.
        """
        try:
            from backup_engine import build_snapshot, diff_snapshots, ScanStalledError
            import backup_engine as _backup_engine_mod
        except ImportError as e:
            import logging as _log
            _log.getLogger(__name__).error(f"[watcher] polling disabled — backup_engine import failed: {e}")
            return

        # A restart (e.g. check_and_restart_dead on a UNC watch) re-enters here
        # for the same id.  Retire the previous poll thread first; otherwise its
        # stop event is overwritten, it can never be stopped, and every change
        # is reported twice for the lifetime of the app.
        _prev_stop = self._poll_stop_events.get(watch_id)
        if _prev_stop is not None:
            _prev_stop.set()

        stop_event = threading.Event()
        self._poll_stop_events[watch_id] = stop_event
        # Per-thread event: set externally (via reset_snapshot / clear_pending)
        # to tell this thread to rebuild its snapshot baseline on the next wake-up.
        # NOTE: for __unc_poll threads this is intentionally NOT set by backup
        # completion — see clear_pending() / reset_snapshot().
        snap_reset_event = threading.Event()
        self._snap_reset_events[watch_id] = snap_reset_event
        # Separate wakeup event: set ONLY by the unc_notify thread on overflow to
        # wake the poll early for a normal diff — does NOT trigger baseline reset.
        # Stored under watch_id + "__wakeup" so the notify thread can reach it.
        snap_wakeup_event = threading.Event()
        self._snap_reset_events[watch_id + "__wakeup"] = snap_wakeup_event
        _excl = exclude_patterns or []

        # FIX: When this poll thread is a supplemental UNC poll (watch_id ends with
        # "__unc_poll"), events must be delivered under the *real* watch_id so the
        # UI and history log associate them with the correct watch entry.
        _UNC_SUFFIX = "__unc_poll"
        _callback_id = watch_id[: -len(_UNC_SUFFIX)] if watch_id.endswith(_UNC_SUFFIX) else watch_id
        # True when this poll thread is watching a backup destination folder
        # (watch_id ends with "__dest" or "__dest__unc_poll").
        _is_dest_poll = "__dest" in watch_id

        # FIX: Do NOT debounce the UNC supplemental poll callback.
        # The watchdog handler already debounces real-time events.  Adding a
        # second debounce here means any other activity on the share keeps
        # resetting the timer and can delay (or permanently suppress) deletion
        # notifications.  The poll fires at most every 60 s on its own, so
        # extra debouncing only adds latency with no benefit.
        _is_unc_poll = watch_id.endswith("__unc_poll")
        _debounced_cb = on_change if _is_unc_poll else self._make_debounced_callback(_callback_id, on_change)

        def _poll():
            # ── Remote source: no local snapshot to diff — just signal backup ──
            if source_type in ("sftp", "ftp", "ftps"):
                while not stop_event.is_set():
                    poll_secs = max(60, interval_min * 60) if interval_min > 0 else 300
                    stop_event.wait(poll_secs)
                    if stop_event.is_set():
                        break
                    entry = {
                        "type":      "remote_tick",
                        "path":      path,
                        "timestamp": datetime.now().isoformat(),
                        "size":      0,
                    }
                    with _lock:
                        _pending.setdefault(_callback_id, [])
                        _pending[_callback_id].append(entry)
                        _cap_pending_locked(_callback_id)
                    if _debounced_cb:
                        try:
                            _debounced_cb(_callback_id, entry)
                        except Exception:
                            pass
                return

            # A baseline taken while the share is offline is EMPTY (build_snapshot
            # returns {} for a missing root).  When the share came back, every file
            # was then reported as "added".  Wait until the root is reachable.
            _offline_logged = False
            while not stop_event.is_set() and not _path_exists(path):
                if not _offline_logged:
                    logger.warning(
                        f"[watcher] {path} is not reachable - initial poll snapshot "
                        f"deferred until it is (watch_id={_callback_id!r})")
                    _offline_logged = True
                stop_event.wait(_BASELINE_OFFLINE_RETRY_S)
            if stop_event.is_set():
                return
            if _offline_logged:
                logger.info(f"[watcher] {path} is reachable again - taking initial "
                            f"poll snapshot (watch_id={_callback_id!r})")

            # ── One-time startup flush + initial snapshot ─────────────────────
            # Flush SMB dir cache once to ensure the baseline is fresh.
            # We do NOT flush on every poll cycle — FindFirstFileW triggers
            # additional SMB CHANGE_NOTIFY buffer overflows during robocopy,
            # which would wake the poll every ~1s and advance the snapshot
            # baseline before any deletion can be detected.
            try:
                _backup_engine_mod.flush_smb_dir_cache(path)
                logger.info(f"[watcher] Flushed SMB dir cache before initial poll snapshot for: {path}")
            except Exception as exc:
                logger.warning(f"[watcher] Failed to flush SMB dir cache before initial poll: {exc}")

            # Do not take the baseline while a backup is copying: on a big share it
            # is a second full walk over the same SMB link (app restart with a
            # queued backup resuming = two walks at once).  Wait for the backup to
            # finish, then scan.  The scan itself stops when the watch is stopped
            # OR when a backup starts meanwhile (then it is retried afterwards),
            # and only one poll thread walks its share at a time.
            snap = None
            _waited_logged = False
            while snap is None and not stop_event.is_set():
                try:
                    _bk_busy = bool(_backup_engine_mod.is_backup_running())
                except Exception:
                    _bk_busy = False
                if _bk_busy:
                    if not _waited_logged:
                        logger.info(
                            f"[watcher] backup running - initial poll snapshot of {path} "
                            f"deferred until it finishes (watch_id={_callback_id!r})")
                        _waited_logged = True
                    stop_event.wait(_BASELINE_DEFER_POLL_S)
                    continue
                if not _acquire_poll_scan_gate(stop_event):
                    return
                _yield = _CancelOnStopOrBackup(stop_event, _backup_engine_mod.is_backup_running)
                try:
                    snap = build_snapshot(path, exclude_patterns=_excl, cancel_event=_yield)
                except InterruptedError:
                    if stop_event.is_set():
                        return
                    logger.info(
                        f"[watcher] backup started - initial poll snapshot of {path} "
                        f"abandoned, retried after it finishes (watch_id={_callback_id!r})")
                    _waited_logged = True
                    snap = None
                except ScanStalledError as _stall:
                    # A listing never answered (dead SMB link).  Without this the
                    # error ended the poll thread for good: the watch then never
                    # saw another change until the app was restarted.
                    logger.warning(
                        f"[watcher] initial poll snapshot of {path} stalled ({_stall}) - "
                        f"retrying in {_BASELINE_STALL_RETRY_S:.0f}s (watch_id={_callback_id!r})")
                    snap = None
                    stop_event.wait(_BASELINE_STALL_RETRY_S)
                finally:
                    _POLL_SCAN_GATE.release()
            if stop_event.is_set() or snap is None:
                return

            logger.info(
                f"[watcher] UNC poll initial snapshot: {len(snap)} file(s) in {path} "
                f"(watch_id={_callback_id!r})"
            )
            logger.debug(f"[watcher] UNC poll initial snapshot files: {list(snap.keys())[:20]}")

            # Drain any snap_reset_event signals that arrived during startup
            # (unc_notify may set it before we even enter the loop).
            snap_reset_event.clear()
            snap_wakeup_event.clear()

            # Monotonic timestamp of the last completed diff cycle.
            # Used to rate-limit early wakeups from the unc_notify overflow signal.
            _last_diff_mono: float = 0.0
            # Monotonic deadline until which we use a faster 5-second poll
            # interval.  Set whenever an Office file (xlsx/docx/etc.) is
            # detected as "added" so that quick edits (user adds a file and
            # immediately opens + saves it) are caught within 5s rather than
            # waiting the full 15s cycle.
            _office_fast_until: float = 0.0

            # ── Main poll loop ────────────────────────────────────────────────
            _poll_cycle = 0
            _scan_backoff = 0
            _scan_timeout = _POLL_SCAN_TIMEOUT_MIN_S   # grows while scans keep timing out
            _poll_paused_logged = False
            _offline_poll_logged = False
            while not stop_event.is_set():
                _poll_cycle += 1
                is_unc_poll = watch_id.endswith("__unc_poll")

                # Determine base sleep interval
                if is_unc_poll:
                    _in_office_fast_mode = time.monotonic() < _office_fast_until
                    poll_secs = 5 if _in_office_fast_mode else 15
                    if _in_office_fast_mode:
                        logger.info(
                            f"[watcher] UNC poll OFFICE FAST-POLL active: using 5s interval "
                            f"(watch_id={_callback_id!r} fast_mode_expires_in="
                            f"{_office_fast_until - time.monotonic():.1f}s)"
                        )
                else:
                    poll_secs = max(30, interval_min * 60) if interval_min > 0 else 60
                # FIX: after a scan timed out, wait longer before the next attempt
                # (doubling, capped at 5 min, reset by the first scan that finishes).
                # Before, a share too big to scan in 60 s was re-scanned from scratch
                # every 15 s, i.e. the scan ran ~80 % of the time and fought the
                # backup copy for the same 100 Mbps link / SMB server.
                poll_secs = max(poll_secs, _scan_backoff)

                # ── Sleep phase ───────────────────────────────────────────────
                # We sleep for poll_secs but can wake early via two signals:
                #
                #   snap_reset_event  — set by backup completion on non-__unc_poll
                #                       threads.  Triggers a diff + baseline advance.
                #   snap_wakeup_event — set by unc_notify overflow recovery.
                #                       Only honoured if ≥ (poll_secs-5)s have elapsed
                #                       since the last diff, to prevent an infinite
                #                       overflow→wakeup→diff→overflow tight loop.
                #
                # CRITICAL: do NOT honour snap_wakeup_event on every overflow.
                # During robocopy, unc_notify overflows every 10s continuously.
                # If we wake and diff on each one, build_snapshot blocks on the
                # large file being copied, the poll thread hangs, and deletions
                # that happen after the backup are never detected.
                _min_wakeup_gap = max(poll_secs - 5, 10) if is_unc_poll else 0
                _deadline = time.monotonic() + poll_secs
                logger.info(
                    f"[watcher] UNC poll cycle #{_poll_cycle} sleeping {poll_secs}s "
                    f"(watch_id={_callback_id!r} baseline={len(snap)} file(s) "
                    f"min_wakeup_gap={_min_wakeup_gap}s "
                    f"snap_reset_set={snap_reset_event.is_set()} "
                    f"wakeup_set={snap_wakeup_event.is_set()})"
                )

                while not stop_event.is_set():
                    _remaining = _deadline - time.monotonic()
                    if _remaining <= 0:
                        break
                    # Wait at most 1s so we can check stop_event responsively
                    snap_wakeup_event.wait(min(_remaining, 1.0))
                    if snap_reset_event.is_set():
                        logger.debug(
                            f"[watcher] UNC poll cycle #{_poll_cycle} woken EARLY by snap_reset_event "
                            f"(watch_id={_callback_id!r} is_unc_poll={is_unc_poll} "
                            f"elapsed={time.monotonic() - (_deadline - poll_secs):.1f}s of {poll_secs}s)"
                        )
                        break
                    if snap_wakeup_event.is_set():
                        _elapsed = time.monotonic() - _last_diff_mono
                        if _elapsed >= _min_wakeup_gap:
                            logger.info(
                                f"[watcher] UNC poll cycle #{_poll_cycle} woken EARLY by overflow wakeup "
                                f"({_elapsed:.1f}s since last diff >= min={_min_wakeup_gap}s "
                                f"watch_id={_callback_id!r})"
                            )
                            snap_wakeup_event.clear()
                            break
                        else:
                            # Too soon — suppress and keep sleeping
                            logger.warning(
                                f"[watcher] UNC poll cycle #{_poll_cycle} overflow wakeup SUPPRESSED "
                                f"({_elapsed:.1f}s since last diff < min {_min_wakeup_gap}s — "
                                f"poll_secs={poll_secs}s watch_id={_callback_id!r})"
                            )
                            snap_wakeup_event.clear()

                if stop_event.is_set():
                    break

                # ── Diff phase ────────────────────────────────────────────────
                logger.debug(
                    f"[watcher] UNC poll cycle #{_poll_cycle} entering diff phase "
                    f"(watch_id={_callback_id!r} is_unc_poll={is_unc_poll} "
                    f"baseline={len(snap)} file(s) "
                    f"snap_reset_set={snap_reset_event.is_set()} "
                    f"wakeup_set={snap_wakeup_event.is_set()})"
                )
                try:
                    # Handle snap_reset_event (non-__unc_poll only).
                    # For __unc_poll the baseline MUST survive backup completion —
                    # reset_snapshot() and clear_pending() intentionally skip it.
                    if snap_reset_event.is_set():
                        snap_reset_event.clear()
                        if is_unc_poll:
                            logger.info(
                                f"[watcher] UNC poll cycle #{_poll_cycle}: snap_reset_event received "
                                f"but INTENTIONALLY SKIPPED for __unc_poll — baseline preserved at "
                                f"{len(snap)} file(s) so post-backup deletions can still be detected "
                                f"(watch_id={_callback_id!r})"
                            )
                        if not is_unc_poll:
                            try:
                                _backup_engine_mod.flush_smb_dir_cache(path)
                            except Exception:
                                pass
                            new_snap = build_snapshot(path, previous=snap, exclude_patterns=_excl)
                            if scan_means_share_offline(snap, new_snap, path=path):
                                logger.warning(
                                    f"[watcher] {path} is not reachable - skipping the "
                                    f"post-backup rescan, baseline preserved "
                                    f"(watch_id={_callback_id!r})")
                                continue
                            # After a backup reset, ALWAYS use size_only=True:
                            # robocopy preserves source mtime so the first post-backup
                            # diff will see mtime drift on every file — even on local
                            # source watchers.  Only flag genuine size changes.
                            overflow_changes = diff_snapshots(snap, new_snap, size_only=True)
                            if overflow_changes:
                                logger.info(
                                    f"[watcher] poll caught {len(overflow_changes)} "
                                    f"change(s) after baseline reset for: {path}"
                                )
                            for c in overflow_changes:
                                rel_path  = c["path"]
                                full_path = str(Path(path) / rel_path)
                                entry = {
                                    **c,
                                    "path": full_path,
                                    "timestamp": datetime.now().isoformat(),
                                    "detection_source": "poll_reset_recovery",
                                }
                                # Check suppression hook — same check used by the normal
                                # poll diff path.  Without this, false "modified" entries
                                # caused by mtime drift right after a backup bypass the
                                # 60-second post-backup grace window and fire on_change,
                                # showing a spurious "1 change (modified)" badge and
                                # history entry even though nothing actually changed.
                                if _history_persist_suppressor is not None:
                                    try:
                                        if _history_persist_suppressor(_callback_id, entry["type"], full_path):
                                            logger.debug(
                                                f"[watcher] poll_reset_recovery SUPPRESSED by hook: "
                                                f"watch_id={_callback_id!r} type={entry['type']!r} "
                                                f"path={full_path!r}"
                                            )
                                            continue
                                    except Exception:
                                        pass
                                with _lock:
                                    bucket = _pending.setdefault(_callback_id, [])
                                    _pending[_callback_id] = _pending_without(bucket, full_path)
                                    _pending[_callback_id].append(entry)
                                    _cap_pending_locked(_callback_id)
                                if _debounced_cb:
                                    try:
                                        _debounced_cb(_callback_id, entry)
                                    except Exception:
                                        pass
                            snap = new_snap
                            _last_diff_mono = time.monotonic()
                            logger.info(f"[watcher] UNC poll snapshot reset after backup for: {path}")
                            continue  # restart sleep phase with fresh baseline

                    # While a backup is copying, do NOT re-scan the share: the scan
                    # competes with the copy for the same SMB link (a 90k-file share
                    # over 100 Mbps took minutes per scan).  The baseline is kept, so
                    # anything that changed is picked up by the first scan after
                    # the backup has finished.
                    try:
                        _bk_running = bool(_backup_engine_mod.is_backup_running())
                    except Exception:
                        _bk_running = False
                    if _bk_running:
                        if not _poll_paused_logged:
                            logger.info(
                                f"[watcher] poll cycle #{_poll_cycle}: backup running - "
                                f"re-scan paused (watch_id={_callback_id!r})"
                            )
                            _poll_paused_logged = True
                        continue
                    if _poll_paused_logged:
                        logger.info(
                            f"[watcher] backup finished - poll re-scans resume "
                            f"(watch_id={_callback_id!r})"
                        )
                        _poll_paused_logged = False

                    # Normal diff cycle — flush SMB dir cache before scanning.
                    # The Windows SMB2 client caches directory listings for up to
                    # ~10-30s. When a remote machine (coworker's PC) deletes a file,
                    # os.scandir() will still return the deleted file from cache,
                    # making diff_snapshots() see old=1 → new=1 and miss the deletion.
                    # We must flush before EVERY poll scan, not just at startup.
                    # NOTE: The original "do NOT flush every cycle" comment was to
                    # avoid triggering extra SMB CHANGE_NOTIFY overflows DURING
                    # robocopy. We guard against that by checking if a backup is
                    # actively running (_backup_engine_mod) — but the simplest and
                    # correct fix is: always flush. FindFirstFileW on a 1-file dir
                    # is near-instant and the overflow risk only applies during
                    # active large-file copies, not during idle polling.
                    if is_unc_poll:
                        try:
                            _backup_engine_mod.flush_smb_dir_cache(path)
                            logger.debug(
                                f"[watcher] UNC poll cycle #{_poll_cycle} flushed SMB dir cache "
                                f"before scan (watch_id={_callback_id!r})"
                            )
                        except Exception as _flush_exc:
                            logger.warning(
                                f"[watcher] UNC poll cycle #{_poll_cycle} SMB cache flush failed: "
                                f"{_flush_exc} — scan may see stale directory listing "
                                f"(watch_id={_callback_id!r})"
                            )

                    logger.debug(
                        f"[watcher] UNC poll cycle #{_poll_cycle} starting diff: baseline={len(snap)} file(s) "
                        f"(watch_id={_callback_id!r})"
                    )

                    # Use a short-timeout snapshot scan so that a large file being
                    # actively copied by robocopy does NOT block this thread for
                    # minutes.  If the scan times out we skip this cycle and retry
                    # on the next tick — the baseline is preserved so we will still
                    # catch any deletion once the copy finishes and the scan succeeds.
                    # One poll scan at a time, process-wide (see _POLL_SCAN_GATE).
                    if not _acquire_poll_scan_gate(stop_event):
                        return
                    try:
                        _scan_cancel = _CancelOnStopOrBackup(
                            threading.Event(), _backup_engine_mod.is_backup_running)
                        _scan_result: dict = {}

                        # BUG-FIX: bind this cycle's objects as defaults.  The closure
                        # used to read _scan_result / _scan_cancel / snap / _poll_cycle
                        # from the enclosing loop, so a scan abandoned after a timeout
                        # (its cancel raises InterruptedError a moment later) wrote its
                        # "error" - or a partial snapshot - into the NEXT cycle's
                        # result dict, making a healthy scan look failed (or feeding
                        # the diff an incomplete snapshot = phantom deletions).
                        def _do_scan_thread(_snap=snap, _cancel=_scan_cancel,
                                            _res=_scan_result, _cycle=_poll_cycle):
                            try:
                                result = build_snapshot(
                                    path, previous=_snap, exclude_patterns=_excl,
                                    cancel_event=_cancel,
                                )
                                _res["snap"] = result
                                # Log every file seen in the scan so we can confirm
                                # whether the SMB server is returning stale/deleted entries
                                # FIX: log only the count.  Previously every file name was
                                # sorted and written to the INFO log on every 15s poll cycle
                                # (tens of thousands of names per line on large shares).
                                logger.info(
                                    f"[watcher] UNC poll cycle #{_cycle} scan returned "
                                    f"{len(result)} file(s) "
                                    f"(watch_id={_callback_id!r})"
                                )
                            except Exception as exc:
                                _res["error"] = exc

                        _scan_thread = threading.Thread(target=_do_scan_thread, daemon=True,
                                                        name=f"poll-scan-{watch_id}")
                        _scan_thread.start()
                        logger.debug(
                            f"[watcher] UNC poll cycle #{_poll_cycle} scan thread started for {path} "
                            f"(watch_id={_callback_id!r})"
                        )
                        # Give the scan up to 60s.  For 1-file shares this is generous;
                        # for large shares it may occasionally time out under heavy SMB
                        # load, but we will retry on the next 15s cycle.
                        # FIX: the limit used to be a fixed 60 s.  A share that takes
                        # longer than that to list (90k files over 100 Mbps) could
                        # NEVER finish a scan, so the poll watcher never saw a change
                        # and re-walked the share from scratch every few minutes for
                        # nothing.  The limit now grows after each timeout (up to
                        # 30 min) and follows the real duration once a scan finishes.
                        # It is waited out in 1 s slices so stopping the watch is
                        # still immediate.
                        _scan_t0 = time.monotonic()
                        _scan_deadline = _scan_t0 + _scan_timeout
                        while (_scan_thread.is_alive()
                               and time.monotonic() < _scan_deadline
                               and not stop_event.is_set()
                               and not _scan_cancel.is_set()):
                            _scan_thread.join(timeout=1.0)
                        if stop_event.is_set():
                            _scan_cancel.set()
                            return
                        if _scan_cancel.is_set():
                            # A backup started while this scan was walking: yield the
                            # SMB link to it.  Baseline kept; the first scan after the
                            # backup picks up whatever changed.  Not counted as a
                            # failure (no back-off, no timeout growth).
                            logger.info(
                                f"[watcher] UNC poll cycle #{_poll_cycle}: backup started - "
                                f"scan of {path} abandoned (watch_id={_callback_id!r})")
                            continue

                        if _scan_thread.is_alive():
                            # FIX: stop the abandoned scan.  Previously the thread kept
                            # running (up to 2h on UNC paths) while a new scan started
                            # every 15s, piling up full-share scans that competed with
                            # the backup copy on the same SMB server.
                            _scan_cancel.set()
                            logger.warning(
                                f"[watcher] UNC poll scan timed out after {_scan_timeout:.0f}s for {path} "
                                f"— skipping this cycle, baseline preserved for next tick"
                            )
                            _scan_backoff = min(300, max(30, _scan_backoff * 2))
                            _scan_timeout = min(_POLL_SCAN_TIMEOUT_MAX_S, _scan_timeout * 2)
                            continue  # do NOT advance snap; retry next cycle
                        _scan_took = time.monotonic() - _scan_t0
                        # Rest in proportion to the scan: a share that takes 2 min to
                        # list is re-scanned every ~4-6 min, not every 15 s.
                        _scan_backoff = _poll_rest_after_scan(_scan_took)
                        _scan_timeout = max(_POLL_SCAN_TIMEOUT_MIN_S,
                                            min(_POLL_SCAN_TIMEOUT_MAX_S,
                                                _scan_took * 3))
                    finally:
                        _POLL_SCAN_GATE.release()

                    if "error" in _scan_result:
                        logger.warning(
                            f"[watcher] UNC poll scan error for {path}: {_scan_result['error']} "
                            f"— skipping this cycle"
                        )
                        continue

                    new_snap = _scan_result["snap"]
                    # An empty result for a root that no longer exists is an
                    # outage, not "every file was deleted": keep the baseline.
                    if scan_means_share_offline(snap, new_snap, path=path):
                        if not _offline_poll_logged:
                            logger.warning(
                                f"[watcher] UNC poll: {path} is not reachable - "
                                f"skipping cycles, baseline of {len(snap)} file(s) "
                                f"preserved (watch_id={_callback_id!r})")
                            _offline_poll_logged = True
                        continue
                    if _offline_poll_logged:
                        logger.info(f"[watcher] UNC poll: {path} is reachable again "
                                    f"(watch_id={_callback_id!r})")
                        _offline_poll_logged = False
                    # Use size_only=True for ALL poll watches — both destination-folder
                    # watches (where robocopy mtime drift is well-known) and regular
                    # source watches (where the first post-backup diff sees the same
                    # mtime drift on local files).  Watchdog handles real mtime-based
                    # modifications on local paths in real-time; the poll is only a
                    # safety net for UNC/network paths where watchdog can miss events.
                    # size_only=True ignores mtime and only flags genuine size changes,
                    # preventing spurious "modified" entries after every backup.
                    changes  = diff_snapshots(snap, new_snap, size_only=True)

                    logger.info(
                        f"[watcher] UNC poll cycle #{_poll_cycle} diff result: "
                        f"old={len(snap)} → new={len(new_snap)} file(s), "
                        f"{len(changes)} change(s) (watch_id={_callback_id!r})"
                    )
                    if changes:
                        logger.info(
                            f"[watcher] UNC poll found {len(changes)} change(s) for "
                            f"watch_id={_callback_id!r}: {_fmt_changes(changes)}"
                        )
                    # Per-file diagnostics, bounded (see _POLL_DIAG_* above).  The
                    # list of every unchanged file that used to be logged here is
                    # gone for big shares: it cost O(files x changes) and a
                    # multi-megabyte log line per cycle.
                    if not _is_dest_poll:
                        logger.debug(
                            f"[watcher] UNC poll cycle #{_poll_cycle} {len(new_snap)} file(s) "
                            f"tracked, {len(changes)} flagged (watch_id={_callback_id!r})"
                        )

                    # WARNING-level per-cycle status for Office files so this
                    # survives log truncation.  Shows mtime/size comparison and
                    # whether the file was detected as changed, unchanged, added,
                    # or absent - critical for diagnosing missed xlsx modifications.
                    _office_rows = _poll_office_diag(snap, new_snap, changes)
                    for _o_rel, _o_old, _o_new, _o_status in _office_rows[:_POLL_DIAG_MAX_LINES]:
                        _o_old_str = "ABSENT" if _o_old is None else "size=%s,mtime=%s" % (
                            _o_old.get("size"), _o_old.get("mtime"))
                        _o_new_str = "ABSENT" if _o_new is None else "size=%s,mtime=%s" % (
                            _o_new.get("size"), _o_new.get("mtime"))
                        logger.warning(
                            f"[watcher] UNC poll cycle #{_poll_cycle} OFFICE FILE "
                            f"watch_id={_callback_id!r} file={_o_rel!r}: "
                            f"old={_o_old_str} → new={_o_new_str} status={_o_status}"
                        )
                    if len(_office_rows) > _POLL_DIAG_MAX_LINES:
                        logger.warning(
                            f"[watcher] UNC poll cycle #{_poll_cycle} OFFICE FILE: "
                            f"{len(_office_rows) - _POLL_DIAG_MAX_LINES} more Office file(s) "
                            f"not listed (watch_id={_callback_id!r})"
                        )

                    for c in changes:
                        rel_path  = c["path"]
                        full_path = str(Path(path) / rel_path)
                        entry = {
                            **c,
                            "path":             full_path,
                            "timestamp":        datetime.now().isoformat(),
                            "detection_source": "unc_poll" if is_unc_poll else "poll",
                        }

                        # Check suppression hook before touching history or calling on_change
                        if _history_persist_suppressor is not None:
                            try:
                                if _history_persist_suppressor(_callback_id, entry["type"], full_path):
                                    logger.info(
                                        f"[watcher] UNC poll SUPPRESSED by hook: "
                                        f"watch_id={_callback_id!r} type={entry['type']!r} "
                                        f"path={full_path!r} "
                                        f"— event dropped before _pending queue (see "
                                        f"[_dest_event_suppressed] log above for reason)"
                                    )
                                    continue
                            except Exception:
                                pass

                        with _lock:
                            bucket = _pending.setdefault(_callback_id, [])
                            _pending[_callback_id] = _pending_without(bucket, full_path)
                            _pending[_callback_id].append(entry)
                            _cap_pending_locked(_callback_id)

                            if entry["type"] == "deleted":
                                logger.warning(
                                    f"[watcher] POLL detected DELETION: {entry['path']} "
                                    f"(watch_id={_callback_id!r})"
                                )
                                # unc_poll fires up to 15s after the actual delete, so the
                                # SMB session is almost certainly already closed.  But we
                                # still attempt NetSessionEnum here as a best-effort:
                                # occasionally a user has many files open on the same share
                                # and their session persists past the delete.  If we get a
                                # hit we attach smb_sessions_snapshot so _get_editor_info
                                # can resolve the user identity via SMB session enumeration.
                                _poll_smb_host = ""
                                _fp_norm = full_path.replace("\\\\", "\\")
                                if _fp_norm.startswith("\\"):
                                    _parts = _fp_norm.lstrip("\\").split("\\")
                                    _poll_smb_host = _parts[0] if _parts else ""
                                if _poll_smb_host:
                                    try:
                                        import socket as _s_poll
                                        # Retrieve SMB credentials from the closure (captured
                                        # when the poll thread was started via smb_audit_cfg).
                                        _poll_nas_cfg  = smb_audit_cfg if smb_audit_cfg else {}
                                        _nas_user_poll = _poll_nas_cfg.get("username", "") if isinstance(_poll_nas_cfg, dict) else ""
                                        _nas_pass_poll = _poll_nas_cfg.get("password", "") if isinstance(_poll_nas_cfg, dict) else ""
                                        if _nas_user_poll and _nas_pass_poll:
                                            try:
                                                import win32net as _wn_poll, win32netcon as _wnc_poll
                                                _USE_IPC_P = getattr(_wnc_poll, "USE_IPC", 3)
                                                _wn_poll.NetUseAdd(None, 1, {
                                                    "remote":     f"\\\\{_poll_smb_host}\\IPC$",
                                                    "username":   _nas_user_poll,
                                                    "password":   _nas_pass_poll,
                                                    "domainname": "",
                                                    "asg_type":   _USE_IPC_P,
                                                })
                                                logger.debug(
                                                    f"[watcher] POLL deletion IPC$ auth OK for {_poll_smb_host!r}"
                                                )
                                            except Exception as _poll_ipc_err:
                                                logger.debug(
                                                    f"[watcher] POLL deletion IPC$ auth failed: {_poll_ipc_err!r} — proceeding"
                                                )
                                        else:
                                            logger.info(
                                                f"[watcher] POLL deletion — no SMB credentials; "
                                                f"NetSessionEnum on {_poll_smb_host!r} may be empty. "
                                                f"Add credentials in watch settings for reliable attribution."
                                            )
                                        _own_h_poll  = ""
                                        _own_ip_poll = ""
                                        try:
                                            _own_h_poll  = _s_poll.gethostname().lower()
                                            _own_ip_poll = _s_poll.gethostbyname(_own_h_poll)
                                        except Exception:
                                            pass
                                        # Use the process-level probe cache so we always use the
                                        # correct calling convention for this pywin32 build.
                                        _nse_fn = _get_net_session_enum_fn("[watcher POLL deletion] ")
                                        _raw_sess = []
                                        if _nse_fn is not None:
                                            try:
                                                _raw_sess = _nse_fn(_poll_smb_host)
                                            except Exception as _poll_nse_err:
                                                logger.debug(
                                                    f"[watcher] POLL deletion NetSessionEnum call failed: {_poll_nse_err!r}"
                                                )
                                        _poll_snap = []
                                        for _ps in _raw_sess:
                                            _pc = (_ps.get("client_name") or "").lstrip("\\").lower()
                                            _pu = _ps.get("user_name") or _ps.get("username") or ""
                                            try:
                                                _pip = _s_poll.gethostbyname(_pc) if _pc else ""
                                            except Exception:
                                                _pip = _pc
                                            _is_own = (_pc == _own_h_poll or (_own_ip_poll and _pip == _own_ip_poll))
                                            logger.debug(
                                                f"[watcher] POLL deletion NetSessionEnum session: "
                                                f"client={_pc!r} user={_pu!r} ip={_pip!r} is_own={_is_own}"
                                            )
                                            if _pc and not _is_own and _pu:
                                                _poll_snap.append({"username": _pu, "machine": _pc, "ip": _pip})
                                        if _poll_snap:
                                            entry["smb_sessions_snapshot"] = _poll_snap
                                            logger.info(
                                                f"[watcher] POLL deletion SMB snapshot captured: {_poll_snap} "
                                                f"path={entry['path']!r} (watch_id={_callback_id!r})"
                                            )
                                        else:
                                            logger.info(
                                                f"[watcher] POLL deletion — no SMB session found on {_poll_smb_host!r} "
                                                f"(session likely already closed ~15s after delete; "
                                                f"attribution will rely on SMB session enumeration). "
                                                f"path={entry['path']!r} detection_source={entry['detection_source']!r} "
                                                f"(watch_id={_callback_id!r})"
                                            )
                                    except Exception as _poll_snap_err:
                                        logger.info(
                                            f"[watcher] POLL deletion — SMB snapshot attempt failed: {_poll_snap_err!r} "
                                            f"(watch_id={_callback_id!r})"
                                        )
                                else:
                                    logger.info(
                                        f"[watcher] POLL deletion — could not parse SMB host from path={full_path!r}; "
                                        f"no smb_sessions_snapshot attempted. (watch_id={_callback_id!r})"
                                    )

                            # Persist to history immediately
                            # Skip when desktop_app is running — it saves history
                            # AFTER attribution to avoid blank user/machine rows.
                            if config_manager is not None and not _defer_history_to_app:
                                try:
                                    history_entry = {
                                        "type":             entry["type"],
                                        "path":             entry["path"],
                                        "dest":             entry.get("dest"),
                                        "timestamp":        entry["timestamp"],
                                        "size":             entry.get("size"),
                                        "detection_source": entry["detection_source"],
                                        "watch_id":         _callback_id,
                                    }
                                    logger.info(f"[watcher] UNC poll cycle #{_poll_cycle} persisting to history: {history_entry}")
                                    # Shared helper: same lock and strict read as
                                    # the real-time handlers.  Two unsynchronised
                                    # read-modify-writes lost rows, and an
                                    # unreadable file was replaced by "[] + one row".
                                    from handlers.base import append_history_rows
                                    append_history_rows(config_manager, [history_entry])
                                    if entry["type"] == "deleted":
                                        logger.warning(
                                            f"[watcher] POLL wrote deletion to history: "
                                            f"{entry['path']} (watch_id={_callback_id!r})"
                                        )
                                except Exception as exc:
                                    logger.warning(f"[watcher] Poll failed to persist history: {exc}")

                        if _debounced_cb:
                            try:
                                _debounced_cb(_callback_id, entry)
                            except Exception as cb_err:
                                logger.warning(f"[watcher] poll callback error: {cb_err}")

                    # If any Office file was just ADDED, activate fast-poll mode
                    # so a quick follow-up edit (user adds xlsx and immediately
                    # opens + saves it) is caught within 5s instead of 15s.
                    import os as _os_fp
                    _OFFICE_EXTS_FP = {'.xlsx', '.xls', '.docx', '.doc', '.pptx',
                                       '.ppt', '.xlsm', '.xlsb', '.docm', '.pptm'}
                    for _c_fp in changes:
                        if (
                            _c_fp.get("type") == "added"
                            and _os_fp.path.splitext(_c_fp.get("path", ""))[1].lower()
                                in _OFFICE_EXTS_FP
                        ):
                            _office_fast_until = time.monotonic() + 30.0
                            logger.warning(
                                f"[watcher] UNC poll OFFICE ADDED — fast-poll mode ON "
                                f"(5s for 30s): file={_c_fp['path']!r} "
                                f"watch_id={_callback_id!r}"
                            )
                            break

                    # Advance baseline only after a successful diff
                    snap = new_snap
                    _last_diff_mono = time.monotonic()
                    logger.info(
                        f"[watcher] UNC poll cycle #{_poll_cycle} complete: "
                        f"baseline advanced to {len(snap)} file(s) "
                        f"changes_found={len(changes)} "
                        f"(watch_id={_callback_id!r})"
                    )
                    if changes:
                        logger.info(
                            f"[watcher] UNC poll cycle #{_poll_cycle} CHANGES DISPATCHED: "
                            f"{_fmt_changes(changes)} "
                            f"(watch_id={_callback_id!r})"
                        )
                    else:
                        logger.info(
                            f"[watcher] UNC poll cycle #{_poll_cycle} no changes detected "
                            f"(watch_id={_callback_id!r})"
                        )

                except Exception as poll_err:
                    logger.warning(f"[watcher] UNC poll error for {path}: {poll_err}", exc_info=True)

        t = threading.Thread(target=_poll, daemon=True, name=f"poll-{watch_id}")
        t.start()
        self._poll_threads[watch_id] = t