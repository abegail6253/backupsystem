"""Shared event-handler base class for watchdog file-system events.

All watcher module state (_pending, _lock, _history_persist_suppressor,
_defer_history_to_app, config_manager, etc.) is accessed via a deferred
``import watcher as _watcher`` inside each method.  This avoids the
circular import that would occur if watcher.py imported this module at
the top level while this module also imported watcher at the top level.
"""

import logging
import os
import re
import threading
import time
from datetime import datetime
from pathlib import Path
from typing import Callable, List, Optional

logger = logging.getLogger(__name__)

# Safety cap for one folder move/copy (each file becomes one history row).
MAX_DIR_EXPANSION = 5000

# Serialises the history.json read-modify-write.  It used to run while holding
# watcher._lock, which blocked every other watch (and the pending queue) for
# the whole disk round-trip.
_history_lock = threading.Lock()

# Upper bound for the per-watch index of known files (see FileIndex).
MAX_INDEX_FILES = 300_000
# Seconds between checks of "is a backup running" while the index build waits.
_INDEX_DEFER_POLL_S = 1.0
# A folder delete that finds NO known files is ambiguous for this long after the
# index became ready: the folder may simply have been empty, or it may have been
# removed before the background walk ever listed it (then its files are unknown
# to the index although they existed at the last backup).  See
# BaseEventHandler._expand_deleted_directory.
_INDEX_FRESH_S = 60.0


def _backup_busy() -> bool:
    """True while a backup is running (its scan/copy owns the network link)."""
    try:
        import backup_engine
        return bool(backup_engine.is_backup_running())
    except Exception:
        return False

# ── folders the backup never reads (and so the SOURCE watcher must not report) ─
# backup_engine skips these when it scans a source folder:
#   * ".backupsys_meta" at any depth - history stubs BackupSys writes into a
#     destination; a source that was once a destination can still contain them
#     (backup_engine.build_snapshot._walk);
#   * folders directly in the source named like a backup output folder
#     ("20261028_082739_074180__name", backup_engine "Case 2" auto-exclusion).
# The watcher used to report their files anyway: a bigger file index, pending
# changes the backup never copies.  A DESTINATION watch (watch id contains
# "__dest") must keep seeing them - that is where they live.
APP_META_DIR = ".backupsys_meta"
# The folder format run_backup() writes: <YYYYmmdd_HHMMSS[_ffffff]>__<name>.  The
# "__" is part of the rule: a user folder such as "20240315_142530_Photos" or
# "20240315_142530 trip" is NOT backup output and must be watched and backed up.
# backup_engine imports this same object, so the two can never disagree.
STALE_BACKUP_DIR_RE = re.compile(r"^\d{8}_\d{6}(?:_\d+)?__")


def is_dest_watch_id(watch_id: str) -> bool:
    """True for the companion watch that observes a backup DESTINATION."""
    return "__dest" in (watch_id or "")


def is_app_owned(parts, is_dir: bool = False) -> bool:
    """True when a path (components below the watch root) is one the backup skips.

    A *file* directly in the root whose name looks like a backup folder is a
    normal file (the backup only excludes folders), so only folders match there.
    """
    parts = tuple(parts)
    if not parts:
        return False
    if APP_META_DIR in parts:
        return True
    return bool(STALE_BACKUP_DIR_RE.match(parts[0])) and (len(parts) > 1 or is_dir)


# Rows kept in a watch's pending queue.  When it is exceeded the oldest rows are
# dropped AND the watch is flagged in watcher._pending_overflow: the backup's
# changed-files fast path then falls back to a full scan instead of silently
# skipping the files whose rows were dropped.
MAX_PENDING_PER_WATCH = 2500

def append_history_rows(config_manager, rows: list) -> None:
    """Append *rows* to history.json (capped at 5000) under the shared lock.

    Raises if the existing history cannot be read, so the caller logs it and the
    file is left untouched: overwriting an unreadable history with just the new
    rows used to wipe it.  Every writer in the watcher goes through here, so
    their read-modify-write cycles cannot interleave.
    """
    with _history_lock:
        _load = (getattr(config_manager, "load_history_strict", None)
                 or config_manager.load_history)
        history = _load()
        history.extend(rows)
        if len(history) > 5000:
            history = history[-5000:]
        config_manager.save_history(history)


# ── attribution hints ─────────────────────────────────────────────────────────
# Troubleshooting advice for "who changed this file" (SMB attribution).  Kept in
# one place and logged at most once per host per _HINT_INTERVAL: a bulk delete
# used to repeat the same paragraph for every file and bury the useful lines.
_HINT_NETFILEENUM_DENIED = (
    "NetFileEnum was denied access on {host}. The SMB credentials in the watch "
    "settings must belong to an administrator on that PC (a member of its "
    "local Administrators group)."
)
_HINT_NETFILEENUM_UNSUPPORTED = (
    "NetFileEnum failed with every known pywin32 call signature on {host}. "
    "Either this pywin32 build does not support NetFileEnum, or the PC rejected "
    "the request. Check that SMB admin credentials are set in the watch settings."
)
_HINT_DEST_WATCH_NO_ACTOR = (
    "A change in the destination folder on {host} could not be attributed: all "
    "Windows session-enumeration methods failed, so a coworker cannot be told "
    "apart from a backup job. To identify the actor, enable object auditing "
    "(SACL) on the shared folder on that PC and set SMB admin credentials in "
    "the watch settings."
)
_HINT_NO_REMOTE_SESSIONS = (
    "No usable remote sessions on {host} (all sessions were this machine's own "
    "or had no username). If that PC is both the source and the watcher, make "
    "sure the SMB credentials in the watch settings match an admin account on "
    "it: without valid credentials NetSessionEnum returns an empty list even "
    "when sessions exist."
)
_HINT_INTERVAL = 600.0          # seconds between repeats of the same hint
_hint_last: dict = {}
_hint_lock = threading.Lock()


def _log_hint_once(template: str, host: str, context: str = "") -> None:
    """Log a troubleshooting hint at INFO, at most once per host per interval.

    ``context`` (watch id, event type) is appended on the first line only.
    """
    import time as _t
    key = (template, (host or "").lower())
    now = _t.monotonic()
    with _hint_lock:
        last = _hint_last.get(key)
        if last is not None and now - last < _HINT_INTERVAL:
            return
        _hint_last[key] = now
    logger.info("[watchdog._record] HINT: " + template.format(host=host)
                + (f" ({context})" if context else ""))


# ── NetSessionEnum retry back-off ────────────────────────────────────────────
# A deleted file's SMB session may close within ~300 ms, so _record retries the
# session lookup up to 5 x 0.5 s for a delete.  When NO usable session exists
# (every session is this PC's own, or the credentials cannot enumerate), that
# is 2 s of sleeping PER FILE on the single watchdog dispatcher thread: deleting
# 1000 files on a share kept it busy for ~30 minutes and every other event of
# the watch queued up behind it.  Once a whole retry sequence has found nothing
# for a host, the following deletions of the same burst look up the session once
# instead of retrying (a success resets this immediately).
_SMB_RETRY_BACKOFF_S = 10.0
_smb_retry_failed_at: dict = {}         # lower-case host -> time.monotonic()
_smb_retry_lock = threading.Lock()


def _smb_retries_suppressed(host: str) -> bool:
    """True while a recent full retry sequence on *host* found no session."""
    with _smb_retry_lock:
        t = _smb_retry_failed_at.get((host or "").lower())
    return t is not None and time.monotonic() - t < _SMB_RETRY_BACKOFF_S


def _smb_note_lookup(host: str, found: bool) -> None:
    """Remember the outcome of a session lookup on *host* (see above)."""
    key = (host or "").lower()
    now = time.monotonic()
    with _smb_retry_lock:
        if found:
            _smb_retry_failed_at.pop(key, None)
            return
        # Expire on write so the table cannot grow for the life of the process.
        for k in [k for k, t in _smb_retry_failed_at.items()
                  if now - t >= _SMB_RETRY_BACKOFF_S]:
            del _smb_retry_failed_at[k]
        _smb_retry_failed_at[key] = now


# Browser/downloader temp names.  A half-downloaded file is not something to
# back up or show in the history, so these are always treated as excluded; the
# rename to the final name is what gets recorded (as "added").
DOWNLOAD_TEMP_SUFFIXES = (".crdownload", ".part", ".partial", ".download", ".opdownload")


def is_download_temp(path: str) -> bool:
    return (path or "").lower().endswith(DOWNLOAD_TEMP_SUFFIXES)


def _index_key(path: str) -> str:
    return os.path.normcase(os.path.normpath(path))


_LISTING_FAILED_WINERRORS = (32, 33, 53, 67)


def listing_error_is_benign(err: BaseException) -> bool:
    """True if a failed folder listing does NOT mean files may have been missed.

    A folder that vanished while it was being walked (its removal is reported
    by its own event) or that this account may not read (the backup cannot read
    it either) leaves nothing behind.  Anything else - an I/O or network error
    on a share, a sharing violation - is a listing that FAILED: the files below
    that folder are unknown, and the walk used to ignore that silently.
    """
    if not isinstance(err, (FileNotFoundError, NotADirectoryError, PermissionError)):
        return False
    # Python maps several Windows errors that are NOT "the folder is gone / not
    # readable by this account" onto those same classes:
    #   * ERROR_SHARING_VIOLATION (32) / ERROR_LOCK_VIOLATION (33) -> PermissionError
    #   * ERROR_BAD_NETPATH (53) / ERROR_BAD_NET_NAME (67) -> FileNotFoundError
    #     (a share that dropped off the network looks like a missing folder)
    # Each of them is a listing that FAILED, so the files below it are unknown.
    # ``winerror`` only exists on Windows; elsewhere this is a no-op.
    return getattr(err, "winerror", None) not in _LISTING_FAILED_WINERRORS


def pending_without(bucket: list, path: str, dest: Optional[str] = None,
                    event_type: Optional[str] = None) -> list:
    """*bucket* minus the rows that a new event about *path* supersedes.

    A row is superseded when it is about the same path (compared with
    os.path.normcase: the OS may report one file with different casing).  A
    "renamed" row is special: its ``path`` is the OLD name and its ``dest`` the
    new one, and the backup's changed-files fast path needs BOTH (the old name
    to notice the deletion, the new name to pick up the file).  So a later
    event about the old name - typically the editor re-creating the file it
    just renamed to ``file.bak`` - must not erase the row; doing so lost the
    renamed file from the incremental backup.  A renamed row is only replaced
    by a newer rename of the same path to the same destination.

    A rename also supersedes any plain row about the file at its destination
    (overwritten by the rename).
    """
    src_key = os.path.normcase(path or "")
    drop = {src_key}
    dest_key = os.path.normcase(dest) if dest else ""
    if event_type == "renamed" and dest_key:
        drop.add(dest_key)
    out = []
    for e in bucket:
        key = os.path.normcase(e.get("path") or "")
        if e.get("type") == "renamed" and e.get("dest"):
            if (event_type == "renamed" and key == src_key
                    and os.path.normcase(e["dest"]) == dest_key):
                continue
            out.append(e)
        elif key in drop:
            continue
        else:
            out.append(e)
    return out


def _plain_row(bucket: list, path: str, types: tuple):
    """The pending row about *path* (not a rename) whose type is in *types*."""
    key = os.path.normcase(path or "")
    for e in bucket:
        if (e.get("type") in types and not e.get("dest")
                and os.path.normcase(e.get("path") or "") == key):
            return e
    return None


class FileIndex:
    """Paths of the tracked files below one watch root.

    A deleted folder can no longer be listed, and Windows reports it as ONE
    event without per-file events.  Remembering which files existed lets the
    delete handler expand that event into one "deleted" row per file.

    Built once in a background thread when the watch starts (``ready`` is set
    when done; ``complete`` is False if the cap was hit or the walk failed) and
    kept current by BaseEventHandler._record.  One instance is shared by the
    four handlers of a watch.
    """

    def __init__(self):
        self._files: dict = {}              # normalised key -> original path
        # normalised folder key -> number of known files anywhere below it.
        # Lets has_under() answer in O(1); it used to scan every known file
        # (up to 300 000) and ran once per delete event.
        self._dir_counts: dict = {}
        self._lock = threading.Lock()
        # While the background build runs (``ready`` not set), removals are
        # remembered so the walk cannot put back a file that an event already
        # removed after the walk had listed it.  ``_revived`` holds files an
        # event re-created below a removed folder.  All three are dropped by
        # mark_ready().
        self._tombstones: set = set()
        self._tomb_prefixes: list = []
        self._revived: set = set()
        self.ready = threading.Event()
        self.ready_at = None                # time.monotonic() of mark_ready()
        self.complete = True
        self.closed = False
        self.stop = threading.Event()       # set by close(): wakes a waiting build

    @staticmethod
    def _ancestors(key: str):
        """Folder keys above a file key, nearest first (ends at the root)."""
        cur = key
        while True:
            parent = os.path.dirname(cur)
            if not parent or parent == cur:
                return
            yield parent
            cur = parent

    def _count_add(self, key: str) -> None:
        for a in self._ancestors(key):
            self._dir_counts[a] = self._dir_counts.get(a, 0) + 1

    def _count_drop(self, key: str) -> None:
        for a in self._ancestors(key):
            n = self._dir_counts.get(a, 0) - 1
            if n > 0:
                self._dir_counts[a] = n
            else:
                self._dir_counts.pop(a, None)

    def add(self, path: str) -> None:
        """Add a file because an EVENT reported it (overrides a removal)."""
        with self._lock:
            if not self.closed:
                key = _index_key(path)
                if not self.ready.is_set():
                    self._tombstones.discard(key)
                    if self._tomb_prefixes:
                        self._revived.add(key)
                self._insert(key, path)

    def add_from_walk(self, path: str) -> bool:
        """Add a file found by the background walk.

        Skipped (False) when an event removed that file - or its folder - after
        the walk listed it: the event is newer than the listing.
        """
        with self._lock:
            if self.closed:
                return False
            key = _index_key(path)
            if key in self._tombstones:
                return False
            if (key not in self._revived
                    and any(key.startswith(pf) for pf in self._tomb_prefixes)):
                return False
            self._insert(key, path)
            return True

    def _insert(self, key: str, path: str) -> None:
        if key not in self._files:
            self._count_add(key)
        self._files[key] = path

    def mark_ready(self) -> None:
        """The build is over: drop the removal memory and set ``ready``."""
        with self._lock:
            self._tombstones.clear()
            self._tomb_prefixes.clear()
            self._revived.clear()
            if self.ready_at is None:
                self.ready_at = time.monotonic()
            self.ready.set()

    def discard(self, path: str) -> None:
        with self._lock:
            key = _index_key(path)
            if not self.ready.is_set():
                self._tombstones.add(key)
            if self._files.pop(key, None) is not None:
                self._count_drop(key)

    def contains(self, path: str) -> bool:
        """True if *path* itself is a known tracked file."""
        with self._lock:
            return _index_key(path) in self._files

    def freshly_ready(self, within: float = _INDEX_FRESH_S) -> bool:
        """True if the build finished less than *within* seconds ago."""
        t = self.ready_at
        return self.ready.is_set() and t is not None and time.monotonic() - t < within

    def has_under(self, dirpath: str) -> bool:
        """True if at least one known file lies below *dirpath*."""
        key = _index_key(dirpath)
        with self._lock:
            # A drive / share ROOT is stored WITH its trailing separator
            # (_ancestors stops there on Windows), but normpath() drops it from
            # the folder key.  Without the second lookup has_under() was False
            # for a UNC share root that held files, so a deleted watch root
            # was not recognised as a folder.
            return (self._dir_counts.get(key, 0) > 0
                    or self._dir_counts.get(key + os.sep, 0) > 0)

    def under(self, dirpath: str) -> list:
        """Known file paths below *dirpath* (sorted)."""
        prefix = _index_key(dirpath).rstrip("\\/") + os.sep
        with self._lock:
            return sorted(p for k, p in self._files.items() if k.startswith(prefix))

    def remove_under(self, dirpath: str) -> None:
        prefix = _index_key(dirpath).rstrip("\\/") + os.sep
        with self._lock:
            if not self.ready.is_set():
                self._tomb_prefixes.append(prefix)
                # Files an earlier event re-created below this folder were
                # exempt from the removal memory (``_revived``).  This removal
                # is newer than that event, so the exemption no longer holds:
                # without this, a stale directory listing of the walk put the
                # files of a folder that was deleted AGAIN back into the index.
                self._revived = {k for k in self._revived if not k.startswith(prefix)}
            for k in [k for k in self._files if k.startswith(prefix)]:
                del self._files[k]
                self._count_drop(k)

    def __len__(self) -> int:
        with self._lock:
            return len(self._files)

    def close(self) -> None:
        with self._lock:
            self.closed = True
            self._files.clear()
            self._dir_counts.clear()
        self.stop.set()


# Characters that make an include-only ("!pattern") rule a real glob / path
# rule instead of a literal file name.
_INCLUDE_GLOB_CHARS = "*?[/\\"


def include_only_patterns(patterns) -> list:
    """The include-only rules ("!x" entries) of *patterns*, without the '!'.

    Entries that are not strings (a ``null`` or a number in a hand-edited
    config.json) are ignored: ``p.startswith`` used to raise AttributeError for
    them on EVERY event, which killed the watchdog observer thread.
    """
    return [p[1:] for p in (patterns or ())
            if isinstance(p, str) and p.startswith("!") and p[1:].strip()]


def include_only_excluded(parts, includes, *, top_level_literals=True,
                          is_dir=False) -> bool:
    """True when a path is NOT covered by any include-only rule.

    ``parts`` are the path components below the watch root; ``includes`` are
    the rules without their '!'.  Mirrors backup_engine._is_excluded (whitelist
    mode) so the watcher reports exactly the files the backup would include:

      * a rule with glob characters or a separator (``*.docx``, ``docs/*.md``)
        is matched with fnmatch against the file NAME and the relative path,
        at any depth - the UI offers ``*.docx`` as its own example;
      * a plain name (``report.xlsx``) - which is also what a single-file
        watch adds - must equal the file name.  With ``top_level_literals``
        (watch root known) it only counts directly in the root, so a
        same-named file in a sub-folder of a single-file watch is ignored.

    Directories are never pruned when a glob rule could still match something
    inside them; otherwise new/moved folders would not be expanded at all.
    """
    import fnmatch as _fn
    if not parts:
        return True
    name = parts[-1]
    rel = os.path.join(*parts)
    n_name = os.path.normcase(name)
    any_glob = False
    for pat in includes:
        pat = pat.strip()
        if not pat:
            continue
        is_glob = any(c in pat for c in _INCLUDE_GLOB_CHARS)
        any_glob = any_glob or is_glob
        if is_dir:
            continue
        if os.path.normcase(pat) == n_name and (len(parts) == 1 or not top_level_literals):
            return False
        if is_glob and (_fn.fnmatch(name, pat) or _fn.fnmatch(rel, pat)):
            return False
    if is_dir:
        # Only plain top-level names are in play: nothing below a folder can match.
        return not any_glob and top_level_literals
    return True



def blacklist_excluded(name: str, parts, patterns, is_dir: bool = False) -> bool:
    """True when *patterns* (the plain, non-"!" rules) exclude a path.

    ``name`` is the file/folder name, ``parts`` its components BELOW the watch
    root.  One implementation for every real-time detector (the watchdog
    handlers and the UNC change-notify thread): the UNC thread used to carry
    its own copy that lacked the ancestor-folder rule below, so files under a
    path-style excluded folder ("cache/old") were reported on network shares
    but not on local folders - and never backed up.  Mirrors
    backup_engine._is_excluded.
    """
    import fnmatch as _fn
    parts = tuple(parts)
    rel = os.path.join(*parts) if parts else ""
    for pat in patterns or ():
        if not isinstance(pat, str) or pat.startswith("!"):
            continue  # skip include markers and non-string junk
        # "node_modules/" or "build\\" (folder-style patterns) never matched
        # any path component before, so those folders were not excluded.
        pat = pat.rstrip("/\\") or pat
        if _fn.fnmatch(name, pat):
            return True
        for part in parts:
            if _fn.fnmatch(part, pat):
                return True
        # Path-style patterns such as "cache/*.dat" or "sub/dir" contain a
        # separator, so they can never match a single name/component.  The
        # backup engine (backup_engine._is_excluded) matches them against
        # the relative path; without this the watcher kept reporting files
        # the backup deliberately skips.  (fnmatch normalises "/" vs "\\"
        # on Windows.)
        # backup_engine._is_excluded matches EVERY rule against the whole
        # relative path, not only rules with a separator: fnmatch's "*" also
        # spans "/", so "a*c" excludes "a/b/c" there.  Doing the same here keeps
        # the watcher and the backup in agreement.
        # For a FOLDER this whole-path match is only valid when the rule names
        # a path (has a separator): the engine judges each FILE by its own
        # relative path, so a slash-less wildcard such as "x*d" (where "*"
        # spans "/") matching the folder "x/d" does not exclude the files in it.
        # Pruning the folder anyway hid every change below it from the watcher
        # while the backup still copied those files.
        if rel and (not is_dir or "/" in pat or "\\" in pat):
            _pat_n = pat.replace("\\", "/")
            if _fn.fnmatch(rel.replace("\\", "/"), _pat_n):
                return True
        if rel and ("/" in pat or "\\" in pat):
            _pat_n = pat.replace("\\", "/")
            # ...and against every ANCESTOR folder: "sub/dir" names a
            # folder, so a file inside it ("sub/dir/f.txt") is excluded
            # too.  Matching only the whole path let every file below a
            # path-style excluded folder through (the folder row itself
            # was dropped, its files were still reported).
            for _i in range(1, len(parts)):
                if _fn.fnmatch("/".join(parts[:_i]), _pat_n):
                    return True
    return False


# ── open-file → event path matching (SMB attribution fallback) ───────────────

def _norm_path(p: str) -> str:
    n = (p or "").replace("\\", "/").lower()
    head, tail = n[:2], n[2:]
    while "//" in tail:
        tail = tail.replace("//", "/")
    return (head + tail).rstrip("/")


def _share_relative(event_path: str) -> str:
    """Path below the share (UNC) or drive root, normalised for suffix matching."""
    n = _norm_path(event_path)
    if n.startswith("//?/unc/"):
        n = "//" + n[8:]
    if n.startswith("//"):
        parts = n.lstrip("/").split("/")
        return "/".join(parts[2:])          # drop host and share name
    if len(n) > 1 and n[1] == ":":
        return n[3:] if len(n) > 2 else ""
    return n.lstrip("/")


def _open_file_matches_event(fe_path: str, event_path: str) -> bool:
    """True if a NetFileEnum entry (a SERVER-LOCAL path such as
    C:\\shares\\data\\dir\\f.docx) refers to the file the event is about
    (\\\\host\\share\\dir\\f.docx).  Compared by the share-relative suffix."""
    rel = _share_relative(event_path)
    fe = _norm_path(fe_path)
    if not rel or not fe:
        return False
    return fe == rel or fe.endswith("/" + rel)


class BaseEventHandler:
    """Carries the shared _is_excluded / _record pipeline.

    Subclasses implement ``handle(event)`` which maps a watchdog
    FileSystemEvent to a ``_record()`` call with the correct event_type.
    """

    def __init__(
        self,
        watch_id: str,
        on_change: Optional[Callable],
        exclude_patterns: Optional[List[str]],
        smb_audit_cfg: Optional[dict],
        root: Optional[str] = None,
        index: Optional["FileIndex"] = None,
        single_file: Optional[bool] = None,
    ):
        self.watch_id        = watch_id
        self.on_change       = on_change
        self.exclude_patterns = exclude_patterns or []
        self.smb_audit_cfg   = smb_audit_cfg or {}
        # Watch root: exclusion patterns are matched against the path RELATIVE
        # to this folder, so a pattern like "logs" or "build" can't silence a
        # whole watch just because one of its parent folders has that name.
        self.root            = root
        # True when the watch is ONE file (the watcher then watches its parent
        # folder with a plain "!<name>" include rule).  Only then may a plain
        # include name match solely in the watch root; on a folder watch it
        # matches at any depth, exactly like backup_engine._is_excluded.  None
        # (handler built without the flag) keeps the old guess: root known ->
        # root-only.
        self.single_file     = single_file
        # Set by close() when the watch is stopped: pending background work
        # (folder expansion) must then stop recording events.
        self._closed         = False
        # Known-file index shared by the handlers of one watch.  The handler
        # that creates it (no ``index`` passed in) also fills it in the
        # background from the watch root.
        self.index = index if index is not None else FileIndex()
        if index is None:
            if root and os.path.isdir(root):
                threading.Thread(target=self._build_index, daemon=True,
                                 name=f"file-index-{watch_id}").start()
            else:
                self.index.complete = False
                self.index.mark_ready()

    def close(self) -> None:
        """Mark the handler as stopped (see AddEventHandler.close)."""
        self._closed = True
        self.index.close()

    def _flag_queue_incomplete(self, reason: str) -> None:
        """Make the next backup scan everything: the pending queue lost rows.

        The changed-files fast path is built ONLY from the pending queue, and
        ``watcher._pending_overflow`` is the one thing that makes it fall back
        to a full scan.  Every place that drops rows (a folder with more than
        MAX_DIR_EXPANSION files, an expansion that raised, a delete that could
        not be recognised) must set it, otherwise the files whose rows were
        dropped are never snapshotted and never backed up.

        A closed handler belongs to a watch that was stopped: stop() cleared
        the flag together with the queue, so a late event must not set it again.
        """
        if self._closed:
            return
        import watcher as _watcher
        with _watcher._lock:
            _watcher._pending_overflow.add(self.watch_id)
        logger.info(f"[watchdog] {reason}: next backup will do a full scan "
                    f"(watch_id={self.watch_id!r})")

    def _flag_index_incomplete(self, reason: str) -> None:
        """Remember that the known-file index lacks files that exist on disk.

        ``_flag_queue_incomplete`` only covers the NEXT backup: it makes that
        run scan everything and is then cleared.  The files a folder copy / move
        expansion skipped (row cap reached, a sub-folder that could not be
        listed) were never added to the known-file index either, and the index
        is all a later delete of that folder has to go on.  It used to stay
        ``complete``, so after the full scan had run, deleting the folder
        recorded rows for the few known files only and the backup kept the
        rest - the same hole ``_build_index`` closes for its own cap and
        listing errors.  An incomplete index makes such a delete also record
        one row for the folder itself.
        """
        if self._closed:
            return
        idx = self.index
        if idx.complete:
            idx.complete = False
            logger.info(f"[watchdog] {reason}: file index of {self.watch_id!r} is "
                        f"incomplete - folder deletes will also be recorded as one "
                        f"folder row")

    def _wait_for_idle_link(self) -> bool:
        """Block while a backup is running; False if the handler was closed.

        The index walk lists the WHOLE watch folder.  On a share (\\\\svr\\C) that
        is a second full walk over the same 100 Mbps link while the backup is
        scanning and copying, so it waits for the backup to finish.  Until it is
        done the index is "not ready" and a deleted folder is recorded as one
        row for the folder itself (see _expand_deleted_directory).
        """
        idx = self.index
        logged = False
        while _backup_busy():
            if idx.closed or idx.stop.is_set():
                return False
            if not logged:
                logged = True
                logger.info(f"[watchdog] backup running - file index of {self.root!r} "
                            f"paused until it finishes (watch_id={self.watch_id!r})")
            if idx.stop.wait(_INDEX_DEFER_POLL_S):
                return False
        return not (idx.closed or idx.stop.is_set())

    def _build_index(self) -> None:
        idx = self.index
        count = 0
        t0 = time.monotonic()
        # What was left out, so a gap between this count and the backup's file
        # count can be explained from the log.
        skipped = {"rule_dirs": 0, "rule_files": 0, "app_dirs": 0, "app_files": 0}
        try:
            # Iterative scandir walk (same semantics as os.walk without
            # followlinks): one directory listing per folder, and a pause point
            # before each folder so a backup that starts later is not slowed.
            stack = [self.root]
            while stack:
                if idx.closed:
                    return
                if not self._wait_for_idle_link():
                    return
                current = stack.pop()
                try:
                    with os.scandir(current) as it:
                        entries = list(it)
                except OSError as e:
                    # A listing that failed for a reason other than "gone" or
                    # "not allowed" (a network blip on a share) leaves a hole in
                    # the index.  It used to stay ``complete``, so a later folder
                    # delete silently under-reported the files below the hole.
                    # An unreadable WATCH ROOT is never benign.
                    if current == self.root or not listing_error_is_benign(e):
                        idx.complete = False
                        logger.warning(
                            f"[watchdog] listing {current!r} failed ({e!r}); file index "
                            f"of {self.watch_id!r} is incomplete - folder deletes will "
                            f"also be recorded as one folder row")
                    continue
                for entry in entries:
                    try:
                        is_dir = entry.is_dir()
                        is_link = entry.is_symlink() if is_dir else False
                    except OSError as e:
                        if not listing_error_is_benign(e):
                            idx.complete = False
                        continue
                    fp = entry.path
                    if is_dir:
                        if is_link:
                            continue
                        if self._is_app_owned(fp, is_dir=True):
                            skipped["app_dirs"] += 1
                        elif self._is_excluded(fp, is_dir=True):
                            skipped["rule_dirs"] += 1
                        else:
                            stack.append(fp)
                        continue
                    if self._is_app_owned(fp):
                        skipped["app_files"] += 1
                        continue
                    if self._is_excluded(fp):
                        skipped["rule_files"] += 1
                        continue
                    if count >= MAX_INDEX_FILES:
                        idx.complete = False
                        logger.warning(
                            f"[watchdog] file index for {self.watch_id!r} capped at "
                            f"{MAX_INDEX_FILES} files; folder deletes may be under-reported")
                        return
                    if idx.add_from_walk(fp):
                        count += 1
            _left_out = []
            if skipped["rule_dirs"] or skipped["rule_files"]:
                _left_out.append(f"{skipped['rule_dirs']} folder(s) and {skipped['rule_files']} "
                                 f"file(s) by exclusion rules")
            if skipped["app_dirs"] or skipped["app_files"]:
                _left_out.append(f"{skipped['app_dirs']} BackupSys folder(s) "
                                 f"(.backupsys_meta / old backup output) and "
                                 f"{skipped['app_files']} file(s) in them")
            logger.info(f"[watchdog] file index for {self.watch_id!r} built: {count} "
                        f"file(s) in {time.monotonic() - t0:.1f}s"
                        + (f"; left out: {'; '.join(_left_out)}" if _left_out else ""))
        except Exception:
            idx.complete = False
            logger.exception(f"[watchdog] building file index failed "
                             f"(watch_id={self.watch_id!r})")
        finally:
            idx.mark_ready()

    def _kind_for_arrival_from_excluded(self, src: str, dest: str) -> str:
        """"added" or "modified" for a file that appears under a tracked name
        after being renamed from an excluded one.

        Two very different things look identical to the rename handler:
          * the atomic-save pattern (an editor writes ~tmp, renames it OVER the
            tracked file): a real modification of a file that already existed;
          * a file moved out of an excluded folder / renamed from an excluded
            name to a new tracked one: new to the tracked view.
        The known-file index tells them apart: an existing tracked destination
        means it was overwritten.  A browser-download temp name always yields a
        new file.  While the index is still being built (or is incomplete) the
        answer is unknown, so keep the historical "modified".
        """
        if is_download_temp(src):
            return "added"
        idx = self.index
        if idx.ready.is_set() and idx.complete and not idx.contains(dest):
            return "added"
        return "modified"

    def _index_update(self, event_type: str, src: str, dest: Optional[str]) -> None:
        if event_type == "deleted":
            self.index.discard(src)
        elif event_type == "renamed":
            self.index.discard(src)
            if dest:
                self.index.add(dest)
        else:
            self.index.add(src)

    def _expand_deleted_directory(self, dirpath: str) -> int:
        """Record a deleted folder as one "deleted" row per file it contained.

        The folder is gone, so the files come from the known-file index.  If
        the index is not ready or incomplete, one row for the folder itself is
        added so the deletion is never invisible.  Returns rows recorded.
        """
        if self._closed or self._is_excluded(dirpath, is_dir=True):
            return 0
        idx = self.index
        paths = idx.under(dirpath)
        batch, first = [], None
        for fp in paths[:MAX_DIR_EXPANSION]:
            entry = self._record("deleted", fp, snapshot_from=first, persist=False)
            if entry is not None:
                batch.append(entry)
                first = first or entry
        if len(paths) > MAX_DIR_EXPANSION:
            logger.warning(
                f"[watchdog] deleted folder {dirpath!r}: more than "
                f"{MAX_DIR_EXPANSION} files, remaining files not recorded "
                f"(watch_id={self.watch_id!r})")
            self._flag_queue_incomplete(f"deleted folder {dirpath!r} over the row cap")
        idx.remove_under(dirpath)
        if not paths and idx.ready.is_set() and idx.complete and idx.freshly_ready():
            # Nothing known below the folder, but the index is brand new: the
            # folder may have been deleted before the walk listed it, in which
            # case its files existed at the last backup yet are unknown here.
            # Inventing rows would be wrong, so make the next backup scan
            # everything instead.  (An empty folder costs one extra full scan.)
            self._flag_queue_incomplete(
                f"deleted folder {dirpath!r} had no known files right after the "
                f"file index was built")
        if not (idx.ready.is_set() and idx.complete):
            entry = self._record("deleted", dirpath, snapshot_from=first,
                                 persist=False, is_dir=True)
            if entry is not None:
                batch.append(entry)
        self._persist_history(batch)
        logger.info(f"[watchdog] deleted folder expanded: {dirpath!r} recorded "
                    f"{len(batch)} row(s) (watch_id={self.watch_id!r})")
        return len(batch)

    # ── exclusion filter ──────────────────────────────────────────────────────

    def _relative_parts(self, path: str) -> tuple:
        """Path components below the watch root (all components if unknown)."""
        p = Path(path)
        if self.root:
            try:
                return p.relative_to(Path(self.root)).parts
            except ValueError:
                # Windows paths are case-insensitive; retry normalised.
                try:
                    return Path(os.path.normcase(str(p))).relative_to(
                        Path(os.path.normcase(self.root))).parts
                except ValueError:
                    pass
        return p.parts

    def _is_app_owned(self, path: str, is_dir: bool = False) -> bool:
        """A folder the backup skips (see is_app_owned); never for a destination watch."""
        if is_dest_watch_id(self.watch_id):
            return False
        return is_app_owned(self._relative_parts(path), is_dir)

    def _is_watch_root(self, path: str) -> bool:
        """True if *path* is the watched folder itself (not something below it)."""
        return bool(self.root) and _index_key(path) == _index_key(self.root)

    def _is_excluded(self, path: str, is_dir: bool = False) -> bool:
        if not is_dir and is_download_temp(path):
            return True
        # The watched folder itself is never "excluded": the rules apply to what
        # is BELOW it (see _relative_parts).  Judged as a folder with no
        # components, a rule such as "logs" matched its own name and an
        # include-only rule (``!*.docx``) matched nothing, so deleting the whole
        # watched folder was dropped without a single row.
        if is_dir and self._is_watch_root(path):
            return False
        if self._is_app_owned(path, is_dir):
            return True
        # Include-only ("!pattern") rules: single-file watches add "!<name>";
        # folder watches may carry user rules such as "!*.docx".  Matching
        # follows backup_engine._is_excluded (see include_only_excluded).
        includes = include_only_patterns(self.exclude_patterns)
        if includes:
            return include_only_excluded(
                self._relative_parts(path), includes,
                top_level_literals=(bool(self.root) if self.single_file is None
                                    else bool(self.single_file)),
                is_dir=is_dir)
        if not self.exclude_patterns:
            return False
        return blacklist_excluded(Path(path).name, self._relative_parts(path),
                                  self.exclude_patterns, is_dir=is_dir)

    # ── history persistence ───────────────────────────────────────────────────

    def _persist_history(self, entries: list) -> None:
        """Append *entries* to history.json (capped at 5000) in ONE write.

        Skipped when the desktop app is running: it saves history after
        attribution (user/machine/IP enrichment) to avoid blank rows.
        """
        import watcher as _watcher
        if not entries or _watcher.config_manager is None or _watcher._defer_history_to_app:
            return
        try:
            append_history_rows(_watcher.config_manager, [{
                "type": e["type"],
                "path": e["path"],
                "dest": e["dest"],
                "timestamp": e["timestamp"],
                "size": e["size"],
                "detection_source": e["detection_source"],
                "watch_id": self.watch_id,
            } for e in entries])
        except Exception as e:
            logger.warning(f"[watcher] Failed to persist history: {e}")

    # ── folder expansion ──────────────────────────────────────────────────────

    @staticmethod
    def _walk_error_collector():
        """``(onerror, errors)`` for os.walk: *errors* collects listings that failed.

        os.walk(onerror=lambda _e: None) dropped every listing error, so the
        files below a folder that could not be listed (a network blip while a
        folder was copied in or moved) were never recorded and nothing said so.
        Vanished / unreadable folders are benign (see listing_error_is_benign).
        """
        errors: list = []

        def _onerror(err):
            if not listing_error_is_benign(err):
                errors.append(err)
        return _onerror, errors

    def _pending_keys(self) -> set:
        """Paths that the pending queue already reports as PRESENT.

        Used to skip files that produced their own event during a slow copy.
        The queue is replayed in order, so the result is the NET state: a
        "deleted" row says the path is gone and a "renamed" row's ``path`` is
        the OLD name, so counting them made a folder that was deleted and then
        put back (or a renamed file) look "already recorded": the restored file
        stayed queued as deleted.  The same holds for the DESTINATION of a
        rename that was renamed away again (A -> B -> C): B is gone, and a
        folder created at B afterwards must not have its files skipped.
        """
        import watcher as _watcher
        keys = set()
        with _watcher._lock:
            for e in _watcher._pending.get(self.watch_id, []):
                kind = e.get("type")
                path = os.path.normcase(e["path"]) if e.get("path") else None
                if kind == "deleted":
                    if path:
                        keys.discard(path)
                elif kind == "renamed":
                    if path:
                        keys.discard(path)
                    if e.get("dest"):
                        keys.add(os.path.normcase(e["dest"]))
                elif path:
                    keys.add(path)
        return keys

    def _expand_added_directory(self, dirpath: str, skip_known: bool = True) -> int:
        """Record every file under *dirpath* as "added".

        Windows reports a folder that was MOVED/dragged into a watched tree as a
        single "created" event for the folder and nothing for the files inside.
        With ``skip_known`` files that already produced their own event (a slow
        copy, where per-file events do arrive) are not recorded twice.
        """
        if self._closed or not os.path.isdir(dirpath) \
                or self._is_excluded(dirpath, is_dir=True):
            return 0
        known = self._pending_keys() if skip_known else set()
        batch, first = [], None
        _onerror, _walk_errors = self._walk_error_collector()
        for root, dirnames, filenames in os.walk(dirpath, onerror=_onerror):
            dirnames[:] = [d for d in dirnames
                           if not self._is_excluded(os.path.join(root, d), is_dir=True)]
            for name in filenames:
                if self._closed:
                    break
                fp = os.path.join(root, name)
                if os.path.normcase(fp) in known or self._is_excluded(fp):
                    continue
                if len(batch) >= MAX_DIR_EXPANSION:
                    logger.warning(
                        f"[watchdog] new folder {dirpath!r}: more than "
                        f"{MAX_DIR_EXPANSION} files, remaining files not recorded "
                        f"(watch_id={self.watch_id!r})")
                    self._flag_queue_incomplete(f"new folder {dirpath!r} over the row cap")
                    self._flag_index_incomplete(f"new folder {dirpath!r} over the row cap")
                    break
                entry = self._record("added", fp, snapshot_from=first, persist=False)
                if entry is not None:
                    batch.append(entry)
                    first = first or entry
            else:
                continue
            break
        if _walk_errors:
            self._flag_queue_incomplete(
                f"listing inside new folder {dirpath!r} failed ({_walk_errors[0]!r})")
            self._flag_index_incomplete(
                f"listing inside new folder {dirpath!r} failed")
        self._persist_history(batch)
        logger.info(f"[watchdog] new folder expanded: {dirpath!r} recorded "
                    f"{len(batch)} file(s) (watch_id={self.watch_id!r})")
        return len(batch)

    # ── core recording pipeline ───────────────────────────────────────────────

    def _record(self, event_type: str, src: str, dest: Optional[str] = None,
                snapshot_from: Optional[dict] = None, persist: bool = True,
                is_dir: bool = False):
        """Record one event.  Returns the entry, or None if it was dropped.

        ``snapshot_from``: an entry recorded moments ago for the same user
        action (bulk folder-move expansion).  Its SMB session snapshot is
        reused instead of running NetSessionEnum once per file.

        ``is_dir=True`` marks *src* as a folder (the single row recorded for a
        deleted folder whose files are unknown): the exclusion rules are then
        applied with folder semantics.  Judged as a file, an include-only rule
        such as ``!*.docx`` dropped the row, so the deletion was invisible.

        ``persist=False`` skips the history.json write; the caller must then
        call ``_persist_history(entries)`` once for the whole batch (loading and
        rewriting a 5000-row file per file made big folder moves O(n^2)).
        """
        import watcher as _watcher
        logger.debug(f"[watchdog._record] event_type={event_type!r} src={src!r} dest={dest!r} watch_id={self.watch_id!r}")
        # A stopped/restarted watch must not receive rows from an observer
        # thread that was still mid-event when stop() ran (see close()).
        if self._closed:
            return None
        if self._is_excluded(src, is_dir=is_dir):
            logger.debug(f"[watchdog._record] EXCLUDED: {src!r} — skipping")
            return None
        # Keep the known-file index current even if the event is suppressed
        # below: the file still exists (or no longer does) either way.
        self._index_update(event_type, src, dest)
        # Check suppression hook FIRST — before the (potentially slow) size stat
        # and SMB session snapshot below.  A suppressed event (e.g. the backup
        # engine's own writes to a destination folder) is dropped anyway, so
        # running up to 5 x 500 ms of NetSessionEnum retries for it only blocked
        # the single watchdog observer thread and delayed genuine events.
        if _watcher._history_persist_suppressor is not None:
            try:
                if _watcher._history_persist_suppressor(self.watch_id, event_type, src):
                    logger.debug(
                        f"[watchdog._record] SUPPRESSED by hook: "
                        f"watch_id={self.watch_id!r} type={event_type!r} path={src!r} "
                        f"— event dropped before _pending queue (see "
                        f"[_dest_event_suppressed] log above for reason)"
                    )
                    return None
            except Exception as _sup_err:
                logger.debug(
                    f"[watchdog._record] suppression hook raised {_sup_err!r} — "
                    f"treating event as NOT suppressed (watch_id={self.watch_id!r})"
                )

        entry = {
            "type":             event_type,
            "path":             src,
            "dest":             dest,
            "timestamp":        datetime.now().isoformat(),
            # A rename's source no longer exists, so stat the destination
            # (otherwise every renamed entry was recorded with size 0).
            "size":             _watcher._safe_size(dest if (event_type == "renamed" and dest) else src),
            "detection_source": "watchdog",
        }
        logger.info(f"[watchdog] Detected {event_type.upper()}: {src!r} (watch_id={self.watch_id!r})")

        # ── Snapshot active SMB sessions RIGHT NOW before the session closes ─
        # For UNC paths, NetSessionEnum must run at the instant of detection.
        # By the time _get_editor_info runs (after 2s debounce), the SMB
        # session for a deletion is already closed and NetSessionEnum finds
        # nothing. Capture it here and attach it to the entry.
        def _unc_host_quick(p: str) -> str:
            # Replace ALL backslashes in one pass so \\host\share → //host/share
            n = p.replace("\\", "/")
            # Extended-length prefixes: \\?\UNC\host\share → //?/UNC/host/share
            # (a UNC path) but \\?\C:\dir → //?/C:/dir (a LOCAL path).  Without
            # this, "?" was treated as the SMB host, so every local extended
            # path triggered pointless NetSessionEnum calls (up to 5 x 500 ms
            # of blocking retries on deletes).
            if n[:4] in ("//?/", "//./"):
                rest = n[4:]
                if rest[:4].upper() == "UNC/":
                    n = "//" + rest[4:]
                else:
                    return ""
            if n.startswith("//"):
                parts = n.lstrip("/").split("/")
                return parts[0] if parts else ""
            logger.debug(
                f"[watchdog._record] _unc_host_quick: path={p!r} → n={n!r} "
                f"(not a UNC path — no host extracted)"
            )
            return ""

        _smb_host = _unc_host_quick(src)
        logger.debug(
            f"[watchdog._record] UNC host extraction: src={src!r} → "
            f"_smb_host={_smb_host!r} event_type={event_type!r} "
            f"watch_id={self.watch_id!r}"
        )
        if snapshot_from is not None:
            if snapshot_from.get("smb_sessions_snapshot"):
                entry["smb_sessions_snapshot"] = snapshot_from["smb_sessions_snapshot"]
        elif _smb_host:
            try:
                import win32net as _w32net, socket as _sock
                # Authenticate to IPC$ with SMB credentials before NetSessionEnum.
                # Without it NetSessionEnum can fail with "access denied" and
                # return an empty list even when sessions exist.
                _smb_user = self.smb_audit_cfg.get("username", "")
                _smb_pass = self.smb_audit_cfg.get("password", "")
                _ipc_auth_ok = False
                if _smb_user and _smb_pass:
                    try:
                        import win32netcon as _w32nc
                        _USE_IPC = getattr(_w32nc, "USE_IPC", 3)
                        _use_info = {
                            "remote":     f"\\\\{_smb_host}\\IPC$",
                            "username":   _smb_user,
                            "password":   _smb_pass,
                            "domainname": "",
                            "asg_type":   _USE_IPC,
                        }
                        _w32net.NetUseAdd(None, 1, _use_info)
                        _ipc_auth_ok = True
                        logger.debug(
                            f"[watchdog._record] IPC$ auth OK for {_smb_host!r} "
                            f"user={_smb_user!r} (watch_id={self.watch_id!r})"
                        )
                    except Exception as _ipc_err:
                        logger.debug(
                            f"[watchdog._record] IPC$ auth failed for {_smb_host!r}: {_ipc_err!r} "
                            f"(may already be connected — proceeding anyway)"
                        )
                else:
                    logger.info(
                        f"[watchdog._record] No SMB credentials configured — "
                        f"NetSessionEnum on {_smb_host!r} may fail without admin credentials. "
                        f"Add SMB admin credentials in watch settings for reliable attribution. "
                        f"(watch_id={self.watch_id!r} type={event_type!r})"
                    )

                _own_host = ""
                _own_ip   = ""
                try:
                    _own_host = _sock.gethostname().lower()
                    _own_ip   = _sock.gethostbyname(_own_host)
                except Exception:
                    pass
                # BUG-FIX (attribution, same root cause as desktop_app._get_editor_info):
                # the NetFileEnum filter below used to compare the handle's USERNAME
                # against the local HOSTNAME — those never match for a real account
                # name (e.g. 'user' vs 'desktop-0edubap'), so a local handle was never
                # excluded as "own", and the resulting "remote" snapshot could get
                # matched to a coworker's session purely because both PCs happen to
                # log in under the same generic Windows username. Resolve and use the
                # actual local username for this comparison instead.
                _own_user = ""
                try:
                    import win32api as _w32api_own
                    _own_user = (_w32api_own.GetUserName() or "").lower()
                except Exception:
                    try:
                        import os as _os_own
                        _own_user = (_os_own.environ.get("USERNAME", "") or "").lower()
                    except Exception:
                        pass
                logger.info(
                    f"[watchdog._record] own identity for local/remote disambiguation: "
                    f"own_host={_own_host!r} own_ip={_own_ip!r} own_user={_own_user!r} "
                    f"(watch_id={self.watch_id!r} type={event_type!r})"
                )

                def _run_net_session_enum() -> list:
                    """Run NetSessionEnum level 10 using the probed calling convention."""
                    _nse_fn = _watcher._get_net_session_enum_fn("[watchdog._record] ")
                    if _nse_fn is None:
                        logger.info(
                            f"[watchdog._record] NetSessionEnum UNAVAILABLE — "
                            f"_get_net_session_enum_fn returned None (all 16 pywin32 calling "
                            f"conventions raised TypeError at probe time). "
                            f"NetFileEnum fallback will be attempted. "
                            f"watch_id={self.watch_id!r} type={event_type!r} host={_smb_host!r}"
                        )
                        return []
                    try:
                        return _nse_fn(_smb_host)
                    except Exception as _e:
                        logger.info(
                            f"[watchdog._record] NetSessionEnum call failed at runtime: {_e!r} "
                            f"watch_id={self.watch_id!r}"
                        )
                        return []

                def _build_snapshot(sessions: list) -> list:
                    """Filter sessions to usable (non-own, has username) entries.

                    Side-effect: populates _own_session_min_active_time with the
                    minimum active_time seen across all own-machine sessions.  A
                    short active_time (e.g. < 30s) on an own session means the local
                    machine just opened a new loopback SMB connection to its own
                    share — the hallmark of a local Explorer file-copy operation.
                    This value is stored alongside smb_sessions_snapshot so
                    _get_editor_info can use it as a local-write tiebreaker.
                    """
                    _out = []
                    _own_min_at = None   # track shortest own-session active_time
                    _own_min_it = None   # track shortest own-session idle_time
                    for _s in sessions:
                        _client = (_s.get("client_name") or "").lstrip("\\").lower()
                        _uname  = _s.get("user_name") or _s.get("username") or ""
                        try:
                            _cip = _sock.gethostbyname(_client) if _client else ""
                        except Exception:
                            _cip = _client
                        _is_own = (
                            _client == _own_host or
                            (_own_ip and _cip == _own_ip)
                        )
                        # Determine filter verdict for clear logging
                        if not _client:
                            _verdict = "SKIP_no_client"
                        elif _is_own:
                            _verdict = f"SKIP_own_machine(own_host={_own_host!r} own_ip={_own_ip!r})"
                        elif not _uname:
                            _verdict = "SKIP_no_username"
                        else:
                            _verdict = "ACCEPT"
                        logger.info(
                            f"[watchdog._record] NetSessionEnum raw session: "
                            f"client={_client!r} user={_uname!r} ip={_cip!r} "
                            f"is_own={_is_own} own_host={_own_host!r} own_ip={_own_ip!r} "
                            f"verdict={_verdict!r} "
                            f"all_keys={list(_s.keys())!r} all_vals={dict(_s)!r} "
                            f"(watch_id={self.watch_id!r} type={event_type!r})"
                        )
                        if _verdict == "ACCEPT":
                            _out.append({
                                "username":    _uname,
                                "machine":     _client,
                                "ip":          _cip,
                                "idle_time":   _s.get("idle_time"),
                                "active_time": _s.get("active_time"),
                            })
                        elif _is_own:
                            _at = _s.get("active_time")
                            _it = _s.get("idle_time")
                            if _at is not None:
                                if _own_min_at is None or _at < _own_min_at:
                                    _own_min_at = _at
                            if _it is not None:
                                if _own_min_it is None or _it < _own_min_it:
                                    _own_min_it = _it
                    if _own_min_at is not None:
                        logger.info(
                            f"[watchdog._record] own-session min active_time={_own_min_at}s "
                            f"(will be stored as 'own_min_active_time') "
                            f"(watch_id={self.watch_id!r} type={event_type!r})"
                        )
                    if _own_min_it is not None:
                        logger.info(
                            f"[watchdog._record] own-session min idle_time={_own_min_it}s "
                            f"(will be stored as 'own_min_idle_time') "
                            f"(watch_id={self.watch_id!r} type={event_type!r})"
                        )
                    if _out:
                        if _own_min_at is not None:
                            _out[0]["own_min_active_time"] = _own_min_at
                        if _own_min_it is not None:
                            _out[0]["own_min_idle_time"] = _own_min_it
                    if not _out:
                        _log_hint_once(
                            _HINT_NO_REMOTE_SESSIONS, _smb_host,
                            f"own_host={_own_host!r} own_ip={_own_ip!r} "
                            f"watch_id={self.watch_id!r} type={event_type!r}")
                    return _out

                # For deletions: retry NetSessionEnum up to 5 times over ~2.5s.
                # The SMB session may close within ~100–300ms of the delete
                # completing, but the watchdog event fires asynchronously so we
                # may catch the session if we start immediately and keep retrying.
                # 5 × 500ms gives us a 2.5s window without blocking the watcher.
                _is_deletion = event_type == "deleted"
                # Retry only for the first delete of a burst (see
                # _smb_retries_suppressed): later ones would just sleep again.
                _max_attempts = 5 if (_is_deletion
                                      and not _smb_retries_suppressed(_smb_host)) else 1
                _retry_delay  = 0.5  # seconds between retries

                _sessions_raw = []
                _snapped      = []
                _retry_aborted = False   # watch stopped while waiting
                for _attempt in range(1, _max_attempts + 1):
                    _sessions_raw = _run_net_session_enum()
                    logger.info(
                        f"[watchdog._record] NetSessionEnum attempt {_attempt}/{_max_attempts}: "
                        f"{len(_sessions_raw)} raw session(s) on {_smb_host!r} "
                        f"ipc_auth_ok={_ipc_auth_ok} "
                        f"(watch_id={self.watch_id!r} type={event_type!r})"
                    )
                    _snapped = _build_snapshot(_sessions_raw)
                    if _snapped:
                        logger.info(
                            f"[watchdog._record] NetSessionEnum attempt {_attempt}: "
                            f"found {len(_snapped)} usable session(s) — stopping retries"
                        )
                        break
                    if _attempt < _max_attempts:
                        logger.info(
                            f"[watchdog._record] NetSessionEnum attempt {_attempt}: "
                            f"no usable session yet — retrying in {_retry_delay}s "
                            f"(deletion retry: session may still be closing)"
                        )
                        # A stopped watch must not keep this thread sleeping.
                        if self.index.stop.wait(_retry_delay):
                            _retry_aborted = True
                            break
                # Only a failed DELETE lookup starts the back-off: for other event
                # types a single attempt failing says nothing about retrying.
                # An attempt cut short by stop() proves nothing about the host.
                if (_snapped or _is_deletion) and not _retry_aborted:
                    _smb_note_lookup(_smb_host, bool(_snapped))

                if _snapped:
                    entry["smb_sessions_snapshot"] = _snapped
                    # Also store in the per-path cache so unc_poll attribution
                    # can find it even when watchdog's on_change fires after unc_poll
                    # has already tried to borrow from _pending and failed.
                    import time as _snap_ts
                    _pkey = (entry.get("path") or "").lower()
                    if _pkey:
                        with _watcher._path_smb_snapshot_lock:
                            _now_ts = _snap_ts.time()
                            # Expire old entries on write: only the reader
                            # checked the TTL, so the dict grew by one entry
                            # per distinct path for the life of the process.
                            _ttl = getattr(_watcher, "_PATH_SNAP_TTL_S", 30)
                            for _k in [k for k, v in _watcher._path_smb_snapshot.items()
                                       if _now_ts - v[0] > _ttl]:
                                del _watcher._path_smb_snapshot[_k]
                            _watcher._path_smb_snapshot[_pkey] = (_now_ts, list(_snapped))
                    logger.info(
                        f"[watchdog._record] NetSessionEnum snapshot captured: {_snapped} "
                        f"(watch_id={self.watch_id!r} type={event_type!r})"
                    )
                else:
                    _raw_count = len(_sessions_raw)
                    logger.info(
                        f"[watchdog._record] NetSessionEnum: no usable session captured after "
                        f"{_max_attempts} attempt(s) — {_raw_count} raw session(s) on last attempt, "
                        f"all filtered (own-machine or no username). "
                        f"own_host={_own_host!r} own_ip={_own_ip!r} "
                        f"ipc_auth_ok={_ipc_auth_ok} "
                        f"watch_id={self.watch_id!r} type={event_type!r}"
                    )
                    if not _ipc_auth_ok:
                        logger.info(
                            f"[watchdog._record] Attribution hint: IPC$ auth was NOT established "
                            f"for {_smb_host!r}. Add SMB credentials in watch settings → "
                            f"NetSessionEnum/NetFileEnum will be able to query the session table."
                        )
                    # ── Fallback: NetFileEnum — lists open files with per-user info ──
                    # NetFileEnum (level 3) returns FILE_INFO_3: id, permissions,
                    # num_locks, pathname, username. Known pywin32 signatures:
                    #
                    #   String-server (server = PC IP string):
                    #     (server, basepath, level, resumeHandle)  — 4-arg
                    #     (server, None, level, resumeHandle)      — 4-arg, None basepath
                    #     (server, level, resumeHandle)            — 3-arg, no basepath
                    #     (server, level)                          — 2-arg
                    #     (server, basepath, username, level, resumeHandle) — 5-arg legacy
                    #
                    #   None-server (server = None → uses IPC$ connection established
                    #   above via NetUseAdd; required on some pywin32 builds where
                    #   passing a string raises "str cannot be interpreted as integer"):
                    #     (None, basepath, level, resumeHandle)
                    #     (None, None, level, resumeHandle)
                    #     (None, level, resumeHandle)
                    #     (None, level)
                    #
                    # We probe all variants, string-server first, then None-server.
                    try:
                        import win32net as _w32nfe
                        _file_entries_raw: list = []
                        _nfe_sig_used = ""
                        logger.info(
                            f"[watchdog._record] NetFileEnum fallback: probing signatures "
                            f"on {_smb_host!r} ipc_auth_ok={_ipc_auth_ok} "
                            f"(watch_id={self.watch_id!r} type={event_type!r})"
                        )
                        _nfe_variants = [
                            # ── String-server variants ──────────────────────────────
                            ("(host,'',3,0)",    lambda: _w32nfe.NetFileEnum(_smb_host, "",   3, 0)),
                            ("(host,None,3,0)",  lambda: _w32nfe.NetFileEnum(_smb_host, None, 3, 0)),
                            ("(host,3,0)",       lambda: _w32nfe.NetFileEnum(_smb_host, 3, 0)),
                            ("(host,3)",         lambda: _w32nfe.NetFileEnum(_smb_host, 3)),
                            ("(host,'','',3,0)", lambda: _w32nfe.NetFileEnum(_smb_host, "", "", 3, 0)),
                            # ── None-server variants (IPC$ connection already open) ─
                            ("(None,'',3,0)",    lambda: _w32nfe.NetFileEnum(None, "",   3, 0)),
                            ("(None,None,3,0)",  lambda: _w32nfe.NetFileEnum(None, None, 3, 0)),
                            ("(None,3,0)",       lambda: _w32nfe.NetFileEnum(None, 3, 0)),
                            ("(None,3)",         lambda: _w32nfe.NetFileEnum(None, 3)),
                            # ── No-server variants: first arg IS the level ──────────
                            # Some pywin32 builds expose no server slot at all;
                            # passing any object (str or None) as the first arg raises
                            # "X cannot be interpreted as an integer".
                            ("(3,0)",            lambda: _w32nfe.NetFileEnum(3, 0)),
                            ("(3,)",             lambda: _w32nfe.NetFileEnum(3)),
                        ]
                        for _nfe_sig, _nfe_call in _nfe_variants:
                            try:
                                _nfe_result = _nfe_call()
                                # NetFileEnum returns (data, total, resumeHandle)
                                if isinstance(_nfe_result, tuple) and len(_nfe_result) >= 1:
                                    _file_entries_raw = list(_nfe_result[0])
                                else:
                                    _file_entries_raw = list(_nfe_result)
                                _nfe_sig_used = _nfe_sig
                                logger.info(
                                    f"[watchdog._record] NetFileEnum signature {_nfe_sig!r} "
                                    f"ACCEPTED — {len(_file_entries_raw)} open file(s) "
                                    f"on {_smb_host!r} (watch_id={self.watch_id!r})"
                                )
                                break
                            except TypeError as _nfe_te:
                                logger.debug(
                                    f"[watchdog._record] NetFileEnum signature {_nfe_sig!r} "
                                    f"→ TypeError: {_nfe_te!r}"
                                )
                            except Exception as _nfe_e:
                                _nfe_e_str = str(_nfe_e)
                                _is_access_denied = (
                                    "Access is denied" in _nfe_e_str or
                                    "access denied" in _nfe_e_str.lower() or
                                    getattr(_nfe_e, "winerror", None) == 5
                                )
                                if _is_access_denied:
                                    _log_hint_once(
                                        _HINT_NETFILEENUM_DENIED, _smb_host,
                                        f"signature {_nfe_sig!r}, watch_id={self.watch_id!r}, "
                                        f"ipc_auth_ok={_ipc_auth_ok}")
                                    # Don't break — try remaining variants in case another
                                    # signature form (e.g. None-server) is accepted by this host.
                                    continue
                                else:
                                    logger.debug(
                                        f"[watchdog._record] NetFileEnum signature {_nfe_sig!r} "
                                        f"→ {type(_nfe_e).__name__}: {_nfe_e!r} — stopping probe"
                                    )
                                break  # non-TypeError, non-AccessDenied = pywin32 sig mismatch, stop

                        if not _nfe_sig_used:
                            _log_hint_once(
                                _HINT_NETFILEENUM_UNSUPPORTED, _smb_host,
                                f"watch_id={self.watch_id!r}")
                            if is_dest_watch_id(self.watch_id):
                                _log_hint_once(
                                    _HINT_DEST_WATCH_NO_ACTOR, _smb_host,
                                    f"watch_id={self.watch_id!r} "
                                    f"ipc_auth_ok={_ipc_auth_ok} "
                                    f"event_type={event_type!r}")

                        # Dump every raw entry at INFO so they always appear in logs
                        for _fe_idx, _fe in enumerate(_file_entries_raw):
                            _fe_user = (
                                _fe.get("fi3_username") or _fe.get("username") or
                                _fe.get("fi2_username") or ""
                            )
                            _fe_path = (
                                _fe.get("fi3_pathname") or _fe.get("pathname") or
                                _fe.get("fi2_pathname") or _fe.get("path") or ""
                            )
                            logger.info(
                                f"[watchdog._record] NetFileEnum entry [{_fe_idx}]: "
                                f"user={_fe_user!r} path={_fe_path!r} "
                                f"all_keys={list(_fe.keys())!r} all_vals={dict(_fe)!r}"
                            )

                        _snap_from_files: list = []
                        for _fe in _file_entries_raw:
                            _fe_user = (
                                _fe.get("fi3_username") or _fe.get("username") or
                                _fe.get("fi2_username") or ""
                            )
                            _fe_path = (
                                _fe.get("fi3_pathname") or _fe.get("pathname") or
                                _fe.get("fi2_pathname") or _fe.get("path") or ""
                            )
                            if not _fe_user:
                                continue
                            _fe_user_lower = _fe_user.lower()
                            _is_own_user = (
                                _fe_user_lower == _own_user or
                                _fe_user_lower.endswith("\\" + _own_user) or
                                _fe_user_lower == _own_host or
                                _fe_user_lower.endswith("\\" + _own_host)
                            )
                            logger.info(
                                f"[watchdog._record] NetFileEnum filter: "
                                f"user={_fe_user!r} is_own={_is_own_user} "
                                f"compared_against: own_user={_own_user!r} own_host={_own_host!r}"
                            )
                            # Only attribute to a user who has THIS file open.  Previously
                            # any other user's open file anywhere on the server matched,
                            # so an unrelated coworker could be blamed for the change.
                            _path_ok = _open_file_matches_event(_fe_path, src)
                            if not _is_own_user and not _path_ok:
                                logger.info(
                                    f"[watchdog._record] NetFileEnum: ignoring {_fe_user!r} — "
                                    f"open file {_fe_path!r} is not the changed file {src!r}"
                                )
                            if not _is_own_user and _path_ok:
                                _snap_from_files.append({
                                    "username": _fe_user,
                                    "machine":  "",   # NetFileEnum gives no client IP
                                    "ip":       "",
                                    "source":   "NetFileEnum",
                                    "filepath": _fe_path,
                                })
                        if _snap_from_files:
                            entry["smb_sessions_snapshot"] = _snap_from_files
                            logger.info(
                                f"[watchdog._record] NetFileEnum SUCCESS: "
                                f"captured {len(_snap_from_files)} session(s): "
                                f"{_snap_from_files} "
                                f"(watch_id={self.watch_id!r} type={event_type!r})"
                            )
                        else:
                            logger.info(
                                f"[watchdog._record] NetFileEnum: no usable entries after "
                                f"filtering {len(_file_entries_raw)} raw entries "
                                f"(sig={_nfe_sig_used!r} own_host={_own_host!r}). "
                                f"Attribution will rely on SMB session enumeration. "
                                f"(watch_id={self.watch_id!r} type={event_type!r})"
                            )
                    except ImportError:
                        logger.info(
                            f"[watchdog._record] NetFileEnum skipped — "
                            f"win32net not available (watch_id={self.watch_id!r})"
                        )
                    except Exception as _nfe_outer:
                        logger.info(
                            f"[watchdog._record] NetFileEnum outer error: {_nfe_outer!r} "
                            f"(watch_id={self.watch_id!r})"
                        )
            except ImportError:
                logger.info(
                    f"[watchdog._record] win32net not available (pywin32 not installed) — "
                    f"no smb_sessions_snapshot. watch_id={self.watch_id!r} type={event_type!r}"
                )
            except Exception as _e:
                logger.info(
                    f"[watchdog._record] NetSessionEnum snapshot failed: {_e!r} "
                    f"(watch_id={self.watch_id!r} type={event_type!r})"
                )

        # The SMB snapshot above can block for seconds (5 x 500 ms retries on a
        # delete); stop() may have run meanwhile and cleared this watch's
        # queue.  Re-check so the stale entry is not queued/persisted after it.
        if self._closed:
            return None

        with _watcher._lock:
            bucket = _watcher._pending.setdefault(self.watch_id, [])
            # Remove existing entry for this path if it exists.  Compare
            # case-insensitively on Windows (os.path.normcase is a no-op
            # elsewhere): the OS can report the same file with different
            # casing across events, which left duplicate pending rows.
            rows = pending_without(bucket, src, dest, event_type)
            # Keep the pending row's type truthful across the event bursts every
            # write produces.  A new file is reported as "created" and then one
            # or more "modified" events; the later row used to replace the
            # earlier one, so a file that is NEW since the last backup was
            # listed as "modified".  Keep the original "added" row (only its
            # size is refreshed).  The new entry still goes to history and
            # on_change unchanged: the app dedups those itself.
            keep = _plain_row(bucket, src, ("added",)) if event_type == "modified" else None
            if keep is not None:
                keep["size"] = entry["size"]
                rows.append(keep)
            elif event_type == "added" and _plain_row(bucket, src, ("deleted",)) is not None:
                # Deleted and re-created before the next backup: the file
                # existed at the last backup, so the queue says "modified".
                # (A copy: the entry itself stays "added" for history.)
                rows.append(dict(entry, type="modified"))
            else:
                rows.append(entry)
            _watcher._pending[self.watch_id] = rows
            # Cap memory usage.  Rows dropped here are changes the backup's
            # fast path would never see, so remember that the queue overflowed.
            if len(_watcher._pending[self.watch_id]) > MAX_PENDING_PER_WATCH:
                _watcher._pending[self.watch_id] = \
                    _watcher._pending[self.watch_id][-MAX_PENDING_PER_WATCH:]
                _watcher._pending_overflow.add(self.watch_id)


        if persist:
            self._persist_history([entry])

        if self.on_change:
            try:
                self.on_change(self.watch_id, entry)
            except Exception as _cb_err:
                # Never let a UI callback break the observer thread, but don't
                # swallow the error silently either.
                logger.warning(
                    f"[watchdog._record] on_change callback raised "
                    f"{_cb_err!r} (watch_id={self.watch_id!r} type={event_type!r})"
                )
        return entry
