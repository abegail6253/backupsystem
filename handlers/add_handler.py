"""Handler for watchdog on_created events ("added" event type).

A directory "created" event is expanded to the files inside it after a short
delay: Windows reports a folder that was moved/dragged into the watched tree as
one event for the folder and none for its files.  The delay lets a slow copy
produce its own per-file events first, which are then not recorded twice.
"""

import logging
import threading
from .base import BaseEventHandler, FileIndex, _index_key

logger = logging.getLogger(__name__)


class AddEventHandler(BaseEventHandler):
    """Handles file-creation events detected by watchdog."""

    # Seconds to wait before walking a newly created folder (0 = immediately).
    DIR_EXPAND_DELAY = 1.5

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self._timers: set = set()
        self._timers_lock = threading.Lock()
        # Folders (normalised keys) whose expansion timer is waiting or queued
        # but whose walk has not started yet.  A folder inside one of them, or
        # the same folder reported again, needs no timer of its own: the walk
        # of the pending one starts later and sees everything below it.
        self._scheduled: set = set()
        # Folder expansions run one at a time (see _safe_expand).
        self._expand_lock = threading.Lock()

    def handle(self, event) -> None:
        logger.debug(
            f"[watchdog.on_created] is_directory={event.is_directory} "
            f"src={event.src_path!r}"
        )
        if not event.is_directory:
            self._record("added", event.src_path)
            return
        if self._closed:
            return
        path = event.src_path
        # A folder the rules skip is never expanded, so do not even spawn a
        # timer (= a thread) for it.  Every created folder used to get one
        # BEFORE this check ran in _expand_added_directory: an npm install or a
        # git checkout inside an excluded folder started thousands of threads
        # at once, all of which then did nothing.
        if self._is_excluded(path, is_dir=True):
            return
        if self.DIR_EXPAND_DELAY <= 0:
            self._safe_expand(path)
            return
        key = _index_key(path)
        t = threading.Timer(self.DIR_EXPAND_DELAY, self._safe_expand, args=(path,))
        t.daemon = True
        with self._timers_lock:
            if self._closed:
                return
            if key in self._scheduled or any(
                    a in self._scheduled for a in FileIndex._ancestors(key)):
                return      # a pending expansion of this folder / a parent covers it
            # Forget timers that already fired so the set cannot grow forever.
            self._timers = {x for x in self._timers if x.is_alive()}
            self._timers.add(t)
            self._scheduled.add(key)
            # Start while holding the lock: a timer that is not started yet
            # reports is_alive() == False, so a concurrent prune above could
            # drop it and close() would then never cancel it.
            try:
                t.start()
                return
            except RuntimeError:
                # "can't start new thread" (resource exhaustion).  The error
                # used to escape into watchdog's dispatcher and kill the
                # observer; expand on this thread instead (below).
                self._timers.discard(t)
                self._scheduled.discard(key)
        logger.warning(f"[watchdog] could not start a timer thread for new folder "
                       f"{path!r}; expanding it now (watch_id={self.watch_id!r})")
        self._safe_expand(path)

    def close(self) -> None:
        """Stop the handler: cancel folder-expansion timers that have not fired.

        Without this, stopping or restarting a watch within DIR_EXPAND_DELAY of
        a folder drop let the timer fire afterwards and write rows into the
        pending queue (and history) of a watch that no longer exists.
        """
        super().close()
        with self._timers_lock:
            timers, self._timers = self._timers, set()
            self._scheduled.clear()
        for t in timers:
            t.cancel()

    def _safe_expand(self, dirpath: str) -> None:
        """Run the folder expansion without letting an error vanish.

        This runs on a threading.Timer thread, where an uncaught exception
        only prints to stderr (invisible in the packaged app) and the whole
        new folder is silently never recorded.
        """
        if self._closed:
            return
        # Copying a nested folder tree fires one "created" event per folder
        # (A, A/B, A/B/C ...), so one timer per folder fires at about the same
        # moment.  Run in parallel, each expansion took its "already recorded"
        # snapshot before the others had recorded anything, so every file below
        # a nested folder was recorded once per ancestor timer (duplicate
        # history rows and on_change callbacks).  Taking turns lets each walk
        # see the rows of the walks before it and skip those files.
        with self._expand_lock:
            # The walk starts now: folders created from here on are not
            # guaranteed to be seen by it, so they get a timer of their own.
            with self._timers_lock:
                self._scheduled.discard(_index_key(dirpath))
            if self._closed:
                return
            try:
                self._expand_added_directory(dirpath)
            except Exception:
                logger.exception(
                    f"[watchdog] failed to expand new folder {dirpath!r} "
                    f"(watch_id={self.watch_id!r})")
                # Some or all of the folder's files were never queued.
                self._flag_queue_incomplete(f"expanding new folder {dirpath!r} failed")
                # The files that were not reached are missing from the known-file
                # index too; a later delete of this folder would under-report.
                self._flag_index_incomplete(f"expanding new folder {dirpath!r} failed")
