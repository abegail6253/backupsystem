"""Handler for watchdog on_moved events ("renamed" event type).

Special cases:
  * Destination matches an exclude pattern (e.g. the file is renamed to a
    temp/hidden name like file.tmp): recorded as "deleted" rather than
    "renamed" so the source file is not shown as still present under its old
    name.
  * SOURCE matches an exclude pattern but the destination does not (the
    classic atomic-save pattern: editor writes ~tmp / file.tmp, then renames
    it over the real file; also browser downloads *.crdownload -> final name).
    The real file just appeared/changed under a tracked name, so it is
    recorded as "modified" on the destination path.  Without this the change
    was dropped completely (and for single-file watches EVERY save was lost).
    Exception: browser-download temp names (*.crdownload, *.part, ...) are
    always excluded (see base.is_download_temp) and always produce a NEW file,
    so finishing a download is recorded as "added".
  * DIRECTORY moves: Windows reports one event for the folder and none for the
    files inside it, so the destination tree is walked and each file is
    recorded individually (capped at MAX_DIR_EXPANSION).  watchdog itself
    follows a recursive folder move with one synthetic moved event per item
    below it; those items are "claimed" by the walk so they are not recorded a
    second time (and nested folders are not walked again).
  * A folder move whose destination is already gone when the event is handled
    (renamed again, moved out of the tree, deleted) has no tree to walk: the
    files the index knew under the OLD name are recorded as "deleted".
"""

import logging
import os
import threading
import time
from typing import Optional
from .base import BaseEventHandler, MAX_DIR_EXPANSION, _index_key, is_download_temp

logger = logging.getLogger(__name__)


# Seconds a path stays claimed by a folder-move walk.  watchdog sleeps about a
# second before it generates the per-item events, so allow plenty of margin.
_CLAIM_TTL = 60.0


class RenameEventHandler(BaseEventHandler):
    """Handles file-rename/move events detected by watchdog."""

    def __init__(self, *args, **kwargs):
        super().__init__(*args, **kwargs)
        # normalised old path -> (time.monotonic(), normalised new path or None)
        self._claimed: dict = {}
        self._claimed_lock = threading.Lock()

    def _claim(self, items) -> None:
        """Remember old paths already recorded by a folder-move walk.

        Each item is either an ``(old_path, new_path)`` pair or a bare old path.
        The new path is what lets ``_take_claim`` tell watchdog's own per-item
        event for this move apart from a LATER, genuine move of something that
        was re-created at the same old path.
        """
        now = time.monotonic()
        with self._claimed_lock:
            # Expire on write so the table cannot grow for the life of the watch.
            for k in [k for k, (t, _d) in self._claimed.items() if now - t > _CLAIM_TTL]:
                del self._claimed[k]
            for it in items:
                if isinstance(it, (tuple, list)):
                    old, new = it[0], (it[1] if len(it) > 1 else None)
                else:
                    old, new = it, None
                self._claimed[_index_key(old)] = (now, _index_key(new) if new else None)

    def _take_claim(self, path: str, dest: Optional[str] = None) -> bool:
        """True (once) if the event ``path`` -> ``dest`` was already recorded by a
        folder-move walk.

        The claim is keyed by the OLD path and lives for _CLAIM_TTL seconds.
        Matching the old path alone swallowed a real event: after ``A`` was
        moved to ``B``, anything re-created under ``A`` and then renamed/moved
        within the TTL had the same old path as a claimed item and was dropped
        as a "duplicate" - the change never reached the pending queue.  So when
        the claim knows where the item went, the event's destination must be
        that same place; a move to anywhere else is a new event and is left
        alone (the claim stays for the event it really belongs to).
        """
        if not path:
            return False
        key = _index_key(path)
        with self._claimed_lock:
            entry = self._claimed.get(key)
            if entry is None:
                return False
            t, claimed_dest = entry
            if time.monotonic() - t > _CLAIM_TTL:
                del self._claimed[key]
                return False
            if dest and claimed_dest and _index_key(dest) != claimed_dest:
                return False
            del self._claimed[key]
        return True

    @staticmethod
    def _is_download_temp(path: str) -> bool:
        return is_download_temp(path)

    def _forget_old_folder(self, src: str, dest: str) -> None:
        """Drop index entries still listed under the OLD folder name.

        Skipped when the old and new names are the same path to the index (a
        case-only rename such as Docs -> docs on Windows): the entries below
        the "old" name are then the freshly re-added ones, and removing them
        left the index empty, so a later delete of that folder was
        under-reported.
        """
        if _index_key(src) == _index_key(dest):
            return
        self.index.remove_under(src)

    def _record_unseen_old_files(self, src: str, dest: str, batch: list, first):
        """Record as "deleted" the files the index still lists under the OLD name.

        After a complete folder-move walk every file that was seen at the
        destination has been re-keyed (``_record`` drops its old path from the
        index).  What is left under the old name was NOT seen there: it
        vanished while the walk ran (the moved folder was deleted or emptied
        right away), or it sits in a sub-folder / matches a rule that excludes
        it only at the new location.  The old path no longer exists either
        way, but nothing reported it - the delete events that follow carry the
        NEW name - so the backup kept the file.  Returns the updated ``first``.
        """
        if _index_key(src) == _index_key(dest):
            return first            # case-only rename: these ARE the new entries
        leftovers = self.index.under(src)
        if len(leftovers) > MAX_DIR_EXPANSION:
            self._flag_queue_incomplete(
                f"folder move {src!r}: too many leftover files to record as deleted")
        for old in leftovers[:MAX_DIR_EXPANSION]:
            entry = self._record("deleted", old, snapshot_from=first, persist=False)
            if entry is not None:
                batch.append(entry)
                first = first or entry
        return first

    def _handle_directory_move(self, event) -> None:
        src = event.src_path
        dest = getattr(event, "dest_path", None)
        if not dest:
            return
        if self._take_claim(src, dest):
            return      # sub-folder of a move whose walk already covered it
        if not os.path.isdir(dest):
            # The folder was renamed again, moved out of the watched tree or
            # deleted before this event was handled, so there is nothing to
            # walk.  Returning silently lost the change completely: the files
            # under the OLD name were never reported as gone (the later event
            # only knows the intermediate name) and the incremental backup
            # kept them.  The old name no longer exists in any of these
            # cases, so report what the index knew below it as deleted.
            self._expand_deleted_directory(src)
            return
        src_excl = self._is_excluded(src, is_dir=True)
        dest_excl = self._is_excluded(dest, is_dir=True)
        if src_excl and dest_excl:
            return
        if dest_excl:
            etype = "deleted"      # moved into an excluded folder: gone from view
        elif src_excl:
            etype = "added"        # temp folder renamed to a tracked name
        else:
            etype = "renamed"

        count = 0
        first = None
        batch = []
        claims = []
        _onerror, _walk_errors = self._walk_error_collector()
        for root, dirnames, filenames in os.walk(dest, onerror=_onerror):
            dirnames[:] = [d for d in dirnames
                           if etype == "deleted" or not self._is_excluded(os.path.join(root, d), is_dir=True)]
            rel_root = os.path.relpath(root, dest)
            claims.extend((os.path.join(src, rel_root, d), os.path.join(root, d))
                          for d in dirnames)
            for name in filenames:
                if count >= MAX_DIR_EXPANSION:
                    logger.warning(
                        f"[watchdog] folder move {src!r} -> {dest!r}: more than "
                        f"{MAX_DIR_EXPANSION} files, remaining files not recorded "
                        f"(watch_id={self.watch_id!r})"
                    )
                    self._claim(claims)
                    self._flag_queue_incomplete(
                        f"folder move {src!r} -> {dest!r} over the row cap")
                    self._flag_index_incomplete(
                        f"folder move {src!r} -> {dest!r} over the row cap")
                    # Files of the moved folder that were not recorded keep their
                    # OLD path in the known-file index; drop them so a later
                    # delete of the folder does not report stale paths.
                    self._forget_old_folder(src, dest)
                    self._persist_history(batch)
                    return
                new = os.path.join(root, name)
                old = os.path.normpath(os.path.join(src, rel_root, name))
                claims.append((old, new))
                if etype == "renamed":
                    if self._is_excluded(new):
                        # Renamed out of scope (e.g. into a folder matching an
                        # exclude pattern): it is gone from the tracked view.
                        # Record "deleted" so the index/pending drop the old path.
                        if self._is_excluded(old):
                            continue
                        entry = self._record("deleted", old, snapshot_from=first, persist=False)
                    elif self._is_excluded(old):
                        # The reverse: the file was out of scope under its old
                        # path (e.g. matched "cache/*.dat") but is tracked under
                        # the new one.  _record would drop a "renamed" row for
                        # an excluded source, so the file was lost; it is new
                        # to the tracked view, exactly like the file-level
                        # "rename from excluded name" case in handle().
                        entry = self._record("added", new, snapshot_from=first, persist=False)
                    else:
                        entry = self._record("renamed", old, new, snapshot_from=first, persist=False)
                elif etype == "added":
                    if self._is_excluded(new):
                        continue
                    entry = self._record("added", new, snapshot_from=first, persist=False)
                else:
                    entry = self._record("deleted", old, snapshot_from=first, persist=False)
                if entry is not None:
                    batch.append(entry)
                    count += 1
                    first = first or entry
        self._claim(claims)
        if _walk_errors:
            # A sub-folder of the moved tree could not be listed: its files were
            # neither recorded as moved nor seen, so the queue is incomplete.
            self._flag_queue_incomplete(
                f"folder move {src!r} -> {dest!r}: listing failed ({_walk_errors[0]!r})")
            self._flag_index_incomplete(
                f"folder move {src!r} -> {dest!r}: listing failed")
        # Leftover entries under the old folder name (files that were excluded
        # at the destination or vanished during the walk): report them, then
        # drop whatever is still listed - it is stale now.
        first = self._record_unseen_old_files(src, dest, batch, first)
        self._forget_old_folder(src, dest)
        self._persist_history(batch)
        logger.info(
            f"[watchdog] folder move expanded: {src!r} -> {dest!r} "
            f"recorded {count} file(s) as {etype!r} (watch_id={self.watch_id!r})"
        )

    def handle(self, event) -> None:
        logger.info(
            f"[watchdog] on_moved: is_directory={event.is_directory} "
            f"src={event.src_path!r} "
            f"dest={getattr(event, 'dest_path', None)!r} "
            f"(watch_id={self.watch_id!r})"
        )
        if event.is_directory:
            self._handle_directory_move(event)
            return
        if not event.is_directory:
            dest = getattr(event, "dest_path", None)
            # Per-file event watchdog generated for a folder move that
            # _handle_directory_move has already recorded.
            if self._take_claim(event.src_path, dest):
                return
            # Renamed FROM an excluded temp name TO a tracked name → the
            # destination file was (re)written; record it under its new path.
            if dest and self._is_excluded(event.src_path) and not self._is_excluded(dest):
                kind = self._kind_for_arrival_from_excluded(event.src_path, dest)
                logger.info(
                    f"[watchdog] RENAME FROM EXCLUDED: recording as {kind}: "
                    f"{dest!r} (was {event.src_path!r})"
                )
                self._record(kind, dest)
                return
            # If renamed INTO an excluded pattern (e.g. file.tmp), record as deleted
            if dest and self._is_excluded(dest):
                logger.info(
                    f"[watchdog] RENAME→EXCLUDED: recording as deleted: "
                    f"{event.src_path!r}"
                )
                self._record("deleted", event.src_path)
            else:
                self._record("renamed", event.src_path, dest)
