"""Handler for watchdog on_deleted events ("deleted" event type).

Deletion events get special treatment in _record():
  - SMB NetSessionEnum is retried up to 5 times (vs 1 for other types)
    because the session may close within ~300 ms of the delete completing.
  - A directory deletion is expanded to one "deleted" row per file that was
    known to be inside it (see base.FileIndex); if that list is unavailable a
    single row for the folder itself is recorded.
"""

import logging
from .base import BaseEventHandler

logger = logging.getLogger(__name__)


class DeleteEventHandler(BaseEventHandler):
    """Handles file-deletion events detected by watchdog."""

    def handle(self, event) -> None:
        logger.debug(
            f"[watchdog.on_deleted] is_directory={event.is_directory} "
            f"src={event.src_path!r}"
        )
        if event.is_directory or self._is_known_directory(event.src_path):
            # The folder is gone and Windows sends no per-file events for it:
            # expand it from the known-file index.
            self._expand_deleted_directory(event.src_path)
        else:
            logger.info(
                f"[watchdog] DELETE event fired for: {event.src_path!r} "
                f"(is_directory={event.is_directory})"
            )
            entry = self._record("deleted", event.src_path)
            if entry is None:
                self._flag_ambiguous_drop(event.src_path)

    def _flag_ambiguous_drop(self, path: str) -> None:
        """Make the next backup scan everything after a possibly-lost folder delete.

        While the known-file index is still being built, a deleted FOLDER that
        Windows reported as a file cannot be recognised.  With an include-only
        rule (``!*.docx``) the row is then dropped as "not a .docx file", so the
        deletion would be invisible to the changed-files fast path.  We cannot
        tell a folder from a file here, and guessing would invent rows, so just
        flag the queue as incomplete: the backup then does a full scan.  Only the
        ambiguous case is flagged (excluded as a file, but not as a folder).
        """
        idx = self.index
        if idx.ready.is_set() and idx.complete:
            return
        if self._is_excluded(path) and not self._is_excluded(path, is_dir=True):
            self._flag_queue_incomplete(
                f"delete of {path!r} dropped while the file index was not ready")

    def _is_known_directory(self, path: str) -> bool:
        """True if *path* is a deleted folder that watchdog reported as a file.

        watchdog's Windows backend (ReadDirectoryChangesW) cannot tell what a
        removed entry was, so it always emits FileDeletedEvent - even for a
        folder (is_directory is False).  The path itself can no longer be
        stat'ed, so the known-file index decides: a path that is not a known
        file but has known files below it was a folder.
        """
        idx = self.index
        return not idx.contains(path) and idx.has_under(path)
