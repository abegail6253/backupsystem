# Changelog

All notable changes to BackupSys are documented here.
Format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/).

---

## [Unreleased]

### Fixed - scan timeout hid files on POSIX; a cancel was logged as a skipped file (2026-12-10, second review)
- **A timed-out source scan could make files look deleted on non-Windows systems** (`backup_engine.build_snapshot`, SIGALRM branch). The alarm raised `TimeoutError`, an `OSError`, so the scan's own "unreadable folder" handlers swallowed it: the folder being listed was skipped, the scan went on with no timeout left, and the next diff reported everything in that folder as deleted. The branch also ignored `partial_ok`, returning `{}` where the Windows branch raises. It now uses a private `BaseException` subclass, raises `ScanStalledError` for `partial_ok=False` (backups) and returns the files found so far for `partial_ok=True`, like Windows.
- **Cancelling during a copy was recorded as a failed file and the run continued** (`backup_engine._run_backup_impl`, per-file `try`). `InterruptedError` is an `OSError`, and the handler only listed `(PermissionError, OSError)`. It is now re-raised first.
- Tests: `tests/test_review_2026_12_10_b.py` (includes an AST guard against `except OSError` placed before a cancel in any `try` that raises it).

### Fixed - single-file incremental re-copy, Drive upload with encrypt+compress, damaged manifest, bad throttle schedule (2026-12-04)
- **A single-file source was copied on every incremental run.** `build_snapshot` never reused the previous entry for a file source (the directory scan does), so the fresh `hash=""` differed from the stored real hash and `diff_snapshots` reported "modified"; the single-file copy branch also ignored an empty change list. Unchanged single files are now skipped.
- **Google Drive upload sent nothing for encrypted + compressed backups.** The allow-list added `.gz` to every name, but encryption wins over compression in the copy phase and writes the plain name. The suffix is now added only when files were really gzipped.
- **One damaged `MANIFEST.json` (`null` / `[]`) broke the whole backup listing** (`BackupIndex.get` raised `TypeError`). Non-object manifests are now skipped.
- **A malformed bandwidth-schedule entry (`max_mbps: null`, bad `HH:MM`) aborted the backup mid-copy** (`BackupThrottler` runs per chunk). Bad entries are now ignored.
- Tests: `tests/test_review_2026_12_04.py`.

### Fixed - crash dialog showed "Log: None"; "already running" dialog ignored the language (2026-11-25)
- **`desktop_app._setup_logging()` returned nothing and was not idempotent.** `_excepthook` calls it to show the log location, so the crash dialog printed `Log: None`, and each call added another file + console handler to the root logger (every later line was logged twice). It now returns the log file path and adds its handlers only once.
- **The "Backup System is already running" dialog was always Japanese.** `main()` showed it before `set_language()` ran. The saved language is now applied before the single-instance guard.
- Tests: `tests/test_main_startup_2026_11_25.py`.

### Fixed - file index stayed "complete" after a skipped folder expansion (2026-11-25)
- **A folder delete could under-report files after a big folder copy / move** (`handlers/base.py`, `handlers/rename_handler.py`). When a copied or moved folder held more than `MAX_DIR_EXPANSION` files, or a sub-folder could not be listed, the expansion flagged the pending QUEUE incomplete (the next backup scans everything) but left the known-file INDEX `complete`. The files it skipped were never added to the index, and the queue flag is cleared by that next backup. Deleting the folder afterwards produced "deleted" rows for the few known files only, and the incremental backup kept the rest. `_build_index` already marks the index incomplete for its own cap and listing errors; `_expand_added_directory` and `_handle_directory_move` now do the same through the new `BaseEventHandler._flag_index_incomplete`, so such a delete is also recorded as one row for the folder itself.
- Found by replaying the randomised watcher simulation with a tiny row cap (8 of 600 runs ended with an index that differed from the disk while still claiming to be complete; 0 of 1,000 after the fix). The cap paths were the only lines of the expansion code the suite never executed.
- Tests: `tests/test_index_incomplete_after_expansion_2026_11_25.py`.

### Fixed - deletions beyond the 500th were never recorded (2026-11-24)
- **`backup_engine.diff_snapshots` stopped after 500 deleted files.** `run_backup` saves the new snapshot as the baseline right after the diff, so the remaining deletions were reported by no run, ever: no delete marker, no manifest/history row, and a restore chain brought those files back (700 files removed -> 500 recorded, 200 lost; reproduced with `run_backup`). The cap only existed to save time, but walking the old snapshot is cheap and the result is not discarded. `max_deletes` now defaults to `None` (no cap); an explicit value is still honoured. Regression tests: `tests/test_diff_snapshots_unlimited_deletes.py`.

### Fixed - CLI tests failed depending on run order (2026-11-19)
- **`tests/test_backupsys_cli.py` leaked a `side_effect` between tests.** The autouse fixtures called `reset_mock()`, which keeps `side_effect` and `return_value`. `TestCmdKeygen.test_runtime_error_returns_one` sets `side_effect=RuntimeError` on the shared `backup_engine` mock, so every later test using `generate_encryption_key` got `rc == 1` / "no crypto lib" whenever the order changed (`test_prints_generated_key`, `test_returns_zero_on_success`). The default file order hid it because the one test that ran afterwards does not check the result; the weekly `pytest-randomly` CI job (and any developer running with `-p randomly`) hit it. Both fixtures now call `reset_mock(return_value=True, side_effect=True)`.
- Checked, no defect found: `handlers/*` (3,000 extra random file-operation sequences with Windows-style events, plus the in-repo simulation / exclusion-parity fuzzers at 400 runs x 3 seeds), `i18n.py` and `translations/ja.json` (placeholders, duplicate keys, newlines, tags, `tr()` calls with non-literal arguments), `ruff` and the repo-hygiene check.

### Fixed - failed folder listings were ignored silently (2026-11-19)
- **A folder delete could under-report files after a transient listing error** (`handlers/base.py`, `_build_index`). When a sub-folder of the watch could not be listed (a network or I/O error on a share), the walk skipped it but the file index stayed `complete`, so a later delete of the parent folder produced no rows for the files below the hole and the incremental backup kept them. A listing that fails for any reason other than "gone" or "not allowed" (`listing_error_is_benign`) - and any failure to list the watch root itself - now marks the index incomplete, so such a delete is also recorded as one folder row.
- **Folder copy / move expansions ignored listing errors too** (`handlers/base._expand_added_directory`, `handlers/rename_handler._handle_directory_move`). `os.walk(onerror=lambda _e: None)` dropped the error, so the files below an unlistable sub-folder were never queued and nothing said so. Those walks now collect non-benign errors and flag the queue incomplete (`_flag_queue_incomplete`), so the next backup does a full scan. Vanished and permission-denied folders are still ignored (the backup cannot read them either).
- Found with a probe that made `os.scandir` fail for one sub-folder; the randomised filesystem simulation (create / modify / delete / rename / copy, stale events, include-only, path rules, single-file, destination and app-owned names) found no other missing change.
- Tests: `tests/test_listing_errors_2026_11_19.py`.

### Fixed - files of a folder created at a vacated rename destination were skipped (2026-11-19)
- **`_pending_keys` counted the destination of EVERY queued rename as present** (`handlers/base.py`). After `A -> B -> C`, `B` is gone, yet a folder created at `B` afterwards had its files skipped as "already recorded": they got no history row and never reached the known-file index, so a later delete of that folder under-reported them (the backup itself still picked the file up, because the engine re-stats the rename's old path). The queue is now replayed in order, so the result is the net state: a rename drops its old name and adds its new one, a delete drops the path.
- Tests: `tests/test_pending_keys_net_state_2026_11_19.py`.

### Added - end-to-end randomised simulation (2026-11-19)
- `tests/test_watcher_engine_simulation_2026_11_19.py` replays random file operations (create / modify / delete / rename / copy of files and folders, with the events Windows delivers and with stale events) through the real handlers and checks, for source, destination, single-file, include-only, path-rule and app-owned-name configurations: (1) no tracked change is missing from the pending queue, (2) the known-file index equals the disk, (3) `backup_engine.build_snapshot`'s changed-files fast path, fed the paths `desktop_app` derives from the queue, equals a full scan, and (4) over several rounds of the real `run_backup`, layering the backup folders reproduces every tracked source file byte for byte.
- Size and seed: `BACKUPSYS_SIM_N` (default 60 runs per mode), `BACKUPSYS_E2E_N` (default 20), `BACKUPSYS_SIM_SEED` (default 1). A failure prints the seed, the events and the queue rows.
- Known, accepted gaps the simulation works around (documented in the test): a FILE literally named `.backupsys_meta` is skipped by the watcher but not by the engine; the engine excludes a stale backup-output folder by bare name at any depth while the watcher skips it at the top level only.

### Fixed - folder-move claim swallowed a later real event (2026-11-18, fifth review)
- **A change could be lost after a folder move** (`handlers/rename_handler.py`). A folder-move walk "claims" the OLD path of every item it recorded so watchdog's own per-item moved events are not recorded twice. The claim matched on the old path alone and lasted 60 s, so if something was re-created at an old path and then renamed/moved within that minute, the real event was dropped as a duplicate and the incremental backup missed it. Claims now remember where the item went and only swallow an event whose destination matches. (Not based on watchdog's `is_synthetic`, which does not exist in the pinned `watchdog<5.0`.)
- **A folder deleted before the background index walk listed it could be missed** (`handlers/base.py`). Its files existed at the last backup but were unknown to the index, so the delete expanded to no rows. Rows are not invented; instead, a folder delete with no known files within 60 s of the index becoming ready (`_INDEX_FRESH_S`) flags the queue so the next backup scans everything (`FileIndex.ready_at` / `freshly_ready()`). An empty folder deleted in that window costs one extra full scan; later deletes behave as before. Tests: `tests/test_fresh_index_folder_delete_2026_11_18.py`.
- Found with a randomised filesystem simulation (real ops, Windows-style events, no change may go missing from the pending queue).
- Tests: `tests/test_handlers_claim_scope_2026_11_18.py`.

### Fixed - webhook URL whitespace, upload to a folder path (2026-11-18, fourth review)
- **A webhook URL with leading/trailing whitespace failed with "unknown url type"** (`notification_utils.send_webhook_notification`). The emptiness check stripped, the request did not. The URL is now stripped before use.
- **Uploading a file whose `filename` resolves to the backup folder itself (`.`, `sub/..`) returned 500** (`backupsys_api.backup_upload`). The save was attempted onto a directory. It is now rejected with 400 like other invalid paths.
- Tests: `tests/test_review_2026_11_18_c.py`, `TestBackupUpload` in `tests/test_backupsys_api.py`.

### Added - guards against silently emptied files, exclusion fuzz test, desktop CI (2026-11-18, third review)
- **An empty source file can no longer ship unnoticed.** `scripts/check_repo_hygiene.py` fails on any 0-byte / whitespace-only `.py` (except `__init__.py`) and on any `tests/test_*.py` that defines no tests. It runs in the CI lint job, in `scripts/create_release_zip.py` before the build, and on the finished zip (which is deleted if it holds an empty module). The empty `tests/test_backup_engine.py` was removed; its content could not be recovered.
- **`tests/test_exclusion_fuzz.py`**: random rules and paths; the watcher (`handlers/base.py`) and `backup_engine._is_excluded` must agree on every file, and a folder the watcher prunes must hold only files the engine excludes. Replaces patching each disagreement separately. `BACKUPSYS_FUZZ_N` / `BACKUPSYS_FUZZ_SEED` scale and reproduce it.
- **`tests/test_engine_helpers.py`**: tests for engine functions at 0% coverage (`safe_path`, `get_backup_by_id`, `browse_backup_contents`, `preview_cleanup`, `get_watch_stats`, `export_backup_zip`, `BackupThrottler`, `_derive_aes_key` incl. pinned HKDF test vectors).
- **CI:** new `desktop` job (Windows, real PyQt6, `QT_QPA_PLATFORM=offscreen`) runs the whole suite in ONE pytest process; new weekly / manual `random-order` job runs it with `pytest-randomly`.

### Fixed - test aborted the whole pytest process when real PyQt6 is installed (2026-11-18)
- `tests/test_rotate_desktop_flow_2026_10_29.py` patched only `PyQt6.QtWidgets`, but `desktop_app` uses its own module-level `QDialog` etc. With real PyQt6 it built a real widget without a `QApplication` and Qt aborted the interpreter. The test now patches the names on `desktop_app`.

### Fixed - include-rule whitespace parity, test hygiene (2026-11-18, second review)
- **A padded include-only rule (`!*.docx `) was reported by the watcher but never backed up** (`backup_engine._is_excluded`). The watcher strips whitespace around every rule; the engine did not, so the pattern never matched. The engine now strips too.
- **`desktop_app._on_file_change_inner` could die on a partly initialised MainWindow.** It probed lazily created attributes with `hasattr`/`getattr`; PyQt6 raises `RuntimeError` there, not `AttributeError`. It now checks `self.__dict__`. Six `TestDestWatcherSpuriousModifiedSuppression` tests failed depending on test order.
- **`test_tick_survives_deleted_worker_wrapper` wrote `config.json` into the project folder** (it patched a non-existent `load_config`, so the real `config_manager.load()` ran). It now mocks `integrity_scheduler.config_manager`.
- Known: `tests/test_backup_engine.py` is empty in the 1.1.11 source zip and collects no tests. (Removed below; see the next entry.)
- Tests: `tests/test_review_2026_11_18_b.py`.

### Fixed - exclusion-rule parity and junk entries in exclude_patterns (2026-11-18)
- **An include-only rule that is a plain file name with glob characters was reported but never backed up** (`backup_engine._is_excluded`). `!report[1].xlsx` matched literally in the watcher (`handlers.base.include_only_excluded`) but as a character class in the engine, so the change was queued and the file skipped. A rule equal to the file name now matches in the engine too.
- **A `null` in `exclude_patterns` excluded every file named "None"** (`backup_engine.normalize_exclude_patterns`). null/bool/list/dict entries are now ignored; numbers keep their meaning.
- **Bare `except:` in the bandwidth-rule row builder** (`desktop_app._add_bw_rule_with_data`) no longer swallows KeyboardInterrupt/SystemExit.
- Tests: `tests/test_bugfix_review_2026_11_18.py`.

### Fixed - a folder matched only by a wildcard over the whole path hid its files from the watcher (2026-11-18)
- **`handlers/base.blacklist_excluded` pruned folders the backup still scans.** The engine judges each file by its own relative path, so a slash-less rule such as `x*d` (where `*` also matches `/`) excludes the file `x/d` but not `x/d/f1.txt`. The watcher treated the *folder* `x/d` as excluded, so changes below it were never reported, never indexed, and a deleted folder was never expanded. The whole-path match now applies to folders only for path-style rules (with a separator), which the engine also matches against ancestor folders.
- Found by a randomized test that replays random file operations as Windows-style events and checks the known-file index and the pending queue against the real folder.
- Tests: `tests/test_folder_rule_parity_2026_11_18.py`.

### Fixed - review of the watcher handlers, tests and release zip (2026-11-17)
- **A full-scan backup still running when a watch was stopped/restarted re-validated the gap** (`watcher.WatcherManager.stop`). `stop()` forgets the last successful full scan so the next backup scans everything, but it left the running backup's full-scan token in place; `commit_backup()` then recorded a fresh "last full scan" and the changes made while nobody watched were never caught by the safety net. `stop()` now also drops that watch's tokens.
- **An SMB lookup cut short by `stop()` started the retry back-off** (`handlers/base._record`). The pause between NetSessionEnum retries ends when the watch is stopped, but the aborted (unfinished) lookup was still counted as "no session found on this host", which suppressed the retries of the deletes that follow on that host for 10 s. An aborted lookup is no longer recorded. Also removed an unused `import time as _time_snap`.
- **Stale / fragile tests repaired so the suite is green again:** `test_handlers_behaviour` expected a deleted folder to be ignored (it is expanded per file, or recorded as one folder row if the index is unusable - both are now tested, without racing the background index build); `test_review_2026_10_28_b` faked `kernel32` with bound methods, which reject the `.restype` / `.argtypes` the notify thread sets; `test_review_2026_10_29` still looked for a `NamedTemporaryFile` in the backup folder although the staged copy is now `<name>.rotate-stage`; `test_sacl_and_labels` failed when another test module had replaced PyQt6 with mocks (it now skips).
- **Removed `tests/test_otp_atomic_2026_10_28.py`.** It tests the `/otp/*` endpoints and `otp_state` table removed on 2026-10-29 (see below) and failed all six tests; the "include every `tests/test_*.py`" release-zip rule had put it back into the zip.
- Tests: `tests/test_stop_full_scan_token_2026_11_17.py`, `tests/test_smb_retry_backoff_2026_11_17.py`.

### Fixed - deleting many files on a share stalled the watcher (2026-11-17)
- **Every deleted file on a network share could block the watchdog thread for 2 s** (`handlers/base._record`). A delete looks up the SMB session up to 5 times, 0.5 s apart, because the session may be closing. When no usable session exists (all sessions are this PC's own, or the credentials cannot enumerate sessions) that was repeated for EACH file, so deleting 1000 files kept the single dispatcher thread busy for about 30 minutes and every other event of the watch queued up behind it. After one failed full sequence, the deletes that follow on the same host (within 10 s) look up once instead; a found session resets this at once. The retry pause also ends as soon as the watch is stopped.
- **The release zip no longer drifts from `tests/`** (`scripts/create_release_zip.py`). Test files were a hand-kept list, so `tests/test_full_scan_safety_net.py` (run by CI) and `tests/test_index_tombstones_2026_11_13.py` were missing from the shipped zip. Every `tests/test_*.py` is now included.
- Tests: `tests/test_smb_retry_backoff_2026_11_17.py`.

### Fixed - a change the real-time watcher never reported was never backed up (2026-11-17)
- **The changed-files fast path trusted the watcher's pending queue forever.** Auto backups only looked at the files the watcher reported; a change it never reported (a dropped SMB notification, an event lost while a watch was stopped or restarting) was skipped until someone ran a manual backup or the queue overflowed. `WatcherManager` now tracks the last *successful* full scan per watch (`full_scan_due`, `note_scan_mode`, `commit_backup`); `desktop_app._backup_single` scans the whole source when that is older than `full_scan_interval_hours` (default 24, `0` = off), and always once after an app start or a watch stop/restart. A failed or cancelled run never counts. Only the scan is complete - unchanged files are not copied again (unlike `force_full_interval_days`).
- Tests: `tests/test_full_scan_safety_net.py`, `tests/test_desktop_app.py::TestPeriodicFullScanDispatch`.

### Changed - lint gate and cleanups (2026-11-17)
- **CI now runs `ruff`** (`lint` job; rules in `pyproject.toml`, limited to bug-finding checks: undefined names, redefinitions, syntax errors). Removed the redundant re-imports it flagged in `desktop_app.py`, a shadowed stub in `tests/test_integrity_scheduler.py`, and replaced the `_routine = None` / conditional `def _routine` pattern in `backup_engine` with a plain conditional assignment (no behaviour change).
- **The Windows CI job also runs the watcher / handler tests against the newest `watchdog`** (the main run still pins `<5`, while `pyproject.toml` lets users install newer releases).

### Fixed - a file deleted while the file index was being built could be reported twice (2026-11-13)
- **The background index walk could re-add a file that a delete/rename event had already removed** (`handlers/base.FileIndex`). A later delete of the parent folder then recorded that file as deleted a second time (duplicate history row and `on_change` call). While the build runs, removals are now remembered and the walk skips them (`add_from_walk`); the memory is dropped when the build ends (`mark_ready`). Files re-created by an event are still tracked.
- **`i18n.tr()` returned a broken translation with a raw `{placeholder}`** when the translation's placeholder was wrong AND the caller's arguments did not fit the English source either. It now returns the English source.
- Tests: `tests/test_index_tombstones_2026_11_13.py`, `tests/test_i18n.py`.

### Changed - logs are kept much longer so a late problem report still has its history (2026-11-09)
- **The log keeps 60 files of 5 MB (was 10)** (`desktop_app.LOG_KEEP_FILES`; at most 300 MB). With per-folder scan lines at DEBUG, normal use writes little, so this should cover weeks to months. Nothing is created or sent automatically; the logs simply stay in the `logs` folder (`%BACKUPSYS_DATA_DIR%\logs`).
- **Diagnostic bundle:** `log_extract.txt` now covers EVERY kept log file (read line by line, oldest first); `full_logs/` holds the newest 10 files so the zip stays small enough to e-mail, plus `_LOG_FOLDER.txt` naming the folder where the older files stay.

### Fixed - a timed-out scan was used as if complete; scan errors were English-only (2026-11-09)
- **A backup scan that ran into the 2-hour limit on a network path returned the files found so far as the full snapshot** (`backup_engine.build_snapshot`, Windows thread-timeout branch). Every file not reached yet then looked deleted/new. Backups now call it with `partial_ok=False`: the run fails with a clear message instead. Poll scans in `watcher.py` keep the old behaviour.
- **The "connection to the share seems to be lost" / "scan took too long" run errors are now translated** (`tr()` in `backup_engine`, entries added to `ja.json`), so the Japanese UI no longer shows them in English.
- Tests: `tests/test_scan_stall_2026_11_09.py` (new case, Windows only).

### Fixed - backup could sit on "Scanning" / "Checking destination" for days when the SMB link died (2026-11-09)
- **A folder listing stuck on a dead SMB connection was waited for forever** (`backup_engine._walk_tree`). Only Cancel could end it, so a run on the 58 657-file share stayed on "Scanning 58657 files" for 3+ days. A listing that gives no answer for `NET_LIST_STALL_SEC` (15 min) now fails the run with a clear message (`ScanStalledError`: "the network connection to the share seems to be lost"); auto-retry can then try again. Applies to the source scan and the destination listing. It is deliberately not an `OSError`: those mean "unreadable folder" and are skipped, which for a source scan would make the files below look deleted. Cancel still works at any time; a slow listing that does answer is never treated as a stall.
- **Version bumped to 1.1.11.** The 2026-11-05..11-09 scan fixes below had shipped under the same number as the build that froze (1.1.10), so a machine still running the old build could not be told apart from the fixed one. Check the title bar: it must say `v1.1.11`.
- Tests: `tests/test_scan_stall_2026_11_09.py` (added to the release zip list).

### Fixed - scanning a big SMB share was one folder at a time, and looked frozen (2026-11-09)
- **The source scan and the destination listing read ONE folder per network request, one after the other** (`backup_engine.build_snapshot`, `_index_dest_tree`). Over SMB that is bound by round-trip latency, not bandwidth: on the 58 657-file / ~5 000-folder share the two listings alone took minutes (simulated at 5 ms per request: 28 s each, one folder at a time). On a network (UNC) path up to 8 folders are now listed at the same time (`NET_LIST_WORKERS`, `_walk_tree`): 3.5 s for the same tree. Only `os.scandir()` runs on the helper threads; every decision about the entries (exclusions, symlinks, `scan_cb`, counters) still runs on the scan thread, so nothing in the app needed locking. Local paths are unchanged (one folder at a time).
- **A listing stuck on a dead SMB connection can no longer hang Cancel**: the walk waits in 1-second slices and checks Cancel in between. The helper threads are daemons, so a stuck call cannot keep the app from exiting.
- **Long scans now leave a heartbeat in the log** (`[snapshot] still scanning '<path>' - N file(s) in M folder(s) after Ts`, and the existing `[sync] ... still indexing` line) every 30 s, so a slow scan can be told apart from a hang. Before this the log showed nothing between "starting" and "finished".
- Walk order is now breadth-first (was depth-first); nothing depends on it (snapshot and index are dicts).
- Tests: `tests/test_parallel_listing_2026_11_09.py` (added to the release zip list).

### Fixed - poll scans flooded the log and the CPU on a big share (2026-11-06)
- **Every COMPLETED UNC poll scan wrote one INFO line listing every unchanged file (6 MB on 58 000 files) and one WARNING line per Office file (~37 000)** (`watcher.py`). Measured ~8 MB of log and ~2 s of CPU per cycle: the whole rotating log was overwritten several times a cycle (the field log held only ~3 minutes), and the code was O(files x changes). It only stayed hidden because scans never finished; with the poll-scan gate they do. Big shares (> 200 files) now log changed Office files only (max 50 lines per cycle), small shares keep the full per-file view; change lists in log lines are capped (`_fmt_changes`).
- **Log records are capped at 16 000 characters** (`desktop_app._CapMessageLength`) and the log keeps 10 x 5 MB instead of 5 x 2 MB, so no single call can wipe the history.
- Tests: `tests/test_log_flood_2026_11_06.py` (added to the release zip list).

### Fixed - backup "stuck on Scanning" on a big SMB share; poll scans starved the backup (2026-11-06)
- **The UI sat on its last "Scanning 58657 files" line for hours** while the backup was really listing the DESTINATION (`_index_dest_tree`, 56 000+ files on a NAS / USB disk) - that walk reported nothing. It now reports its progress (`dest_scan_cb`, label "Checking destination  N files" / ja entry added), so a slow link is visible instead of looking frozen, and Cancel still works.
- **Four poll threads (source + backup destination of each watch) walked their whole share at the same time** at start-up and on every tick, on top of the backup's own scan, over one SMB link (field log: the same "UNC poll scan timed out after 60s" ~2500 times; every handle overflowing at start-up). Now only one poll snapshot runs at a time, process-wide (`_POLL_SCAN_GATE`).
- **A poll scan already walking when a backup started carried on** (the "pause while a backup runs" check only ran before a scan began). The scan, and the initial baseline, now stop as soon as a backup starts and are retried after it (`_CancelOnStopOrBackup`); not counted as a failure.
- **A share that needs minutes to list was re-scanned every 15 s** (scan = ~90 % of the time). After a scan longer than 10 s the poll now rests 2x the scan time (max 10 min).
- Tests: `tests/test_poll_scan_load_2026_11_06.py` (added to the release zip list).

### Fixed - junk exclusion rules broke the backup engine (2026-11-06)
- **A `null` / number in `exclude_patterns` (hand-edited config.json) raised `AttributeError` for every file, and a bare `"!"` rule excluded EVERY file** (`backup_engine._is_excluded`), while the watcher already ignored both. The engine now parses rules exactly like `handlers.base.include_only_patterns`.
- Tests: `tests/test_engine_junk_patterns_2026_11_06.py`.

### Fixed - changes made while a backup was running were forgotten (2026-11-05)
- **When a backup finished, the whole pending queue was wiped - including the rows of files that changed DURING the backup** (`desktop_app.py` `_on_backup_done`, `watcher.py`). Those files were not in the backup's snapshot either, so as soon as any later change put rows in the queue, the auto-triggered changed-files fast path never looked at them again until some full scan ran. On a big share a backup can run for hours, so this was easy to hit.
- New `WatcherManager.begin_backup(wid)` / `commit_backup(wid, token)`. A backup takes its rows atomically at start (the changed-files list and the commit boundary can no longer disagree - previously a change landing between reading the list and clearing the queue was dropped from the list yet cleared as "covered"). On success only those rows are forgotten; rows queued during the backup stay pending for the next one. A failed or cancelled backup does nothing: its rows stay pending (still counted and visible) and the next backup gets them again. Repeated failures are bounded and fall back to a full scan.
- `clear_pending()` keeps its old meaning (clear everything); the poll-snapshot reset on completion is unchanged. The pending-change counter shown in the UI now reflects the rows that are really still pending.
- Tests: `tests/test_pending_during_backup_2026_11_05.py` (added to the release zip list).

### Security - SMTP password no longer sent unencrypted (2026-11-05)
- **Email login is refused when the connection is not encrypted** (`notification_utils.send_email_notification`, the fallback sender in `desktop_app.py`). If the server did not offer STARTTLS - which is also what an attacker stripping the offer from the EHLO reply produces - the app logged in anyway and sent the mailbox password in clear text. It now stops with a clear message and sends nothing. Not affected: SSL/TLS (port 465), a completed STARTTLS (port 587), a mail server on this machine (localhost / 127.x / ::1), and servers that need no login.
- New setting `email_config.smtp_allow_insecure_auth` (default off) and a Settings checkbox "Allow unencrypted login (trusted internal mail relay only)" for a plain internal relay (Japanese text added to `ja.json`). Only a real `true` opts in.
- **The "Send Test Email" button always reported success.** `_send_email_notification` returned nothing and swallowed every error, so the dialog said "Test Email Sent" even when nothing was sent (wrong password, unreachable server, and now the refusal above). It now returns `{"ok", "error"}` and the button shows the real error.
- Three existing tests that modelled an ordinary server with `has_extn=False` now model a STARTTLS server.
- Tests: `tests/test_smtp_insecure_auth_2026_11_05.py` (added to the release zip list).
### Fixed - files silently never backed up after a big folder drop, move or failed expansion (2026-11-05)
- **A folder with more than 5000 files dropped / moved into a watched tree lost every file past the 5000th from the changed-files fast path** (`handlers/base.py`, `add_handler.py`, `rename_handler.py`). The auto-triggered backup builds its changed-files list ONLY from the pending queue, and `watcher._pending_overflow` is the one thing that forces a full scan when rows were dropped. The `MAX_DIR_EXPANSION` caps (new folder, folder move, deleted folder, leftover files after a move) only logged a warning, so the remaining files were never queued, never entered the snapshot and were skipped by every later fast-path backup until some full scan happened to run. The same applied when the folder expansion itself raised on its timer thread (`AddEventHandler._safe_expand`): the error was logged and the whole new folder was lost. All of these now flag the watch via the new `BaseEventHandler._flag_queue_incomplete()`, so the next backup does a full scan.
- The cap in `_expand_added_directory` is now checked only for a file that would really be recorded, so a trailing excluded / already-queued file no longer triggers a needless full scan.
- `_flag_queue_incomplete()` does nothing on a closed handler: `stop()` clears the flag together with the queue, and a late event of the old handler used to set it again for a watch that no longer exists (`DeleteEventHandler._flag_ambiguous_drop` now uses it too).
- Tests: `tests/test_expansion_cap_overflow_2026_11_05.py` (added to the release zip list).

### Fixed - folder delete lost while the file index was still building (2026-11-05)
- **A deleted folder reported as a file was dropped under an include-only rule (`!*.docx`)** while the known-file index was not ready (`DeleteEventHandler`). Nothing recorded the delete, so the changed-files fast path could keep the files. The watch is now flagged in `_pending_overflow`, so the next backup does a full scan. No rows are guessed; only the ambiguous case (excluded as a file but not as a folder) is flagged.
- Tests: `tests/test_delete_unready_index_2026_11_05.py`.

### Fixed - user folders named like a date were never backed up; CLI integrity check could validate the wrong watch (2026-11-05)
- **A folder such as `20240315_142530_Photos` directly in a source was silently skipped** (`backup_engine` Case-2 auto-exclusion and `handlers.base.STALE_BACKUP_DIR_RE`): any top-level folder starting with `YYYYMMDD_HHMMSS` was treated as old backup output, so its files were neither backed up nor reported by the watcher. The rule is now the real output format, `<YYYYmmdd_HHMMSS[_ffffff]>__<name>`, defined once in `handlers/base.py` and imported by the engine so the two cannot drift apart.
- **`backupsys_cli._latest_backup_dir` no longer falls back to "any dated folder"** when a watch has no backup of its own: `integrity` could print "integrity OK" for a different watch's data. It now returns nothing (the existing "no backup found" warning is shown) and ignores plain files with a matching name.
- Tests: updated `tests/test_app_owned_folders_2026_11_03.py` and `tests/test_backupsys_cli.py`; new cases for date-named user folders.

### Fixed - UNC poll scan race; storage chart / CLI matched other watches' backups (2026-11-05, review)
- **A timed-out UNC poll scan could poison the next cycle** (`watcher.py`): the scan thread read its result dict, cancel event and snapshot from the enclosing loop, so the abandoned scan's late `InterruptedError` was stored in the NEXT cycle's result and a healthy scan was skipped as "failed". They are now bound per cycle.
- **The storage chart and the CLI picked other watches' backup folders** (`desktop_app.StorageChartWidget`, `backupsys_cli._latest_backup_dir`): matching was by substring / `*__name` glob, so "docs" also matched "my_docs", "docs2" and "my__docs", and an empty or numeric name matched everything. New `backup_engine.watch_backup_dirs()` matches the exact `<timestamp>__<name>` format.
- Tests: `tests/test_review_2026_11_05.py` (added to the release zip list).

### Fixed - saved language not normalised in the switcher / Qt translator; Windows remote names (2026-11-05)
- **The language switcher showed "English" while the UI was Japanese** when the saved language was a locale-style value (`ja_JP`, ` ja `, `en-US`...). `set_language()` accepts those, but the Settings dropdown and the "no change" check compared the RAW QSettings value. New `i18n.normalize_language()` (also understands `en_US.UTF-8`, `ja@euro`) is used by `set_language()`, the dropdown and `_on_language_changed`.
- **Qt's own dialog buttons (Yes / No / OK) stayed English** for such values (and for an invalid saved value, where the UI itself falls back to Japanese): `qtbase_<lang>` was built from the raw value. It now uses the language `set_language()` settled on.
- **Hardening (Windows):** `transport_utils._unsafe_remote_name` also rejects remote names made only of dots/spaces (`...`, `.. `): Win32 strips trailing dots and spaces, so they could collapse to `..` after path normalisation.
- Tests: `TestNormalizeLanguage` in `tests/test_i18n.py`, two cases in `tests/test_remote_download_names_2026_11_03.py`.

### Fixed - watcher handlers: folder moves whose destination vanished lost the old paths (2026-11-04)
- **A folder move whose destination was already gone when the event was handled recorded nothing** (`RenameEventHandler._handle_directory_move`). Rename a folder and rename it again, move it out of the watched tree, or delete it right away, and the first event found no folder to walk and returned silently. The files under the OLD name were never reported as gone (the later event only knows the intermediate name), so the changed-files fast path kept them in the backup; moving a folder out straight after renaming it left the pending queue completely empty. The files the known-file index lists under the old name are now recorded as "deleted" (one row for the folder itself when the index is not ready or incomplete).
- **Files left under the old name after a complete folder-move walk were dropped from the index without being reported.** They vanished while the walk ran, or sat in a sub-folder / matched a path-style rule that excludes them only at the new location (`new/sub`). They are now recorded as "deleted" (`_record_unseen_old_files`); a case-only rename (`Docs` -> `docs`) is unaffected.
- Tests: `tests/test_handlers_review_2026_11_04_b.py` (added to the release zip list).

### Fixed - watcher handlers: observer killed by one error, folder-timer thread storm, junk exclude rules (2026-11-04)
- **One exception in any handler ended watchdog's dispatcher thread** (`watcher._Handler`): the watch stopped reporting every later event until the dead-observer check restarted it. All four callbacks now go through `_dispatch`, which logs the error and keeps running.
- **`AddEventHandler` started one timer thread per created folder before checking exclusions** (an `npm install` inside an excluded folder started ~1,600 threads). Excluded / BackupSys-owned folders get no timer, a folder covered by a pending parent or duplicate is coalesced, and a failing `Timer.start()` expands inline instead of raising into the observer.
- **A `null` / number in `exclude_patterns` made the rule matchers raise on every event** (`include_only_patterns`, `blacklist_excluded`). Non-string rules are ignored.
- Tests: `tests/test_handlers_review_2026_11_04.py` (added to the release zip list).

### Fixed - pending-queue labels: new files shown as "modified" (2026-11-04)
- **A brand-new file was queued as "modified"**: every write is reported as created + modified and the later row replaced the earlier one. The queue now keeps the original "added" row (size refreshed). History and `on_change` still receive the unchanged entry (the app dedups those itself); the backup reads only path/dest from the queue, so what gets backed up is unchanged.
- **A file deleted and re-created before the next backup** is queued as "modified" (it existed at the last backup); its history row stays "added".
- **A file renamed from an excluded name was always "modified"**, so a file moved out of an excluded folder was mislabeled (the equivalent folder move already said "added"). `BaseEventHandler._kind_for_arrival_from_excluded` now uses the known-file index: an existing tracked destination (atomic save) = "modified", a new tracked name = "added", download temp names = "added"; index not ready / incomplete keeps the old "modified".
- Updated three older tests that asserted the old collapse (`test_plain_rows_are_still_replaced_by_newer_event`, `test_duplicate_path_replaced`, `test_restored_and_renamed_files`).

### Fixed - security / data safety / watcher parity (2026-11-03, second pass)
- **SECURITY: a remote SFTP/FTP server could make a download write outside its folder** (`transport_utils.py`). File names listed by the server were joined onto the local folder without checks: `../../x` escaped it and an absolute name made `os.path.join` discard the folder, so a hostile or compromised source server could overwrite any file the app can write. Names that are not plain names (`..`, `/`, `\\`, NUL, drive/stream `:` on Windows) now fail the run (`_unsafe_remote_name`), like any file that could not be downloaded.
- **Folder watches did not match the backup engine for a plain include rule** (`!report.xlsx`): the watcher reported it in the root only, the engine at any depth. The watcher now gets an explicit `single_file` flag from `WatcherManager.start` (handlers, UNC notify); only a single-file watch is root-only. Handlers built without the flag keep the old behaviour.
- **State files are fsync'ed before the atomic rename** (`config_manager._atomic_json_write`, SFTP known-hosts store): a power loss could leave a zero-length config / history / snapshot file.
- `backup_engine._fast_path_changes` compared paths with `.lower()`, so on a case-sensitive file system a sibling folder `src` counted as inside `Src`; it uses `os.path.normcase` now.
- Tests (all added to the release zip list): `test_exclusion_parity_2026_11_03.py` (watcher vs engine exclusion rules on random input, so the two copies cannot drift), `test_fastpath_model_2026_11_03.py` (changed-files fast path == full scan over random file operations; `diff_snapshots` model), `test_durability_2026_11_03.py`, `test_remote_download_names_2026_11_03.py`.

### Fixed - watcher handlers: case-only folder rename, deleted-folder row with include-only rules (2026-11-03)
- **A case-only folder rename (`Docs` -> `docs`) emptied the known-file index of that folder on Windows** (`handlers/rename_handler.py`). Old and new name are the same key in the case-insensitive index, so the cleanup of the "old" folder name (`remove_under(src)`) removed the entries the walk had just re-added. A later delete of the folder was then under-reported (one row for the folder instead of one per file). The cleanup is now skipped when both names map to the same index key (`_forget_old_folder`).
- **A deleted folder was not recorded at all with include-only rules** (`handlers/base.py`). While the file index is not ready (it waits for a running backup) the delete handler records ONE row for the folder, but `_record` judged the folder path as a *file*: an include-only rule such as `!*.docx` excluded it, so the deletion never reached the pending queue or history. `_record` takes a new `is_dir` flag (default `False`) and the folder row passes `is_dir=True`.
- Tests: `tests/test_handlers_review_2026_11_03.py` (added to the release zip list).

### Fixed - transfers: FTP uploads, remote-source downloads, upload verification (2026-11-03)
- **FTP/FTPS uploads with a progress callback always failed** (every upload from the app): the inline "reader" object stored a plain function in a class dict, so `read(blocksize)` received the object as its first argument and crashed with `'int' object has no attribute 'read'`. Replaced by `_CountingReader`. Found with a real in-process FTP server (`tests/test_transport_ftp_real.py`).
- **FTP remote-source download used the wrong working directory** after a sub-folder: files listed after a folder were fetched relative to the folder just visited (failed, or saved another file's contents). The session is returned to the folder before continuing.
- **Remote-source downloads reported success after failures.** A failed listing or file download only logged a warning and returned `ok`; the backup then compared a partial folder with the previous snapshot, so the missing files looked deleted (and were removed from a sync destination). Now `download_from_sftp/ftp` return `status: "error"`, remove the partial local file, and skip symlinks (as the local scan does) so a dangling link cannot fail every run.
- SFTP remote-source download only worked with RSA keys (`SSHException` from a wrong key type was not caught); it now tries Ed25519/ECDSA like the upload path, and accepts the `key_pass` alias.
- SFTP/FTP upload progress counted the bytes of a failed attempt again on retry (progress could pass 100%).
- SFTP uploads made with a progress callback did not confirm the remote size (a truncated upload counted as success), and FTP uploads never did. Both now compare sizes (FTP: best effort via `SIZE`) and retry on mismatch; SFTP `verify` also compares sizes, not just the first 8 KB.
- A partly failed SFTP/FTP upload ("N file(s) may not have uploaded") was reported in the singular `warning` key that `run_backup` never read; it is now logged and surfaced with the other upload warnings.
- `_safe_eq("", "")` returned True; it now fails closed for empty/None values (no caller was exploitable).
- CI: the `windows` job used cmd's `^` line continuation under PowerShell (the default shell there), so it could not run as written; it now uses a single folded command. Both test jobs install the pinned `watchdog` and `pyftpdlib`.
- New tests: `test_watcher_real_fs.py` (real watchdog backend: create/modify/delete/rename, atomic save, folder moved in/out, folder delete), `test_transport_ftp_real.py`, `test_transport_sftp_fakes.py`.

### Fixed - changed-files fast scan and watcher restarts (2026-11-03)
- `build_snapshot`'s changed-files fast path now falls back to a full scan when a flagged path is outside the source root or is an existing folder. Before, such a path became a bogus absolute-path snapshot entry, or a re-created folder was recorded as a file while its vanished children stayed listed (`_fast_path_changes`).
- `run_backup` ignores the watcher's `changed_paths` for SFTP/FTP/FTPS sources. Their "remote_tick" rows carry the remote path, so the fast path compared nothing against the freshly downloaded folder and returned the old snapshot: remote changes were never backed up.
- A watch that was restarted, recovered from a dead observer, or resumed after a pause now forces the next backup to scan everything. `stop()` drops the pending queue and nothing is watched in between, so a changed-files list built afterwards was incomplete.
- Regression tests: `tests/test_fastpath_and_restart_2026_11_03.py`.

### Fixed - source watcher counted files the backup never copies (2026-11-03)
- The watcher's file index and change events now skip `.backupsys_meta` folders (any depth) and stale `YYYYMMDD_HHMMSS*` output folders directly in the watch root - the same folders `backup_engine` skips. Before, the index could hold more files than the backup scanned (e.g. 29 vs 11) and report changes the backup would never copy. Source watches only; destination watches (`__dest`) still see them. Applied in `BaseEventHandler._is_excluded` and the UNC notify filter.
- The "file index built" log line now says what was left out (exclusion rules / BackupSys folders), so a count gap can be explained from the log.
- Tests: `tests/test_app_owned_folders_2026_11_03.py`.

### Fixed - UNC notify error handling, network buffer limit, offline-share baseline (2026-10-29)
- **UNC notify: the error branch for codes 995 / 87 / 6 could never run** (`watcher._notify_thread`). `bytes_ret` is zeroed before each call, so the `or bytes_ret.value == 0` test was true for every failed call and all of them took the overflow/reopen path (give up after 20 tries). The decision now lives in `watcher.classify_notify_read(ok, nbytes, err)`: success with 0 bytes or 1022 = overflow (reopen); 995 / 6 = stop; 87 = parameters rejected (log it as such, disable unc_notify, leave detection to the poll); anything else = retry.
- **`ReadDirectoryChangesW` buffer reduced from 256 KB to 64 KB** (`UNC_NOTIFY_BUF_SIZE`). Windows rejects buffers over 64 KB on network paths with error 87, which used to be logged as an "overflow" and ended with unc_notify disabled after about 7 minutes, so real-time detection may never have worked on such shares. A robocopy flood can overflow the smaller buffer more often; that path and the supplemental poll already handle it.
- **Poll baseline taken while the share was offline was empty** (`build_snapshot` returns `{}` for a missing root), so every file was reported as "added" when the share came back. The poll now waits (`_BASELINE_OFFLINE_RETRY_S`) until the root exists before taking its baseline.
- **A share dropping mid-run reported every file as deleted.** An empty scan of a root that no longer exists is now treated as an outage (`scan_means_share_offline`): the cycle is skipped and the baseline kept, in the normal diff and in the post-backup rescan.
- Tests: `tests/test_watcher_unc_notify_2026_10_29_d.py` (the Windows-only API calls themselves are still untested; the decision logic is covered off Windows).
- **`stop()` / restart left the UNC notify thread running** (`_stop_unc_notify`). It only set an event while the thread was blocked in `ReadDirectoryChangesW`, so the thread - and its open handle on the share - lived until the next change, and a restart could leave two threads on one folder. The thread's handle is now owned by `NotifyHandleGuard`; stopping cancels the pending read with `CancelIoEx` (repeated until the thread exits, 2 s limit) and the thread closes its own handle on every exit path. Close/reopen/cancel share one lock, so a cancel never hits a handle that is being closed or replaced.
- **`_start_unc_notify` reported a dead thread as "already running"** (e.g. after it gave up on overflows) and never restarted it. It now starts a fresh thread.
- **Degraded detection is visible**: `WatcherManager.get_unc_notify_status(watch_id)` returns `mode` (`realtime` / `poll-only` / `starting` / `stopped`), the `reason` for poll-only (open failed, error 87, gave up after N overflows, ...), an overflow count and the time of the last overflow. Not shown in the UI yet.
- `scripts/unc_notify_smoke.py`: run on Windows against a real share (`python scripts/unc_notify_smoke.py \\SERVER\share\folder`) while changing files from another PC; prints events, status and how long `stop()` took.
- Tests also cover the notify thread against a fake kernel32 (blocked read + stop, error 87, overflow + reopen, dead-thread restart).

### Fixed - watcher: dead watches never retried, handle leak, uncapped queues (2026-10-29)
- **A watch whose observer died while its share was offline was never restarted** (`watcher.WatcherManager.check_and_restart_dead`). The dead observer was removed before `start()`; with the share still down `start()` returned False, and the next tick no longer saw the watch at all, so it stayed dead after the share came back. Failed restarts are now remembered and retried every `RESTART_RETRY_INTERVAL` (30 s); `stop()` forgets them. It now returns whether the restart succeeded.
- **UNC notify leaked a directory handle on every start/restart** (`_notify_thread` opened the folder twice and overwrote the first handle). The first open is removed.
- **Failed `CreateFileW` calls were never detected** (`watcher.py`, `backup_engine.flush_smb_dir_cache`): without a `restype` a failure returns the 32-bit `-1`, which never equals `INVALID_HANDLE_VALUE` on 64-bit Python. `restype` is now `HANDLE`.
- **Pending queues were uncapped for the UNC-notify, poll and remote-tick writers** and grew without limit on a busy share nobody drained. They now use the same cap and overflow flag as the watchdog handlers (`_cap_pending_locked`).
- **Race in `start_smb_session_poller`**: two simultaneous starts for one host could both pass the check and leave a thread that could not be stopped; a poller that was stopped but not yet exited also blocked a restart. Check and registration now happen under one lock.
- Tests: `tests/test_watcher_review_2026_10_29_c.py` (added to the release zip list).

### Fixed - size formatting, snapshot cleanup globs (2026-10-29)
- **"1024.0 KB" / "1024.0 MB" in sizes.** The 2026-10-28 rounding fix only reached `backup_engine._human_size`; the copies in `desktop_app.py` (4), `transport_utils.py`, `backupsys_api.py`, `backupsys_cli.py` and `backup_engine.cleanup_old_backups` still compared the unrounded value. All now compare the rounded value. The progress-bar formatter also gained a TB tier. `transport_utils._human_size` no longer raises on `None` and clamps negatives to 0.
- **`config_manager.delete_snapshot` / `remove_watch` globbed `<id>*.json`**, which also matched another watch whose id starts with this one, and treated `[ ] ? *` in an id as wildcards. They now match `<id>.json` and `<id>_*.json` with the id escaped.
- Release list: added the three `2026_10_29` test files named above (skipped if absent) and the new test file.
- Tests: `tests/test_review_2026_10_29_b.py` (extracts every byte formatter from the source and checks the boundaries).

### Fixed - nested folder copies recorded several times; stale OTP test (2026-10-29)
- **Copying a folder tree that has sub-folders produced duplicate history rows and `on_change` callbacks** (`handlers/add_handler.py`). Windows reports one "created" event per folder (`A`, `A/B`, `A/B/C`), and each got its own expansion timer. The timers fire together and ran in parallel, so each took its "already recorded" snapshot before the others had recorded anything and every file was recorded once per ancestor folder (300 files below three nested folders gave 722 rows). Expansions now take turns (`_expand_lock` in `_safe_expand`), so later ones skip what earlier ones recorded.
- **`tests/test_otp_atomic_2026_10_28.py` removed.** It tested the `/otp/*` endpoints and the `otp_state` table that were removed on 2026-10-29, so all six tests failed; it was also still in `SAFE_TEST_FILES` of `scripts/create_release_zip.py`, which shipped the failing file in every release zip. Entry removed (plus a duplicated `"env.developer"` in the blocked-names set).
- Tests: `tests/test_handlers_regressions.py::test_nested_folder_copy_is_recorded_once_per_file`.

### Fixed - key rotation is all-or-nothing; OTP endpoints removed; rate-limit stores bounded (2026-10-29)
- **Key rotation could leave a backup split between two keys** (`backup_engine.rotate_encryption_key`). Files were re-encrypted and replaced one at a time, so one failure (disk full, locked file, bad file) left some files on the new key and some on the old, with no way to tell which. Now every file is re-encrypted to a staged copy and verified by decrypting it with the new key; only when all pass are the originals swapped in (each original is kept as `*.rotate-old` until the end, so a failing rename reverts everything), with `BACKUP.sha256` and then the manifest last. Any failure leaves the backup unchanged. Needs temporary free space about the size of the backup. A rotation interrupted by a crash leaves `*.rotate-old` files, and the next rotation refuses to run until they are restored.
- **Desktop app: rotating several snapshots** (`desktop_app.EditWatchDialog._rotate_key`) stopped being "report errors and put the new key in the field anyway". It now stops at the first failing snapshot, puts the already-rotated ones back on the old key, and leaves the old key in the field. If a put-back also fails, both keys are shown. Snapshots that were never encrypted are skipped. (Behaviour change: a snapshot encrypted with a *different* old key now blocks the rotation instead of being skipped with an error.)
- **`BACKUP.sha256` ignores rotation temp files** (`backup_engine._is_hashed_backup_file`).
- **Removed `/otp/request` and `/otp/verify`** (`backupsys_api.py`). `/otp/request` never delivered the code anywhere, so `/otp/verify` could never succeed, and nothing in the desktop app, CLI or dashboard called either. The helpers, constants and `otp_state` table are gone (`_init_db` drops a leftover table); the endpoints' atomicity tests went with them.
- **Rate-limit stores no longer grow forever** (`backupsys_api._sliding_window_allow`). A key was only pruned when seen again, so one-shot IPs / machine ids stayed for the life of the process. Past 5000 keys, expired keys are now swept (at most once per window per store). The limiters are still per-process: with more than one worker use a shared store (see the Redis note in the source).
- Tests: `tests/test_rotate_atomic_2026_10_29.py` (failure injection), `tests/test_rotate_desktop_flow_2026_10_29.py`, `tests/test_rate_limit_sweep_2026_10_29.py`; OTP tests removed, `TestOtpEndpointsRemoved` added.

### Fixed - OTP endpoints race-free; config read-modify-write locked (2026-10-28)
- **`/otp/verify` and `/otp/request` were not atomic** (`backupsys_api.py`). The attempt counter was read, checked and written back in separate steps, so parallel requests all saw the same count: N simultaneous wrong guesses counted as one (late lockout), several simultaneous requests with the CORRECT code all succeeded although an OTP is single-use, and parallel `/otp/request` calls could also bypass the rate limit or crash with `IntegrityError` (HTTP 500) on the same row. The check-and-update now runs in one `BEGIN IMMEDIATE` transaction (`_otp_transaction`, `_otp_verify_locked`); a busy database answers 503 instead of failing.
- **Config read-modify-write was only locked around the file write** (`config_manager.py`, `integrity_scheduler.py`). New `update_config(mutate)` / `update_watch_fields(watch_id, **fields)` hold one lock across load -> change -> save and write only the named fields. The integrity worker uses it for `last_integrity_check`, and `update_watch_snapshot` (backup count / last backup) now takes the same lock, so the two can no longer overwrite each other. Whole-config saves made by the UI are not covered by this lock.
- Tests: `tests/test_otp_atomic_2026_10_28.py`, `tests/test_config_update_2026_10_28.py`, `tests/test_integrity_scheduler.py`.

### Fixed - watcher lost renamed files; folder moves out of excluded paths (2026-10-28)
- **A file renamed and then re-created under its old name was missing from the incremental backup** (`handlers/base.py`, `watcher.py`). A "renamed" row's `path` is the OLD name and its `dest` the new one, and the changed-files fast path needs both. The pending queue replaced rows by `path`, so saving a new `report.docx` right after `report.docx` -> `report_old.docx` (the usual "keep a .bak copy" save pattern) erased the rename row and `report_old.docx` was never picked up. Rename rows are now only replaced by a newer identical rename (`pending_without()`, also used by the poll threads in `watcher.py`).
- **Files moved out of an excluded path inside a folder move were dropped** (`handlers/rename_handler.py`). Renaming `cache/` (rule `cache/*.dat`) to `data/` recorded the tracked files but silently ignored `x.dat`, whose OLD path was excluded; `_record` discards a renamed row with an excluded source. It is recorded as `added` on the new path now, like the single-file "renamed from an excluded name" case.
- Tests: `tests/test_handlers_regressions.py`.

### Security / Fixed - signature v2 replay protection; notification builders (2026-10-28)
- **Replay protection (`backupsys_api.py`).** The v1 HMAC covered only the body, so a captured request could be replayed by changing the `X-BackupSys-Timestamp` header. New **signature v2** (`X-BackupSys-Signature-Version: 2`) signs `timestamp \n METHOD \n path[?query] \n body`, so changing the timestamp, method, path or query invalidates it. Each v2 signature is accepted once inside the ±60 s window; used signatures live in a new `seen_signatures` SQLite table (shared by all gunicorn workers, created by `_init_db` on existing databases), and the API answers 503 instead of skipping the check if the table cannot be written. `sign_request_v2()` is the reference client implementation.
- **Rollout switch `BACKUPSYS_ALLOW_LEGACY_SIGS`** (default `1`): v1 is still accepted, each v1 request logs a warning, and startup warns while it is on. **Set it to `0` after clients are upgraded - until then the replay fix can be bypassed by replaying as v1.** Unknown version values are rejected. CORS now allows the new header.
- **This repository contains no client that signs API requests**, so the client side is not changed here: whatever sends requests to the API (the HTTPS API destination / any external client) must be updated to send v2 before legacy is switched off.
- Endpoints reviewed for replay: `/otp/verify` (a replayed wrong guess burned attempts; a replayed correct one only gets "no OTP"), `/watches/register` (an old registration could overwrite newer state), `/commands/backup` (a replay queued a duplicate command). All are covered by the single-use rule for v2.
- **Notification builders no longer crash or disagree with `should_notify`.** `build_backup_email` raised on `status=None` or `compression_ratio=None`, and the email, ntfy, Telegram and Pushover builders compared the raw status string, so `"canceled"` or `"Success"` was gated correctly but worded as a failure. All four now use `outcome_of()`; `dispatch_ntfy` / `dispatch_pushover` use it to decide whether the configured priority applies. `None` / missing / wrong-typed fields (`files_copied`, `total_size`, `failed_files`, `cloud_upload`, `watch_name`, `backup_id`...) are tolerated and never print as "None".
- Tests: `tests/test_api_signature_v2_2026_10_28.py`, `tests/test_notification_tolerance_2026_10_28.py` (both added to the release zip list).

### Fixed - review pass (2026-10-28)
- **Exclusion rules typed as a full path did not work when the source is a drive root** (`D:\` or `/`). The root already ends with a separator, and a second one was appended before the "is it inside the source?" test, so `D:\Temp` was reported as "outside the source" and excluded nothing. `normalize_exclude_patterns` now handles root sources.
- **A folder that was deleted and then put back was not recorded** (`handlers/base.py`, `_expand_added_directory`). Files that already had a row in the pending queue were skipped as "already recorded" - including rows of type `deleted`, so a restored file stayed queued as deleted, and the old name of a renamed file. A renamed file's destination also got a duplicate `added` row. Only rows that say the path is present (`added` / `modified` / a rename's destination) count now.
- `_human_size` printed `1024.0 KB` / `1024.0 MB` for sizes just below a unit boundary (e.g. 1,048,575 bytes); it now moves up to `1.0 MB`.
- Tests: `tests/test_review_2026_10_28.py` (also added to the release zip list).

### Fixed - progress counted twice; exclusions written as full paths (2026-10-28)
- **Copy progress was doubled.** A 30 GB backup logged "60.0 GB copied so far" and fed doubled byte counts to the speed / ETA / progress bar. robocopy prints a file's name line BEFORE its percentage lines; the reader assumed the opposite, so it credited the file's full size on the name line and again from the % lines. Both orders (and output with no % lines) now give the same total: the file stays open until the next name line / end of output, its % lines credit it as they arrive, and the remainder is credited once. A file cut off before 100 % is not counted as finished. Sizes printed without `/BYTES` (`1.5 g`) are understood too.
- **Exclusion rules typed as a full path now work.** Rules are matched below the source folder, so `D:\backups\test2` never matched anything and failed without a word. A drive or UNC rule inside the source (case-insensitive, `/` or `\`) is converted to the relative rule (`test2`) when you save the watch (Add / Edit watch and Watch Settings), when a backup runs, in the size estimate and when the watcher starts - so rules saved earlier start working without being re-entered. A full path outside the source (or the source itself) cannot exclude anything: the dialog says so, and the log carries a warning.
- **The log now says what the exclusion rules did:** `exclusion rules [...] skipped N file(s), SIZE (e.g. ...)`, or `matched no files in the source` after a full scan.
- Japanese texts added for the new dialog messages. Tests: `tests/test_exclusions_progress_2026_10_28.py` (also added to the release zip list).

### Fixed - slow link, third pass: per-folder copy, file-index scan, UI at the end of a backup (2026-10-27)
- **Robocopy no longer idles after every call.** The per-folder copy makes one robocopy call per folder, and each call waited with `time.sleep(0.25)`, so it sat idle up to 250 ms after robocopy had already exited (thousands of folders = many minutes). It now waits on the process itself (`proc.wait(timeout=0.25)`), so a finished call returns at once; the Cancel check still runs every 0.25 s.
- **The watcher's file-index scan no longer competes with the backup** (`handlers/base.py`). Starting a watch walked the whole watch folder in the background (the full `\\svr` share, ~90k files over SMB) with `os.walk` while the backup was scanning and copying. The build now waits while a backup is running (also pausing between folders if one starts later), is a plain `scandir` walk (same exclusions, does not follow directory links), logs how long it took, and stops at once when the watch is stopped. Until it is ready a deleted folder is recorded as one row for the folder, as before.
- **`FileIndex.has_under()` is O(1).** It scanned every known file (up to 300 000) with a prefix test and ran for each delete event of an unknown path, so a bulk delete could stall the observer thread. It now reads a per-folder counter kept by `add` / `discard` / `remove_under`.
- **No UI freeze at the end of a backup.** `_on_backup_done` runs on the UI thread and turned every changed file (90 000 on a first backup) into a history row, and with the History window open inserted a table row for each one. At most the newest 5000 rows are built (history.json keeps 5000 in total, so the result is identical) and at most the newest 200 are inserted into an open History window (`_HISTORY_INJECT_MAX`, `_HISTORY_WINDOW_LIVE_MAX`).
- Not changed: "verify after backup" (opt-in, local) still re-reads the finished backup on the worker thread; on a network destination that is a second full transfer, so leave it off for network shares.
- Tests: `tests/test_slow_link_2026_10_27_c.py` (also added to the release zip list).

### Fixed - review pass (d) (2026-10-27)
- **Path-style exclude rules cover the folder's contents.** A rule such as `sub/dir` (or `sub\\dir`) only matched the whole relative path, so files inside the folder were still reported by the watcher and still backed up. Both `handlers/base.py` and `backup_engine._is_excluded` now also match every ancestor folder, and agree with each other.
- **Dead observer restart no longer leaks its event handler** (`check_and_restart_dead`, and the watchdog-start fallback to polling): the old handler's folder-expansion timers and file-index thread are now closed.
- **Dashboard brute-force throttle** now also applies to HTTP Basic Auth and `?key=` / `X-BackupSys-Key` (previously only the login form was limited). Requests without credentials do not count.
- **No more HTTP 500 on malformed JSON** in `/backup/event`, `/otp/verify` and `/watches/register` (non-object bodies, wrong field types). `/watches/register` now reports only the watches it actually registered.
- `add_watch` never reuses an existing watch id; a non-numeric `integrity_check_interval_days` no longer aborts the integrity scheduler tick.
- Tests: `tests/test_review_2026_10_27_d.py` (also added to the release zip list).

### Fixed - backup still crawls / looks frozen on a 100 Mbps link, second pass (2026-10-27)
- **Destination check no longer makes one network request per file.** Before the first byte was copied, a sync backup checked what the destination already held with one `stat()` per source file (same-host shares) or `rglob` + `is_file()` + `stat()` per file (other shares) - 90 000+ round trips over SMB, no progress, no way to see what it was doing. Both checks (first backup and full re-scan) now use `_index_dest_tree()`: one `os.scandir()` per folder, size and mtime come with the listing, Cancel is honoured, and a heartbeat line is logged every 30 s. Matching stays case-insensitive on Windows (`_CaseFoldDict`), so a different-case name is not re-copied.
- **Same-server copies are buffered.** `\\svr\C` -> `\\svr\usbdisk1` is a copy between two shares of ONE server. `robocopy /J` (unbuffered) is believed to stop Windows from handing such a copy to the server, so every byte went down and up this PC's 100 Mbps link. Same-host copies now run without `/J`; other path types keep it. Switch back with `_RC_UNBUFFERED_SAME_HOST = True`. **Not yet measured on the customer's PC** - see the test procedure in the hand-over notes.
- **The log now shows where the time goes:** source-scan duration, destination-index duration, a per-minute `[robocopy-dir] progress: folder i/n, files, size` line, and a warning when one robocopy call prints nothing for 10 minutes. The start-of-copy line no longer claims `/MT:8` (per-folder calls never used it).
- **UNC poll watcher can finish a scan of a big share.** Its scan limit was a fixed 60 s, so a share that needs longer (90k files over 100 Mbps) never completed a scan: no change was ever detected and the whole share was re-walked every few minutes for nothing. The limit now doubles after each timeout (max 30 min) and then follows 3x the real scan time; it is waited out in 1 s slices so stopping a watch stays immediate.
- Tests: `tests/test_slow_link_2026_10_27_b.py` (also added to the release zip list).

### Fixed - backup crawls on slow links: "60 files in 3 hours" (2026-10-27)
- **Robocopy destination walk removed for per-folder copies.** The destination-size progress poll (and its "disable after 20 s" flag) was re-created for every robocopy call, and a backup makes one call per folder, so each call could start another walk of the whole destination share (~90k files over a 100 Mbps link). The walk could not be interrupted and held up the next folder. Per-folder copies now never walk the destination (robocopy's own output drives the progress bar). The poll remains only for the one-shot full-tree copy, only when the destination starts empty (so existing files no longer push the bar to ~100 % from the start), its decision to disable itself now lasts for the whole run, and a walk is limited to 5 s and honours Cancel.
- **Very long file lists are split over several robocopy calls** (<= 8000 characters / 500 names per call). A folder with thousands of changed files exceeded the Windows command-line limit and fell back to the slow Python copier.
- **A failed folder no longer redoes everything the slow way.** The remaining folders are still copied by robocopy; only the files of the failed folder(s) go to the fallback copier. After 5 failed robocopy calls in a row robocopy is not tried for the rest of the run.
- **Leftover background scan stopped after a timeout:** `build_snapshot()` on Windows used to return the partial result but leave its scan thread walking the share (up to 2 h on UNC paths). It is now told to stop and the partial result is a copy.
- **Watcher poll re-scans are paused while a backup is running** (new `backup_engine.is_backup_running()` / `backup_running()` context manager; process-wide on purpose, and a flag older than 12 h is ignored so a hung run cannot pause polling forever); the baseline is kept and the first scan after the backup picks up anything that changed.
- **UI scan updates throttled** to ~4 per second (desktop app) / 5 per second (CLI); the cancel check still runs for every file.
- **Manual backups no longer start a second full scan of a network share.** The "Estimate" step run on every manual backup walked the whole source (`rglob` + a stat per file) in the background while the backup itself was scanning and copying - twice the SMB traffic on a 100 Mbps link for the whole run, and with no way to cancel it. It is now skipped for UNC sources, is cancelled together with the backup, and `estimate_backup_size()` walks with `os.scandir` (one request per folder instead of two per file).
- **The watcher's first baseline scan waits for a running backup** (an app restart that resumes a queued backup used to run both full walks at once) and stops when the watch is stopped.
- Log line after a robocopy copy no longer claims hashing was skipped in versioned mode (where it does run).
- Tests: `tests/test_slow_link_2026_10_27.py` (also added to the release zip list).

### Fixed - backup appears frozen at 100% on slow links (2026-10-27)
- **Post-copy hashing after robocopy:** after robocopy finished, every copied file was re-read from the destination one at a time, with no progress and no Cancel check. On a 100 Mbps SMB link this is a second full transfer while the UI sits at 100% / "Finalizing" (reported as a freeze lasting days). Sync mode now skips it (the hashes were never used there); versioned mode hashes in parallel, honours Cancel and logs progress.
- Final size calculation stats written files in parallel instead of one by one over SMB.
- Robocopy destination-size progress poll disables itself when one walk of the destination takes > 20 s (it kept Cancel unresponsive and competed with the copy).
- UNC poll watcher: after a scan timeout the next attempt now backs off (30 s, doubling, max 5 min) instead of re-scanning the whole share every 15 s while the backup is copying.

### Fixed - hardening pass (2026-10-27: SFTP host keys, notifications, credentials, temp files)
- **SFTP host-key verification now covers every SFTP path.** `download_from_sftp` and the free-space pre-flight connected without any host-key check; all four paths (upload, connection test, download, pre-flight) now share `transport_utils._connect_verified()` and a pure `verify_host_key()`. No credential is sent before the key is verified.
- A known-hosts file that cannot be read now fails closed. It used to be treated as "no hosts known": any key was trusted and the file was then overwritten with that single entry.
- Host-key type pinning was a no-op for RSA hosts (paramiko negotiates `rsa-sha2-256/512` for an `ssh-rsa` key); a legitimate multi-key server could be reported as a mismatch. Fixed.
- First-use trust is serialised and the known-hosts file is written atomically (concurrent watches no longer drop each other's entries). The trusted fingerprint is logged. New optional SFTP settings: `strict_host_key` (refuse trust-on-first-use) and `host_key_fingerprint` (`SHA256:...`, pins the first connection). No UI yet.
- The free-space pre-flight read the SFTP password from config.json only and could not log in when the password is in the OS keyring.
- **Notifications:** `run_backup()` sent its email / webhook only on the success path, so a failed run never reported. They now go out once after the run ends for every outcome, each channel isolated from the others.
- **Cancelled backups no longer page as failures** (email, ntfy, Telegram, Pushover, CLI). One policy, `notification_utils.should_notify()`. New opt-in `notify_on_cancel` (all channels, default off) and `webhook_on_cancel`. **Behaviour change:** users who relied on getting an alert when a backup was cancelled must enable `notify_on_cancel`.
- **Credential store:** SFTP / FTP passwords are now keyed `user@host:port`; they used to be keyed by host only, so two accounts on one host overwrote each other. Old entries are found and copied to the first account that reads them (that account is recorded as the owner); any other account on that host must have its password entered once. The old entry is left in place for rollback. `delete_sftp_password` / `delete_ftp_password` added.
- **Temp files:** the three copies of the atomic-write code in `config_manager` are one helper that cleans up on any exit (including KeyboardInterrupt) and names files `.backupsys-*.tmp`. A one-time startup sweep removes stale `.backupsys-*.tmp` (> 1 h) and old-style `tmpXXXXXXXX.tmp` (> 24 h) files from the data directories.
- "Generate SSH key" always failed: paramiko has no `Ed25519Key.generate()`. The key is now generated with `cryptography` and written as an OpenSSH key file (mode 0600).
- Tests: `tests/test_sftp_host_key.py` (runs against a real in-process paramiko server), `tests/test_hardening_2026_10_27.py`, credential-store additions; `conftest.py` isolates the known-hosts file.

### Fixed - code review (2026-10-27, history, backup scan, notifications, SFTP)
- `history.json` could be wiped: `load_history()` answered `[]` for an unreadable file (briefly locked by antivirus, corrupt) and the watcher then saved "[] + one new row" over it. New `config_manager.load_history_strict()` retries transient errors and raises (copying a corrupt file to `history.json.corrupt-<time>`); all watcher writers now go through `handlers.base.append_history_rows()`, which uses the strict loader and one shared lock. The UNC poll path previously wrote history without that lock.
- Files could be skipped by auto-backups: the pending queue silently dropped rows beyond 2500 (a folder drop can create 5000) and the changed-files fast path only re-scans queued paths. An overflowed queue is now flagged (`WatcherManager.pending_overflowed()`) and the desktop app does a full scan instead.
- Fast-path snapshot: a deleted folder recorded as a single path left its files in the snapshot; they are now removed.
- Pushover: failure alerts were demoted to the configured priority (default 0) instead of "high"; same rule as ntfy now.
- Email: several recipients (`a@x, b@x` or `;`) were passed to `sendmail()` as one address and rejected; a blank SMTP port raised an uncaught error.
- Secrets in the log: webhook URLs, ntfy topics and Telegram bot tokens are no longer logged (scheme + host only).
- ntfy with a blank server field, Telegram with a non-HTML `parse_mode`, and a `None` timestamp / duration in any notification builder no longer fail.
- SFTP: a server presenting a host-key TYPE different from the stored one was accepted without any check (a man-in-the-middle could use this). Negotiation is now limited to the stored key types and a missing stored type is treated as a mismatch.
- Tests: `tests/test_review_2026_10_27_c.py` (also added to the release zip list).

### Removed - WebDAV / Nextcloud / ownCloud support
- The WebDAV destination and source type are gone everywhere: `upload_to_webdav`, `test_webdav_connection`, `download_from_webdav` and the WebDAV free-space check (`transport_utils`), the `webdav` upload/source branches and `source_webdav_cfg` / `webdav_cfg` parameters (`backup_engine`), `get/set_webdav_password` (`credential_store`), `dest_webdav` (default config, wizard, CLI, templates, build script) and every WebDAV widget, test button, validation and save/load path in the desktop UI (Settings, Add/Edit Watch, Destination dialog). The `webdavclient3` dependency was dropped from `pyproject.toml`, `requirements_desktop.txt` and the PyInstaller build.
- Settings > Destination combo: Google Drive moved from index 7 to 6 (load, save and panel-visibility maps updated together).
- `config_manager.load()` migrates old configs: a global `dest_type` of `webdav` falls back to `local` (logged), and `dest_webdav` / per-watch `webdav_cfg` are dropped. Watches or extra destinations that still use WebDAV are not rewritten; their backups fail with an "unknown type" error until re-created.
- Deleted a stale duplicate of the Add-Watch dialog's `_submit` / `_do_submit` / `get_values` that had been pasted into `BackupWorker` (never called; it referenced widgets a worker does not have).
- Translations: removed the WebDAV strings and the entries that only the deleted code used.

### Fixed - code review (2026-10-27, event handlers, follow-up)
- Browser-download temp names (`*.crdownload`, `*.part`, `*.partial`, `*.download`, `*.opdownload`) are now always excluded by `BaseEventHandler._is_excluded` (also in include-only mode). Previously their own "added" events left a ghost row in the pending queue and a stale path in the known-file index after the download finished, and a temp-to-temp rename (`.crdownload` -> `.part`) was recorded as "renamed". Finishing a download is still recorded as "added" under the final name. **Behaviour change:** in-progress downloads no longer appear in the history. (The backup engine's own exclude rules are unchanged.)
- A folder rename that moves some files out of scope (e.g. new path matches `build/*`) recorded nothing for them and left their old paths in the known-file index; they are now recorded as "deleted".
- Tests: `tests/test_handlers_regressions.py`.

### Fixed - code review (2026-10-27, event handlers)
- Deleting a folder produced a single "deleted" row for the folder instead of one per file on Windows: watchdog's Windows backend cannot tell what a removed entry was and always emits `FileDeletedEvent` (`is_directory=False`), so the known-file-index expansion in `DeleteEventHandler` never ran. A "file" deletion whose path is not a known file but has known files below it is now treated as a folder deletion.
- Moving/renaming a folder recorded every file several times (history rows and `on_change` callbacks): the folder walk in `RenameEventHandler` recorded each file, then watchdog's own per-item follow-up events (one for every file and sub-folder of a recursive move) recorded it again, and each nested folder was walked again. Items covered by the walk are now claimed for 60 s and skipped once when their event arrives.
- `BaseEventHandler._record` now ignores events once the handler is closed. An observer thread still busy with an event (e.g. the 5 x 500 ms SMB retries on a delete) when a watch was stopped or restarted could re-fill the pending queue / history of the stopped watch.
- Tests: `tests/test_handlers_regressions.py`.

### Fixed - code review (2026-10-23, fourth pass)
- Stopping or restarting a watch within 1.5 s of a folder being dropped into it left the folder-expansion timer running; it then wrote rows into the stopped watch's pending queue. `WatcherManager.stop()` now calls a new `close()` on the handlers, which cancels the timers and aborts a walk in progress.
- `pip install` left `templates/*.html` out of the wheel (the folder was not a package), so the API dashboard failed with `TemplateNotFound`. `templates/__init__.py` added, declared as package data and added to the release-zip allowlist.
- `transport_utils`: the `verify_ssl=False` SSL context was a lambda that raised `TypeError` if ever called; a bare `except:` in the FTP cleanup is now `except Exception`.
- `translations/ja.json`: the CPU-limit suffix had a stray leading space compared with its English source. New guard test for edge whitespace.
- Tests: `tests/test_review_2026_10_23_b.py`.

### Fixed — code review (2026-10-23, third pass)
- `config_manager.load()`: a transient read error (file locked by antivirus / a concurrent write on Windows) was treated as a corrupt config and restored an older auto-backup over it, or reset to defaults and saved. Only genuine corruption (invalid JSON/encoding) triggers recovery now; read errors are retried and never write to disk. Recovery can no longer recurse endlessly.
- `config_manager`: watch/section defaults are deep-copied (dict defaults were shared between every watch); `add_watch` no longer aliases `default_exclude_patterns`; `remove_watch` also deletes per-destination snapshots (`<id>_<dest>.json`); a malformed schedule `days` value no longer raises.
- `integrity_scheduler`: the next tick called `isRunning()` on an already-deleted worker (RuntimeError inside a Qt timer slot), and `deleteLater` was triggered from inside `run()`. The worker is now waited on and released safely.
- AES-256-GCM decryption now rejects truncated data (missing EOF marker / incomplete chunk) instead of returning a silently shortened plaintext, and removes any partially written output file.
- Manifest / hash files are read with explicit encodings; an empty `BACKUP.sha256` is reported instead of raising.
- API: with `BACKUPSYS_TRUSTED_PROXY=true` the client IP is now taken from the proxy-appended end of `X-Forwarded-For` (the leftmost entry is client-controlled and let attackers bypass the OTP lockout / rate limits). Set `BACKUPSYS_PROXY_HOPS` if more than one proxy sits in front (default 1).
- API: failed dashboard password attempts are throttled per IP (`BACKUPSYS_LOGIN_FAIL_LIMIT`, default 10 per 5 min); session cookie is `SameSite=Lax` (`BACKUPSYS_SESSION_SECURE=true` adds `Secure`).
- `tests/test_i18n.py`: `unittest.main()` moved to the end so every test class runs when executed as a script. New regression tests: `tests/test_review_2026_10_23.py`.

### Fixed — include-only patterns & i18n (2026-10-23, second pass)
- Include-only ("!pattern") rules were compared as literal file names in the watch root only, so a rule such as `*.docx` (the example shown in the watch dialog) made the real-time watcher drop EVERY event of the watch - no history rows, no pending changes - while the backup engine and the polling watcher honoured it. Include-only rules now follow `backup_engine._is_excluded`: globs / path rules (`*.docx`, `docs/*.md`) match the name or relative path at any depth; a plain name (what a single-file watch adds) still only matches directly in the root. The same logic (`handlers.base.include_only_excluded`) is used by the UNC change-notify filter.
- With an include-only glob, folders dropped/moved/renamed into a watch were pruned before their files were examined (so nothing was expanded). Directories are no longer pruned by include-only rules when a glob could match inside them.
- i18n: a translation file that failed to load (corrupt JSON, briefly locked) was re-read and re-logged on EVERY `tr()` call (thousands per UI refresh). A failed load is now retried at most every 5 s.
- Tests: include-only regression tests in `tests/test_handlers_regressions.py`, failed-load back-off test in `tests/test_i18n.py`.

### Fixed — handler review (2026-10-23)
- A finished browser download (`x.pdf.crdownload` -> `x.pdf`) was recorded as "renamed" because `.crdownload` is not in the default exclude list, so the "always added" rule never ran. It is now recorded as "added" whether or not the temp suffix is excluded.
- Path-style exclude patterns (`cache/*.dat`) never matched in the watcher (real-time handlers and the UNC notify filter) although the backup engine honours them, so files the backup skips still produced history rows. The watcher now matches them against the relative path too.
- A folder moved/dragged into a watched folder produced no history rows (Windows reports only the folder; the add handler skipped directories). The folder is now expanded after a 1.5 s delay and each file is recorded as "added". Files that already produced their own event (slow copies) are not recorded twice; capped at 5000 files.
- Folder moves/new folders wrote `history.json` once per file (load + rewrite of up to 5000 rows each time, all under the global watcher lock). History is now written once per batch and outside `watcher._lock`.
- `scripts/create_release_zip.py` listed test files by hand, so newer tests (`test_regressions_2026_10.py`, `test_i18n_coverage.py`) never reached the source zip. They are now listed; `test_regressions_2026_10.py` was rewritten (BOM config, truncated config, env secret not saved, non-ASCII `_safe_eq`).
- Added `tests/test_handlers_regressions.py`.
- Known limitation: deleting a whole folder (e.g. to the Recycle Bin) still records nothing for the files inside; the file list would have to come from the last backup manifest.

### Fixed — event handlers / i18n review
- SMB attribution (NetFileEnum fallback) now only names a user who has the changed file open; previously any other user's open file on the server could be blamed. Deletes (file already closed) are left unattributed.
- Moving/renaming a folder now records each file inside it (Windows reports only the folder). Capped at 5000 files; SMB session snapshot is shared across the batch.
- A browser-download temp file (`*.crdownload`, `*.part`, ...) renamed to its final name is recorded as "added" instead of "modified".
- `\\?\C:\...` extended local paths were mistaken for an SMB host named "?", causing needless NetSessionEnum retries; `\\?\UNC\host\share` is now parsed correctly.
- Pending-queue de-duplication is case-insensitive on Windows.
- i18n: blank translations fall back to English; failed translation loads are not cached; `ja_JP` / `en-US` style language codes are accepted.
- Tests: watcher tests no longer write fake events into the real `history.json`.

### Fixed — review pass (config, API auth, watcher, i18n)
- `config_manager.load()`: a `config.json` saved with a UTF-8 BOM (e.g. edited in Notepad) was treated as corrupt and replaced by a backup/defaults; a file truncated mid-character raised an uncaught `UnicodeDecodeError` instead of recovering from the rotating backups. Both now load/recover correctly. A non-numeric schedule `days` value or a `null` watch `destination` no longer crashes `load()`.
- API: `hmac.compare_digest()` was given `str` values, which raises `TypeError` (HTTP 500) for any non-ASCII input, so a Japanese dashboard password could never log in. Dashboard login, HTTP Basic, `X-BackupSys-Key` and request-signature checks now compare UTF-8 bytes via `_safe_eq()`.
- Watcher: restarting a dead observer on a UNC watch started a second `__unc_poll` thread while overwriting the first one's stop event, so the old thread could never be stopped and every change was reported twice. `_start_polling` now retires the previous thread, and a half-started observer is cleaned up if `start()` falls back to polling.
- i18n: the "snapshots scanned / unreadable" detail on the file-search status line was hardcoded English; now translated (ja.json updated).
- Security: environment-variable secrets (`BACKUPSYS_EMAIL_PASSWORD`, `BACKUPSYS_ENCRYPT_KEY_*`, `BACKUPSYS_WEBHOOK_URL`, `BACKUPSYS_PAUSE_ON_METERED`) were merged into the dict returned by `load()`, so any load → edit → `save()` wrote them to `config.json` in plain text. `save()` now restores the on-disk value for any field that still equals its env-supplied value; values the user typed are saved normally.
- "renamed" history/pending entries were always recorded with size 0 (the source path no longer exists); the destination is now measured.
- Added `tests/test_regressions_2026_10.py` and `tests/test_i18n_coverage.py` (fails if a literal `tr()` string lacks a ja.json entry or placeholders differ).

### Added — Start with Windows on by default for new installs
- On the very first launch of the packaged .exe (running as administrator), "Start with Windows" is enabled automatically. Existing installs are unchanged, and unticking it in Settings is respected.

### Fixed — tray icon missing after reboot
- "Start with Windows" checkbox always came back unticked and never registered startup: the PyQt6 `stateChanged` int was compared to `Qt.CheckState.Checked`, so ticking called the disable path. Now uses `clicked` + `isChecked()` and re-reads the real state afterwards.
- "Start with Windows" used the HKCU Run key, which Windows will not use for an app that requires Administrator (this app self-elevates), and in the .exe build it also registered a bogus script argument. It now creates a Scheduled Task (at logon, highest privileges, 20 s delay, allowed on battery). Old Run-key entries are migrated automatically. At logon the app waits for the tray to exist and starts hidden in the tray.

### Fixed — scheduled backup re-ran after restart
- A time-of-day schedule that had already run (e.g. 14:30) fired again when the app was reopened within 5 minutes (PC shutdown/reboot). Fired slots are now saved to `sched_fired.json` and also skipped if the watch's last backup is at/after the slot time.
- Added catch-up: if the PC was off at a scheduled time, one backup runs after the app opens (any time later the same day, only for watches that already have a baseline backup). Toggle: Settings > "Run a missed scheduled backup when the app starts" (`schedule_catchup`, default on).

### Fixed
- Sync mode: same-size edits on local sources were skipped (stale copy left in destination).
- Adding an SFTP/FTP source watch raised TypeError after the watch was saved.
- `config_manager.load()` shared nested objects with DEFAULT_CONFIG and crashed on a non-numeric `interval_min`.
- Watcher: `stop()` / dead-observer restart never cancelled debounce timers; restart dropped `smb_audit_cfg`, `source_type` and the auto-excluded destination subfolder.
- Auto backups now re-stat a rename's destination path.
- Protected-path check no longer blocks siblings such as `/dev-projects`.
- Pre-backup hook failure returns a normal failed result and cleans up the remote-source temp dir.
- Nested destination-in-source detection works on Linux/macOS.
- `clone_watch` copies destination and remaining per-watch settings.

### Fixed — bug-hunt pass
- **`config_manager.load()` handed every caller the same cached dict**, so an in-place edit that was never saved leaked into all later `load()` calls. It now returns a deep copy, and the cache is stamped with the mtime read *before* the file is parsed (a write landing mid-load can no longer be cached under the newer mtime).
- **SFTP upload checked for `paramiko` before validating the config**, so a missing host/username was reported as "paramiko not installed". Config is validated first.
- The "last backup" timestamp format in one history view bypassed `tr()` and stayed in English format under the Japanese UI.
- Added `test_load_returns_independent_copies`.

### Fixed — Admin "Watches" table, Dashboard, "schedule set but nothing runs"
- **Admin → Watches**: Status, Duration, Next Backup, Runs, Failed and Size were always blank (the cells read keys such as `runs`/`size`/`next_backup` that config.json never contains). They now use the real fields (`last_backup_status`, `last_backup_duration`, `backup_count`) plus the backup history, and Next Backup is computed from the schedule/interval.
- **Dashboard**: every run was put into an "unknown" day (history entries use `started_at`, the code read `timestamp`), and runs with status `failed` / `partial_failure` were not counted as failures (shown as "Cancelled" instead). Both fixed.
- With "Run at times" set but **"Enable auto backup" unticked** nothing runs (correct), but the UI said `Next: 13:04` / "Manual backups only". The banner now warns that the schedule is not active; the card says "Auto backup is off".

### Fixed — stale stats, SYNC badge, log noise
- **A watch could show "Never backed up · 0 backup(s)" right after a successful run** (seen on the second, queued watch with a green check). `_on_backup_done` wrote the whole in-memory config back with `config_manager.save(self.cfg)`; when that copy was stale (queued watch finished on its worker thread first, or `_load_config()` failed) it overwrote the worker's `last_backup`/`backup_count`. It now does a fresh read-modify-write of only the per-run fields (`_patch_watch_on_disk`).
- The **SYNC / PAUSED / change-count badges** stretched into tall squares while a backup was running (the card grows); they are now fixed-size and vertically centred.
- `[_dest_event_suppressed]`, `SUPPRESSED by hook` (handlers + watcher) moved from INFO to DEBUG — a single file produced 10+ INFO lines during a backup.

### Fixed — audit (SACL) safety, banner and log noise
- **SACL setup no longer audits a whole drive.** For a watched `D:\backups` the app also put a recursive audit rule on the parent `D:\`, i.e. every write/delete on the entire drive was audited (Security-log flood and I/O overhead — risky on a customer's server). Drive roots are now skipped for the parent rule.
- **The Security event log is never shrunk.** `wevtutil sl /ms:N` sets the size unconditionally (the old comment claimed it was a no-op when the log was already bigger). It is now only changed when the current maximum is smaller than 500 MB (all five call sites).
- The "Auto Backup ON" banner no longer says "Every 30 min" when a time-of-day schedule is active; it shows the scheduled times (or "Per-watch schedules").
- The per-watch "Next:" label now says which day (`Next: tomorrow 16:21`) instead of a bare time that looked stale right after a run.
- Per-event diagnostics (`FINGERPRINT-CHECK`, `MODIFIED-SUPPRESS-CHECK`, `PRE-STAMP`, `UNC host extraction`, the UNC poll step messages, …) moved from INFO to DEBUG to shrink the normal log.

### Fixed — scheduling and slow network backups
- **"Run at times" never started a backup when set globally** (Admin Settings → General): the early-exit pre-check consumed the trigger, so the per-watch loop never saw it. With several watches on one time only the first fired. Matching is now side-effect free and each (watch, day, time) fires once.
- A scheduled time is now caught up for 5 minutes after the scheduled minute (was ±5 s), so a busy/blocked UI thread (e.g. a slow SMB share) no longer silently drops the day's backup.
- Robocopy progress poll walked the **entire destination tree every 0.25 s** (rglob + stat per file). It is now rate-limited (cost-adaptive) and uses `os.scandir`. Big win on SMB destinations that already hold many files.
- UNC watcher poll: a scan that timed out after 60 s was abandoned but kept running (up to 2 h), while a new full scan started every 15 s, piling up scans that competed with the copy. The abandoned scan is now cancelled.
- Logging: every directory scan wrote all its entry names at INFO, and each UNC poll logged every file name of the share. Now DEBUG-only / count-only (less I/O and CPU, and no customer file names in normal logs).

### Fixed — packaging
- `pyproject.toml` build backend was `setuptools.backends.legacy:build` (does not exist), so `pip install .` failed; now `setuptools.build_meta`.
- Built wheels contained only `handlers/`; the top-level modules (incl. the `backupsys_cli` entry point) and `translations/*.json` are now packaged.
- `test_put_file_called_per_non_metadata_file` no longer depends on whether `webdavclient3` is installed.

### Fixed — watcher exclusion / i18n
- Exclude patterns are now matched against the path **below the watch root**; a parent
  folder named like a pattern (e.g. `logs`, `build`) no longer silences the entire watch.
- Single-file watches no longer report same-named files in subfolders, and the filename
  match is case-insensitive on Windows (the OS may report a different case than the config).
- `tr()` falls back to the English source when a translation's placeholders are malformed,
  instead of showing a raw `{name}`.

### Changed — no-delete policy
- BackupSys now **never deletes files**; it only backs up. Removed: the size-mismatch
  delete of the destination copy (now renamed to `*.partial-<timestamp>`), the
  `rmtree` of the partial backup folder after a failed run (now kept), the Google
  Drive `.gz` pre-upload sweep, and retention cleanup (`cleanup_old_backups`,
  `cleanup_rclone_backups` / `rclone purge`) which are now no-ops. Old backups must
  be removed manually. Internal temp/state files are still housekept.
- i18n: `translations/en.json` overrides now work; malformed translation files are ignored.

### Fixed
- **Atomic saves were never recorded** — a rename from an excluded temp name to a
  tracked name (`report.tmp` → `report.docx`, `*.crdownload` → final file, editor
  swap files) was dropped because only the *source* path was checked against the
  exclude list.  For single-file watches this meant every save was lost.  The
  destination is now recorded as `modified` (`handlers/rename_handler.py`).
- **Suppressed events still paid for the SMB snapshot** — the suppression hook ran
  *after* `NetSessionEnum` (up to 5 × 500 ms of retries for deletions), blocking the
  watchdog observer thread for events that were then thrown away.  Suppression now
  runs first (`handlers/base.py`).  `on_change` callback errors are now logged
  instead of silently swallowed.
- **Setup wizard reported PyQt as missing** — `verify_install()` imported `PyQt5`
  although the app and `requirements_desktop.txt` use PyQt6, so a correct install
  was always reported as failed.
- **Headless CI could not collect tests** — `test_integrity_scheduler.py` stubbed
  PyQt5 (not PyQt6), and the `MainWindow` test stub subclassed a `MagicMock`
  instance.  Tests now run with no Qt installed.
- **Japanese UI showed English for 5 screens** — `ja.json` keys had drifted from the
  source strings after restore/WebDAV text was removed (destinations help, "what's
  new", remote-upload verify, key-generated notice, integrity-check tooltip).  Also
  added missing translations for the auto-shutdown dialog and key-rotation progress.
- `BACKUP.sha256` / `MANIFEST.json` were written with the platform default encoding
  (cp932 on Japanese Windows); now explicitly UTF-8.
- `pyproject.toml` version was 1.1.8; now matches `APP_VERSION` (1.1.10).

- **Post-backup verification always failed** — `verify_after` called a removed
  function (`verify_restore_integrity`), so every verified backup was reported as
  failed.  It now re-hashes the finished backup with `validate_backup()`.
- **Saving an FTP destination crashed** (`NameError: path`) because of an orphaned
  code block left in `_DestinationEntryDialog.get_dest()`.
- **Destination-folder event suppression never ran** (`_sup_logger` undefined), so
  files written by a backup could show up as spurious history rows.
- **Auto-shutdown after backups crashed** — `ShutdownCountdownDialog` was missing.
- **SMB "local-actor rescue" attribution** raised `NameError` (`_LAR_SOLE_TP_WINDOW`).
- **CLI integrity scan** raised `NameError` on an unreadable manifest (no `logger`).
- **Release zip omitted `i18n.py`, `handlers/` and `translations/`**, producing a
  source package that could not start; `build_exe.py` now also bundles `handlers`.

### Removed
- All remaining restore code: `download_from_https` / `download_from_rclone`, the API
  `GET /manifest` and `GET /files/<path>` endpoints, and the related tests.

---

## [1.1.8] — 2026-05-04

### Security & Reliability
- **`/backup/upload` rate limiting** — The upload endpoint now has its own
  sliding-window rate limiter (default 30 req / 60 s per IP), independent of
  the event endpoint.  Tune via `BACKUPSYS_UPLOAD_RATE_LIMIT` and
  `BACKUPSYS_UPLOAD_RATE_WINDOW_SEC` environment variables.

- **Flask `MAX_CONTENT_LENGTH` enforced at stream level** — Previously the
  250 MB per-file cap was checked via `request.content_length`, which clients
  using chunked transfer encoding could bypass by omitting the header entirely.
  `app.config['MAX_CONTENT_LENGTH']` is now set so Werkzeug enforces the limit
  before the view function runs.  A JSON `@app.errorhandler(413)` is registered
  so chunked-upload rejections return `{"error": "..."}` instead of an HTML page.

- **Total server-side storage quota** — New `BACKUPSYS_STORAGE_QUOTA_BYTES`
  environment variable (default: 0 = unlimited).  When set, the upload handler
  sums all bytes in `FILES_DIR` and rejects new uploads with HTTP 507 once the
  quota is reached, preventing a single client from filling the disk with
  thousands of small files.

- **`WEB_CONCURRENCY` > 1 startup warning** — If a hosting platform injects
  `WEB_CONCURRENCY` > 1 into the environment, the server now logs a loud
  WARNING at startup naming the actual multiplied effective rate limit, rather
  than silently allowing proportionally more traffic per client.

- **`.env` auto-load for API server** — `backupsys_api.py` now calls
  `load_dotenv()` at import time (via `python-dotenv`, added to
  `requirements_api.txt`).  Values in a `.env` file are picked up without
  needing to `source` it manually before starting gunicorn.

- **`pyproject.toml` desktop extras completed** — `pip install backupsys[desktop]`
  previously silently omitted `watchdog`, `psutil`, `python-dotenv`, `keyring`,
  `webdavclient3`, and `pywin32` (Windows).  All are now listed in
  `[project.optional-dependencies].desktop` with correct platform markers.

### Added
- **Day-of-week scheduling** — `backup_schedule_times` (global) and `schedule_times`
  (per-watch) now store `{"time": "HH:MM", "days": <bitmask>}` objects instead of
  plain strings.  The `days` field is a 7-bit bitmask (bit 0 = Monday … bit 6 = Sunday;
  127 = every day).  The Settings and Edit Watch UIs now show a row of Mon–Sun
  checkboxes alongside each HH:MM entry so you can restrict a fire-time to weekdays,
  weekends, or any custom combination.  Existing plain `"HH:MM"` entries in
  `config.json` are migrated transparently on first load (treated as `days: 127`).

- **Cross-watch file search** — A new **🔍 File Search** tab in the History window
  lets you search for any filename or path fragment across every watch's backup
  snapshots simultaneously.  The search scans all `MANIFEST.json` files in the
  configured destination(s) and returns the watch name, backup date, relative
  path, file size, and backup directory for each hit.  Results are sortable by
  any column.  Optionally filter to a single watch via the dropdown.  Per-watch
  destination overrides are also searched.

- **`backupsys_api.py`** — Flask backend deployable to Railway, Render, or
  Fly.io.  Provides authenticated backup-event ingestion (`POST /backup/event`),
  event history (`GET /backup/events`), admin stats (`GET /admin/stats`), an
  OTP flow (`POST /otp/request` + `/otp/verify`), and a connectivity ping
  (`POST /ping`).  Features: HMAC-SHA256 request signing, 1 OTP/60 s rate
  limiting, 5-attempt lockout (15 min), rotating event log (1 000 rows),
  SQLite persistence with WAL mode, per-request API log table.  Replaces the
  stub that was described in the v1.0.0 changelog but never shipped.

### Fixed
- **`GITHUB_REPO` / `GITHUB_RELEASES_URL` constants in `desktop_app.py`** —
  The GitHub repo URL was previously hardcoded as a string literal at line 5910.
  Moved to two named constants at the top of the constants block so the repo
  can be changed without hunting through the codebase.  `GITHUB_REPO` is the
  `owner/repo` slug; `GITHUB_RELEASES_URL` is derived from it automatically.

- **rclone retention now actually runs** — `cleanup_remote_backups()` in
  `transport_utils.py` previously returned a static "skipped" result for
  rclone destinations.  Replaced with a new `cleanup_rclone_backups()` function
  that uses `rclone lsd` to list backup folders, identifies folders older than
  `retention_days` by their `YYYYMMDD_HHMMSS` name prefix, and deletes them
  with `rclone purge`.  Partial failures (per-folder purge errors) are
  collected and reported without aborting the rest of the cleanup.  The amber
  "retention not supported" warning label in the global settings is updated to
  a blue informational note reflecting the new behaviour.

- **Per-watch bandwidth override in Edit Watch dialog** — The bandwidth throttle
  schedule was previously only configurable in global settings.  The Edit Watch
  dialog now includes a dedicated "Bandwidth Override" group with a max MB/s
  spinner (0 = use global) and a per-watch schedule table (start/end/limit
  rows).  `BackupWorker` now picks the per-watch values when `max_backup_mbps >
  0`, falling back to global otherwise.  Values are persisted to the watch dict
  as `max_backup_mbps` and `bandwidth_schedule`.

- **Backup Queue panel in History window** — `backup_queue.json` was persisted
  by `config_manager.py` but had no GUI representation.  A third "Queue" tab is
  now shown in the History window displaying all pending items (watch name,
  triggered-by reason, queued-at timestamp).  The tab label shows the live item
  count.  A Refresh button re-reads the JSON from disk.  `MainWindow._open_history()`
  now passes the current queue to `HistoryWindow`.

- **Flask API `machine_id` tracking** — All desktop clients previously shared
  one `BACKUPSYS_API_KEY` with no way to distinguish which machine sent an
  event.  `_send_webhook()` now includes a `machine_id` field (resolved via
  `socket.gethostname()`) in every payload.  `POST /backup/event` accepts and
  stores `machine_id`.  `GET /backup/events` supports a `?machine_id=` query
  filter.  `GET /admin/stats` now returns a `machines` array with per-machine
  totals, failure counts, and last-seen timestamps.  A zero-downtime SQLite
  migration (`ALTER TABLE ADD COLUMN`) ensures existing databases are upgraded
  on first start without data loss.

- **`_is_excluded` in `backup_engine.py` did not honour `!`-prefixed include
  patterns** — `watcher.py` supports a whitelist syntax where patterns
  prefixed with `!` mean "only back up files matching this name/glob".  The
  backup engine's `_is_excluded()` had no knowledge of this prefix and treated
  `!*.docx` as a literal exclude glob, causing the watcher and the engine to
  disagree on which files were in scope.  Fixed: `_is_excluded()` now splits
  patterns into `include_only` (prefix `!` stripped) and `exclude_only` lists.
  When any include-only pattern is present the function operates in whitelist
  mode — files are excluded unless they match at least one include rule.
  Otherwise the original blacklist behaviour is unchanged.  This fix is
  consistent with the `watcher.py` logic and applies to `build_snapshot()`,
  the watcher fast-path, and `estimate_backup_size()`.

## [1.1.5] — 2026-04-24

### Fixed
- **`AttributeError: 'HistoryWindow' object has no attribute '_filter'`** — clicking
  "Clear dates" in the History window crashed the app. `_clear_dates()` called
  `self._filter()` which does not exist; the correct method is `self._filter_changes()`.
  One-line rename fix.

- **`RuntimeError: wrapped C/C++ object of type QComboBox has been deleted`** — opening
  the Admin panel crashed immediately on `_load_values()` when trying to call
  `self.dest_type_combo.setCurrentIndex(idx)`.  Root cause: `_build_ui()` created the
  `QTabWidget` and all intermediate container widgets (`general_inner`, `general`,
  `watches_tab`, `cloud_tab`, `notif_inner`, `notif_scroll`) as bare local variables.
  When `_build_ui()` returned, Python's garbage collector was free to delete these objects
  because no Python-level reference kept them alive — even though Qt's C++ side still
  owned the widget tree.  This invalidated the C++ wrapper for `dest_type_combo` (which
  lives inside `general_inner`) before `_load_values()` even ran.

  Fix: all seven intermediate container objects are now stored on `self` (`self._tabs`,
  `self._general_inner`, `self._general_scroll`, `self._watches_tab`, `self._cloud_tab`,
  `self._notif_inner`, `self._notif_scroll`) so Python keeps their wrappers alive for
  the lifetime of the dialog.  Local aliases (e.g. `tabs = self._tabs`) are kept so the
  rest of `_build_ui()` is unchanged.

## [1.1.4] — 2026-04-24

### Fixed
- **`AttributeError: 'HistoryWindow' object has no attribute 'table'`** — clicking the
  **History** button crashed the app immediately.  `HistoryWindow._build_ui()` was
  missing three things:

  1. **`self.tabs = QTabWidget()` never created** — `_build_change_history_tab()` calls
     `self.tabs.addTab(...)` but the `QTabWidget` instance was never instantiated in
     `_build_ui()`, so any access to `self.tabs` raised `AttributeError`.

  2. **`_build_change_history_tab()` never called** — `_build_ui()` called only
     `_build_backup_history_tab()`.  Because `_build_change_history_tab()` is what
     creates `self.table`, it was never set on the object, causing the crash when
     `_populate_changes()` tried to use it immediately after.

  3. **`_build_backup_history_tab()` never added its tab** — the method built its
     widget but never called `self.tabs.addTab(tab, "Backup History")`, so the Backup
     History tab would have been silently absent from the UI even if the crash were
     otherwise avoided.

  Fix: `_build_ui()` now creates `self.tabs`, adds it to the layout, and calls both
  builder methods in order (Change History first, Backup History second).
  `_build_backup_history_tab()` now concludes with `self.tabs.addTab(tab, "Backup
  History")`.

## [1.1.3] — 2026-04-24

### Fixed
- **`NameError: name 'QPlainTextEdit' is not defined`** — clicking the **Logs** button
  crashed the app with an unhandled exception because `QPlainTextEdit` was used in
  `LogViewerDialog._build_ui()` (line 8595) but was never included in the top-level
  `from PyQt5.QtWidgets import (...)` block.  Added to the main import.

- **`QDateEdit` and `QDate` also missing from imports** — the backup history filter UI
  (`HistoryDialog`) instantiates `QDateEdit` and calls `QDate.currentDate()` / `QDate(y,
  m, d)` (lines 7922–7934, 8222–8223).  Neither was in the import block: `QDateEdit`
  belongs in `PyQt5.QtWidgets` and `QDate` belongs in `PyQt5.QtCore`.  Both added.
  Without this fix, opening the History panel would have triggered the same crash class.


### Fixed
- **`config.template.json` still missing `dest_rclone` block** — the v1.1.1 changelog
  entry claimed this was fixed, but the block was absent from the released file.
  Added `dest_rclone` with `remote`, `path`, and a `__note` explaining how to obtain
  the remote name from `rclone config`.

- **Google Drive missing from watch-level destination combo** — the `dest_type_combo`
  in Settings listed Local, SMB, SFTP, FTPS, FTP, HTTPS, rclone, and WebDAV, but Google
  Drive was accessible only through the separate Settings → Cloud tab, creating an
  inconsistent and confusing experience.  Added "Google Drive" as index 8 in the combo.
  Selecting it shows a concise panel directing users to the Cloud tab for OAuth setup and
  watch assignment.  The `idx_map` (load) and `dest_map` (save) are updated accordingly,
  and the "cloud"/"gdrive" dest_type values now correctly map to index 8 so existing
  configs round-trip without resetting.

- **README destination list incomplete** — the header and `dest_type` config table
  omitted FTP/FTPS, WebDAV/Nextcloud/ownCloud, rclone, and Google Drive.  Both are now
  updated to list every supported destination type.


## [1.1.1] — 2026-04-24

### Fixed
- **CLI: `rclone` destination silently ignored** — `backupsys_cli.py` cmd_backup now
  correctly builds the `rclone` cloud config from `dest_rclone` in `config.json` when
  `dest_type` is `rclone`.  Previously the rclone config was never passed to
  `backup_engine.run_backup`, so backups ran locally and the rclone upload step was
  never reached.

- **Remote retention skipped for WebDAV and rclone** — `cleanup_remote_backups()` in
  `transport_utils.py` handled SFTP / FTP / SMB retention but fell into a bare `else`
  for all other types, returning `ok=True, deleted=0` for WebDAV and rclone.  Both now
  have explicit named cases with informative skip messages (matching the existing HTTPS
  behaviour), and will no longer silently suppress retention warnings.

- **`config.template.json` missing `dest_rclone` block** — every other destination
  (SFTP, FTP, SMB, HTTPS, WebDAV) had a template section; rclone was absent.  Added
  `dest_rclone` with `remote`, `path`, and a `__note` explaining where to get the
  remote name from `rclone config`.

- **Pre-existing syntax errors** — two bugs introduced upstream were corrected:
  a stray `)` on line 1178 of `backup_engine.py` that prematurely closed the
  `run_backup()` signature, and escaped single-quote sequences (`\'`) inside
  double-quoted f-strings in `desktop_app.py` that caused a parse error.

### Added
- **`APP_VERSION` out of sync with CHANGELOG** — `desktop_app.py` reported
  `"1.1.0"` while the changelog had advanced to `1.1.5`. The in-app version
  label, update-check comparison, and User-Agent header were all showing a
  stale version. Bumped to `"1.1.5"`.

- **`is_metered_connection()` false positives on public Wi-Fi** — the previous
  implementation queried `Get-NetConnectionProfile.NetworkCategory` and treated
  `"Public"` as metered. `NetworkCategory` is a *Windows Firewall profile*
  setting (Public / Private / Domain) and has nothing to do with data billing.
  Any coffee-shop or hotel Wi-Fi would match, causing auto-backups to be silently
  skipped on unlimited connections. Fixed by switching to the correct WinRT API:
  `NetworkInformation.GetInternetConnectionProfile().GetConnectionCost()`.
  A connection is now only considered metered when `NetworkCostType` is
  `Fixed` (data-capped) or `Variable` (pay-per-byte).

- **`config.template.json` missing `dest_rclone` block** — rclone is a fully
  supported destination type but the config template had no example entry.
  Added a `dest_rclone` block with `remote`, `path`, and a `__examples` map
  covering common rclone remotes.

- **`setup_wizard.py` used legacy SFTP key names** — the wizard wrote
  `dest_sftp` using old keys (`user`, `pass`, `path`, `keyfile`, `key_pass`)
  that differed from the canonical names in `config.template.json` and the
  Settings UI (`username`, `remote_path`, `key_path`, `key_passphrase`).
  Fixed to use canonical names. Also expanded the previously empty `dest_ftp`,
  `dest_smb`, and `dest_https` stubs, and added missing `dest_webdav` and
  `dest_rclone` blocks so wizard-generated configs match `config.template.json`.

- **README stale `.env` instruction** — the Environment Variables section
  referenced `"rename _env → .env"`. No `_env` file is included in releases;
  the file ships as `.env.example`. Removed the stale reference.

- **Duplicate `[1.0.0]` section in CHANGELOG** — the initial-release entry
  appeared twice. The second copy was a stale paste artifact. Removed.

---

## [1.1.0] — 2026-04-23 (patch: improvements)

### Added
- **Pre/post backup script hooks per watch** — `pre_backup_cmd` and `post_backup_cmd`
  fields on each watch (Settings → Edit Watch → Backup Hooks).  The pre-hook runs before
  the backup starts; failure aborts the backup.  The post-hook runs regardless of outcome;
  failure is logged but does not change the backup result.  Post-hook receives
  `BACKUPSYS_STATUS`, `BACKUPSYS_WATCH`, and `BACKUPSYS_WATCH_ID` environment variables.

- **Google Drive folder picker** — after OAuth, users are prompted to choose which Drive
  folder receives their backups instead of always uploading to the root.  A "Browse…"
  button in Settings → Cloud allows changing the folder without re-authenticating.

- **Backup size estimate** — before a manual backup starts, a background thread estimates
  how many files and bytes will be transferred and logs the result ("📊 Estimate:  ~N
  file(s)  ·  ~X MB  (incremental)").  Runs concurrently and never blocks the backup.

- **Backup window stop time** — `backup_window_end` global setting (HH:MM).  Auto-backups
  that would *start* after this time are silently skipped until the next day.  Pair with
  "Run at times" to confine backups to a specific window (e.g. 02:00–06:00).
  Configurable in Settings → General → "Stop by".

- **Config export** — Settings → General → "Export Config…" saves a redacted copy of
  `config.json` (passwords stripped) to a path of your choice.  Use this to back up your
  watch list or transfer settings to another machine.

- **Per-watch last-backup status indicator** — every watch card now shows a coloured icon
  (✔ green / ✘ red / — grey) next to the "Last backup" line indicating whether the most
  recent run succeeded or failed.  Updates live when a backup completes.

- **Crash notifications** — if the app crashes with an unhandled exception, it attempts to
  fire the configured email and webhook notifications before showing the error dialog and
  exiting.  This means overnight crashes are reported the same way backup failures are.

- **v1.0.x → v1.1.0 migration notice** — first launch after upgrading shows a one-time
  dialog listing everything that changed and confirming no manual migration is needed.

### Fixed
- `smbprotocol` is now an unconditional dependency (was commented out, causing silent
  SMB failures on fresh installs on any platform).
- `webdavclient3` is now a required dependency rather than optional; the stdlib urllib
  fallback was insufficient for Nextcloud edge cases.
- `pywin32` comment updated to clarify the `sys_platform` marker handles platform
  detection automatically — no manual uncomment required.

### Changed
- `config.template.json` now includes `backup_schedule_times`, `backup_window_end`, and
  `dest_webdav` sections so new installs have a complete starting configuration.

---

## [1.0.1] — 2026-04-23

### Added
- **Dry-run / preview mode** — `backup_engine.run_backup(..., dry_run=True)` scans the
  source and builds the full change list without copying any files.  CLI: `python
  backupsys_cli.py dry-run --watch "Name" [--verbose]`.  GUI: new **Dry Run** button on
  every watch card opens a summary dialog showing files that *would* be copied.

- **File size exclusion per watch** — `max_file_size_mb` field on each watch.  Files
  larger than the limit are silently skipped and reported in `failed_files` so you can
  see what was omitted.  Configurable in Settings → Edit Watch → "Skip files over".

- **Per-watch storage quota** — `max_backup_bytes` field.  Before launching a new backup
  the engine checks total disk usage for that watch; if the quota is exceeded the backup
  is refused with a clear tray notification and log entry.  Configurable in Settings →
  Edit Watch → "Storage quota".

- **System idle detection** — `idle_threshold_cpu` global setting (0–100%).  Auto-backups
  are deferred while CPU usage exceeds the threshold; they resume automatically once the
  system is idle again.  Requires `psutil` (already in requirements).  Configurable in
  Settings → General → "Idle threshold".

- **Post-upload file-count verification** — SFTP and FTP upload functions now compare the
  number of files confirmed uploaded against the number of local files.  A mismatch is
  logged as a warning and returned in the result dict (`warning` key) so the UI can
  surface it to the user.

- **pywin32 now installed by default** — uncommented in `requirements_desktop.txt` so VSS
  (Volume Shadow Copy) works out-of-the-box on a fresh install.  Previously VSS failed
  silently because pywin32 was commented out.

- **Improved tray notifications** — backup failure now uses `QSystemTrayIcon.Warning` (amber
  icon) instead of `Information` (blue icon) and shows for 5 seconds.  Success notifications
  now include the backup size.  Cancelled backups get a separate neutral message.

### Changed
- **VSS failure messages upgraded from DEBUG to WARNING** — users now see a clear log line
  explaining that pywin32 or Administrator privileges are required for VSS, rather than a
  silent debug entry.

- **Duplicate README encryption section removed** — the confusing "Encryption (Legacy —
  see above)" section has been merged into a single `## Encryption` section with a concise
  legacy note at the bottom.

### WebDAV / Nextcloud / ownCloud destination

- **Streaming AES-256-GCM encryption** — `_encrypt_file` / `_decrypt_file` in
  `backup_engine.py` completely replaced.  New format (`BACKENC1` magic + per-chunk
  AES-256-GCM) handles files of **any size** with ~2 MB constant RAM overhead.
  Key is re-derived via HKDF-SHA256 so the same user-visible key works for both
  old and new files.  Auto-detect on decrypt: legacy Fernet files written by
  earlier versions decrypt transparently.  The 200 MB hard limit is gone.

- **VSS (Volume Shadow Copy Service)** — `backup_engine.py` now attempts to create
  a Windows VSS shadow copy before reading any directory source.  Locked / open
  files (Outlook `.pst`, browser SQLite databases, running application databases)
  are read from the snapshot rather than the live filesystem.  Falls back silently
  if VSS is unavailable (non-Windows, insufficient privileges, or VSS service not
  running).  Shadow copies are always deleted in the `finally` block.

- **Backup resume on interruption** — `run_backup()` writes a `_resume_{watch_id}.json`
  checkpoint after each successful file copy.  On the next run, if the checkpoint
  and partial backup directory both exist, already-copied files are skipped and the
  run continues from where it left off.  On success the checkpoint is deleted.

- **Portable mode** — Create an empty `portable.flag` file next to `desktop_app.py`
  (or set `BACKUPSYS_PORTABLE=1`) to store all data (config, snapshots, logs, queue)
  inside the app folder.  A Settings panel shows whether portable mode is active and
  explains how to enable it.  `config_manager.py` exposes `_IS_PORTABLE` and
  `_DATA_DIR` for introspection.

- **CLI / headless mode** — New `backupsys_cli.py` with sub-commands:
  `list`, `config`, `keygen`, `history`, `backup --watch <name|id>`,
  `backup --all [--strict]`, `validate --watch <name|id>`, `validate --all`.
  Loads `.env` automatically; supports `Ctrl-C` / `SIGINT` cancellation;
  routes all destination types (SFTP, FTP, HTTPS, WebDAV, Google Drive) using
  the same `backup_engine.run_backup()` path as the GUI.

- **Auto-update check** — `MainWindow` checks the GitHub Releases API 10 seconds
  after startup in a background daemon thread.  If a newer version is found, a
  non-blocking tray balloon is shown.  All network errors are silently ignored.
  Replace the placeholder URL in `_check_for_updates()` with your actual repo.

- **Unit tests** — three new test modules added to `tests/`:
  - `test_transport_utils.py` — SFTP, FTP, WebDAV, HTTPS upload functions with
    mocked connections; metadata exclusion; cleanup helpers.
  - `test_notification_utils.py` — `build_backup_email` for all statuses;
    SMTP success/failure (STARTTLS + SSL); webhook send/error/payload; `test_email`.
  - `test_watcher.py` — event buffering, duplicate-path deduplication, buffer cap,
    exclude patterns, on_change callback safety, `WatcherManager` add/remove/flush/stop.

- **"Remove from startup" UI note** — Settings → General now explains that unchecking
  the startup checkbox removes BackupSys from Windows login items.

### Fixed
- **CRLF line endings in `notification_utils.py`** — converted to LF to match the
  rest of the project.
- **Stale "S3/cloud credentials" comment** in `config_manager.py` line 95 updated to
  "Google Drive OAuth credentials per-watch".
- **Plaintext password fields in `config.template.json`** — `"password": ""` replaced
  with `"__password_note"` guidance strings for SFTP, FTP, SMB, email, and WebDAV
  sections.  Users are directed to the OS keyring / env-var alternatives.
- **WebDAV dest_type written correctly on save** — `_save_settings()` now explicitly
  maps combo index 6 to `"webdav"` in `cfg["dest_type"]`.

### Changed
- `requirements_desktop.txt` — added commented-out `webdavclient3>=3.14.6`;
  expanded `pywin32` comment to mention VSS as the primary motivation.
- `config_manager.py` — portable-mode path resolution now uses a single `_DATA_DIR`
  constant that all four path constants (`CONFIG_PATH`, `QUEUE_PATH`,
  `HISTORY_PATH`, `SNAPSHOTS_DIR`) derive from.  `dest_webdav: {}` added to
  `DEFAULT_CONFIG`.
- `backup_engine.run_backup()` — `source` argument is remapped to the VSS shadow
  path before `build_snapshot()` is called, so the snapshot reflects the shadow
  copy's view of the filesystem rather than potentially-locked live files.
- `desktop_app.py BackupWorker` — `cloud_config` is now built and passed into
  `run_backup()` for SFTP, FTP, HTTPS, WebDAV, and Google Drive destinations instead
  of passing `None` and handling uploads separately after the call.

---

## [1.0.2] — 2026-04-23

### Fixed
- **Version mismatch** — `APP_VERSION` in `desktop_app.py` was `"2.0"`;
  aligned to `"1.0.0"` to match `create_release_zip.py`.
- **Duplicate upload code removed** — `desktop_app.py` contained ~400 lines
  of SFTP / FTP / SMB / HTTPS upload logic that duplicated `transport_utils.py`.
  All upload functions in `desktop_app.py` are now thin wrappers that delegate
  directly to `transport_utils`; bug fixes only need to happen in one place.
- **HTTPS upload memory limit removed** — `upload_to_https()` previously
  loaded entire files into RAM (hard limit: 200 MB). It now streams each file
  in 256 KB chunks using `http.client`, so arbitrarily large backups work.
- **Fernet error message improved** — when a file exceeds the Fernet in-memory
  encryption limit the error message now includes actionable UI steps (which
  settings panel to open, which field to change) instead of generic advice.

### Added
- **`credential_store.py`** — OS-native keyring integration (Windows Credential
  Manager / macOS Keychain / Linux SecretService) for SFTP, FTP, SMB, and SMTP
  passwords.  Falls back silently to `config.json` if `keyring` is not installed.
  `transport_utils.py` now resolves passwords through this store automatically.
- **Unit test suite** (`tests/`) — pytest-based tests covering:
  - `backup_engine`: `hash_file`, `build_snapshot`, `diff_snapshots`,
    encrypt/decrypt round-trips, `cleanup_old_backups`, `BackupThrottler`,
    `safe_path`, `_fix_path`.
  - `backupsys_api`: OTP send/verify flow, rate limiting, attempt lockout,
    HMAC helpers, DB store helpers.
  - `config_manager`: load/save, watch CRUD, snapshot persistence, defaults.
  - `credential_store`: get/set/delete, keyring-unavailable fallback,
    convenience helpers for each destination type.
- **`schedule_type` / `schedule_time` fields** added to `config.template.json`
  to document the time-of-day scheduling feature already present in the app.
- **`__password_note` fields** added to `config.template.json` under every
  destination that stores a password, directing users to env-var / keyring
  alternatives instead of plaintext storage.

### Changed
- `requirements_desktop.txt` — added `keyring>=24.0.0` (optional but
  recommended), added `pytest>=8.0.0` under a `[dev]` comment.
- `create_release_zip.py` — added `credential_store.py` and `tests/` to the
  `SAFE_SOURCE_FILES` allowlist; added a pre-flight check that `CHANGELOG.md`
  exists before packaging.
- `config.template.json` — removed plaintext `"password"` fields from
  `dest_sftp`, `dest_ftp`, `dest_smb`, replaced with `__password_note`
  guidance strings.

---

## [1.0.0] — 2026-04-22

### Added
- Initial release.
- PyQt5 system tray app with dashboard, per-watch cards, backup history window.
- Incremental snapshot-based backups with full-chain validation.
- Per-watch Fernet (AES-128-CBC + HMAC-SHA256) encryption with 200 MB RAM
  guard and 50 MB soft warning.
- gzip compression (runs before encryption to maximise size reduction).
- I/O throttling via sliding-window `BackupThrottler` (configurable MB/s).
- Multi-destination support: local, SFTP, FTP/FTPS, SMB/CIFS, HTTPS API,
  Google Drive (OAuth 2.0).
- File-system watching via `watchdog` with polling fallback for network shares.
- Interval-based and time-of-day (`backup_schedule_times`) auto-backup
  scheduler — tick every 5 s, fires within ±5 s of scheduled time.
- Per-watch `skip_auto_backup` flag to opt individual watches out of global
  auto-backup without deactivating them.
- Email notifications (SMTP / STARTTLS / SSL) with App Password support.
- Webhook notifications (JSON POST) — compatible with Slack, Discord, n8n,
  Zapier, Make, and custom endpoints.
- `backupsys_api.py` Flask backend deployable to Railway — HMAC-stored OTPs,
  rate limiting (1 OTP/60 s), attempt lockout (5 tries), SQLite persistence.
- `IntegrityScheduler` — weekly background backup validation with configurable
  interval and UI result display.
- Admin panel with password protection (PBKDF2-HMAC-SHA256 + 16-byte salt,
  260 000 iterations), connection test buttons for every destination type.
- `setup_wizard.py` — guided first-run helper that checks Python version,
  installs requirements, writes starter `config.json`, optionally adds to
  Windows startup.
- `build_exe.py` — PyInstaller packaging to standalone `.exe`.
- `create_release_zip.py` — allowlist-based release packager that blocks
  every file that could contain secrets or runtime state.
- Rotating log files (2 MB × 5 files) to `logs/backupsys.log`.
- Single-instance lock to prevent duplicate tray apps.
- Weak API key warning shown at startup if `BACKUPSYS_API_KEY` is unset or
  looks like a placeholder.
- `.env` / `_env` auto-loader at startup (before `config_manager.load()`).
- `privacy.html` privacy policy.


### Fixed
- **Version mismatch** — `APP_VERSION` in `desktop_app.py` was `"2.0"`;
  aligned to `"1.0.0"` to match `create_release_zip.py`.
- **Duplicate upload code removed** — `desktop_app.py` contained ~400 lines
  of SFTP / FTP / SMB / HTTPS upload logic that duplicated `transport_utils.py`.
  All upload functions in `desktop_app.py` are now thin wrappers that delegate
  directly to `transport_utils`; bug fixes only need to happen in one place.
- **HTTPS upload memory limit removed** — `upload_to_https()` previously
  loaded entire files into RAM (hard limit: 200 MB). It now streams each file
  in 256 KB chunks using `http.client`, so arbitrarily large backups work.
- **Fernet error message improved** — when a file exceeds the Fernet in-memory
  encryption limit the error message now includes actionable UI steps (which
  settings panel to open, which field to change) instead of generic advice.

### Added
- **`credential_store.py`** — OS-native keyring integration (Windows Credential
  Manager / macOS Keychain / Linux SecretService) for SFTP, FTP, SMB, and SMTP
  passwords.  Falls back silently to `config.json` if `keyring` is not installed.
  `transport_utils.py` now resolves passwords through this store automatically.
- **Unit test suite** (`tests/`) — pytest-based tests covering:
  - `backup_engine`: `hash_file`, `build_snapshot`, `diff_snapshots`,
    encrypt/decrypt round-trips, `cleanup_old_backups`, `BackupThrottler`,
    `safe_path`, `_fix_path`.
  - `backupsys_api`: OTP send/verify flow, rate limiting, attempt lockout,
    HMAC helpers, DB store helpers.
  - `config_manager`: load/save, watch CRUD, snapshot persistence, defaults.
  - `credential_store`: get/set/delete, keyring-unavailable fallback,
    convenience helpers for each destination type.
- **`schedule_type` / `schedule_time` fields** added to `config.template.json`
  to document the time-of-day scheduling feature already present in the app.
- **`__password_note` fields** added to `config.template.json` under every
  destination that stores a password, directing users to env-var / keyring
  alternatives instead of plaintext storage.

### Changed
- `requirements_desktop.txt` — added `keyring>=24.0.0` (optional but
  recommended), added `pytest>=8.0.0` under a `[dev]` comment.
- `create_release_zip.py` — added `credential_store.py` and `tests/` to the
  `SAFE_SOURCE_FILES` allowlist; added a pre-flight check that `CHANGELOG.md`
  exists before packaging.
- `config.template.json` — removed plaintext `"password"` fields from
  `dest_sftp`, `dest_ftp`, `dest_smb`, replaced with `__password_note`
  guidance strings.