"""Randomised end-to-end check of the real-time change pipeline.

Real file operations (create / modify / delete / rename / copy of files and
folders) are replayed as the events Windows delivers - a deleted or copied
folder is ONE event, a moved folder is ONE event - and handled in batches, so
some events arrive after the file system has moved on.  Then, for every run:

  1. every tracked file that differs from the last backup must appear in the
     pending queue (as ``path`` or ``dest``), unless the queue is flagged
     incomplete (``_pending_overflow``: the backup then scans everything);
  2. the known-file index must equal the real tracked files;
  3. the changed-files fast path of ``backup_engine.build_snapshot``, fed with
     the paths the app derives from the queue, must give exactly the snapshot
     of a full scan (same files, same sizes).

(3) is the seam where a missed or wrong row silently becomes a file that is
never backed up, or a deleted file that is never removed.

``BACKUPSYS_SIM_N`` runs per mode (default 60) and ``BACKUPSYS_SIM_SEED``
(default 1) scale and reproduce it.
"""
import os
import random
import shutil
import sys
import tempfile
from pathlib import Path
from types import SimpleNamespace as NS

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import backup_engine as be  # noqa: E402
import watcher  # noqa: E402
from handlers import (AddEventHandler, DeleteEventHandler,  # noqa: E402
                      ModifyEventHandler, RenameEventHandler)
from handlers.base import STALE_BACKUP_DIR_RE, BaseEventHandler  # noqa: E402

N = int(os.environ.get("BACKUPSYS_SIM_N", "60"))
SEED = int(os.environ.get("BACKUPSYS_SIM_SEED", "1"))

MODES = {
    # mode: (exclude patterns, watch id, single-file watch, extra names)
    "tmp":    (["*.tmp"], "w", None, []),
    "none":   ([], "w", None, []),
    "inc":    (["!*.txt"], "w", None, []),
    "path":   (["cache/*.dat", "skipdir"], "w", None, []),
    "app":    ([], "w", None, [".backupsys_meta", "20261028_082739__x"]),
    "dest":   ([], "w__dest", None, [".backupsys_meta", "20261028_082739__x"]),
    "single": (["!e.txt"], "w", True, []),
}
NAMES = ["a", "b", "c", "d.txt", "e.txt", "f.tmp", "g.dat", "skipdir", "cache"]


@pytest.fixture(autouse=True)
def _clean(monkeypatch):
    monkeypatch.setattr(watcher, "_pending", {})
    monkeypatch.setattr(watcher, "_pending_overflow", set())
    monkeypatch.setattr(watcher, "_history_persist_suppressor", None)
    monkeypatch.setattr(watcher, "config_manager", None)
    monkeypatch.setattr(watcher, "_defer_history_to_app", True)


def _snap(root):
    out = {}
    for r, _ds, fs in os.walk(root):
        for f in fs:
            p = os.path.join(r, f)
            st = os.stat(p)
            out[os.path.relpath(p, root)] = (st.st_size, st.st_mtime_ns)
    return out


class _Sim:
    def __init__(self, rng, root, names):
        self.rng, self.root, self.names, self.version = rng, root, names, 0

    def rand_path(self, depth=3):
        # A stale-backup folder name is only used directly under the source:
        # the engine excludes such a folder by bare name at ANY depth while the
        # watcher skips it at the top only (see _engine_excludes); a nested
        # namesake is a contrived collision the periodic full scan covers.
        inner = [n for n in self.names if not STALE_BACKUP_DIR_RE.match(n)]
        segs = [self.rng.choice(self.names)] + [
            self.rng.choice(inner) for _ in range(self.rng.randint(0, depth - 1))]
        return os.path.join(self.root, *segs)

    def write(self, p):
        os.makedirs(os.path.dirname(p), exist_ok=True)
        self.version += 1                       # size changes on every write
        with open(p, "w") as f:
            f.write("x" * self.version)

    def blocked_by_file(self, p):
        q = os.path.dirname(p)
        while q != self.root:
            if os.path.isfile(q):
                return True
            q = os.path.dirname(q)
        return False

    def files(self):
        return [os.path.join(r, f) for r, _d, fs in os.walk(self.root) for f in fs]

    def dirs(self):
        return [os.path.join(r, d) for r, ds, _f in os.walk(self.root) for d in ds]

    def ops(self):
        """Apply 1-4 random operations; return the Windows-style events."""
        events = []
        for _ in range(self.rng.randint(1, 4)):
            op = self.rng.choice(["create", "modify", "delfile", "deldir",
                                  "renfile", "rendir", "copydir"])
            fl, dl = self.files(), self.dirs()
            try:
                if op == "create":
                    p = self.rand_path()
                    if os.path.isdir(p) or self.blocked_by_file(p):
                        continue
                    new = not os.path.exists(p)
                    self.write(p)
                    if new:
                        events.append(("c", p))
                    events.append(("m", p))
                elif op == "modify" and fl:
                    p = self.rng.choice(fl)
                    self.write(p)
                    events.append(("m", p))
                elif op == "delfile" and fl:
                    p = self.rng.choice(fl)
                    os.remove(p)
                    events.append(("d", p))
                elif op == "deldir" and dl:
                    p = self.rng.choice(dl)
                    shutil.rmtree(p)
                    events.append(("d", p))        # Windows: reported as a file
                elif op in ("renfile", "rendir", "copydir"):
                    pool = fl if op == "renfile" else dl
                    if not pool:
                        continue
                    p, q = self.rng.choice(pool), self.rand_path()
                    if (os.path.exists(q) or q.startswith(p + os.sep)
                            or p.startswith(q + os.sep) or self.blocked_by_file(q)):
                        continue
                    os.makedirs(os.path.dirname(q), exist_ok=True)
                    if op == "copydir":
                        shutil.copytree(p, q)
                        events.append(("cd", q))
                    else:
                        os.rename(p, q)
                        events.append(("mvf" if op == "renfile" else "mvd", p, q))
            except OSError:
                continue
        return events


def _engine_excludes(root, pats):
    """The exclude list run_backup builds: the rules plus the names of stale
    backup-output folders directly inside the source ("Case 2" there; the
    watcher skips the same folders via handlers.base.STALE_BACKUP_DIR_RE)."""
    out = list(pats)
    for child in Path(root).iterdir():
        if child.is_dir() and STALE_BACKUP_DIR_RE.match(child.name) and child.name not in out:
            out.append(child.name)
    return out


def _sizes(snap):
    # A FILE literally named ".backupsys_meta" is skipped by the watcher (any
    # path component with that name) but only a FOLDER of that name is skipped
    # by the engine.  Nobody has such a file; it is not compared.
    return {k: v["size"] for k, v in snap.items()
            if os.path.basename(k) != ".backupsys_meta"}


def _app_changed_paths(rows):
    """What desktop_app does with the pending rows (see _start_backup)."""
    cp = []
    for e in rows:
        if e.get("path"):
            cp.append(e["path"])
        if e.get("dest"):
            cp.append(e["dest"])
    return cp or None


def _run_one(rng, mode):
    pats, wid, single, extra = MODES[mode]
    root = tempfile.mkdtemp()
    sim = _Sim(rng, root, NAMES + extra)
    handlers = []
    try:
        for _ in range(rng.randint(2, 8)):
            p = sim.rand_path()
            if not os.path.isdir(p) and not sim.blocked_by_file(p):
                try:
                    sim.write(p)
                except OSError:
                    pass
        watcher._pending.clear()
        watcher._pending_overflow.clear()
        add = AddEventHandler(wid, None, pats, None, root=root, single_file=single)
        add.DIR_EXPAND_DELAY = 0
        idx = add.index
        assert idx.ready.wait(10)
        ren = RenameEventHandler(wid, None, pats, None, root=root, index=idx, single_file=single)
        dele = DeleteEventHandler(wid, None, pats, None, root=root, index=idx, single_file=single)
        mod = ModifyEventHandler(wid, None, pats, None, root=root, index=idx, single_file=single)
        handlers = [add, ren, dele, mod]
        base = _snap(root)
        # A destination watch is not a backup source: no engine comparison.
        engine = not single and wid == "w"
        prev = (be.build_snapshot(root, exclude_patterns=_engine_excludes(root, pats))
                if engine else None)

        log = []
        for _ in range(rng.randint(1, 6)):
            events = sim.ops()
            log.extend(events)
            for ev in events:
                k = ev[0]
                if k == "c":
                    add.handle(NS(is_directory=False, src_path=ev[1]))
                elif k == "m":
                    mod.handle(NS(is_directory=False, src_path=ev[1]))
                elif k == "d":
                    dele.handle(NS(is_directory=False, src_path=ev[1]))
                elif k == "mvf":
                    ren.handle(NS(is_directory=False, src_path=ev[1], dest_path=ev[2]))
                elif k == "mvd":
                    ren.handle(NS(is_directory=True, src_path=ev[1], dest_path=ev[2]))
                elif k == "cd":
                    add.handle(NS(is_directory=True, src_path=ev[1]))

        final = _snap(root)
        rows = list(watcher._pending.get(wid, []))
        overflow = wid in watcher._pending_overflow
        probe = BaseEventHandler(wid, None, pats, None, root=root, index=idx,
                                 single_file=single)
        problems = []

        def tracked(rel):
            return not probe._is_excluded(os.path.join(root, rel))

        changed = set()
        for e in rows:
            changed.add(os.path.relpath(e["path"], root))
            if e.get("dest"):
                changed.add(os.path.relpath(e["dest"], root))

        def covered(r):
            return r in changed or any(r.startswith(c + os.sep) for c in changed)

        diff = [r for r in set(base) | set(final)
                if tracked(r) and base.get(r) != final.get(r)]
        missing = [r for r in diff if not covered(r)]
        if missing and not overflow:
            problems.append(f"changes missing from the pending queue: {sorted(missing)}")

        truth = {r for r in final if tracked(r)}
        known = {os.path.relpath(p, root) for p in idx.under(root)}
        if known ^ truth:
            problems.append(f"known-file index differs from disk: {sorted(known ^ truth)}")

        # (3) the engine's fast path must give what a full scan gives
        if engine and rows and not overflow:
            excl = _engine_excludes(root, pats)
            fast = be.build_snapshot(root, prev, excl,
                                     changed_paths=_app_changed_paths(rows))
            full = be.build_snapshot(root, exclude_patterns=excl)
            f_sizes, g_sizes = _sizes(fast), _sizes(full)
            if f_sizes != g_sizes:
                problems.append(
                    "fast-path snapshot != full scan: "
                    f"only fast={sorted(set(f_sizes) - set(g_sizes))} "
                    f"only full={sorted(set(g_sizes) - set(f_sizes))} "
                    f"size differs={sorted(k for k in f_sizes if k in g_sizes and f_sizes[k] != g_sizes[k])}")

        if problems:
            rel = lambda x: os.path.relpath(x, root) if isinstance(x, str) else x  # noqa: E731
            return (f"mode={mode}: " + "; ".join(problems)
                    + f"\n  events: {[tuple(rel(x) for x in e) for e in log]}"
                    + f"\n  rows: {[(e['type'], rel(e['path']), e.get('dest') and rel(e['dest'])) for e in rows]}")
        return None
    finally:
        for h in handlers:
            h.close()
        shutil.rmtree(root, ignore_errors=True)


@pytest.mark.parametrize("mode", sorted(MODES))
def test_no_change_goes_missing(mode):
    failures = []
    for run in range(N):
        rng = random.Random(f"{SEED}:{mode}:{run}")
        msg = _run_one(rng, mode)
        if msg:
            failures.append(f"run {run} (BACKUPSYS_SIM_SEED={SEED}): {msg}")
            if len(failures) >= 3:
                break
    assert not failures, "\n\n".join(failures)


# ═══════════════════════════════════════════════════════════════════════════════
# Whole loop: watcher queue -> changed_paths -> run_backup -> restored state
# ═══════════════════════════════════════════════════════════════════════════════

E2E_N = int(os.environ.get("BACKUPSYS_E2E_N", "20"))
E2E_ROUNDS = 3
_META_FILES = {"MANIFEST.json", "MANIFEST.json.enc", "BACKUP.sha256"}


def _layer(restored, backup_dir):
    """Lay one backup folder over the restored view (a later copy wins)."""
    bd = Path(backup_dir)
    for p in bd.rglob("*"):
        if p.is_file() and p.name not in _META_FILES:
            restored[str(p.relative_to(bd))] = p.read_bytes()


def _e2e_one(rng, mode):
    pats, wid, single, extra = MODES[mode]
    root = tempfile.mkdtemp()
    dest = tempfile.mkdtemp()
    sim = _Sim(rng, root, NAMES + extra)
    handlers = []
    try:
        for _ in range(rng.randint(2, 8)):
            p = sim.rand_path()
            if not os.path.isdir(p) and not sim.blocked_by_file(p):
                try:
                    sim.write(p)
                except OSError:
                    pass
        watcher._pending.clear()
        watcher._pending_overflow.clear()
        add = AddEventHandler(wid, None, pats, None, root=root)
        add.DIR_EXPAND_DELAY = 0
        idx = add.index
        assert idx.ready.wait(10)
        ren = RenameEventHandler(wid, None, pats, None, root=root, index=idx)
        dele = DeleteEventHandler(wid, None, pats, None, root=root, index=idx)
        mod = ModifyEventHandler(wid, None, pats, None, root=root, index=idx)
        handlers = [add, ren, dele, mod]

        def backup(prev, rows, overflow):
            # the app: a full scan for an empty / overflowed queue, else the
            # changed-files fast path
            cp = None if (overflow or not rows) else _app_changed_paths(rows)
            return be.run_backup(
                source=root, destination=dest, watch_id=wid, watch_name="sim",
                storage_type="local", previous_snapshot=prev,
                incremental=prev is not None, exclude_patterns=pats,
                changed_paths=cp)

        restored = {}
        r = backup(None, [], False)
        if r["status"] != "success":
            return f"mode={mode}: first backup {r['status']}: {r.get('error')}"
        _layer(restored, r["backup_dir"])
        prev = r["snapshot"]

        probe = BaseEventHandler(wid, None, pats, None, root=root, index=idx)
        for rnd in range(E2E_ROUNDS):
            log = []
            for _ in range(rng.randint(1, 3)):
                events = sim.ops()
                log.extend(events)
                for ev in events:
                    k = ev[0]
                    if k == "c":
                        add.handle(NS(is_directory=False, src_path=ev[1]))
                    elif k == "m":
                        mod.handle(NS(is_directory=False, src_path=ev[1]))
                    elif k == "d":
                        dele.handle(NS(is_directory=False, src_path=ev[1]))
                    elif k == "mvf":
                        ren.handle(NS(is_directory=False, src_path=ev[1], dest_path=ev[2]))
                    elif k == "mvd":
                        ren.handle(NS(is_directory=True, src_path=ev[1], dest_path=ev[2]))
                    elif k == "cd":
                        add.handle(NS(is_directory=True, src_path=ev[1]))
            # begin_backup(): the live queue is handed to the backup
            rows = list(watcher._pending.pop(wid, []))
            overflow = wid in watcher._pending_overflow
            watcher._pending_overflow.discard(wid)

            r = backup(prev, rows, overflow)
            if r["status"] != "success":
                return f"mode={mode} round {rnd}: backup {r['status']}: {r.get('error')}"
            _layer(restored, r["backup_dir"])
            prev = r["snapshot"]

            # every tracked source file must be in the layered backups, intact
            problems = []
            for rel in _snap(root):
                if probe._is_excluded(os.path.join(root, rel)):
                    continue
                if os.path.basename(rel) == ".backupsys_meta":
                    continue                      # see _sizes()
                if STALE_BACKUP_DIR_RE.match(rel.split(os.sep)[0]):
                    continue                      # top-level backup output: skipped
                want = Path(root, rel).read_bytes()
                got = restored.get(rel)
                if got is None:
                    problems.append(f"{rel}: not backed up")
                elif got != want:
                    problems.append(f"{rel}: backed-up content is stale")
            if problems:
                rel_ = lambda x: os.path.relpath(x, root) if isinstance(x, str) else x  # noqa: E731
                return (f"mode={mode} round {rnd}: " + "; ".join(problems[:6])
                        + f"\n  events: {[tuple(rel_(x) for x in e) for e in log]}"
                        + f"\n  rows: {[(e['type'], rel_(e['path']), e.get('dest') and rel_(e['dest'])) for e in rows]}"
                        + f"\n  overflow: {overflow}")
        return None
    finally:
        for h in handlers:
            h.close()
        shutil.rmtree(root, ignore_errors=True)
        shutil.rmtree(dest, ignore_errors=True)


@pytest.mark.parametrize("mode", ["tmp", "none", "inc", "path", "app"])
def test_backups_reproduce_the_source(mode):
    failures = []
    for run in range(E2E_N):
        rng = random.Random(f"e2e:{SEED}:{mode}:{run}")
        msg = _e2e_one(rng, mode)
        if msg:
            failures.append(f"run {run} (BACKUPSYS_SIM_SEED={SEED}): {msg}")
            if len(failures) >= 3:
                break
    assert not failures, "\n\n".join(failures)
