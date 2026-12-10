"""Poll diagnostics and log records must stay bounded on a big share (2026-11-06).

Field log (customer, 58 000-file SMB share): the log file only ever held the last
~3 minutes.  Besides the per-folder INFO line (now DEBUG) every COMPLETED poll
scan wrote one INFO line listing every unchanged file (6 MB) and one WARNING line
per Office file (~37 000), i.e. ~8 MB per cycle - the whole 10 MB rotating log was
overwritten several times a cycle - and the code behind it was O(files x changes).
"""
import logging
import sys
import time
from pathlib import Path
from unittest.mock import MagicMock

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import watcher as w  # noqa: E402


def _snap(n, office_every=2):
    snap = {}
    for i in range(n):
        ext = ".xlsx" if i % office_every == 0 else ".pdf"
        snap[f"dir{i % 50}\\file{i}{ext}"] = {"hash": "", "size": i, "mtime": 1.7e9 + i}
    return snap


# ── watcher._poll_office_diag / _fmt_changes ──────────────────────────────────

def test_small_share_keeps_full_per_file_office_view():
    snap = _snap(10)
    new = dict(snap)
    rows = w._poll_office_diag(snap, new, [])
    office = [r for r in rows if r[0].endswith(".xlsx")]
    assert len(rows) == len(office) == 5            # every Office file, unchanged ones too
    assert {r[3] for r in rows} == {"UNCHANGED"}


def test_big_share_lists_only_changed_office_files():
    snap = _snap(60000)
    new = dict(snap)
    first_office = next(k for k in snap if k.endswith(".xlsx"))
    pdf = next(k for k in snap if k.endswith(".pdf"))
    del new[first_office]                           # deleted Office file
    new["dir1\\fresh.docx"] = {"hash": "", "size": 1, "mtime": 1.0}
    changes = [
        {"type": "deleted", "path": first_office},
        {"type": "added", "path": "dir1\\fresh.docx"},
        {"type": "added", "path": pdf},             # not an Office file -> not listed
    ]
    t0 = time.perf_counter()
    rows = w._poll_office_diag(snap, new, changes)
    assert time.perf_counter() - t0 < 1.0           # O(changes), not O(files x changes)
    got = {r[0]: r[3] for r in rows}
    assert got == {first_office: "DELETED", "dir1\\fresh.docx": "ADDED"}
    gone = next(r for r in rows if r[0] == first_office)
    assert gone[1] is not None and gone[2] is None  # old present, new ABSENT


def test_fmt_changes_is_bounded():
    changes = [{"type": "added", "path": f"f{i}.txt"} for i in range(5000)]
    text = w._fmt_changes(changes)
    assert "and 4980 more" in text
    assert len(text) < 2000
    assert w._fmt_changes([]) == "[]"


# ── the poll loop must not log per file on a big share ────────────────────────

def test_completed_poll_cycle_writes_few_log_lines(monkeypatch, tmp_path, caplog):
    import backup_engine as be
    n = 20000
    snap = _snap(n)
    new = dict(snap)
    new["dir1\\added.xlsx"] = {"hash": "", "size": 9, "mtime": 1.0}
    state = {"calls": 0}
    done = __import__("threading").Event()

    def fake_snapshot(path, previous=None, cancel_event=None, **k):
        state["calls"] += 1
        if previous is None:
            return dict(snap)                       # baseline
        done.set()
        return dict(new)                            # first re-scan

    monkeypatch.setattr(be, "build_snapshot", fake_snapshot)
    monkeypatch.setattr(be, "flush_smb_dir_cache", lambda *a, **k: None)
    monkeypatch.setattr(be, "is_backup_running", lambda: False)
    real_wait = __import__("threading").Event.wait
    monkeypatch.setattr(__import__("threading").Event, "wait",
                        lambda self, timeout=None: real_wait(self, min(timeout or 0.02, 0.02)))
    monkeypatch.setattr(w.time, "monotonic", _fast_clock())

    caplog.set_level(logging.DEBUG, logger="watcher")
    mgr = w.WatcherManager()
    try:
        mgr._start_polling("w_big__unc_poll", str(tmp_path), None)
        _end = time.time() + 15
        while not done.is_set() and time.time() < _end:
            time.sleep(0.05)       # Event.wait is patched above
        assert done.is_set()
        deadline = time.time() + 15
        while time.time() < deadline and not any(
                "no changes detected" in r.getMessage() or "CHANGES DISPATCHED" in r.getMessage()
                for r in caplog.records):
            time.sleep(0.05)
    finally:
        mgr.stop_all()
    total_chars = sum(len(r.getMessage()) for r in caplog.records)
    assert len(caplog.records) < 400, len(caplog.records)
    assert total_chars < 200_000, total_chars
    assert not any("UNCHANGED" in r.getMessage() and len(r.getMessage()) > 5000
                   for r in caplog.records)


def _fast_clock():
    """time.monotonic that runs 50x fast so the 15 s poll sleep passes quickly."""
    real = time.monotonic
    t0 = real()
    return lambda: t0 + (real() - t0) * 50


# ── desktop_app log message cap ───────────────────────────────────────────────

def _load_filter_class():
    """Load _CapMessageLength without importing the Qt app (AST extraction)."""
    import ast
    src = (Path(__file__).resolve().parent.parent / "desktop_app.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    ns = {"logging": logging}
    for node in tree.body:
        if isinstance(node, ast.Assign) and any(
                getattr(t, "id", "") == "MAX_LOG_MESSAGE_CHARS" for t in node.targets):
            exec(compile(ast.Module([node], []), "desktop_app", "exec"), ns)
        if isinstance(node, ast.ClassDef) and node.name == "_CapMessageLength":
            exec(compile(ast.Module([node], []), "desktop_app", "exec"), ns)
    return ns["_CapMessageLength"], ns["MAX_LOG_MESSAGE_CHARS"]


def _record(msg, *args):
    return logging.LogRecord("t", logging.INFO, __file__, 1, msg, args, None)


def test_long_message_is_truncated_and_marked():
    cls, limit = _load_filter_class()
    rec = _record("x" * (limit + 5000))
    assert cls().filter(rec) is True
    out = rec.getMessage()
    assert len(out) < limit + 100
    assert out.startswith("x" * 100) and "truncated 5000 more characters" in out


def test_long_message_with_format_args_is_truncated_after_formatting():
    cls, limit = _load_filter_class()
    rec = _record("files: %s", ["a" * 100] * 1000)
    assert cls().filter(rec) is True
    assert len(rec.getMessage()) < limit + 100


def test_short_and_malformed_messages_are_untouched():
    cls, _ = _load_filter_class()
    ok = _record("hello %s", "world")
    assert cls().filter(ok) is True and ok.getMessage() == "hello world"
    bad = _record("needs two %s %s", "only-one")     # getMessage() raises
    assert cls().filter(bad) is True                  # never swallow / crash the log call


def test_rotating_log_survives_a_huge_record(tmp_path):
    import logging.handlers
    cls, limit = _load_filter_class()
    log = logging.getLogger("flood_test")
    log.setLevel(logging.INFO)
    log.propagate = False
    fh = logging.handlers.RotatingFileHandler(tmp_path / "b.log", maxBytes=2 * 1024 * 1024,
                                              backupCount=5, encoding="utf-8")
    fh.addFilter(cls())
    log.addHandler(fh)
    try:
        for _ in range(3):
            log.info("UNCHANGED: " + "; ".join(f"file{i}(old_size=1,2 -> new_size=1,2)"
                                               for i in range(60000)))
    finally:
        log.removeHandler(fh)
        fh.close()
    assert not (tmp_path / "b.log.1").exists()        # nothing rolled over
    assert (tmp_path / "b.log").stat().st_size < 3 * (limit + 200)
