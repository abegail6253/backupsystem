"""Regression tests from the 2026-12-10 review (second batch)."""
import os
import threading
import time

import pytest

import backup_engine as be

posix_only = pytest.mark.skipif(
    not hasattr(__import__("signal"), "SIGALRM")
    or threading.current_thread() is not threading.main_thread(),
    reason="the SIGALRM scan timeout exists on POSIX main threads only")


def _tree(root):
    for d in ("a", "b", "c"):
        (root / d).mkdir()
        (root / d / "f.txt").write_text(d)
    return root


def _slow_on(real, name, seconds):
    def scandir(path):
        if os.path.basename(str(path)) == name:
            time.sleep(seconds)
        return real(path)
    return scandir


@posix_only
@pytest.mark.skipif(os.name == "nt", reason="POSIX branch")
def test_backup_scan_timeout_raises_on_posix_instead_of_returning_empty(tmp_path, monkeypatch):
    """partial_ok=False (used by run_backup): a timed-out scan must raise.

    The SIGALRM branch used to return ``{}``: run_backup then diffed that
    against the previous snapshot, so EVERY file looked deleted (delete markers
    recorded, baseline replaced by an empty snapshot).  The Windows branch
    already raised ScanStalledError for this case.
    """
    _tree(tmp_path)
    monkeypatch.setattr(be.os, "scandir", _slow_on(os.scandir, "b", 5))
    monkeypatch.setattr(be, "NET_LIST_STALL_SEC", 0)
    t0 = time.monotonic()
    with pytest.raises(be.ScanStalledError):
        be.build_snapshot(str(tmp_path), timeout_sec=1, partial_ok=False)
    assert time.monotonic() - t0 < 4


@posix_only
@pytest.mark.skipif(os.name == "nt", reason="POSIX branch")
def test_poll_scan_timeout_returns_partial_like_windows(tmp_path, monkeypatch):
    """partial_ok=True (watcher polling): the files found so far are returned,
    exactly like the Windows branch, not an empty dict (which the poller would
    read as 'everything was deleted')."""
    _tree(tmp_path)
    (tmp_path / "top.txt").write_text("x")      # listed with the root, before "b" hangs
    monkeypatch.setattr(be.os, "scandir", _slow_on(os.scandir, "b", 5))
    monkeypatch.setattr(be, "NET_LIST_STALL_SEC", 0)
    snap = be.build_snapshot(str(tmp_path), timeout_sec=1, partial_ok=True)
    assert "top.txt" in snap, "partial results found before the timeout must not be thrown away"
    assert not any(k.startswith("b" + os.sep) for k in snap)


def test_no_oserror_handler_swallows_a_cancel():
    """InterruptedError is an OSError.  A ``try`` whose body raises it must let
    it through before any ``except OSError`` handler, otherwise a user cancel is
    logged as a skipped file and the run carries on (copy loop of run_backup)."""
    import ast
    from pathlib import Path
    root = Path(be.__file__).resolve().parent
    OS = {"OSError", "IOError", "EnvironmentError"}

    def names(t):
        if t is None:
            return {"BaseException"}
        if isinstance(t, ast.Tuple):
            return set().union(*(names(e) for e in t.elts))
        if isinstance(t, ast.Name):
            return {t.id}
        return {getattr(t, "attr", "")}

    bad = []
    for f in ("backup_engine.py",):
        tree = ast.parse((root / f).read_text(encoding="utf-8-sig"))
        for n in ast.walk(tree):
            if not isinstance(n, ast.Try):
                continue
            raises = any(isinstance(r, ast.Raise) and r.exc is not None
                         and "InterruptedError" in ast.dump(r.exc)
                         for b in n.body for r in ast.walk(b))
            if not raises:
                continue
            seen = False
            for h in n.handlers:
                nm = names(h.type)
                seen = seen or "InterruptedError" in nm
                if nm & OS and not seen:
                    bad.append(f"{f}:{h.lineno}")
    assert not bad, bad
