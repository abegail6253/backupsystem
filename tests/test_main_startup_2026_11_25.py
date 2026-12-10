"""Regression tests: _setup_logging() return value / idempotence, and the
language being set before the single-instance dialog in main()."""
import ast
import logging
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SRC = (ROOT / "desktop_app.py").read_text(encoding="utf-8-sig")


def _func(name):
    tree = ast.parse(SRC)
    return next(n for n in tree.body if isinstance(n, ast.FunctionDef) and n.name == name)


def _load_setup_logging(tmp_path, monkeypatch):
    """Compile just _setup_logging() with the small globals it needs."""
    import logging.handlers  # noqa: F401
    monkeypatch.setenv("BACKUPSYS_DATA_DIR", str(tmp_path))
    mod = ast.Module(body=[_func("_setup_logging")], type_ignores=[])
    ns = {"os": __import__("os"), "sys": __import__("sys"), "Path": Path,
          "logging": logging, "LOG_MAX_BYTES": 1024, "LOG_KEEP_FILES": 1,
          "_CapMessageLength": logging.Filter, "__file__": str(ROOT / "desktop_app.py")}
    exec(compile(ast.fix_missing_locations(mod), "desktop_app.py", "exec"), ns)
    return ns["_setup_logging"]


def test_setup_logging_returns_path_and_is_idempotent(tmp_path, monkeypatch):
    root = logging.getLogger()
    before = list(root.handlers)
    fn = _load_setup_logging(tmp_path, monkeypatch)
    try:
        first = fn()
        n_after_first = len(root.handlers)
        second = fn()
        assert first == second == str(tmp_path / "logs" / "backupsys.log")
        assert len(root.handlers) == n_after_first      # no duplicate handlers
    finally:
        for h in list(root.handlers):
            if h not in before:
                root.removeHandler(h)
                h.close()


def test_language_is_set_before_single_instance_guard():
    main = _func("main")
    lines = {}
    for n in ast.walk(main):
        if isinstance(n, ast.Call) and isinstance(n.func, ast.Name):
            lines.setdefault(n.func.id, n.lineno)
    assert lines["set_language"] < lines["_acquire_single_instance_lock"]
