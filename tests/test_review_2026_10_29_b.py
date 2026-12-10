"""Regression tests for the 2026-10-29 review pass (size formatting, snapshot globs)."""
import ast
import re
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import config_manager  # noqa: E402

# Every byte-size formatter in the project.  They are duplicated on purpose (some
# modules must stay self-contained), so they are pulled out of the source and
# exercised one by one: a new copy with the old "n < 1024" test fails here.
_SIZE_FUNCS = {"_human_size", "_fmt_size", "_fmt_bytes", "_human", "_fmt"}
_FILES = ["desktop_app.py", "transport_utils.py", "backup_engine.py",
          "backupsys_api.py", "backupsys_cli.py"]


def _formatters():
    out = []
    for fname in _FILES:
        src = (ROOT / fname).read_text(encoding="utf-8-sig")
        tree = ast.parse(src)
        for node in ast.walk(tree):
            if not (isinstance(node, ast.FunctionDef) and node.name in _SIZE_FUNCS):
                continue
            args = [a.arg for a in node.args.args]
            if len(args) != 1:                       # skip methods / other helpers
                if not (len(args) == 1 or (args and args[0] != "self" and len(args) == 1)):
                    if args[:1] == ["self"] or len(args) != 1:
                        continue
            seg = ast.get_source_segment(src, node)
            if "1024" not in seg and "1_024" not in seg:
                continue                              # not a byte formatter
            seg = re.sub(r"^\s*@staticmethod\s*\n", "", seg)
            import textwrap
            seg = textwrap.dedent(seg)
            ns = {}
            exec(compile(seg, f"{fname}:{node.name}", "exec"), ns)
            out.append((f"{fname}:{node.name}:{node.lineno}", ns[node.name]))
    return out


FORMATTERS = _formatters()


def test_all_formatters_were_found():
    names = {n.split(":")[0] for n, _ in FORMATTERS}
    assert names >= {"desktop_app.py", "transport_utils.py", "backup_engine.py",
                     "backupsys_api.py", "backupsys_cli.py"}, names
    assert len(FORMATTERS) >= 8, [n for n, _ in FORMATTERS]


@pytest.mark.parametrize("label,fn", FORMATTERS, ids=[n for n, _ in FORMATTERS])
@pytest.mark.parametrize("n", [1048575, 1073741823, 1099511627775, 1048064, 1048063])
def test_no_1024_of_a_unit(label, fn, n):
    text = fn(n)
    assert not re.search(r"\b1024(\.\d)? ?(KB|MB|GB)\b", text), (label, n, text)


@pytest.mark.parametrize("label,fn", FORMATTERS, ids=[n for n, _ in FORMATTERS])
def test_round_values_still_read_normally(label, fn):
    assert fn(1048576).startswith("1.0 MB") or fn(1048576) == "1.0 MB"
    assert "1.0 GB" in fn(1073741824)
    assert fn(512).startswith("512")


def test_transport_human_size_is_total():
    import transport_utils as tu
    assert tu._human_size(None) == "0 B"
    assert tu._human_size(-5) == "0 B"
    assert tu._human_size(1048575) == "1.0 MB"
    assert tu._human_size(2048) == "2.0 KB"


class TestSnapshotGlobs:
    @pytest.fixture
    def snaps(self, tmp_path, monkeypatch):
        d = tmp_path / "snapshots"
        d.mkdir()
        monkeypatch.setattr(config_manager, "SNAPSHOTS_DIR", d)
        return d

    def test_delete_all_snapshots_of_one_watch_leaves_prefix_neighbour(self, snaps):
        for n in ("w_abc.json", "w_abc_sftp.json", "w_abcd.json", "w_abcd_sftp.json"):
            (snaps / n).write_text("{}")
        config_manager.delete_snapshot("w_abc")
        assert sorted(p.name for p in snaps.iterdir()) == ["w_abcd.json", "w_abcd_sftp.json"]

    def test_glob_characters_in_id_are_literal(self, snaps):
        for n in ("w_[x].json", "w_x.json", "w_y.json"):
            (snaps / n).write_text("{}")
        config_manager.delete_snapshot("w_[x]")
        assert sorted(p.name for p in snaps.iterdir()) == ["w_x.json", "w_y.json"]

    def test_remove_watch_cleans_only_its_own_snapshots(self, snaps, tmp_path, monkeypatch):
        monkeypatch.setattr(config_manager, "CONFIG_PATH", tmp_path / "config.json")
        for n in ("w_abc.json", "w_abc_gdrive.json", "w_abcd.json"):
            (snaps / n).write_text("{}")
        cfg = {"watches": [{"id": "w_abc"}, {"id": "w_abcd"}]}
        assert config_manager.remove_watch(cfg, "w_abc") is True
        assert [p.name for p in snaps.iterdir()] == ["w_abcd.json"]
