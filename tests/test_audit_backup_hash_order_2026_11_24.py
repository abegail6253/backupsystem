"""validate_backup()/hash_directory() must order files by relative-path STRING.

run_backup() writes BACKUP.sha256 over ``sorted(rel_path_strings)``.  Sorting
Path objects compares component-wise and disagrees for names such as
"docs.txt" vs "docs/a.txt" ('.' sorts before '/'), so such backups used to
validate as corrupted.
"""
import hashlib
import os
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import backup_engine as be  # noqa: E402


def _make(bd: Path):
    (bd / "docs").mkdir(parents=True)
    (bd / "a-b").mkdir()
    (bd / "a").mkdir()
    for rel, data in {"docs.txt": b"1", "docs/a.txt": b"2",
                      "a-b/x": b"3", "a/x": b"4"}.items():
        (bd / rel).write_bytes(data)


@pytest.mark.skipif(os.name == "nt", reason="path separators differ on Windows")
def test_validate_backup_accepts_string_sorted_hash(tmp_path):
    bd = tmp_path / "bk"
    _make(bd)
    h = hashlib.sha256()
    rels = sorted(str(p.relative_to(bd)) for p in bd.rglob("*")
                  if be._is_hashed_backup_file(p))
    for rel in rels:
        h.update(rel.encode())
        h.update(be.hash_file(str(bd / rel)).encode())
    (bd / "BACKUP.sha256").write_text(f"{h.hexdigest()}  bk\n", encoding="utf-8")
    res = be.validate_backup(str(bd))
    assert res["valid"], res
    assert be.hash_directory(str(bd)) == h.hexdigest()
