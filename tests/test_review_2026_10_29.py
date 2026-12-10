"""Regression tests for the 2026-10-29 review (API hardening, exclusion parity,
key-rotation temp file location)."""
import json
import os
import random
import sys
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
_KEY = "testkeyforbackupsys_atleast32chars!!"
os.environ.setdefault("BACKUPSYS_API_KEY", _KEY)

import backupsys_api as api  # noqa: E402
from handlers.base import blacklist_excluded  # noqa: E402


@pytest.fixture
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "DB_PATH", tmp_path / "t.db")
    monkeypatch.setattr(api, "FILES_DIR", tmp_path / "files")
    monkeypatch.setattr(api, "API_KEY", _KEY)
    monkeypatch.setattr(api, "DASHBOARD_PASSWORD", "")
    with api._event_rl_lock:
        api._event_rl_store.clear()
        api._event_rl_machine_store.clear()
    api._init_db()
    api.app.config["TESTING"] = True
    with api.app.test_client() as c:
        yield c


def _send(c, method, path, obj=None):
    body = json.dumps(obj).encode() if obj is not None else b""
    h = api.sign_request_v2(_KEY, method, path, body)
    h["Content-Type"] = "application/json"
    return c.open(path, method=method, data=body, headers=h)


def _dash(c, path="/dashboard"):
    return c.get(path, headers={"X-BackupSys-Key": _KEY})


def test_dashboard_escapes_client_supplied_fields(client):
    evil = "<script>alert(1)</script>"
    assert _send(client, "POST", "/backup/event", {
        "status": "success", "machine_id": evil,
        "watch_name": "<img src=x onerror=1>", "error": '"><b>x'}).status_code == 200
    html = _dash(client).get_data(as_text=True)
    assert evil not in html and "<img src=x" not in html and '"><b>' not in html
    assert "&lt;script&gt;" in html


def test_negative_and_bad_limits_are_clamped(client):
    for i in range(3):
        _send(client, "POST", "/backup/event", {"status": "success", "machine_id": f"m{i}"})
    for lim in ("-1", "0", "abc"):
        r = _send(client, "GET", f"/backup/events?limit={lim}")
        assert r.status_code == 200
    assert len(_send(client, "GET", "/backup/events?limit=-1").get_json()["events"]) == 1
    assert _dash(client, "/dashboard?limit=abc").status_code == 200


@pytest.mark.parametrize("path,body", [
    ("/commands/backup", [1, 2]),
    ("/commands/backup", {"machine_id": 5, "watch_id": "w"}),
    ("/commands/config", {"machine_id": 5, "updates": {"a": 1}}),
])
def test_bad_command_bodies_give_400_not_500(client, path, body):
    assert _send(client, "POST", path, body).status_code == 400


def test_ack_with_null_status_does_not_crash(client):
    cid = _send(client, "POST", "/commands/backup",
                {"machine_id": "m", "watch_id": "w"}).get_json()["command_id"]
    r = _send(client, "POST", f"/commands/{cid}/ack", {"status": None})
    assert r.status_code == 200 and r.get_json()["status"] == "done"


def test_huge_and_nonfinite_numbers_are_stored_as_null(client):
    raw = ('{"status":"success","files_copied":1' + "0" * 30 +
           ',"bytes_copied":Infinity}').encode()
    h = api.sign_request_v2(_KEY, "POST", "/backup/event", raw)
    h["Content-Type"] = "application/json"
    assert client.post("/backup/event", data=raw, headers=h).status_code == 200
    ev = _send(client, "GET", "/backup/events").get_json()["events"][0]
    assert ev["files_copied"] is None and ev["bytes_copied"] is None


def test_nan_and_inf_timestamps_rejected(client):
    sig = api._compute_sig(b"")
    for ts in ("nan", "inf", "-inf"):
        r = client.post("/ping", data=b"", headers={
            "X-BackupSys-Timestamp": ts, "X-BackupSys-Signature": sig})
        assert r.status_code == 401, ts


def test_fmt_bytes_survives_infinity():
    assert api._fmt_bytes(float("inf")) == "—"


def test_watcher_exclusion_matches_backup_engine():
    from backup_engine import _is_excluded
    random.seed(7)
    names = ["a", "b", "c", "cache", "x.tmp", "d.txt", "ab", "build", "sub", "dir"]
    pats = ["a*c", "*c", "a*", "cache", "*.tmp", "a/*", "a*/c", "a/b", "*/c",
            "a*b*c", "sub/dir", "cache/*.dat", "build/", "*.t*"]
    for _ in range(5000):
        parts = tuple(random.choice(names) for _ in range(random.randint(1, 4)))
        pat = random.choice(pats)
        rel = "/".join(parts)
        assert _is_excluded(rel, Path("/r") / rel, [pat]) == \
            blacklist_excluded(parts[-1], parts, [pat]), (pat, rel)


def test_rotation_temp_file_is_created_next_to_target(tmp_path, monkeypatch):
    """os.replace cannot cross volumes on Windows, so the re-encrypted staged
    copy must live in the same directory as the file it replaces (it used to
    be a NamedTemporaryFile in %TEMP%; it is now <name>.rotate-stage)."""
    import os
    import backup_engine as be
    moves = []
    real_replace = os.replace

    def spy(src, dst, *a, **kw):
        moves.append((str(src), str(dst)))
        return real_replace(src, dst, *a, **kw)

    monkeypatch.setattr(os, "replace", spy)
    bd = tmp_path / "bk"
    bd.mkdir()
    old_key, new_key = be.generate_encryption_key(), be.generate_encryption_key()
    src = tmp_path / "a.txt"
    src.write_bytes(b"hello")
    enc = bd / "a.txt"
    be._encrypt_file(str(src), str(enc), old_key)
    manifest = {"encrypted": True, "snapshot": {"a.txt": {"hash": "x"}},
                "changes": [{"type": "added", "path": "a.txt"}]}
    (bd / "MANIFEST.json").write_text(json.dumps(manifest))
    res = be.rotate_encryption_key(str(bd), old_key, new_key)
    assert res["ok"], res
    staged = [m for m in moves if m[0].endswith(".rotate-stage")]
    assert staged, moves                      # the staged copy was swapped in
    for s_, d_ in moves:                      # and no move crossed directories
        assert os.path.dirname(s_) == os.path.dirname(d_), (s_, d_)
    assert not list(bd.glob("*.rotate-*"))
    assert not list(bd.glob(".rotate-*"))

