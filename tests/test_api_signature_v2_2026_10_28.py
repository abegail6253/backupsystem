"""Request-signature v2 (timestamp + method + path + body, single use) and the
v1 legacy switch BACKUPSYS_ALLOW_LEGACY_SIGS."""

import hashlib
import hmac
import json
import logging
import os
import sqlite3
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
_KEY = "testkeyforbackupsys_atleast32chars!!"
os.environ["BACKUPSYS_API_KEY"] = _KEY

import backupsys_api as api  # noqa: E402


@pytest.fixture(autouse=True)
def _env(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "DB_PATH", tmp_path / "t.db")
    monkeypatch.setattr(api, "FILES_DIR", tmp_path / "files")
    monkeypatch.setattr(api, "API_KEY", _KEY)
    monkeypatch.setattr(api, "LEGACY_SIGS_ALLOWED", True)
    with api._event_rl_lock:
        api._event_rl_store.clear()
    api._init_db()
    api.app.config["TESTING"] = True
    yield tmp_path


@pytest.fixture()
def client():
    with api.app.test_client() as c:
        yield c


def _v2(method, target, body=b"", ts=None):
    return api.sign_request_v2(_KEY, method, target, body, timestamp=ts)


def _v1(body=b"", ts=None):
    return {"X-BackupSys-Signature": hmac.new(_KEY.encode(), body, hashlib.sha256).hexdigest(),
            "X-BackupSys-Timestamp": str(time.time() if ts is None else ts)}


def _register_body(active=True):
    return json.dumps({"machine_id": "M1", "watches": [
        {"id": "w1", "name": "n", "source": "s", "dest_type": "local", "active": active}]}).encode()


# ── signing basics ───────────────────────────────────────────────────────────

def test_sign_request_v2_matches_documented_formula():
    h = api.sign_request_v2(_KEY, "post", "/ping", b"xyz", timestamp="1700000000.5")
    want = hmac.new(_KEY.encode(), b"1700000000.5\nPOST\n/ping\nxyz", hashlib.sha256).hexdigest()
    assert h["X-BackupSys-Signature"] == want
    assert h["X-BackupSys-Signature-Version"] == "2"
    assert h["X-BackupSys-Timestamp"] == "1700000000.5"


def test_valid_v2_request_accepted(client):
    r = client.post("/ping", headers=_v2("POST", "/ping"))
    assert r.status_code == 200


def test_valid_v2_with_body_and_json(client):
    body = _register_body()
    r = client.post("/watches/register", data=body,
                    headers={**_v2("POST", "/watches/register", body),
                             "Content-Type": "application/json"})
    assert r.status_code == 200 and r.get_json()["registered"] == 1


# ── the attack this change is for ───────────────────────────────────────────

def test_v2_replay_with_identical_headers_rejected(client):
    h = _v2("POST", "/ping")
    assert client.post("/ping", headers=h).status_code == 200
    r = client.post("/ping", headers=h)
    assert r.status_code == 401 and b"replay" in r.data


def test_v2_replay_from_a_second_worker_rejected(client):
    """State is in SQLite, so a different connection / process sees it."""
    h = _v2("POST", "/ping")
    assert client.post("/ping", headers=h).status_code == 200
    with api.app.test_client() as other:
        assert other.post("/ping", headers=h).status_code == 401


def test_changing_timestamp_header_invalidates_v2_signature(client):
    """The v1 hole: same body, new timestamp.  Under v2 the signature breaks."""
    h = _v2("POST", "/ping")
    h["X-BackupSys-Timestamp"] = str(time.time() + 1)
    assert client.post("/ping", headers=h).status_code == 401


def test_v1_signature_replayed_with_fresh_timestamp_works_only_while_legacy_allowed(
        client, monkeypatch):
    old = _v1(b"")
    assert client.post("/ping", headers=old).status_code == 200
    replay = dict(old, **{"X-BackupSys-Timestamp": str(time.time() + 5)})
    assert client.post("/ping", headers=replay).status_code == 200      # the known weakness
    monkeypatch.setattr(api, "LEGACY_SIGS_ALLOWED", False)
    r = client.post("/ping", headers=replay)
    assert r.status_code == 401 and b"legacy" in r.data


def test_stale_register_replay_cannot_revert_newer_state(client):
    first = _register_body(active=True)
    h1 = {**_v2("POST", "/watches/register", first), "Content-Type": "application/json"}
    assert client.post("/watches/register", data=first, headers=h1).status_code == 200
    second = _register_body(active=False)
    h2 = {**_v2("POST", "/watches/register", second), "Content-Type": "application/json"}
    assert client.post("/watches/register", data=second, headers=h2).status_code == 200
    assert client.post("/watches/register", data=first, headers=h1).status_code == 401
    db = sqlite3.connect(str(api.DB_PATH))
    assert db.execute("SELECT active FROM watches WHERE id='w1'").fetchone()[0] == 0


# ── what is covered by the signature ────────────────────────────────────────

def test_signature_for_one_endpoint_is_useless_on_another(client):
    h = _v2("POST", "/ping")
    assert client.post("/backup/event", headers=h).status_code == 401


def test_signature_is_bound_to_method(client):
    h = _v2("GET", "/watches")
    assert client.post("/watches", headers=h).status_code in (401, 405)
    assert client.get("/watches", headers=_v2("GET", "/watches")).status_code == 200


def test_signature_for_flat_path_not_valid_on_v1_prefix(client):
    body = _register_body()
    h = {**_v2("POST", "/watches/register", body), "Content-Type": "application/json"}
    assert client.post("/v1/watches/register", data=body, headers=h).status_code == 401
    h = {**_v2("POST", "/v1/watches/register", body), "Content-Type": "application/json"}
    assert client.post("/v1/watches/register", data=body, headers=h).status_code == 200


def test_query_string_is_covered(client):
    h = _v2("GET", "/backup/events?limit=5")
    assert client.get("/backup/events?limit=500", headers=h).status_code == 401
    h = _v2("GET", "/backup/events?limit=5")
    assert client.get("/backup/events?limit=5", headers=h).status_code == 200


def test_body_is_covered(client):
    body = _register_body()
    h = {**_v2("POST", "/watches/register", body), "Content-Type": "application/json"}
    assert client.post("/watches/register", data=body + b" ", headers=h).status_code == 401


def test_wrong_key_rejected(client):
    h = api.sign_request_v2("x" * 40, "POST", "/ping")
    assert client.post("/ping", headers=h).status_code == 401


def test_missing_or_garbage_signature_rejected(client):
    h = _v2("POST", "/ping")
    h["X-BackupSys-Signature"] = ""
    assert client.post("/ping", headers=h).status_code == 401
    h["X-BackupSys-Signature"] = "é" * 64          # non-ASCII must be 401, not 500
    assert client.post("/ping", headers=h).status_code == 401


def test_v2_signature_sent_as_v1_and_v1_sent_as_v2_rejected(client):
    h = _v2("POST", "/ping")
    del h["X-BackupSys-Signature-Version"]
    assert client.post("/ping", headers=h).status_code == 401
    h = dict(_v1(b""), **{"X-BackupSys-Signature-Version": "2"})
    assert client.post("/ping", headers=h).status_code == 401


def test_unknown_version_rejected(client):
    h = _v2("POST", "/ping")
    h["X-BackupSys-Signature-Version"] = "3"
    r = client.post("/ping", headers=h)
    assert r.status_code == 401 and b"unsupported" in r.data


def test_timestamp_window_still_enforced_for_v2(client):
    h = _v2("POST", "/ping", ts=time.time() - 120)
    assert client.post("/ping", headers=h).status_code == 401


# ── legacy path ─────────────────────────────────────────────────────────────

def test_legacy_v1_accepted_and_logged_as_warning(client, caplog):
    with caplog.at_level(logging.WARNING, logger="backupsys_api"):
        assert client.post("/ping", headers=_v1(b"")).status_code == 200
    assert any("legacy v1" in r.getMessage() for r in caplog.records)


def test_identical_v1_requests_are_not_treated_as_replays(client):
    """v1 has no per-request value in the signature (empty /ping bodies repeat)."""
    assert client.post("/ping", headers=_v1(b"")).status_code == 200
    assert client.post("/ping", headers=_v1(b"")).status_code == 200


@pytest.mark.parametrize("raw,want", [
    ("0", False), ("false", False), ("No", False), ("off", False),
    ("1", True), ("true", True), (None, True),
])
def test_legacy_flag_parsing_in_the_real_module(tmp_path, raw, want):
    """Import the module in a clean interpreter with the env var set."""
    import subprocess
    env = dict(os.environ, BACKUPSYS_API_KEY=_KEY,
               BACKUPSYS_DB_PATH=str(tmp_path / "f.db"),
               BACKUPSYS_FILES_DIR=str(tmp_path / "files"))
    env.pop("BACKUPSYS_ALLOW_LEGACY_SIGS", None)
    if raw is not None:
        env["BACKUPSYS_ALLOW_LEGACY_SIGS"] = raw
    root = str(Path(__file__).resolve().parent.parent)
    out = subprocess.run(
        [sys.executable, "-c", "import backupsys_api as a; print(a.LEGACY_SIGS_ALLOWED)"],
        cwd=root, env=env, capture_output=True, text=True, timeout=60)
    assert out.returncode == 0, out.stderr
    assert out.stdout.strip().splitlines()[-1] == str(want)
    assert ("Legacy v1 request signatures" in out.stderr) is want


# ── the signature store ─────────────────────────────────────────────────────

def test_expiry_is_end_of_accepted_window(client):
    ts = time.time()
    h = _v2("POST", "/ping", ts=ts)
    assert client.post("/ping", headers=h).status_code == 200
    db = sqlite3.connect(str(api.DB_PATH))
    (exp,) = db.execute("SELECT expires_at FROM seen_signatures").fetchone()
    assert ts + api.TIMESTAMP_TOLERANCE_SEC <= exp <= ts + api.TIMESTAMP_TOLERANCE_SEC + 10


def test_expired_rows_are_pruned(client):
    db = sqlite3.connect(str(api.DB_PATH))
    db.execute("INSERT INTO seen_signatures VALUES ('old', ?)", (time.time() - 5,))
    db.execute("INSERT INTO seen_signatures VALUES ('fresh', ?)", (time.time() + 500,))
    db.commit(); db.close()
    assert client.post("/ping", headers=_v2("POST", "/ping")).status_code == 200
    db = sqlite3.connect(str(api.DB_PATH))
    sigs = {r[0] for r in db.execute("SELECT sig FROM seen_signatures")}
    assert "old" not in sigs and "fresh" in sigs and len(sigs) == 2


def test_forged_signatures_do_not_fill_the_store(client):
    for i in range(5):
        h = _v2("POST", "/ping")
        h["X-BackupSys-Signature"] = f"{i:064x}"
        assert client.post("/ping", headers=h).status_code == 401
    db = sqlite3.connect(str(api.DB_PATH))
    assert db.execute("SELECT COUNT(*) FROM seen_signatures").fetchone()[0] == 0


def test_fails_closed_when_store_unavailable(client):
    db = sqlite3.connect(str(api.DB_PATH))
    db.execute("DROP TABLE seen_signatures"); db.commit(); db.close()
    assert client.post("/ping", headers=_v2("POST", "/ping")).status_code == 503


def test_init_db_creates_table_on_an_existing_database(tmp_path, monkeypatch):
    p = tmp_path / "old.db"
    c = sqlite3.connect(str(p))
    c.execute("CREATE TABLE backup_events (id INTEGER PRIMARY KEY, received_at TEXT NOT NULL)")
    c.commit(); c.close()
    monkeypatch.setattr(api, "DB_PATH", p)
    api._init_db()
    c = sqlite3.connect(str(p))
    assert c.execute("SELECT name FROM sqlite_master WHERE name='seen_signatures'").fetchone()


def test_cors_allows_version_header(client):
    r = client.options("/ping", headers={"Origin": "https://x.example",
                                         "Access-Control-Request-Method": "POST"})
    allow = r.headers.get("Access-Control-Allow-Headers", "")
    if allow:
        assert "X-BackupSys-Signature-Version" in allow
