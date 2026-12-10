"""Regression tests for the 2026-10-27 (d) review pass.

* path-style exclude rules ("sub/dir") now cover the files INSIDE the folder,
  in both the watcher (handlers/base.py) and the backup engine;
* WatcherManager.check_and_restart_dead() retires the old event handler;
* dashboard Basic-auth / ?key= auth is throttled like the login form;
* /backup/event and /watches/register survive malformed JSON
  (they used to answer HTTP 500);
* config_manager.add_watch() never reuses an existing watch id.
"""
from __future__ import annotations

import base64
import hashlib
import hmac
import json
import os
import sys
import time
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

_TEST_KEY = "testkeyforbackupsys_atleast32chars!!"
os.environ.setdefault("BACKUPSYS_API_KEY", _TEST_KEY)

import backup_engine                                   # noqa: E402
import backupsys_api as api                            # noqa: E402
from handlers.base import BaseEventHandler             # noqa: E402


# ─── path-style exclusion ─────────────────────────────────────────────────────

ROOT = os.path.join(os.sep, "tmp", "wroot")


def _h(patterns):
    return BaseEventHandler("w", None, patterns, {}, root=ROOT)


def _p(rel):
    return os.path.join(ROOT, *rel.split("/"))


class TestWatcherPathStyleExclude:
    def test_files_inside_excluded_folder_are_excluded(self):
        h = _h(["sub/dir"])
        assert h._is_excluded(_p("sub/dir"), is_dir=True)
        assert h._is_excluded(_p("sub/dir/file.txt"))
        assert h._is_excluded(_p("sub/dir/deep/er/x.txt"))

    def test_sibling_and_unrelated_paths_are_kept(self):
        h = _h(["sub/dir"])
        assert not h._is_excluded(_p("sub/other/file.txt"))
        assert not h._is_excluded(_p("sub/file.txt"))
        assert not h._is_excluded(_p("x/sub/dir/file.txt"))   # anchored at the root

    def test_backslash_pattern_behaves_like_slash_pattern(self):
        h = _h(["sub\\dir"])
        assert h._is_excluded(_p("sub/dir/file.txt"))

    def test_trailing_separator_pattern(self):
        h = _h(["sub/dir/"])
        assert h._is_excluded(_p("sub/dir/file.txt"))

    def test_glob_path_pattern_still_works(self):
        h = _h(["cache/*.dat"])
        assert h._is_excluded(_p("cache/a.dat"))
        assert not h._is_excluded(_p("cache/a.txt"))


class TestEnginePathStyleExclude:
    @staticmethod
    def _ex(rel, pats):
        return backup_engine._is_excluded(rel, Path("/r") / rel, pats)

    def test_files_inside_excluded_folder_are_excluded(self):
        assert self._ex("sub/dir/file.txt", ["sub/dir"])
        assert self._ex("sub/dir/deep/x.txt", ["sub/dir"])

    def test_unrelated_paths_are_kept(self):
        assert not self._ex("sub/other/file.txt", ["sub/dir"])
        assert not self._ex("src/sub/dir/f.txt", ["sub/dir"])

    def test_watcher_and_engine_agree(self):
        pats = ["sub/dir", "cache/*.dat", "build/", "*.tmp"]
        h = _h(pats)
        for rel in ["sub/dir/a.txt", "sub/other/a.txt", "cache/x.dat", "cache/x.txt",
                    "build/o.bin", "src/build/o.bin", "a.tmp", "docs/readme.md"]:
            assert h._is_excluded(_p(rel)) == self._ex(rel, pats), rel


# ─── watcher manager: dead observer restart ───────────────────────────────────

class _FakeHandler:
    def __init__(self):
        self.closed = False

    def close(self):
        self.closed = True


class _DeadObserver:
    def is_alive(self):
        return False

    def stop(self):
        pass


def test_check_and_restart_dead_closes_the_old_handler(monkeypatch):
    import watcher
    mgr = watcher.WatcherManager()
    old = _FakeHandler()
    mgr._observers["w1"] = _DeadObserver()
    mgr._event_handlers["w1"] = old
    started = []
    monkeypatch.setattr(mgr, "start", lambda *a, **k: started.append(a) or True)

    assert mgr.check_and_restart_dead("w1", "/tmp") is True
    assert old.closed, "the dead observer's handler must be closed"
    assert "w1" not in mgr._event_handlers
    assert started, "the watch must be restarted"


# ─── API ──────────────────────────────────────────────────────────────────────

@pytest.fixture()
def client(tmp_path, monkeypatch):
    monkeypatch.setattr(api, "DB_PATH", tmp_path / "t.db")
    monkeypatch.setattr(api, "FILES_DIR", tmp_path / "files")
    monkeypatch.setattr(api, "API_KEY", _TEST_KEY)
    with api._event_rl_lock:
        api._event_rl_store.clear()
    with api._login_fail_lock:
        api._login_failures.clear()
    api._init_db()
    api.app.config["TESTING"] = True
    with api.app.test_client() as c:
        yield c


def _post_raw(client, url, raw: bytes):
    headers = {
        "X-BackupSys-Signature": hmac.new(_TEST_KEY.encode(), raw, hashlib.sha256).hexdigest(),
        "X-BackupSys-Timestamp": str(time.time()),
        "Content-Type": "application/json",
    }
    return client.post(url, data=raw, headers=headers)


class TestMalformedJson:
    @pytest.mark.parametrize("body", [b"[1, 2]", b'"text"', b"123"])
    def test_event_non_object_is_400_not_500(self, client, body):
        assert _post_raw(client, "/backup/event", body).status_code == 400

    def test_event_with_wrong_field_types_is_stored(self, client):
        body = json.dumps({"status": {"x": 1}, "watch_name": ["a"], "files_copied": "many",
                           "bytes_copied": {"n": 1}, "machine_id": 7, "error": {"e": 1}}).encode()
        r = _post_raw(client, "/backup/event", body)
        assert r.status_code == 200, r.get_data(as_text=True)

    def test_watches_register_skips_malformed_entries(self, client):
        body = json.dumps({"machine_id": "PC1", "watches": [
            "junk", 5, None, {"id": ""}, {"id": "w_ok", "name": "Docs", "source": {"a": 1}},
        ]}).encode()
        r = _post_raw(client, "/watches/register", body)
        assert r.status_code == 200, r.get_data(as_text=True)
        assert r.get_json()["registered"] == 1

    def test_watches_register_non_object_is_400(self, client):
        assert _post_raw(client, "/watches/register", b"[1]").status_code == 400


class TestDashboardThrottle:
    @staticmethod
    def _basic(pw):
        return {"Authorization": "Basic " + base64.b64encode(f"admin:{pw}".encode()).decode()}

    def test_basic_auth_guessing_is_throttled(self, client, monkeypatch):
        monkeypatch.setattr(api, "DASHBOARD_PASSWORD", "s3cret-pass")
        monkeypatch.setattr(api, "_LOGIN_FAIL_LIMIT", 3)
        for _ in range(3):
            assert client.get("/dashboard", headers=self._basic("wrong")).status_code == 401
        # even the CORRECT password is refused while throttled
        assert client.get("/dashboard", headers=self._basic("s3cret-pass")).status_code == 429

    def test_credentialless_requests_do_not_count(self, client, monkeypatch):
        monkeypatch.setattr(api, "DASHBOARD_PASSWORD", "s3cret-pass")
        monkeypatch.setattr(api, "_LOGIN_FAIL_LIMIT", 3)
        for _ in range(6):
            assert client.get("/dashboard").status_code == 401
        assert client.get("/dashboard", headers=self._basic("s3cret-pass")).status_code == 200

    def test_api_key_guessing_is_throttled(self, client, monkeypatch):
        monkeypatch.setattr(api, "DASHBOARD_PASSWORD", "")
        monkeypatch.setattr(api, "_LOGIN_FAIL_LIMIT", 3)
        for _ in range(3):
            assert client.get("/dashboard?key=nope").status_code == 401
        assert client.get(f"/dashboard?key={_TEST_KEY}").status_code == 429


# ─── config_manager: unique watch ids ─────────────────────────────────────────

def test_add_watch_never_reuses_an_existing_id(tmp_path, monkeypatch):
    import config_manager as cm
    monkeypatch.setattr(cm, "save", lambda cfg: None)
    src = tmp_path / "src"
    src.mkdir()
    seq = iter(list("aaaaaa") + list("aaaaaa") + list("bbbbbb"))
    monkeypatch.setattr(cm.random, "choices", lambda pop, k: [next(seq) for _ in range(k)])
    cfg = {"watches": [{"id": "w_aaaaaa", "path": str(tmp_path / "other"), "name": "x"}]}
    w = cm.add_watch(cfg, "n", str(src), skip_path_check=True)
    assert w["id"] == "w_bbbbbb"
