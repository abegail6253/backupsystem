"""
tests/test_credential_store.py — Unit tests for credential_store.py.
Run:  pytest tests/test_credential_store.py
"""
import sys
from pathlib import Path
from unittest import mock
import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import credential_store as cs


def _make_mock_kr():
    """Return a (MockKR, store_dict) pair backed by a simple dict."""
    store = {}
    class _MockKR:
        @staticmethod
        def get_password(service, username):
            return store.get((service, username))
        @staticmethod
        def set_password(service, username, password):
            store[(service, username)] = password
        @staticmethod
        def delete_password(service, username):
            store.pop((service, username), None)
    return _MockKR, store


@pytest.fixture(autouse=True)
def _inject_kr(monkeypatch):
    """Inject a mock keyring into credential_store for every test."""
    MockKR, store = _make_mock_kr()
    monkeypatch.setattr(cs, "_KEYRING_AVAILABLE", True, raising=False)
    # credential_store calls cs._kr.get_password etc., so create the attr
    monkeypatch.setattr(cs, "_kr", MockKR, raising=False)
    return MockKR, store


# ─── get_password / set_password ──────────────────────────────────────────────
class TestGetSetPassword:
    def test_set_then_get(self):
        cs.set_password("sftp", "myhost", "s3cr3t")
        assert cs.get_password("sftp", "myhost") == "s3cr3t"

    def test_get_missing_returns_fallback(self):
        assert cs.get_password("sftp", "no-such-host", fallback="fb") == "fb"

    def test_keyring_unavailable_returns_fallback(self, monkeypatch):
        monkeypatch.setattr(cs, "_KEYRING_AVAILABLE", False)
        assert cs.get_password("sftp", "host", fallback="cfg-pw") == "cfg-pw"

    def test_keyring_unavailable_set_returns_false(self, monkeypatch):
        monkeypatch.setattr(cs, "_KEYRING_AVAILABLE", False)
        assert cs.set_password("sftp", "host", "pw") is False

    def test_keyring_error_falls_back(self, monkeypatch):
        class _BrokenKR:
            @staticmethod
            def get_password(*_): raise RuntimeError("broken")
        monkeypatch.setattr(cs, "_kr", _BrokenKR)
        assert cs.get_password("sftp", "host", fallback="safe") == "safe"

    def test_set_returns_true_on_success(self):
        assert cs.set_password("ftp", "host", "pw") is True


# ─── delete_password ──────────────────────────────────────────────────────────
class TestDeletePassword:
    def test_delete_removes_entry(self):
        cs.set_password("ftp", "host", "pw")
        cs.delete_password("ftp", "host")
        assert cs.get_password("ftp", "host", fallback="gone") == "gone"

    def test_delete_nonexistent_returns_false(self, monkeypatch):
        class _FailDelete:
            @staticmethod
            def get_password(*_): return None
            @staticmethod
            def set_password(*_): pass
            @staticmethod
            def delete_password(*_): raise Exception("not found")
        monkeypatch.setattr(cs, "_kr", _FailDelete)
        assert cs.delete_password("ftp", "nope") is False

    def test_delete_returns_true_on_success(self):

        cs.set_password("ftp", "host", "pw")
        assert cs.delete_password("ftp", "host") is True

# ─── Convenience helpers ──────────────────────────────────────────────────────
class TestConvenienceHelpers:
    def test_sftp_helper_roundtrip(self):
        cfg = {"host": "sftp.example.com", "password": "config-pw"}
        cs.set_sftp_password(cfg, "keyring-pw")
        assert cs.get_sftp_password(cfg) == "keyring-pw"

    def test_ftp_helper_fallback_to_config(self, monkeypatch):
        monkeypatch.setattr(cs, "_KEYRING_AVAILABLE", False)
        cfg = {"host": "ftp.example.com", "password": "config-pw"}
        assert cs.get_ftp_password(cfg) == "config-pw"


    def test_smtp_env_var_priority(self, monkeypatch):
        monkeypatch.setenv("BACKUPSYS_EMAIL_PASSWORD", "env-pw")
        assert cs.get_smtp_password({"password": "config-pw"}) == "env-pw"

    def test_smtp_falls_back_to_config(self, monkeypatch):
        monkeypatch.delenv("BACKUPSYS_EMAIL_PASSWORD", raising=False)
        monkeypatch.setattr(cs, "_KEYRING_AVAILABLE", False)
        assert cs.get_smtp_password({"password": "config-pw"}) == "config-pw"

    def test_smtp_keyring_takes_priority_over_config(self, monkeypatch):
        monkeypatch.delenv("BACKUPSYS_EMAIL_PASSWORD", raising=False)
        cs.set_smtp_password("keyring-smtp")
        assert cs.get_smtp_password({"password": "config-pw"}) == "keyring-smtp"


# ─── Per-account keys (two accounts on one host must not collide) ────────────
class TestPerAccountKeys:
    def _cfg(self, user, host="nas.example.com", port=22, **kw):
        return {"host": host, "username": user, "port": port, **kw}

    def test_two_accounts_on_one_host_do_not_overwrite_each_other(self):
        a, b = self._cfg("alice"), self._cfg("bob")
        cs.set_sftp_password(a, "alice-pw")
        cs.set_sftp_password(b, "bob-pw")
        assert cs.get_sftp_password(a) == "alice-pw"
        assert cs.get_sftp_password(b) == "bob-pw"

    def test_same_user_on_different_ports_is_separate(self):
        cs.set_sftp_password(self._cfg("u", port=22), "p22")
        cs.set_sftp_password(self._cfg("u", port=2222), "p2222")
        assert cs.get_sftp_password(self._cfg("u", port=22)) == "p22"
        assert cs.get_sftp_password(self._cfg("u", port=2222)) == "p2222"

    def test_user_key_alias_and_default_port(self):
        cs.set_sftp_password({"host": "h", "user": "u"}, "pw")
        assert cs.get_sftp_password({"host": "h", "username": "u", "port": 22}) == "pw"

    def test_ftp_is_per_account_too(self):
        cs.set_ftp_password(self._cfg("a", port=21), "1")
        cs.set_ftp_password(self._cfg("b", port=21), "2")
        assert cs.get_ftp_password(self._cfg("a", port=21)) == "1"
        assert cs.get_ftp_password(self._cfg("b", port=21)) == "2"

    def test_delete_removes_only_that_account(self):
        a, b = self._cfg("alice"), self._cfg("bob")
        cs.set_sftp_password(a, "1")
        cs.set_sftp_password(b, "2")
        assert cs.delete_sftp_password(a) is True
        assert cs.get_sftp_password(a, ) == ""
        assert cs.get_sftp_password(b) == "2"


class TestLegacyHostOnlyEntries:
    """Passwords stored by older versions under the bare host name."""

    def _cfg(self, user, **kw):
        return {"host": "nas.example.com", "username": user, **kw}

    def test_legacy_password_is_found_and_migrated(self, _inject_kr):
        _kr, store = _inject_kr
        store[(cs.service_name("sftp"), "nas.example.com")] = "legacy-pw"
        assert cs.get_sftp_password(self._cfg("alice")) == "legacy-pw"
        assert store[(cs.service_name("sftp"), "alice@nas.example.com:22")] == "legacy-pw"
        # legacy entry kept for rollback to an older version
        assert store[(cs.service_name("sftp"), "nas.example.com")] == "legacy-pw"

    def test_second_account_is_not_handed_the_first_accounts_password(self, _inject_kr):
        _kr, store = _inject_kr
        store[(cs.service_name("sftp"), "nas.example.com")] = "legacy-pw"
        assert cs.get_sftp_password(self._cfg("alice")) == "legacy-pw"
        # bob must NOT silently get alice's password; he falls back to config
        assert cs.get_sftp_password(self._cfg("bob")) == ""
        assert cs.get_sftp_password(self._cfg("bob", password="cfg-pw")) == "cfg-pw"
        # once bob enters his own, it works and alice is unaffected
        cs.set_sftp_password(self._cfg("bob"), "bob-pw")
        assert cs.get_sftp_password(self._cfg("bob")) == "bob-pw"
        assert cs.get_sftp_password(self._cfg("alice")) == "legacy-pw"

    def test_new_key_wins_over_legacy(self, _inject_kr):
        _kr, store = _inject_kr
        store[(cs.service_name("sftp"), "nas.example.com")] = "old"
        cs.set_sftp_password(self._cfg("alice"), "new")
        assert cs.get_sftp_password(self._cfg("alice")) == "new"

    def test_no_username_keeps_using_the_host_key(self, _inject_kr):
        _kr, store = _inject_kr
        store[(cs.service_name("sftp"), "nas.example.com")] = "legacy-pw"
        assert cs.get_sftp_password({"host": "nas.example.com"}) == "legacy-pw"

    def test_keyring_error_during_migration_falls_back(self, monkeypatch):
        class _Broken:
            @staticmethod
            def get_password(*_): raise RuntimeError("locked")
        monkeypatch.setattr(cs, "_kr", _Broken)
        assert cs.get_sftp_password(self._cfg("alice", password="cfg")) == "cfg"
