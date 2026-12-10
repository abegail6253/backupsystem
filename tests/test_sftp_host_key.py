"""SFTP host-key verification.

Pure-logic tests need no paramiko.  The integration tests run a REAL in-process
paramiko SSH server, because a fake module cannot prove that key-type
negotiation is actually restricted or that a swapped key is actually refused.
"""
import socket
import threading
from contextlib import contextmanager

import pytest

import transport_utils as tu

paramiko = pytest.importorskip("paramiko")
if not isinstance(paramiko, type(pytest)):          # a stubbed (Mock) paramiko
    pytest.skip("real paramiko required", allow_module_level=True)


# ── pure decision logic (no paramiko involved) ───────────────────────────────
@pytest.mark.parametrize("stored,ptype,pkey,want", [
    ({},                      "ssh-ed25519", b"A", "new"),
    (None,                    "ssh-ed25519", b"A", "new"),
    ({"ssh-ed25519": b"A"},   "ssh-ed25519", b"A", "ok"),
    ({"ssh-ed25519": b"A"},   "ssh-ed25519", b"B", "mismatch"),
    # THE BYPASS: host known under one type, a different type presented.
    ({"ssh-ed25519": b"A"},   "ssh-rsa",     b"A", "mismatch"),
    ({"ssh-ed25519": b"A", "ssh-rsa": b"R"}, "ssh-rsa", b"R", "ok"),
    ({"ssh-ed25519": None},   "ssh-ed25519", b"A", "mismatch"),
])
def test_verify_host_key(stored, ptype, pkey, want):
    assert tu.verify_host_key(ptype, pkey, stored) == want


def test_verify_host_key_comparison_error_fails_closed():
    def boom(a, b):
        raise RuntimeError
    assert tu.verify_host_key("t", 1, {"t": 1}, equal=boom) == "mismatch"


def test_first_use_policy():
    fp = "SHA256:abc123"
    assert tu.first_use_allowed(fp, {}) == (True, "")
    assert tu.first_use_allowed(fp, None) == (True, "")
    assert tu.first_use_allowed(fp, {"strict_host_key": True})[0] is False
    assert tu.first_use_allowed(fp, {"host_key_fingerprint": fp})[0] is True
    assert tu.first_use_allowed(fp, {"host_key_fingerprint": "abc123"})[0] is True
    assert tu.first_use_allowed(fp, {"host_key_fingerprint": "SHA256:zzz"})[0] is False
    # a pin can never be satisfied by an unknown fingerprint
    assert tu.first_use_allowed("", {"host_key_fingerprint": "SHA256:zzz"})[0] is False


# ── real in-process SSH server ───────────────────────────────────────────────
class _Srv(paramiko.ServerInterface):
    def check_auth_password(self, u, p):
        return paramiko.AUTH_SUCCESSFUL

    def get_allowed_auths(self, u):
        return "password"

    def check_channel_request(self, kind, chanid):
        return paramiko.OPEN_SUCCEEDED


@contextmanager
def ssh_server(*host_keys):
    ls = socket.socket()
    ls.bind(("127.0.0.1", 0))
    ls.listen(8)
    ls.settimeout(0.2)
    port = ls.getsockname()[1]
    stop = threading.Event()
    conns = []

    def loop():
        while not stop.is_set():
            try:
                c, _ = ls.accept()
            except socket.timeout:
                continue
            except OSError:
                break
            t = paramiko.Transport(c)
            for k in host_keys:
                t.add_server_key(k)
            try:
                t.start_server(server=_Srv())
            except Exception:
                pass
            conns.append(t)

    th = threading.Thread(target=loop, daemon=True)
    th.start()
    try:
        yield port
    finally:
        stop.set()
        th.join(2)
        ls.close()
        for t in conns:
            try:
                t.close()
            except Exception:
                pass


@pytest.fixture(scope="module")
def keys():
    return {
        "rsa_a":   paramiko.RSAKey.generate(2048),
        "rsa_b":   paramiko.RSAKey.generate(2048),
        "ecdsa_a": paramiko.ECDSAKey.generate(),
        "ecdsa_b": paramiko.ECDSAKey.generate(),
    }


@pytest.fixture(autouse=True)
def kh_file(tmp_path, monkeypatch, _isolate_known_hosts):
    # depends on the conftest fixture so THIS patch is always applied last
    p = tmp_path / "known_hosts"
    monkeypatch.setattr(tu, "_known_hosts_file", lambda: p)
    return p


def connect(port, cfg=None):
    return tu._connect_verified(paramiko, "127.0.0.1", port, cfg)


def _close(t):
    if t is not None:
        t.close()


def _stored(kh_file, port):
    kh = paramiko.HostKeys()
    kh.load(str(kh_file))
    return tu._stored_keys_for(kh, tu.sftp_host_id("127.0.0.1", port))


def test_first_use_is_trusted_stored_and_then_accepted(keys, kh_file):
    with ssh_server(keys["ecdsa_a"]) as port:
        t, err = connect(port)
        assert t is not None and err == ""
        _close(t)
        assert list(_stored(kh_file, port)) == ["ecdsa-sha2-nistp256"]
        t, err = connect(port)                      # now verified against the store
        assert t is not None, err
        _close(t)


def test_same_type_different_key_is_rejected(keys, kh_file):
    with ssh_server(keys["ecdsa_a"]) as port:
        _close(connect(port)[0])
    with ssh_server(keys["ecdsa_b"]) as port2:      # a different server key, same type
        # known hosts are per host:port, so copy the stored entry to the new port
        kh = paramiko.HostKeys()
        kh.add(tu.sftp_host_id("127.0.0.1", port2), "ecdsa-sha2-nistp256", keys["ecdsa_a"])
        kh.save(str(kh_file))
        t, err = connect(port2)
        assert t is None and "mismatch" in err


def test_different_key_type_is_never_accepted(keys, kh_file):
    """THE BYPASS: host stored under ECDSA, a server offering only RSA."""
    with ssh_server(keys["rsa_a"]) as port:
        kh = paramiko.HostKeys()
        kh.add(tu.sftp_host_id("127.0.0.1", port), "ecdsa-sha2-nistp256", keys["ecdsa_a"])
        kh.save(str(kh_file))
        try:
            t, err = connect(port)
        except paramiko.SSHException:
            return          # negotiation itself refused: no common host-key type
        assert t is None and "mismatch" in err


def test_type_check_holds_even_if_negotiation_pinning_fails(keys, kh_file, monkeypatch):
    """Belt and braces: with pinning disabled the post-handshake check alone
    must still refuse a key type that is not on file."""
    monkeypatch.setattr(tu, "_pin_known_key_types", lambda *a, **k: None)
    with ssh_server(keys["rsa_a"]) as port:
        kh = paramiko.HostKeys()
        kh.add(tu.sftp_host_id("127.0.0.1", port), "ecdsa-sha2-nistp256", keys["ecdsa_a"])
        kh.save(str(kh_file))
        t, err = connect(port)
        assert t is None and "mismatch" in err


def test_pinning_steers_a_multi_key_server_to_the_stored_type(keys, kh_file):
    """Server offers ECDSA and RSA; the stored type is RSA.  Without pinning
    (and RSA's rsa-sha2-* aliasing) the client negotiates ECDSA and a
    legitimate server is reported as a man-in-the-middle."""
    with ssh_server(keys["ecdsa_a"], keys["rsa_a"]) as port:
        kh = paramiko.HostKeys()
        kh.add(tu.sftp_host_id("127.0.0.1", port), "ssh-rsa", keys["rsa_a"])
        kh.save(str(kh_file))
        t, err = connect(port)
        assert t is not None, err
        assert t.get_remote_server_key().get_name() == "ssh-rsa"
        _close(t)


def test_strict_mode_refuses_unknown_host_and_stores_nothing(keys, kh_file):
    with ssh_server(keys["ecdsa_a"]) as port:
        t, err = connect(port, {"strict_host_key": True})
        assert t is None and "strict" in err
        assert not kh_file.exists()


def test_fingerprint_pin_accepts_exact_key_only(keys, kh_file):
    good = tu._fingerprint(keys["ecdsa_a"])
    assert good.startswith("SHA256:")
    with ssh_server(keys["ecdsa_a"]) as port:
        t, err = connect(port, {"host_key_fingerprint": tu._fingerprint(keys["ecdsa_b"])})
        assert t is None and "fingerprint" in err
        assert not kh_file.exists()
        t, err = connect(port, {"host_key_fingerprint": good})
        assert t is not None, err
        _close(t)


def test_unreadable_known_hosts_fails_closed(keys, tmp_path, monkeypatch):
    """A known-hosts file that cannot be read must not be treated as 'no
    hosts known' (that trusted any key and then overwrote the file)."""
    bad = tmp_path / "kh_is_a_directory"
    bad.mkdir()
    monkeypatch.setattr(tu, "_known_hosts_file", lambda: bad)
    with ssh_server(keys["ecdsa_a"]) as port:
        t, err = connect(port)
        assert t is None and "known-hosts" in err


# ── every SFTP entry point goes through the same check ───────────────────────
@pytest.fixture
def mismatching_server(keys, kh_file):
    with ssh_server(keys["ecdsa_b"]) as port:
        kh = paramiko.HostKeys()
        kh.add(tu.sftp_host_id("127.0.0.1", port), "ecdsa-sha2-nistp256", keys["ecdsa_a"])
        kh.save(str(kh_file))
        yield port


def _cfg(port):
    return {"host": "127.0.0.1", "port": port, "username": "u", "password": "p",
            "remote_path": "/x"}


def test_upload_rejects_mismatch(mismatching_server, tmp_path, monkeypatch):
    monkeypatch.setattr(tu, "_CRED_STORE", False)
    (tmp_path / "f.txt").write_text("x")
    r = tu.upload_to_sftp(str(tmp_path), _cfg(mismatching_server), max_retries=0)
    assert r["ok"] is False and "mismatch" in r["error"]


def test_connection_test_rejects_mismatch(mismatching_server):
    r = tu.test_sftp_connection(_cfg(mismatching_server))
    assert r["ok"] is False and "mismatch" in r["message"]


def test_download_rejects_mismatch(mismatching_server, tmp_path):
    """download_from_sftp used to connect with no host-key check at all."""
    r = tu.download_from_sftp("/x", str(tmp_path / "out"), _cfg(mismatching_server))
    assert r["status"] == "error" and "mismatch" in r["error"]


def test_space_check_never_authenticates_to_unverified_server(mismatching_server, monkeypatch):
    sent = []
    orig = paramiko.Transport.auth_password
    monkeypatch.setattr(paramiko.Transport, "auth_password",
                        lambda self, *a, **k: sent.append(a) or orig(self, *a, **k))
    monkeypatch.setattr(tu, "_CRED_STORE", False)
    r = tu.check_remote_free_space("sftp", {"dest_sftp": _cfg(mismatching_server)}, 100)
    assert r["skipped"] is True      # check skipped, upload will report the real error
    assert sent == []                # ... and no password was sent
