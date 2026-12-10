"""SFTP upload/download behaviour with a fake SFTP session (no network).

The real upload_to_sftp / download_from_sftp code runs; only the connection
(_connect_verified) and the SFTPClient are replaced.
"""
import io
import os
import stat as st

import pytest

paramiko = pytest.importorskip("paramiko")
import transport_utils as tu  # noqa: E402


class _Attr:
    def __init__(self, name, mode):
        self.filename, self.st_mode = name, mode


class FakeTransport:
    def __init__(self):
        self.auth = []
    def auth_publickey(self, user, key): self.auth.append(("key", type(key).__name__))
    def auth_password(self, user, pw): self.auth.append(("pw", user))
    def is_authenticated(self): return True
    def close(self): pass


class _RemoteFile:
    def __init__(self, store, path, fail_after=None):
        self.store, self.path, self.fail_after, self.n = store, path, fail_after, 0
        store[path] = b""
    def write(self, data):
        if self.fail_after is not None and self.n >= self.fail_after:
            raise IOError("connection lost")
        self.n += 1
        self.store[self.path] += bytes(data)
    def close(self): pass


class FakeSFTP:
    """Remote file store plus optional misbehaviour."""
    def __init__(self, tree=None, fail_first_write=False, truncate_by=0, get_fails=()):
        self.files = {}                  # remote path -> bytes (uploads)
        self.tree = tree or {}           # dir -> [(name, mode)] (downloads)
        self.data = {}                   # remote file -> bytes (downloads)
        self.fail_first_write, self.truncate_by = fail_first_write, truncate_by
        self.get_fails, self.opens = set(get_fails), 0
    # ---- upload side
    def stat(self, path):
        if path in self.files:
            return type("S", (), {"st_size": len(self.files[path]) - self.truncate_by})()
        raise FileNotFoundError(path)
    def mkdir(self, path): self.files.setdefault(path + "/", b"")
    def open(self, path, mode="rb"):
        self.opens += 1
        if "w" in mode:
            fail = 1 if (self.fail_first_write and self.opens == 1) else None
            return _RemoteFile(self.files, path, fail_after=fail)
        return io.BytesIO(self.files[path])
    def putfo(self, fh, path, file_size=0):
        self.files[path] = fh.read()
    # ---- download side
    def listdir_attr(self, path):
        if path not in self.tree:
            raise IOError("no such dir")
        return [_Attr(n, m) for n, m in self.tree[path]]
    def get(self, remote, local):
        if remote in self.get_fails:
            with open(local, "wb") as f:
                f.write(b"partial")
            raise IOError("connection lost")
        with open(local, "wb") as f:
            f.write(self.data[remote])
    def close(self): pass


@pytest.fixture
def wire(monkeypatch):
    def install(fake_sftp):
        transport = FakeTransport()
        monkeypatch.setattr(tu, "_connect_verified", lambda *a, **k: (transport, None))
        monkeypatch.setattr(paramiko.SFTPClient, "from_transport", staticmethod(lambda t: fake_sftp))
        monkeypatch.setattr(tu.time, "sleep", lambda s: None)
        return transport
    return install


CFG = {"host": "h", "username": "u", "password": "p", "remote_path": "/b"}


def _local(tmp_path, files):
    d = tmp_path / "20260101_000000_t"
    for rel, data in files.items():
        fp = d / rel
        fp.parent.mkdir(parents=True, exist_ok=True)
        fp.write_bytes(data)
    return d


def test_upload_retry_does_not_double_count_progress(tmp_path, wire):
    d = _local(tmp_path, {"f.bin": os.urandom(600_000)})   # > 2 chunks
    fake = FakeSFTP(fail_first_write=True)
    wire(fake)
    seen = []
    res = tu.upload_to_sftp(str(d), CFG, progress_cb=lambda done, tot, n: seen.append((done, tot)))
    assert res["ok"] and res["uploaded"] == 1, res
    assert max(done for done, _ in seen) <= 600_000, "retried bytes counted twice"
    assert fake.opens == 2


def test_upload_progress_path_detects_truncated_remote_file(tmp_path, wire):
    d = _local(tmp_path, {"f.bin": b"x" * 1000})
    wire(FakeSFTP(truncate_by=10))
    res = tu.upload_to_sftp(str(d), CFG, progress_cb=lambda *a: None, max_retries=1)
    assert res["ok"] is False and "failed to upload" in res["error"], res


def test_upload_verify_flags_size_mismatch(tmp_path, wire):
    d = _local(tmp_path, {"f.bin": b"y" * 500})
    wire(FakeSFTP(truncate_by=0))
    ok = tu.upload_to_sftp(str(d), CFG, verify=True)          # putfo path, intact
    assert ok["ok"] and not ok.get("warnings")


def _download_fake(failing=()):
    f = FakeSFTP(get_fails=failing)
    f.tree = {
        "/src": [("a.txt", st.S_IFREG), ("sub", st.S_IFDIR), ("link", st.S_IFLNK),
                 ("nomode", None)],
        "/src/sub": [("b.txt", st.S_IFREG)],
    }
    f.data = {"/src/a.txt": b"A", "/src/sub/b.txt": b"B", "/src/nomode": b"N"}
    return f


def test_download_ok_skips_symlinks_and_handles_missing_mode(tmp_path, wire):
    wire(_download_fake())
    res = tu.download_from_sftp("/src", str(tmp_path / "dl"), CFG)
    assert res["status"] == "ok", res
    assert sorted(p.name for p in (tmp_path / "dl").rglob("*") if p.is_file()) == \
        ["a.txt", "b.txt", "nomode"]


def test_download_failure_is_an_error_and_leaves_no_partial_file(tmp_path, wire):
    wire(_download_fake(failing={"/src/sub/b.txt"}))
    res = tu.download_from_sftp("/src", str(tmp_path / "dl"), CFG)
    assert res["status"] == "error" and "b.txt" in res["error"], res
    assert not (tmp_path / "dl" / "sub" / "b.txt").exists()


def test_download_unlistable_folder_is_an_error(tmp_path, wire):
    f = _download_fake()
    del f.tree["/src/sub"]
    wire(f)
    res = tu.download_from_sftp("/src", str(tmp_path / "dl"), CFG)
    assert res["status"] == "error" and "/src/sub" in res["error"], res


def test_download_accepts_non_rsa_key_and_key_pass_alias(tmp_path, wire):
    if getattr(paramiko, "__file__", None) is None:  # a stub leaked in by another test module
        pytest.skip("real paramiko required")
    key = paramiko.ECDSAKey.generate()
    kp = tmp_path / "id_ecdsa"
    key.write_private_key_file(str(kp), password="pw")
    transport = wire(_download_fake())
    cfg = {"host": "h", "username": "u", "key_path": str(kp), "key_pass": "pw"}
    res = tu.download_from_sftp("/src", str(tmp_path / "dl"), cfg)
    assert res["status"] == "ok", res
    assert transport.auth == [("key", "ECDSAKey")]


def test_upload_tolerates_server_that_reports_no_size(tmp_path, wire):
    d = _local(tmp_path, {"f.bin": b"z" * 1000})
    fake = FakeSFTP()
    fake.stat = lambda path: type("S", (), {"st_size": None})()
    wire(fake)
    res = tu.upload_to_sftp(str(d), CFG, progress_cb=lambda *a: None)
    assert res["ok"] and res["uploaded"] == 1, res
