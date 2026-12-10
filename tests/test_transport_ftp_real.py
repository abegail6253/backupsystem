"""Transfer tests against a REAL FTP server (pyftpdlib, in-process, loopback).

Mocks cannot show what a server does with the session's working directory, so
these run upload_to_ftp / download_from_ftp end to end.  Skipped when
pyftpdlib is not installed.
"""
import os
import threading

import pytest

pyftpdlib = pytest.importorskip("pyftpdlib")
from pyftpdlib.authorizers import DummyAuthorizer          # noqa: E402
from pyftpdlib.handlers import FTPHandler                   # noqa: E402
from pyftpdlib.servers import ThreadedFTPServer             # noqa: E402

import transport_utils as tu                                # noqa: E402


@pytest.fixture
def ftp_server(tmp_path):
    root = tmp_path / "ftproot"
    root.mkdir()
    auth = DummyAuthorizer()
    auth.add_user("u", "p", str(root), perm="elradfmwMT")
    handler = type("H", (FTPHandler,), {"authorizer": auth})
    server = ThreadedFTPServer(("127.0.0.1", 0), handler)
    t = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    t.start()
    cfg = {"host": "127.0.0.1", "port": server.address[1], "username": "u",
           "password": "p", "use_tls": False, "remote_path": "/backups"}
    yield root, cfg
    server.close_all()
    t.join(timeout=5)


def _tree(base):
    out = {}
    for dp, _, fns in os.walk(base):
        for fn in fns:
            fp = os.path.join(dp, fn)
            out[os.path.relpath(fp, base).replace(os.sep, "/")] = open(fp, "rb").read()
    return out


def test_download_files_listed_after_a_folder_come_from_the_right_directory(ftp_server, tmp_path):
    root, cfg = ftp_server
    src = root / "data"
    # Same file name at several levels, and files that sort both before and
    # after the sub-folders: a session left in the wrong folder fetches the
    # wrong file or fails.
    (src / "a_dir" / "deep").mkdir(parents=True)
    (src / "z_dir").mkdir()
    files = {
        "same.txt": b"top-level",
        "a_file.txt": b"A",
        "zz_file.txt": b"ZZ",
        "a_dir/same.txt": b"in-a_dir",
        "a_dir/deep/same.txt": b"in-deep",
        "z_dir/same.txt": b"in-z_dir",
        "z_dir/only_z.txt": b"Z",
    }
    for rel, data in files.items():
        (src / rel).write_bytes(data)

    dest = tmp_path / "dl"
    res = tu.download_from_ftp("/data", str(dest), cfg)
    assert res["status"] == "ok", res
    assert _tree(dest) == files


def test_download_reports_error_when_a_subfolder_cannot_be_listed(ftp_server, tmp_path, monkeypatch):
    root, cfg = ftp_server
    (root / "data" / "sub").mkdir(parents=True)
    (root / "data" / "ok.txt").write_bytes(b"ok")
    (root / "data" / "sub" / "lost.txt").write_bytes(b"lost")

    import ftplib
    real_cwd = ftplib.FTP.cwd

    def flaky_cwd(self, d):
        if d.rstrip("/").endswith("/sub"):
            raise ftplib.error_perm("550 denied")
        return real_cwd(self, d)

    monkeypatch.setattr(ftplib.FTP, "cwd", flaky_cwd)
    res = tu.download_from_ftp("/data", str(tmp_path / "dl"), cfg)
    # Must NOT claim success: the folder's files would look deleted at the source.
    assert res["status"] == "error"
    assert "sub" in res["error"]


def test_upload_roundtrip_and_size_confirmation(ftp_server, tmp_path):
    root, cfg = ftp_server
    local = tmp_path / "20260101_000000_x"
    (local / "sub").mkdir(parents=True)
    files = {"a.bin": os.urandom(300_000), "sub/b.txt": b"hello"}
    for rel, data in files.items():
        (local / rel).write_bytes(data)

    seen = []
    res = tu.upload_to_ftp(str(local), cfg, progress_cb=lambda d, t, n: seen.append((d, t)),
                           verify=True)
    assert res["ok"] and res["uploaded"] == 2 and not res.get("warnings"), res
    assert _tree(root / "backups" / local.name) == files
    assert seen and max(d for d, _ in seen) == sum(len(v) for v in files.values())


def test_upload_retry_does_not_double_count_progress(ftp_server, tmp_path, monkeypatch):
    root, cfg = ftp_server
    local = tmp_path / "20260101_000001_y"
    local.mkdir()
    data = os.urandom(200_000)
    (local / "f.bin").write_bytes(data)

    import ftplib
    real_stor = ftplib.FTP.storbinary
    calls = {"n": 0}

    def flaky_stor(self, cmd, fp, blocksize=8192, *a, **k):
        calls["n"] += 1
        if calls["n"] == 1:
            fp.read(blocksize)      # the first attempt reads (and counts) some data...
            raise ConnectionResetError("boom")    # ...then dies
        return real_stor(self, cmd, fp, blocksize, *a, **k)

    monkeypatch.setattr(ftplib.FTP, "storbinary", flaky_stor)
    monkeypatch.setattr(tu.time, "sleep", lambda s: None)
    seen = []
    res = tu.upload_to_ftp(str(local), cfg, progress_cb=lambda d, t, n: seen.append((d, t)))
    assert res["ok"] and res["uploaded"] == 1, res
    assert calls["n"] == 2
    assert max(d for d, _ in seen) <= len(data), "retried bytes were counted twice"


def test_upload_detects_truncated_remote_file(ftp_server, tmp_path, monkeypatch):
    root, cfg = ftp_server
    local = tmp_path / "20260101_000002_z"
    local.mkdir()
    (local / "f.bin").write_bytes(b"x" * 50_000)

    import ftplib
    real_stor = ftplib.FTP.storbinary

    class Short:
        def __init__(self, f): self.f, self.done = f, False
        def read(self, n):
            if self.done:
                return b""
            self.done = True
            return self.f.read(1000)      # server only ever receives 1000 bytes

    monkeypatch.setattr(ftplib.FTP, "storbinary",
                        lambda self, cmd, fp, blocksize=8192, *a, **k:
                        real_stor(self, cmd, Short(fp), blocksize, *a, **k))
    monkeypatch.setattr(tu.time, "sleep", lambda s: None)
    res = tu.upload_to_ftp(str(local), cfg, max_retries=1)
    assert res["ok"] is False and "failed to upload" in res["error"], res
