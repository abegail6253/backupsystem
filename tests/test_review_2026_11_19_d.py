"""Regression tests: SMB poller release, UNC-root has_under, FTP verify head read."""
import ntpath
import os
import threading

import pytest

import handlers.base as hb
import watcher


def test_has_under_unc_share_root(monkeypatch):
    monkeypatch.setattr(hb.os, "path", ntpath)
    monkeypatch.setattr(hb.os, "sep", "\\")
    idx = hb.FileIndex()
    idx.add(r"\\host\share\a\f.txt")
    assert idx.has_under(r"\\host\share")
    assert idx.has_under(r"\\host\share\a")
    assert not idx.has_under(r"\\host\other")


def test_smb_poller_stopped_only_with_last_watch(monkeypatch):
    stopped = []
    monkeypatch.setattr(watcher, "stop_smb_session_poller", stopped.append)
    mgr = watcher.WatcherManager()
    mgr._smb_poller_acquire("w1", "10.0.0.5")
    mgr._smb_poller_acquire("w2", "10.0.0.5")
    mgr._smb_poller_release("w1")
    assert stopped == []
    mgr._smb_poller_release("w2")
    assert stopped == ["10.0.0.5"]
    mgr._smb_poller_release("w2")          # unknown id: no-op
    assert stopped == ["10.0.0.5"]


def test_ftp_verify_reads_head_only_and_checks_size(tmp_path):
    pytest.importorskip("pyftpdlib")
    from pyftpdlib.authorizers import DummyAuthorizer
    from pyftpdlib.handlers import FTPHandler
    from pyftpdlib.servers import ThreadedFTPServer
    import transport_utils as tu

    root = tmp_path / "ftproot"
    root.mkdir()
    auth = DummyAuthorizer()
    auth.add_user("u", "p", str(root), perm="elradfmwMT")
    server = ThreadedFTPServer(("127.0.0.1", 0),
                               type("H", (FTPHandler,), {"authorizer": auth}))
    t = threading.Thread(target=server.serve_forever, kwargs={"timeout": 0.2}, daemon=True)
    t.start()
    try:
        import ftplib
        data = os.urandom(300_000)
        (root / "f.bin").write_bytes(data)
        (root / "e.bin").write_bytes(b"")
        ftp = ftplib.FTP()
        ftp.connect("127.0.0.1", server.address[1])
        ftp.login("u", "p")
        assert tu._ftp_read_head(ftp, "f.bin") == data[:8192]
        assert tu._ftp_read_head(ftp, "e.bin") == b""
        assert "f.bin" in ftp.nlst()           # control channel still in sync
        ftp.quit()
    finally:
        server.close_all()
        t.join(timeout=5)
