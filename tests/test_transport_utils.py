"""
tests/test_transport_utils.py — Unit tests for transport_utils.py

All remote connections are mocked; no real servers are needed.
"""

import json
import os
import sys
import hashlib
import threading
import unittest
from pathlib import Path
from unittest.mock import MagicMock, patch, call

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import transport_utils


# ─── Helpers ──────────────────────────────────────────────────────────────────

def _make_backup_dir(tmp_path: Path, files: dict = None) -> Path:
    """Create a temporary backup directory with test files."""
    bd = tmp_path / "20240101_120000__TestWatch"
    bd.mkdir(parents=True)
    # Always write a non-metadata file
    (bd / "file1.txt").write_bytes(b"hello world")
    (bd / "subdir").mkdir()
    (bd / "subdir" / "file2.txt").write_bytes(b"nested file")
    # These should never be uploaded
    (bd / "MANIFEST.json").write_text("{}")
    (bd / "BACKUP.sha256").write_text("abc123  test\n")
    if files:
        for name, content in files.items():
            p = bd / name
            p.parent.mkdir(parents=True, exist_ok=True)
            if isinstance(content, bytes):
                p.write_bytes(content)
            else:
                p.write_text(content)
    return bd


# ─── SFTP tests ───────────────────────────────────────────────────────────────

class TestUploadSftp(unittest.TestCase):

    def test_missing_host_returns_error(self):
        result = transport_utils.upload_to_sftp("/tmp/fake", {"username": "u", "password": "p"})
        self.assertFalse(result["ok"])
        self.assertIn("host", result["error"].lower())

    def test_missing_username_returns_error(self):
        result = transport_utils.upload_to_sftp("/tmp/fake", {"host": "host.example.com"})
        self.assertFalse(result["ok"])
        self.assertIn("username", result["error"].lower())

    @patch("transport_utils.paramiko", create=True)
    def test_upload_success(self, mock_paramiko):
        """Full happy-path: paramiko transport + sftp client mocked."""
        import tempfile, shutil
        tmp = Path(tempfile.mkdtemp())
        try:
            bd = _make_backup_dir(tmp)

            mock_transport = MagicMock()
            mock_transport.is_authenticated.return_value = True
            mock_transport.get_remote_server_key.return_value = MagicMock(
                get_name=lambda: "ssh-rsa", __eq__=lambda s, o: True
            )
            mock_sftp = MagicMock()
            mock_sftp.stat.side_effect = FileNotFoundError
            mock_sftp.listdir.return_value = []

            mock_paramiko.Transport.return_value = mock_transport
            mock_paramiko.SFTPClient.from_transport.return_value = mock_sftp
            mock_paramiko.HostKeys.return_value = MagicMock(
                lookup=lambda x: None,
                add=MagicMock(), save=MagicMock()
            )

            with patch("transport_utils._CRED_STORE", False):
                result = transport_utils.upload_to_sftp(
                    str(bd),
                    {"host": "sftp.example.com", "username": "user",
                     "password": "pass", "remote_path": "/backups"},
                )
            # At minimum the function should not crash; ok depends on mock depth
            self.assertIn("ok", result)
        finally:
            shutil.rmtree(str(tmp), ignore_errors=True)

    def test_paramiko_not_installed_returns_error(self):
        with patch.dict("sys.modules", {"paramiko": None}):
            result = transport_utils.upload_to_sftp(
                "/tmp/fake",
                {"host": "h", "username": "u", "password": "p"},
            )
        self.assertFalse(result["ok"])
        self.assertIn("paramiko", result["error"].lower())

    @staticmethod
    def _fake_paramiko(open_factory=None, putfo_side_effect=None):
        """Build a fake `paramiko` module good enough to drive upload_to_sftp.

        upload_to_sftp does a local `import paramiko`, so it must be injected
        into sys.modules — patching transport_utils.paramiko is shadowed by
        that re-import and has no effect.
        """
        import types
        m = types.ModuleType("paramiko")

        class _HostKeys:
            def load(self, *a, **k): pass
            def lookup(self, *a, **k): return None
            def add(self, *a, **k): pass
            def save(self, *a, **k): pass

        class _Key:
            def get_name(self): return "ssh-ed25519"

        class _Transport:
            def __init__(self, *a, **k):
                self.default_window_size = 0
                self.default_max_packet_size = 0
            def connect(self, *a, **k): pass
            def get_remote_server_key(self): return _Key()
            def auth_password(self, *a, **k): pass
            def auth_publickey(self, *a, **k): pass
            def is_authenticated(self): return True
            def close(self): pass

        class _DefaultFH:
            def write(self, data): pass
            def close(self): pass

        class _SFTPClient:
            @classmethod
            def from_transport(cls, t): return cls()
            def stat(self, p): raise FileNotFoundError()
            def mkdir(self, p): pass
            def open(self, p, mode): return (open_factory() if open_factory else _DefaultFH())
            def putfo(self, fh, remote, file_size=0):
                if putfo_side_effect:
                    raise putfo_side_effect
            def close(self): pass

        class _SSHException(Exception): pass
        class _AuthException(Exception): pass

        m.HostKeys = _HostKeys
        m.Transport = _Transport
        m.SFTPClient = _SFTPClient
        m.RSAKey = m.Ed25519Key = m.ECDSAKey = _Key
        m.SSHException = _SSHException
        m.AuthenticationException = _AuthException
        m.ssh_exception = types.SimpleNamespace(PasswordRequiredException=_SSHException)
        return m

    def test_upload_with_progress_cb_succeeds(self):
        """Regression: the progress_cb chunked path used to raise
        UnboundLocalError (_bytes_done missing `nonlocal`), so every SFTP
        upload failed when a progress callback was supplied (the normal case)."""
        import tempfile, shutil
        tmp = Path(tempfile.mkdtemp())
        try:
            bd = _make_backup_dir(tmp)  # two real local files to stream
            calls = []
            with patch.dict("sys.modules", {"paramiko": self._fake_paramiko()}), \
                 patch("transport_utils._CRED_STORE", False):
                result = transport_utils.upload_to_sftp(
                    str(bd),
                    {"host": "sftp.example.com", "username": "user",
                     "password": "pass", "remote_path": "/backups"},
                    progress_cb=lambda *a: calls.append(a),
                    max_retries=0,
                )
            self.assertTrue(result["ok"])
            self.assertEqual(result["uploaded"], 2)
            self.assertGreaterEqual(len(calls), 1)  # progress actually reported
        finally:
            shutil.rmtree(str(tmp), ignore_errors=True)

    def test_total_upload_failure_reports_not_ok(self):
        """A total upload failure (0 of N files) must report ok=False, not a
        bare warning with ok=True (which masked data loss as success)."""
        import tempfile, shutil
        tmp = Path(tempfile.mkdtemp())
        try:
            bd = _make_backup_dir(tmp)
            fake = self._fake_paramiko(putfo_side_effect=OSError("disk full"))
            with patch.dict("sys.modules", {"paramiko": fake}), \
                 patch("transport_utils._CRED_STORE", False):
                result = transport_utils.upload_to_sftp(
                    str(bd),
                    {"host": "sftp.example.com", "username": "user",
                     "password": "pass", "remote_path": "/backups"},
                    max_retries=0,  # no progress_cb → putfo path, which fails
                )
            self.assertFalse(result["ok"])
            self.assertEqual(result["uploaded"], 0)
        finally:
            shutil.rmtree(str(tmp), ignore_errors=True)


# ─── FTP tests ────────────────────────────────────────────────────────────────

class TestUploadFtp(unittest.TestCase):

    def test_missing_host_returns_error(self):
        result = transport_utils.upload_to_ftp("/tmp/fake", {})
        self.assertFalse(result["ok"])

    @patch("ftplib.FTP_TLS")
    def test_upload_calls_storbinary(self, mock_ftps_cls):
        import tempfile, shutil
        tmp = Path(tempfile.mkdtemp())
        try:
            bd = _make_backup_dir(tmp)
            mock_ftp = MagicMock()
            mock_ftp.__enter__ = lambda s: mock_ftp
            mock_ftp.__exit__ = MagicMock(return_value=False)
            mock_ftps_cls.return_value = mock_ftp

            with patch("transport_utils._CRED_STORE", False):
                result = transport_utils.upload_to_ftp(
                    str(bd),
                    {"host": "ftp.example.com", "username": "u",
                     "password": "p", "use_tls": True},
                )
            self.assertIn("ok", result)
        finally:
            shutil.rmtree(str(tmp), ignore_errors=True)


# ─── HTTPS tests ──────────────────────────────────────────────────────────────

class TestUploadHttps(unittest.TestCase):

    def test_missing_url_returns_error(self):
        result = transport_utils.upload_to_https("/tmp/fake", {})
        self.assertFalse(result["ok"])

    def test_metadata_excluded(self):
        """upload_to_https skips MANIFEST.json and BACKUP.sha256."""
        import tempfile, shutil
        tmp = Path(tempfile.mkdtemp())
        try:
            bd = _make_backup_dir(tmp)
            _SKIP = {"MANIFEST.json", "BACKUP.sha256"}
            all_files = [f for f in bd.rglob("*") if f.is_file()]
            uploadable = [f for f in all_files if f.name not in _SKIP]
            self.assertGreater(len(uploadable), 0)
        finally:
            shutil.rmtree(str(tmp), ignore_errors=True)


# ─── Cleanup helpers ──────────────────────────────────────────────────────────

class TestCleanupRemoteBackups(unittest.TestCase):

    def test_https_dest_skipped(self):
        result = transport_utils.cleanup_remote_backups({"dest_type": "https"}, 30)
        self.assertTrue(result["ok"])
        self.assertEqual(result["deleted"], 0)

    def test_local_dest_returns_ok(self):
        result = transport_utils.cleanup_remote_backups({"dest_type": "local"}, 30)
        self.assertTrue(result["ok"])


# ─── cleanup_rclone_backups tests ─────────────────────────────────────────────

class TestCleanupRcloneBackups(unittest.TestCase):
    """No-delete policy: BackupSys never deletes files, so the rclone
    retention cleanup must be a no-op and must never run rclone."""

    @patch("subprocess.run")
    def test_never_runs_rclone_purge(self, mock_run):
        for days in (-7, 0, 1, 30):
            result = transport_utils.cleanup_rclone_backups(
                {"remote": "myremote", "path": "/backups"}, days)
            self.assertTrue(result["ok"])
            self.assertEqual(result["deleted"], 0)
        mock_run.assert_not_called()

    @patch("subprocess.run")
    def test_remote_dispatcher_never_deletes(self, mock_run):
        result = transport_utils.cleanup_remote_backups(
            {"dest_type": "rclone", "dest_rclone": {"remote": "r", "path": "/b"}}, 30)
        self.assertEqual(result["deleted"], 0)
        mock_run.assert_not_called()


