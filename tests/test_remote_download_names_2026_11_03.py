"""A remote server must not be able to make a download write outside its folder."""
import sys
import types

import pytest

import transport_utils as tu


@pytest.mark.parametrize("name", ["", ".", "..", "../x", "a/b", "/etc/passwd", "..\\x" if False else "a\0b"])
def test_unsafe_names_rejected(name):
    assert tu._unsafe_remote_name(name)


@pytest.mark.parametrize("name", ["report.xlsx", "my file (1).txt", "..hidden", "a..b", "日本語.txt"])
def test_plain_names_accepted(name):
    assert not tu._unsafe_remote_name(name)

@pytest.mark.parametrize("name", ["...", ".. ", ". .", " "])
def test_dots_and_spaces_only_names_rejected_on_windows(name, monkeypatch):
    # Win32 strips trailing dots/spaces, so these can collapse to ".." there.
    monkeypatch.setattr(tu.os, "name", "nt")
    assert tu._unsafe_remote_name(name)


def test_dotted_real_names_still_fine_on_windows(monkeypatch):
    monkeypatch.setattr(tu.os, "name", "nt")
    assert not tu._unsafe_remote_name("..hidden")
    assert not tu._unsafe_remote_name("a..b")



class _FakeFTP:
    """Minimal ftplib.FTP stand-in serving one folder with a hostile entry."""
    entries = []

    def __init__(self, *a, **k): pass
    def connect(self, *a, **k): pass
    def login(self, *a, **k): pass
    def prot_p(self): pass
    def cwd(self, p): pass
    def pwd(self): return "/"
    def mlsd(self): return list(self.entries)
    def retrbinary(self, cmd, cb): cb(b"data")
    def quit(self): pass
    def close(self): pass


def test_ftp_download_refuses_escaping_names(tmp_path, monkeypatch):
    victim = tmp_path / "victim.txt"
    victim.write_text("original")
    dest = tmp_path / "dl"
    _FakeFTP.entries = [("good.txt", {"type": "file"}),
                        ("../victim.txt", {"type": "file"}),
                        (str(victim), {"type": "file"})]          # absolute path
    fake = types.SimpleNamespace(FTP=_FakeFTP, FTP_TLS=_FakeFTP, all_errors=(OSError,))
    monkeypatch.setitem(sys.modules, "ftplib", fake)
    res = tu.download_from_ftp("/data", str(dest),
                               {"host": "h", "username": "u", "password": "p", "use_tls": False})
    assert res["status"] == "error" and "unsafe file name" in res["error"]
    assert victim.read_text() == "original"          # nothing outside was overwritten
    assert (dest / "good.txt").read_bytes() == b"data"
