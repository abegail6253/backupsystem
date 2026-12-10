"""_encrypt_file must honour cancel/pause/throttle and never leave partial output."""
import os
import sys
import threading
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import backup_engine as be  # noqa: E402

pytestmark = pytest.mark.skipif(not getattr(be, "HAZMAT_AVAILABLE", False),
                                reason="needs AES-GCM")


def _src(tmp_path, mb=3):
    p = tmp_path / "s.bin"
    p.write_bytes(os.urandom(mb * 1024 * 1024))
    return p


def test_failure_mid_file_leaves_no_partial_output(tmp_path, monkeypatch):
    import cryptography.hazmat.primitives.ciphers.aead as aead
    orig, n = aead.AESGCM.encrypt, [0]

    def flaky(self, *a, **k):
        n[0] += 1
        if n[0] == 2:
            raise OSError("No space left on device")
        return orig(self, *a, **k)
    monkeypatch.setattr(aead.AESGCM, "encrypt", flaky)
    dst = tmp_path / "o.enc"
    with pytest.raises(RuntimeError):
        be._encrypt_file(str(_src(tmp_path)), str(dst), be.generate_encryption_key())
    assert not dst.exists()


def test_cancel_stops_encryption_and_removes_output(tmp_path):
    ev = threading.Event()
    ev.set()
    dst = tmp_path / "o.enc"
    with pytest.raises(InterruptedError):
        be._encrypt_file(str(_src(tmp_path)), str(dst), be.generate_encryption_key(),
                         cancel_event=ev)
    assert not dst.exists()


def test_cancel_while_paused_does_not_hang(tmp_path):
    pause, cancel = threading.Event(), threading.Event()   # pause not set = paused
    threading.Timer(0.3, cancel.set).start()
    with pytest.raises(InterruptedError):
        be._encrypt_file(str(_src(tmp_path)), str(tmp_path / "o.enc"),
                         be.generate_encryption_key(),
                         cancel_event=cancel, pause_event=pause)


def test_throttler_is_called_per_chunk_and_roundtrip_still_works(tmp_path):
    seen = []

    class T:
        def throttle(self, n):
            seen.append(n)
    key = be.generate_encryption_key()
    src, enc, out = _src(tmp_path), tmp_path / "o.enc", tmp_path / "o.bin"
    be._encrypt_file(str(src), str(enc), key, throttler=T())
    assert sum(seen) == src.stat().st_size and len(seen) == 3
    be._decrypt_file(str(enc), str(out), key)
    assert out.read_bytes() == src.read_bytes()
