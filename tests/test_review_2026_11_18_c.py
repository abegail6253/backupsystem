"""Regression tests for the 2026-11-18 (fourth review) fixes."""
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))

import notification_utils


class TestWebhookUrlWhitespace:
    def test_padded_url_is_stripped_before_the_request(self):
        seen = {}

        def fake_urlopen(req, timeout=0):
            seen["url"] = req.full_url
            resp = MagicMock()
            resp.status = 200
            resp.__enter__ = lambda s: s
            resp.__exit__ = lambda s, *a: False
            return resp

        with patch("urllib.request.urlopen", fake_urlopen):
            r = notification_utils.send_webhook_notification(
                "  https://hooks.example.com/abc \n", {"event": "t"})
        assert r["ok"] is True
        assert seen["url"] == "https://hooks.example.com/abc"

