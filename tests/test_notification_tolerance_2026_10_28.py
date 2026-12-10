"""Every message builder must survive None / missing fields and must classify
the outcome with outcome_of() - the same function should_notify() uses."""

import itertools
import sys
import unittest
from pathlib import Path
from unittest.mock import patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import notification_utils as nu

_BASE = {
    "status": "success", "watch_name": "Docs", "timestamp": "2026-10-28T09:00:00",
    "files_copied": 3, "total_size": "1 MB", "duration_s": 1.5, "backup_id": "b1",
    "compression_ratio": 12.5, "cloud_upload": {"ok": True},
    "failed_files": [{"path": "a", "reason": "locked"}], "error": None,
}
_FIELDS = sorted(_BASE)
_BUILDERS = {
    "email": nu.build_backup_email,
    "ntfy": nu.build_ntfy_notification,
    "telegram": nu.build_telegram_message,
    "pushover": nu.build_pushover_notification,
}


def _text(out) -> str:
    return out if isinstance(out, str) else " ".join(map(str, out))


class TestBuildersTolerateNone(unittest.TestCase):
    def test_every_field_none_for_every_builder_and_status(self):
        for name, fn in _BUILDERS.items():
            for status in ("success", "cancelled", "failed", "partial_failure"):
                for field in _FIELDS:
                    r = dict(_BASE, status=status)
                    r[field] = None
                    with self.subTest(builder=name, status=status, field=field):
                        out = fn(r)
                        self.assertNotIn("None", _text(out)) if field != "status" else None

    def test_field_missing_for_every_builder(self):
        for name, fn in _BUILDERS.items():
            for field in _FIELDS:
                r = {k: v for k, v in _BASE.items() if k != field}
                with self.subTest(builder=name, missing=field):
                    fn(r)

    def test_empty_and_none_result(self):
        for name, fn in _BUILDERS.items():
            for r in ({}, None):
                with self.subTest(builder=name, result=r):
                    fn(r)

    def test_garbage_types(self):
        junk = dict(_BASE, compression_ratio="n/a", files_copied=[], duration_s="x",
                    failed_files="oops", cloud_upload="uploaded", total_size=0)
        for name, fn in _BUILDERS.items():
            with self.subTest(builder=name):
                fn(junk)

    def test_compression_ratio_none_and_text_do_not_crash_email(self):
        for v in (None, "", "abc", float("nan"), -3, True):
            _, body = nu.build_backup_email(dict(_BASE, compression_ratio=v))
            self.assertNotIn("saved", body, v)

    def test_compression_ratio_still_shown(self):
        _, body = nu.build_backup_email(dict(_BASE, compression_ratio=35.2))
        self.assertIn("35.2% saved", body)
        _, body = nu.build_backup_email(dict(_BASE, compression_ratio="40"))
        self.assertIn("40% saved", body)

    def test_cloud_upload_error_none(self):
        _, body = nu.build_backup_email(dict(_BASE, cloud_upload={"ok": False, "error": None}))
        self.assertIn("failed", body)


class TestOutcomeConsistency(unittest.TestCase):
    """should_notify() and the builders must agree on what a status means."""

    def test_capitalised_success(self):
        subj, body = nu.build_backup_email(dict(_BASE, status="Success"))
        self.assertIn("SUCCESS", subj)
        self.assertIn("completed successfully", body)
        self.assertIn("Backup OK", nu.build_telegram_message(dict(_BASE, status=" SUCCESS ")))
        self.assertIn("Backup OK", nu.build_ntfy_notification(dict(_BASE, status="Success"))[0])
        self.assertIn("Backup OK", nu.build_pushover_notification(dict(_BASE, status="Success"))[0])

    def test_american_spelling_is_cancelled_everywhere(self):
        r = dict(_BASE, status="canceled")
        subj, body = nu.build_backup_email(r)
        self.assertIn("CANCELLED", subj)
        self.assertIn("cancelled by the user", body)
        self.assertIn("Cancelled", nu.build_telegram_message(r))
        self.assertIn("cancelled", nu.build_ntfy_notification(r)[0])
        self.assertIn("Cancelled", nu.build_pushover_notification(r)[0])

    def test_missing_status_is_a_failure(self):
        for st in (None, "", "weird"):
            subj, body = nu.build_backup_email(dict(_BASE, status=st))
            self.assertIn("FAILED", body, st)

    def test_partial_failure_keeps_its_status_in_subject(self):
        subj, _ = nu.build_backup_email(dict(_BASE, status="partial_failure"))
        self.assertIn("PARTIAL_FAILURE", subj)


class TestDispatchPriorityUsesOutcome(unittest.TestCase):
    def test_ntfy_configured_priority_applies_to_canceled_spelling(self):
        cfg = {"ntfy_config": {"enabled": True, "topic": "t", "priority": "min",
                               "notify_on_cancel": True}}
        with patch.object(nu, "send_ntfy_notification", return_value={"ok": True}) as m:
            nu.dispatch_ntfy(cfg, dict(_BASE, status="canceled"))
        self.assertEqual(m.call_args.kwargs["priority"], "min")

    def test_ntfy_failure_priority_not_overridden(self):
        cfg = {"ntfy_config": {"enabled": True, "topic": "t", "priority": "min"}}
        with patch.object(nu, "send_ntfy_notification", return_value={"ok": True}) as m:
            nu.dispatch_ntfy(cfg, dict(_BASE, status="error"))
        self.assertEqual(m.call_args.kwargs["priority"], "high")

    def test_pushover_failure_priority_not_overridden(self):
        cfg = {"pushover_config": {"enabled": True, "user_key": "u", "api_token": "t",
                                   "priority": -2}}
        with patch.object(nu, "send_pushover_notification", return_value={"ok": True}) as m:
            nu.dispatch_pushover(cfg, dict(_BASE, status="error"))
        self.assertEqual(m.call_args.kwargs["priority"], 1)


if __name__ == "__main__":
    unittest.main()
