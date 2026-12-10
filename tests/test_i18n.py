"""tests/test_i18n.py — sanity checks for i18n.py and translations/ja.json."""

import json
import string
import sys
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import i18n  # noqa: E402


def _fields(s: str) -> set:
    return {f[1] for f in string.Formatter().parse(s) if f[1] is not None}


class TestJapaneseTranslations(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        with open(ROOT / "translations" / "ja.json", encoding="utf-8") as f:
            cls.ja = json.load(f)

    def test_values_are_non_empty_strings(self):
        for k, v in self.ja.items():
            self.assertIsInstance(v, str, k)
            self.assertTrue(v.strip(), f"empty translation for {k!r}")

    def test_translation_does_not_introduce_unknown_placeholders(self):
        """A placeholder in the translation that the source lacks would make
        str.format() raise and the UI would show the raw '{name}' text."""
        for k, v in self.ja.items():
            if k.startswith("_"):
                continue
            self.assertLessEqual(_fields(v), _fields(k), f"{k!r} -> {v!r}")

    def test_stale_restore_text_removed_from_current_strings(self):
        """Restore was removed from the app; these keys must match the code."""
        self.assertNotIn(
            "Verify remote uploads after transfer (SFTP / FTP / WebDAV)", self.ja)
        self.assertIn("Verify remote uploads after transfer (SFTP / FTP)", self.ja)
        self.assertIn("Shut Down Now", self.ja)


class TestTr(unittest.TestCase):
    def tearDown(self):
        i18n.set_language(i18n.DEFAULT_LANGUAGE)

    def test_english_passthrough_with_format(self):
        i18n.set_language("en")
        self.assertEqual(i18n.tr("Backed up {n} files", n=3), "Backed up 3 files")

    def test_unknown_string_falls_back_to_english(self):
        i18n.set_language("ja")
        self.assertEqual(i18n.tr("zz no such string zz"), "zz no such string zz")

    def test_placeholder_named_text_is_allowed(self):
        i18n.set_language("en")
        self.assertEqual(i18n.tr("Got {text}", text="hi"), "Got hi")

    def test_bad_placeholder_never_raises(self):
        i18n.set_language("en")
        self.assertEqual(i18n.tr("Hello {missing}", other=1), "Hello {missing}")

    def test_bad_translation_placeholder_falls_back_to_english_source(self):
        i18n.set_language("en")
        i18n._maps["en"] = {"Backed up {n} files": "Backed up {count} files"}
        try:
            self.assertEqual(i18n.tr("Backed up {n} files", n=3), "Backed up 3 files")
        finally:
            i18n._maps.pop("en", None)

    def test_bad_translation_and_unusable_kwargs_return_english_source(self):
        i18n.set_language("en")
        i18n._maps["en"] = {"Hi {n}": "Hello {count}"}
        try:
            self.assertEqual(i18n.tr("Hi {n}", other=1), "Hi {n}")
        finally:
            i18n._maps.pop("en", None)

    def test_en_json_comment_key_is_not_a_translation(self):
        i18n.set_language("en")
        self.assertEqual(i18n.tr("_comment"), "_comment")

    def test_en_override_is_honoured(self):
        i18n.set_language("en")
        i18n._maps["en"] = {"Save Settings": "Save"}
        try:
            self.assertEqual(i18n.tr("Save Settings"), "Save")
        finally:
            i18n._maps.pop("en", None)

    def test_locale_style_language_codes_are_accepted(self):
        for raw, want in (("ja_JP", "ja"), ("EN-us", "en"), (" ja ", "ja")):
            i18n.set_language(raw)
            self.assertEqual(i18n.get_language(), want, raw)

    def test_blank_translation_values_are_ignored(self):
        import json, tempfile, os
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "translations"))
            with open(os.path.join(d, "translations", "ja.json"), "w", encoding="utf-8") as f:
                json.dump({"Save": "  ", "Open": "開く"}, f)
            orig = i18n._candidate_dirs
            i18n._candidate_dirs = lambda: [d]
            i18n._maps.pop("ja", None)
            try:
                i18n.set_language("ja")
                self.assertEqual(i18n.tr("Save"), "Save")
                self.assertEqual(i18n.tr("Open"), "開く")
            finally:
                i18n._candidate_dirs = orig
                i18n._maps.pop("ja", None)

    def test_invalid_language_falls_back_to_default(self):
        i18n.set_language("xx")
        self.assertEqual(i18n.get_language(), i18n.DEFAULT_LANGUAGE)



class TestNormalizeLanguage(unittest.TestCase):
    """The saved language is compared/displayed by the app, so it must be
    normalised exactly like set_language() does."""

    def tearDown(self):
        i18n.set_language(i18n.DEFAULT_LANGUAGE)

    def test_locale_style_and_padded_values(self):
        for raw, want in (("ja_JP", "ja"), ("EN-us", "en"), (" ja ", "ja"),
                          ("en_US.UTF-8", "en"), ("en.UTF-8", "en"),
                          ("ja@euro", "ja"), ("JA", "ja")):
            self.assertEqual(i18n.normalize_language(raw), want, raw)

    def test_unknown_values_fall_back_to_default(self):
        for raw in (None, "", "xx", 123):
            self.assertEqual(i18n.normalize_language(raw), i18n.DEFAULT_LANGUAGE, raw)

    def test_set_language_agrees_with_normalize_language(self):
        for raw in ("ja_JP", "EN-us", "en.UTF-8", "zz"):
            i18n.set_language(raw)
            self.assertEqual(i18n.get_language(), i18n.normalize_language(raw), raw)


class TestFailedLoadBackoff(unittest.TestCase):
    """A corrupt translation file must not be re-read on every tr() call."""

    def tearDown(self):
        i18n._maps.pop("ja", None)
        i18n._load_failed.pop("ja", None)
        i18n.set_language(i18n.DEFAULT_LANGUAGE)

    def test_failed_load_is_retried_only_after_cooldown(self):
        import os, tempfile
        reads = []
        with tempfile.TemporaryDirectory() as d:
            os.makedirs(os.path.join(d, "translations"))
            p = os.path.join(d, "translations", "ja.json")
            with open(p, "w", encoding="utf-8") as f:
                f.write("{ not json")
            orig_dirs, orig_find = i18n._candidate_dirs, i18n._find_translation_file
            i18n._candidate_dirs = lambda: [d]
            i18n._find_translation_file = lambda lang: (reads.append(lang) or p)
            i18n._maps.pop("ja", None)
            i18n._load_failed.pop("ja", None)
            try:
                with self.assertLogs("backupsys.i18n", level="WARNING") as cm:
                    i18n.set_language("ja")
                    for _ in range(200):
                        self.assertEqual(i18n.tr("Save"), "Save")
                self.assertEqual(len(reads), 1)
                self.assertEqual(len(cm.records), 1)
                # file repaired + cool-down over -> picked up again
                with open(p, "w", encoding="utf-8") as f:
                    json.dump({"Save": "保存"}, f)
                i18n._load_failed["ja"] -= i18n._RETRY_AFTER_SECONDS + 1
                self.assertEqual(i18n.tr("Save"), "保存")
            finally:
                i18n._candidate_dirs, i18n._find_translation_file = orig_dirs, orig_find


class TestMissingFileBackoff(unittest.TestCase):
    """A missing translations file is retried after the cool-down (like a
    failed read), not cached as final and not re-searched on every tr()."""

    def tearDown(self):
        i18n._maps.pop("ja", None)
        i18n._load_failed.pop("ja", None)
        i18n.set_language(i18n.DEFAULT_LANGUAGE)

    def test_missing_file_is_retried_only_after_cooldown(self):
        import os, tempfile
        searches = []
        with tempfile.TemporaryDirectory() as d:
            orig_dirs = i18n._candidate_dirs
            i18n._candidate_dirs = lambda: (searches.append(1) or [d])
            i18n._maps.pop("ja", None)
            i18n._load_failed.pop("ja", None)
            try:
                with self.assertLogs("backupsys.i18n", level="WARNING") as cm:
                    i18n.set_language("ja")
                    for _ in range(200):
                        self.assertEqual(i18n.tr("Save"), "Save")
                self.assertEqual(len(cm.records), 1)
                n = len(searches)
                # file dropped in by hand + cool-down over -> picked up, no restart
                os.makedirs(os.path.join(d, "translations"))
                with open(os.path.join(d, "translations", "ja.json"), "w", encoding="utf-8") as f:
                    json.dump({"Save": "保存"}, f)
                self.assertEqual(i18n.tr("Save"), "Save")      # still cooling down
                self.assertEqual(len(searches), n)
                i18n._load_failed["ja"] -= i18n._RETRY_AFTER_SECONDS + 1
                self.assertEqual(i18n.tr("Save"), "保存")
            finally:
                i18n._candidate_dirs = orig_dirs

    def test_english_without_file_is_cached_silently(self):
        i18n.set_language("en")
        self.assertNotIn("en", i18n._load_failed)


if __name__ == "__main__":
    unittest.main()
