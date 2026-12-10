"""Lightweight internationalisation (i18n) for BackupSys.

Design goals (deliberately NOT the full Qt Linguist / .ts / .qm toolchain):
  * The ENGLISH SOURCE STRING is the lookup key — e.g. tr("Save Settings").
    Nothing to keep in sync, and any un-translated string simply falls back to
    English, so the UI is never blank.
  * Translations live in plain JSON (translations/<lang>.json) shaped as
        { "English source": "translated string", ... }
    A native speaker (e.g. the customer's team) can proofread/edit ja.json
    directly in any text editor — no special tooling required.
  * Parameterised messages use str.format placeholders so word order can differ
    per language:  tr("Backed up {n} files", n=count)

Language is chosen once at startup (persisted in QSettings by the app) and
applied on restart — see set_language() / get_language().
"""
from __future__ import annotations

import json
import logging
import os
import re
import sys
import time

logger = logging.getLogger("backupsys.i18n")

# Japanese is the default because the primary audience is Japanese customers;
# English remains available via the in-app switcher.
DEFAULT_LANGUAGE = "ja"

# code -> native display name (shown in the language switcher)
_AVAILABLE = {
    "en": "English",
    "ja": "日本語",   # 日本語
}

_lang: str = DEFAULT_LANGUAGE
_maps: dict[str, dict] = {}        # lang code -> { source: translation }
# lang code -> time.monotonic() of the last FAILED load.  A failed load is not
# cached as "empty" (a briefly locked / half-written file should recover), but
# it is not retried on every tr() call either: the UI calls tr() thousands of
# times, which re-read the file and logged a warning each time.
_load_failed: dict[str, float] = {}
_RETRY_AFTER_SECONDS = 5.0


def _candidate_dirs() -> list:
    """All directories that might hold translations/, most-likely first.

    PyInstaller's bundle layout varies (onefile -> _MEIPASS; onedir -> the
    exe dir AND its _internal subfolder), and a build script may regenerate
    the .spec and drop the bundled data.  So we search several locations and
    also accept a translations/ folder dropped next to the .exe by hand.
    """
    dirs = []
    if getattr(sys, "frozen", False):
        meipass = getattr(sys, "_MEIPASS", "")
        exedir = os.path.dirname(sys.executable)
        if meipass:
            dirs.append(meipass)                        # onefile / onedir _internal
        dirs.append(exedir)                             # next to the .exe
        dirs.append(os.path.join(exedir, "_internal"))  # PyInstaller 6 onedir layout
        dirs.append(os.path.dirname(exedir))            # parent, just in case
    # source-tree / dev location (also a final fallback for frozen builds)
    dirs.append(os.path.dirname(os.path.abspath(__file__)))
    # de-dup, preserve order
    seen, out = set(), []
    for d in dirs:
        if d and d not in seen:
            seen.add(d); out.append(d)
    return out


def _find_translation_file(lang: str) -> str:
    """First existing translations/<lang>.json across candidate dirs, or ''."""
    for d in _candidate_dirs():
        p = os.path.join(d, "translations", f"{lang}.json")
        if os.path.isfile(p):
            return p
    return ""


def _load_map(lang: str) -> dict:
    """Load and cache translations/<lang>.json (UTF-8). Missing file -> {}."""
    if lang in _maps:
        return _maps[lang]
    failed_at = _load_failed.get(lang)
    if failed_at is not None and time.monotonic() - failed_at < _RETRY_AFTER_SECONDS:
        return {}
    data: dict = {}
    path = _find_translation_file(lang)
    if path:
        try:
            with open(path, "r", encoding="utf-8-sig") as f:
                data = json.load(f)
            if not isinstance(data, dict):
                logger.warning("i18n: %s is not a JSON object; ignoring", path)
                # Same rule as any other failed load: retry after the
                # cool-down instead of caching the empty map as final.
                _load_failed[lang] = time.monotonic()
                return {}
            else:
                # drop "_comment"-style metadata keys and non-string values so
                # a bad entry can never crash tr()
                # (blank values are dropped too, so an empty translation falls
                # back to the English source instead of rendering an empty label)
                data = {k: v for k, v in data.items()
                        if isinstance(k, str) and isinstance(v, str)
                        and v.strip() and not k.startswith("_")}
        except Exception as e:
            logger.warning("i18n: failed to load %s: %s", path, e)
            # Don't cache a failed load as final: a transient read error (file
            # briefly locked, partial write) would otherwise leave the UI
            # untranslated until restart.  Retry after a short cool-down.
            _load_failed[lang] = time.monotonic()
            return {}
    elif lang != "en":   # en is expected to be a no-op; don't warn for it
        logger.warning(
            "i18n: translations/%s.json not found in any of: %s",
            lang, ", ".join(_candidate_dirs()),
        )
        # Same rule as a failed read: do not cache "missing" as final (a
        # translations/ folder dropped next to the .exe by hand is picked up
        # without a restart) and do not search the disk / log on every tr().
        _load_failed[lang] = time.monotonic()
        return {}
    _load_failed.pop(lang, None)
    _maps[lang] = data
    return data


def available_languages() -> dict:
    """Return {code: native_name} for the language switcher."""
    return dict(_AVAILABLE)


def normalize_language(lang) -> str:
    """Map any stored / user-supplied value to a supported language code.

    Defensive: QSettings may hand back a non-str / padded value in a frozen
    build, so coerce and strip before validating.  Locale-style values are
    accepted ("ja_JP", "en-US", "en_US.UTF-8", "ja@euro" -> "ja" / "en");
    anything unknown falls back to DEFAULT_LANGUAGE.

    Everything that compares or displays the saved language must go through
    this (the language switcher and the Qt translator loader used to compare
    the RAW stored value, so a value that set_language() accepted - e.g.
    "ja_JP" - left the switcher showing "English" and skipped the Japanese Qt
    dialog-button translations).
    """
    try:
        code = str(lang).strip().lower().replace("-", "_")
        if code not in _AVAILABLE:
            code = re.split(r"[_.@]", code, maxsplit=1)[0]
    except Exception:
        return DEFAULT_LANGUAGE
    return code if code in _AVAILABLE else DEFAULT_LANGUAGE


def set_language(lang) -> None:
    """Set the active language (falls back to the default if unknown)."""
    global _lang
    lang = normalize_language(lang)
    _lang = lang
    m = _load_map(lang)
    logger.info("i18n: active language=%s (%d translations loaded)", lang, len(m))


def get_language() -> str:
    """Return the active language code (e.g. 'ja' or 'en')."""
    return _lang


def loaded_count(lang: str = "") -> int:
    """How many translations are loaded for a language (diagnostic)."""
    return len(_maps.get(lang or _lang, {}))


def tr(text: str, /, **kwargs) -> str:
    """Translate an English source string to the active language.

    Unknown strings fall back to the English source, so the UI never breaks.
    (en.json may override English source strings.)
    Pass keyword args for {placeholder} substitution.  ``text`` is positional-
    only, so a placeholder may itself be called {text}.
    """
    # English also consults en.json so its documented "override a source
    # string without touching code" feature actually works.
    s = _load_map(_lang).get(text, text)
    if kwargs:
        try:
            s = s.format(**kwargs)
        except Exception:
            # Malformed placeholder in a translation must never crash the UI.
            # Fall back to the English source (which is known-good) so the
            # user sees a filled-in message rather than a raw "{name}".
            try:
                s = text.format(**kwargs)
            except Exception:
                # The caller's arguments do not fit the English source either.
                # Return the source unformatted rather than the broken
                # translation, so the UI never shows a half-translated string
                # with a raw "{count}" in it.
                s = text
    return s
