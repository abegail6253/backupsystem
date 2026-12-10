"""Guards ja.json against drifting from the tr() calls in the code.

* FAIL  - a literal tr("...") string has no ja.json entry (unless allow-listed
          as intentionally untranslated: URLs, example values, protocol names).
* FAIL  - a ja.json translation's placeholders don't match its source's, except
          the allow-listed singular/plural drop.
* FAIL  - a ja.json entry that no tr() call uses (stale) and is not in
          DYNAMIC_KEYS (keys passed through variables, e.g. weekday names).
"""
import ast
import json
import string
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent

# Intentionally untranslated (examples, URLs, protocol/product names, units).
UNTRANSLATED_OK = {
    "HH:MM", "SFTP", "FTPS", "FTP", "HTTPS API", "rclone", "0 B",
    "myremote", "sftp.example.com", "ftp.example.com", "smtp.gmail.com", "your@email.com",
    "alerts@yourdomain.com", "https://ntfy.sh", "/backups", "*.tmp\n~$*\nThumbs.db",
    "123456:ABC-DEFxxxxxxxxxxxxxxxxxxxxxxxx",
}
# ja deliberately has no {p1} (English "match"/"matches" has no Japanese plural).
PLACEHOLDER_DROP_OK = {"{p0} {p1} for \u201c{p2}\u201d{p3}"}


# ja.json keys that ARE used, but passed to tr() through a variable (so the AST
# scan cannot see them): weekday headers, stat-card labels, destination-type
# labels, Windows net-use error texts.  Keep in sync with the code.
DYNAMIC_KEYS = {
    'Backup Storage',
    'FTP (plain)',
    'Failures',
    'Fri',
    'Mon',
    'Pending Changes',
    'Sat',
    'Success Rate',
    'Sun',
    'Thu',
    'Total Backed Up',
    'Total Backups',
    'Total Runs',
    'Tue',
    'Wed',
    '❌  Access denied. Make sure this account is an administrator on that PC.',
    "❌  Could not find that PC on the network. Check the path and that it's turned on.",
    '❌  That network share name could not be found. Check the share name in the path.',
    '❌  This account is locked out on that PC. Unlock it there, then try again.',
    "❌  This account's password has expired and must be changed on that PC first.",
    '❌  Windows refused a second set of credentials for this PC — another connection to it is already open under a different username. This does NOT mean your password is wrong. Close any File Explorer windows or mapped network drives pointing at this PC (or restart your computer), then try again.',
}

def _fields(s):
    return {f[1] for f in string.Formatter().parse(s) if f[1] is not None}


def _used_keys():
    keys = set()
    files = list(ROOT.glob("*.py")) + list((ROOT / "handlers").glob("*.py"))
    for f in files:
        tree = ast.parse(f.read_text(encoding="utf-8-sig"))
        for n in ast.walk(tree):
            if isinstance(n, ast.Call) and n.args and isinstance(n.args[0], ast.Constant) \
                    and isinstance(n.args[0].value, str):
                fn = n.func
                name = fn.id if isinstance(fn, ast.Name) else getattr(fn, "attr", None)
                if name == "tr":
                    keys.add(n.args[0].value)
    return keys


def _ja():
    raw = (ROOT / "translations" / "ja.json").read_text(encoding="utf-8-sig")
    return {k: v for k, v in json.loads(raw).items() if not k.startswith("_")}


def _is_example_value(k):
    return k in UNTRANSLATED_OK or k.startswith(("http://", "https://", "/")) or "example.com" in k


def test_every_literal_tr_string_has_a_japanese_entry():
    ja = _ja()
    missing = sorted(k for k in _used_keys()
                     if k not in ja and not _is_example_value(k))
    assert not missing, "Add to translations/ja.json (or UNTRANSLATED_OK):\n" + "\n".join(map(repr, missing))


def test_translation_placeholders_match_source():
    bad = [(k, v) for k, v in _ja().items()
           if k not in PLACEHOLDER_DROP_OK and _fields(k) != _fields(v)]
    assert not bad, bad


def test_no_stale_ja_entries():
    """Every ja.json entry must be a literal tr() key or be listed in
    DYNAMIC_KEYS (used through a variable).  Anything else is stale (e.g. text
    of a removed feature) and should be deleted from ja.json."""
    stale = sorted(set(_ja()) - _used_keys() - DYNAMIC_KEYS)
    assert not stale, "Stale ja.json entries (delete or add to DYNAMIC_KEYS):\n" + "\n".join(map(repr, stale))


def test_dynamic_keys_are_still_in_ja_json():
    """Keep DYNAMIC_KEYS honest: an entry removed from ja.json must go here too."""
    assert not sorted(DYNAMIC_KEYS - set(_ja()))


def test_escaped_braces_are_only_used_with_format_arguments():
    """tr() only calls str.format() when keyword args are passed, so a source
    string with "{{" / "}}" but no arguments would show the doubled braces."""
    bad = []
    files = list(ROOT.glob("*.py")) + list((ROOT / "handlers").glob("*.py"))
    for f in files:
        tree = ast.parse(f.read_text(encoding="utf-8-sig"))
        for n in ast.walk(tree):
            if not (isinstance(n, ast.Call) and n.args
                    and isinstance(n.args[0], ast.Constant)
                    and isinstance(n.args[0].value, str)):
                continue
            fn = n.func
            if (fn.id if isinstance(fn, ast.Name) else getattr(fn, "attr", None)) != "tr":
                continue
            text = n.args[0].value
            if ("{{" in text or "}}" in text) and not n.keywords:
                bad.append(f"{f.name}:{n.lineno}: {text!r}")
    assert not bad, "\n".join(bad)
