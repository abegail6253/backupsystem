"""AdminPanel._on_language_changed: restart prompt only when the language that
is actually RUNNING would change."""
import sys
from pathlib import Path
from unittest.mock import MagicMock, patch

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import desktop_app as da


def _run(stored, picked, active):
    panel = MagicMock()
    panel.lang_combo.currentData.return_value = picked
    panel.lang_combo.currentText.return_value = picked
    settings = MagicMock()
    settings.value.return_value = stored
    with patch.object(da, "QSettings", return_value=settings), \
         patch.object(da, "get_language", return_value=active), \
         patch.object(da, "QMessageBox") as mb:
        mb.StandardButton.Yes = "yes"
        mb.question.return_value = "no"
        da.AdminPanel._on_language_changed(panel, 0)
    return settings, mb


def test_new_language_is_saved_and_restart_offered():
    settings, mb = _run(stored="ja", picked="en", active="ja")
    settings.setValue.assert_called_once_with("language", "en")
    mb.question.assert_called_once()


def test_switching_back_to_running_language_saves_without_prompt():
    # ja -> en (declined restart) -> ja again: nothing to restart for
    settings, mb = _run(stored="en", picked="ja", active="ja")
    settings.setValue.assert_called_once_with("language", "ja")
    mb.question.assert_not_called()


def test_unchanged_selection_does_nothing():
    settings, mb = _run(stored="ja_JP", picked="ja", active="ja")
    settings.setValue.assert_not_called()
    mb.question.assert_not_called()
