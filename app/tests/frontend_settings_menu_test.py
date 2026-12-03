"""Changes and Manage the app are sections of Settings, behind the gear beside the signed-in user at the top right, not
items of the left menu. The words and the old paths come from settingsSections.ts, which settings_sections.test.mjs
checks; this reads App.tsx for the wiring."""
import re
import shutil
import subprocess
from pathlib import Path

import pytest

APP_DIR = Path(__file__).resolve().parents[1]
SOURCE = APP_DIR / "src" / "frontend" / "src"
APP = (SOURCE / "App.tsx").read_text()
MANAGE = (SOURCE / "pages" / "Manage.tsx").read_text()
SECTIONS = (SOURCE / "settingsSections.ts").read_text()


def _nav() -> str:
    return APP[APP.index("const NAV:"):APP.index("];", APP.index("const NAV:"))]


def test_the_left_menu_no_longer_lists_changes_or_manage_the_app():
    nav = _nav()
    assert "/changes" not in nav and "/manage" not in nav
    assert "Changes" not in nav and "Manage the app" not in nav
    assert "NAV.map(" in APP and "[...NAV" not in APP            # the menu is the one list, with nothing added for managers


def test_a_gear_beside_the_user_opens_settings():
    top = APP[APP.index('<div className="topbar">'):APP.index("</div>", APP.index('<div className="topbar">'))]
    assert 'to="/settings"' in top and 'aria-label="Settings"' in top and "<GearIcon />" in top
    assert top.index("<GearIcon />") < top.index("<UserMenu")     # to the left of the user's initials


def test_settings_holds_changes_and_manage_and_opens_on_changes():
    routes = APP[APP.index('<Route path="/settings"'):APP.index("</Route>", APP.index('<Route path="/settings"'))]
    assert 'index element={<Navigate to="changes" replace />}' in routes
    assert 'path="changes" element={<Changes />}' in routes and 'path="manage" element={<Manage />}' in routes


def test_the_old_links_still_open_the_same_pages_under_settings():
    assert "MOVED_TO_SETTINGS" in APP and "<MovedTo path={to} />" in APP
    assert "{ pathname: path, search, hash }" in APP                  # an old link keeps its query and hash
    assert '"/changes": "/settings/changes"' in SECTIONS and '"/manage": "/settings/manage"' in SECTIONS


def test_manage_stays_for_those_with_can_manage_and_sends_anyone_else_to_settings():
    assert "permissions.data?.manage !== null" in MANAGE and '<Navigate to="/settings" replace />' in MANAGE
    settings = (SOURCE / "pages" / "Settings.tsx").read_text()
    assert "permissions.isPending) return null" in settings and "settingsSections(permissions.data?.manage === null)" in settings
    assert re.search(r"const MANAGE[^;]*For the app's managers", SECTIONS, re.S)      # its line says who it is for


@pytest.mark.skipif(shutil.which("node") is None, reason="Node is not installed")
def test_settings_sections_pass_their_node_tests():
    tests = APP_DIR / "tests" / "js" / "settings_sections.test.mjs"
    result = subprocess.run(["node", "--test", str(tests)], capture_output=True, text=True, timeout=120)
    assert result.returncode == 0, result.stdout[-4000:] + result.stderr[-2000:]
