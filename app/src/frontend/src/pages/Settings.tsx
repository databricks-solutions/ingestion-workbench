import { NavLink, Outlet } from "react-router-dom";
import { usePermissions } from "../permissions";
import { settingsSections } from "../settingsSections";

// Settings, reached from the gear at the top right next to the signed-in user. The Databricks workspace keeps Settings
// behind the user at the top right and opens it as a page with its sections listed down the left; this does the same,
// each section with a line saying what it is for and who uses it. The sections are the pages that were once in the left
// menu (Changes, Manage the app); each keeps its own page.

/** The Settings area: its sections listed down the left, each with its line, and the chosen one beside them. */
export function SettingsArea() {
  const permissions = usePermissions();
  // Wait for the permissions, so Manage the app doesn't appear a moment after the list and move it.
  if (permissions.isPending) return null;
  const sections = settingsSections(permissions.data?.manage === null);
  return (
    <div className="settings">
      <nav className="settings-nav" aria-label="Settings sections">
        <h2>Settings</h2>
        {sections.map((s) => (
          <NavLink key={s.path} to={`/settings/${s.path}`} className={({ isActive }) => (isActive ? "active" : "")}>
            <span>{s.title}</span><span className="muted small">{s.line}</span>
          </NavLink>
        ))}
      </nav>
      <div className="settings-body"><Outlet /></div>
    </div>
  );
}
