// The sections of Settings, and where the links from before Settings existed now go. Plain functions: the Node tests
// in app/tests/js read this file as it is.

export interface SettingsSection {
  /** The path under /settings. */
  path: string;
  title: string;
  /** One plain line: what the section is for and who uses it. */
  line: string;
}

// Changes is open to everyone signed in; Manage the app is for those with Can Manage on the app (the page and its calls
// refuse anyone else), so the list shows it only to them.
const CHANGES: SettingsSection = {
  path: "changes", title: "Changes",
  line: "Who changed what in this app, and when. For anyone who wants to see why a table or job looks the way it does.",
};
const MANAGE: SettingsSection = {
  path: "manage", title: "Manage the app",
  line: "The deployed version, the SQL warehouse the app uses, export as CSV and the app's Databricks jobs. For the app's managers, around a deploy or an upgrade.",
};

/** The sections this user sees, in order. */
export function settingsSections(manages: boolean): SettingsSection[] {
  return manages ? [CHANGES, MANAGE] : [CHANGES];
}

/** The pages that used to be in the left menu, by their old path, and the Settings path that holds each now. */
export const MOVED_TO_SETTINGS: Record<string, string> = {
  "/changes": "/settings/changes",
  "/manage": "/settings/manage",
};
