// Small pure helpers for table cells that stay on one line, so the Node tests read them as they are
// (tests/js/cells.test.mjs): the display name of a database type, a host with its port, and whether a cell's text is cut.

/** The databases the app reads, by their lower-case source type, in the words Catalog Explorer uses for them. */
export const SOURCE_TYPE_NAMES: Record<string, string> = {
  sqlserver: "SQL Server", oracle: "Oracle", postgresql: "PostgreSQL", mysql: "MySQL",
};

/** A Unity Catalog connection's type for people: "SQLSERVER" -> "SQL Server". A type with no name here shows as it came
 * (a connection type of a kind the app does not read still says what it is), and none shows as nothing. */
export function connectionTypeName(type: unknown): string {
  const raw = type === null || type === undefined ? "" : String(type);
  return SOURCE_TYPE_NAMES[raw.toLowerCase()] ?? raw;
}

/** A host as it is copied and shown in full: with its port when it has one ("db.example.com:1433"). */
export function hostLabel(host: string, port?: unknown): string {
  return port ? `${host}:${port}` : host;
}

/** Whether text was cut off by the ellipsis, from its box's scroll and client widths; one pixel of rounding is no cut. */
export function isCut(scrollWidth: number, clientWidth: number): boolean {
  return scrollWidth > clientWidth + 1;
}

/** Whether a click on text with a tooltip stays with the tooltip, which it shows or hides, instead of also reaching the
 * row, link or button around the text. Text with no tooltip has nothing to show, so its click always goes on to what
 * is around it; `passClick` lets a click on text that has one do both. */
export function tipKeepsClick(text: string, passClick: boolean): boolean {
  return text !== "" && !passClick;
}

/** The widths of a one-line table's columns: a number is a fixed width in pixels, `null` takes the room that is left. */
export type ColumnWidths = readonly (number | null)[];

/** The narrowest a one-line table is drawn before its wrapper scrolls sideways: the fixed columns plus a set room for each
 * column that takes what is left, so a flexible column is never squeezed to nothing. */
export function tableMinWidth(widths: ColumnWidths, flexibleMinimum = 120): number {
  return widths.reduce<number>((sum, width) => sum + (width ?? flexibleMinimum), 0);
}

/** A failure's text as the page shows it: its stable error code in brackets first, as a Databricks error leads with its
 * condition ("[IW_SOURCE_LOGIN_FAILED] The source refused the login."). A failure with no code (recorded before the
 * codes) shows its text alone. The full text stays on hover, as for every cut cell. */
export function withCode(code: unknown, text: string): string {
  return code ? `[${code}] ${text}` : text;
}

/** Who fixes a failure, by the display name of the engine's owner code (docs/errors.md), never the stored code. */
export const OWNER_NAMES: Record<string, string> = {
  source: "Source database", target: "Target table", state_db: "State database", engine: "Ingestion engine",
  config: "Job configuration",
};

export function ownerName(owner: unknown): string {
  const raw = owner === null || owner === undefined ? "" : String(owner);
  return OWNER_NAMES[raw] ?? raw;
}
