// Tests for the sections of Settings (app/src/frontend/src/settingsSections.ts). Run with `node --test`.
import { test } from "node:test";
import assert from "node:assert/strict";
import { MOVED_TO_SETTINGS, settingsSections } from "../../src/frontend/src/settingsSections.ts";

test("everyone sees Changes; only those who manage the app also see Manage the app", () => {
  assert.deepEqual(settingsSections(false).map((s) => s.title), ["Changes"]);
  assert.deepEqual(settingsSections(true).map((s) => s.title), ["Changes", "Manage the app"]);
});

test("each section has a plain line, one sentence on what it is for and who uses it", () => {
  for (const section of settingsSections(true)) {
    assert.ok(section.line.length > 20, section.title);
    assert.ok(!/[–—]/.test(section.line), section.title);
  }
});

test("the old Changes and Manage links each land on a section of Settings", () => {
  const paths = new Set(settingsSections(true).map((s) => `/settings/${s.path}`));
  assert.deepEqual(Object.keys(MOVED_TO_SETTINGS).sort(), ["/changes", "/manage"]);
  for (const target of Object.values(MOVED_TO_SETTINGS)) assert.ok(paths.has(target), target);
});
