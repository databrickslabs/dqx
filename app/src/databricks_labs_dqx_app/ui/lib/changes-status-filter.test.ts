import { describe, expect, test } from "bun:test";
import { isStatusShown, toggleStatusFocus, type FilterStatus } from "./changes-status-filter";

const ALL: FilterStatus[] = ["added", "modified", "removed", "unchanged"];

describe("status pills", () => {
  test("clicking a pill shows only that status", () => {
    const focus = toggleStatusFocus(null, "removed");
    expect(focus).toBe("removed");
    expect(ALL.map((s) => isStatusShown(focus, s))).toEqual([
      false,
      false,
      true,
      false,
    ]);
  });

  test("clicking the active pill again goes back to the default view", () => {
    const focus = toggleStatusFocus("removed", "removed");
    expect(focus).toBeNull();
    expect(isStatusShown(focus, "added")).toBe(true);
    expect(isStatusShown(focus, "modified")).toBe(true);
    expect(isStatusShown(focus, "removed")).toBe(true);
    expect(isStatusShown(focus, "unchanged")).toBe(false);
  });

  test("clicking another pill switches to it", () => {
    const focus = toggleStatusFocus("removed", "added");
    expect(focus).toBe("added");
    expect(isStatusShown(focus, "removed")).toBe(false);
    expect(isStatusShown(focus, "added")).toBe(true);
  });

  test("an unchanged pill can be reached by clicking it", () => {
    expect(isStatusShown(toggleStatusFocus(null, "unchanged"), "unchanged")).toBe(true);
  });
});
