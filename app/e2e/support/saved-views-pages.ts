import { expect, type Locator, type Page } from "@playwright/test";

import type { StudioHttp } from "./studio-api";
import { dialogWithHeading, openStudio } from "./ui";

// Saved views on every overview page that has them (Tables, Rules, Collections,
// Schedules, Global Results): REST helpers over /api/v1/saved-views to check what the
// UI saved and to clean up, plus helpers that drive the Edit View menu. The menu is
// the same component on every page; Global Results has no Columns list, so its
// Edit View opens straight on the Filters list with no Columns | Filters switch.

/** Page keys accepted by /api/v1/saved-views (SavedViewPage in the backend). */
export type SavedViewPageKey = "monitored_tables" | "registry_rules" | "collections" | "schedules" | "global_results";

export interface SavedViewRow {
  id: string;
  name: string;
  scope: "user" | "org";
  is_builtin: boolean;
  is_my_default: boolean;
  is_org_default: boolean;
  starred: boolean;
  payload: {
    filters?: { order?: string[]; visibility?: Record<string, boolean> };
    columns?: { order?: string[]; visibility?: Record<string, boolean> } | null;
    values?: Record<string, string | string[] | null>;
  } | null;
}

export interface SavedViewList {
  views: SavedViewRow[];
  effective_default_id: string;
}

export async function listSavedViews(api: StudioHttp, page: SavedViewPageKey): Promise<SavedViewList> {
  const res = await api.get("/api/v1/saved-views", { params: { page } });
  expect(res.ok(), `list saved views on ${page}: HTTP ${res.status()}`).toBe(true);
  return (await res.json()) as SavedViewList;
}

export async function savedViewsNamedOn(api: StudioHttp, page: SavedViewPageKey, name: string): Promise<SavedViewRow[]> {
  return (await listSavedViews(api, page)).views.filter((view) => view.name === name);
}

/** Deletes every view named *name* on *page*; a view that is already gone is fine (cleanup). */
export async function deleteSavedViewsNamedOn(api: StudioHttp, page: SavedViewPageKey, name: string): Promise<void> {
  for (const view of await savedViewsNamedOn(api, page, name)) {
    const res = await api.delete(`/api/v1/saved-views/${view.id}`);
    if (![204, 404].includes(res.status())) throw new Error(`delete saved view ${name}: HTTP ${res.status()}`);
  }
}

/** Sets (or, with null, clears) the caller's personal default view on *page*. */
export async function setMyDefaultView(api: StudioHttp, page: SavedViewPageKey, viewId: string | null): Promise<void> {
  const res = await api.put("/api/v1/saved-views/defaults/me", { data: { page, view_id: viewId } });
  expect(res.ok(), `set my default on ${page}: HTTP ${res.status()}`).toBe(true);
}

/** Makes org view *viewId* (e.g. "builtin:collections") the org default on *page*. */
export async function setOrgDefaultView(api: StudioHttp, page: SavedViewPageKey, viewId: string): Promise<void> {
  const res = await api.put("/api/v1/saved-views/defaults/org", { data: { page, view_id: viewId } });
  expect(res.ok(), `set org default on ${page}: HTTP ${res.status()}`).toBe(true);
}

// ---- UI --------------------------------------------------------------------

export function editViewButton(page: Page): Locator {
  return page.getByRole("button", { name: "Edit View", exact: true });
}

/** The Edit View's "Saved Views ›" entry; its text shows the view Studio loaded. */
export function savedViewsEntry(page: Page): Locator {
  return page.getByRole("menuitem", { name: /^Saved Views/ });
}

/** A column or filter toggle in the open Edit View list. */
export function viewToggle(page: Page, name: string): Locator {
  return page.getByRole("menuitemcheckbox", { name, exact: true });
}

/**
 * Closes the Edit View menu. Escape doesn't always close it (on the Saved Views
 * page it can leave it open after a switch), but Radix closes it on a pointer press
 * outside the menu, so press on blank page space: the strip right of the breadcrumb.
 */
export async function closeEditView(page: Page): Promise<void> {
  const menu = page.getByRole("menu");
  await expect(async () => {
    if ((await menu.count()) > 0) await page.mouse.click(700, 100);
    await expect(menu).toHaveCount(0, { timeout: 1_000 });
  }).toPass({ timeout: 10_000 });
}

/** Opens Edit View on its Columns or Filters list (*hasColumns* false: Global Results, Filters only). */
export async function openEditViewList(page: Page, list: "Columns" | "Filters", hasColumns = true): Promise<void> {
  if ((await page.getByRole("menu").count()) === 0) await editViewButton(page).click();
  await expect(savedViewsEntry(page)).toBeVisible();
  if (hasColumns) await page.getByRole("radio", { name: list, exact: true }).click();
}

/** Asserts the view Studio has loaded, read from the Saved Views entry of a freshly opened menu. */
export async function expectLoadedView(page: Page, name: string, loaded = true): Promise<void> {
  await closeEditView(page);
  await editViewButton(page).click();
  if (loaded) await expect(savedViewsEntry(page)).toContainText(name);
  else await expect(savedViewsEntry(page)).not.toContainText(name);
  await closeEditView(page);
}

/** Whether a toggle in the Columns or Filters list is on. */
export async function expectToggle(
  page: Page,
  list: "Columns" | "Filters",
  name: string,
  on: boolean,
  hasColumns = true,
): Promise<void> {
  await openEditViewList(page, list, hasColumns);
  await expect(viewToggle(page, name)).toHaveAttribute("aria-checked", on ? "true" : "false");
  await closeEditView(page);
}

/** Clicks a toggle in the Columns or Filters list and waits for it to flip. */
export async function flipToggle(
  page: Page,
  list: "Columns" | "Filters",
  name: string,
  hasColumns = true,
): Promise<void> {
  await openEditViewList(page, list, hasColumns);
  const toggle = viewToggle(page, name);
  const before = await toggle.getAttribute("aria-checked");
  await toggle.click();
  await expect(toggle).toHaveAttribute("aria-checked", before === "true" ? "false" : "true");
  await closeEditView(page);
}

/** Opens the Saved Views page of the Edit View menu. */
export async function openSavedViews(page: Page): Promise<void> {
  if ((await page.getByRole("menu").count()) === 0) await editViewButton(page).click();
  await savedViewsEntry(page).click();
  await expect(page.getByRole("menuitem", { name: "Save as new", exact: true })).toBeVisible();
}

/** The row of a view on the open Saved Views page: name, star and "View actions" submenu. */
export function savedViewRow(page: Page, name: string): Locator {
  const item = page.getByRole("menuitem").filter({ hasText: name }).first();
  // The row wraps the name, the star and the actions submenu; take the innermost wrapper.
  return page.getByRole("menu").locator("div").filter({ has: item }).filter({
    has: page.getByRole("menuitem", { name: "View actions" }),
  }).last();
}

/** The Saved Views section a view is listed in ("My views" or "Organisation"). */
export function savedViewsSection(page: Page, heading: "My views" | "Organisation"): Locator {
  return page.getByRole("group", { name: heading });
}

/** Saves the current view state as a new view from the Saved Views page. */
export async function saveAsNewView(page: Page, name: string, visibleTo: "Only me" | "Everyone in the organisation" = "Only me"): Promise<void> {
  await openSavedViews(page);
  await page.getByRole("menuitem", { name: "Save as new", exact: true }).click();
  const dialog = dialogWithHeading(page, "Save as new view");
  await dialog.getByPlaceholder("My Custom View").fill(name);
  await dialog.getByRole("radio", { name: visibleTo }).click();
  await dialog.getByRole("button", { name: "Save", exact: true }).click();
  await expect(dialog).toBeHidden();
}

/** Switches to the view named *name* from the Saved Views page. */
export async function switchToView(page: Page, name: string): Promise<void> {
  await openSavedViews(page);
  await page.getByRole("menuitem").filter({ hasText: name }).first().click();
  await closeEditView(page);
}

/** Opens the "View actions" submenu of a view's row and picks *action*. */
export async function viewAction(page: Page, name: string, action: string): Promise<void> {
  await openSavedViews(page);
  await savedViewRow(page, name).getByRole("menuitem", { name: "View actions" }).click();
  await page.getByRole("menuitem", { name: action, exact: true }).click();
}

/** Deletes a view through its row's "Delete…" action and confirms. */
export async function deleteViewInUi(page: Page, name: string): Promise<void> {
  await viewAction(page, name, "Delete…");
  await page.getByRole("alertdialog").getByRole("button", { name: "Delete", exact: true }).click();
  await expect(page.getByRole("alertdialog")).toBeHidden();
}

/** Opens *path* and waits for the Edit View trigger. */
export async function openOverview(page: Page, path: string): Promise<void> {
  await openStudio(page, path);
  await expect(editViewButton(page)).toBeVisible();
}
