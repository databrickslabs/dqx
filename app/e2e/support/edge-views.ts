import { expect, type Page } from "@playwright/test";

import { bearerToken } from "../target";
import { listSavedViews, type SavedViewPageKey } from "./saved-views-pages";
import type { StudioHttp } from "./studio-api";

// Helpers for the saved-view and list-page edge-case journeys (edge-views*.spec.ts).

/** Deletes every non-built-in view on *page* whose name contains *tag* (cleanup; Default is never touched). */
export async function deleteViewsTagged(api: StudioHttp, page: SavedViewPageKey, tag: string): Promise<void> {
  for (const view of (await listSavedViews(api, page)).views) {
    if (view.is_builtin || !view.name.includes(tag)) continue;
    const res = await api.delete(`/api/v1/saved-views/${view.id}`);
    if (![204, 404].includes(res.status())) throw new Error(`delete saved view ${view.name}: HTTP ${res.status()}`);
  }
}

/** Creates a personal view directly through the API, e.g. with values the UI could never pick. */
export async function createViewViaApi(
  api: StudioHttp,
  page: SavedViewPageKey,
  name: string,
  values: Record<string, string | string[] | null>,
): Promise<string> {
  const res = await api.post("/api/v1/saved-views", {
    data: { page, name, scope: "user", payload: { v: 1, filters: { order: [], visibility: {} }, values } },
  });
  expect(res.ok(), `create saved view ${name}: HTTP ${res.status()}`).toBe(true);
  return ((await res.json()) as { id: string }).id;
}

/**
 * Serves the list endpoint matching *urlPattern* with every row's *score* replaced by
 * *scores* (cycled), so the DQ-score filter can be checked against scores near the
 * bucket edges without real runs. The real response is fetched first, with the bearer
 * token the Apps proxy needs (a page route's fetch skips the context's auth route).
 */
export async function mockListScores(page: Page, urlPattern: RegExp, scores: number[]): Promise<void> {
  await page.route(urlPattern, async (route) => {
    if (route.request().method() !== "GET") return route.fallback();
    const token = bearerToken();
    const response = await route.fetch({
      headers: { ...route.request().headers(), ...(token ? { authorization: `Bearer ${token}` } : {}) },
    });
    const rows = (await response.json()) as { score?: number | null }[];
    rows.forEach((row, i) => (row.score = scores[i % scores.length]));
    await route.fulfill({ response, json: rows });
  });
}

/** Text of the *header* column's cells, top to bottom (the header index includes the selection column). */
export async function columnCells(page: Page, header: string): Promise<string[]> {
  const headers = (await page.getByRole("columnheader").allTextContents()).map((h) => h.trim());
  const index = headers.indexOf(header);
  expect(index, `column ${header} in ${JSON.stringify(headers)}`).toBeGreaterThanOrEqual(0);
  return (await page.locator(`tbody tr td:nth-child(${index + 1})`).allTextContents()).map((c) => c.trim());
}

/** Picks *option* (matched exactly) from the open-able select currently showing text matching *current*. */
export async function pickOption(page: Page, current: RegExp | string, option: string): Promise<void> {
  await page.getByRole("combobox").filter({ hasText: current }).first().click();
  await page.getByRole("option", { name: option, exact: true }).click();
  // The open select hides the rest of the page from the accessibility tree.
  await expect(page.getByRole("listbox")).toHaveCount(0);
}
