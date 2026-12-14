import { expect } from "@playwright/test";

import type { StudioHttp } from "./studio-api";

// Server-side saved views (/api/v1/saved-views), used by journeys to check what the
// UI saved and to clean up views a test created. Journeys drive the UI for the step
// under test; these helpers only read and delete.

export interface SavedViewRecord {
  id: string;
  name: string;
  scope: string;
  is_my_default: boolean;
  is_org_default: boolean;
}

/** Personal views named *name*, as the current user sees them. */
export async function savedViewsNamed(
  api: StudioHttp,
  name: string,
): Promise<SavedViewRecord[]> {
  const res = await api.get("/api/v1/saved-views", {
    params: { page: "registry_rules" },
  });
  expect(res.ok(), `list saved views: HTTP ${res.status()}`).toBe(true);
  const body = (await res.json()) as { views: SavedViewRecord[] };
  return body.views.filter((view) => view.name === name);
}

/** Deletes every view named *name*; a view that is already gone is fine (cleanup). */
export async function deleteSavedViewsNamed(
  api: StudioHttp,
  name: string,
): Promise<void> {
  for (const view of await savedViewsNamed(api, name)) {
    const res = await api.delete(`/api/v1/saved-views/${view.id}`);
    if (![204, 404].includes(res.status())) {
      throw new Error(`delete saved view ${name}: HTTP ${res.status()}`);
    }
  }
}
