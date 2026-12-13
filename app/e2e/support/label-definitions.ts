import { expect } from "@playwright/test";

import type { StudioHttp } from "./studio-api";

// Full rule-label (tag) definitions, including values, required and default
// flags. StudioApi.labelDefinitions() returns keys only, which is not enough to
// restore a definition set after a test changed it, so these helpers round-trip
// the whole payload.

/** One admin-managed tag definition as the config API returns it. */
export interface LabelDefinitionRecord {
  key: string;
  required?: boolean;
  default_value?: string | null;
  values?: string[];
  allow_custom_values?: boolean;
  [field: string]: unknown;
}

/** Every tag definition currently configured; restore with *putLabelDefinitions*. */
export async function fetchLabelDefinitions(http: StudioHttp): Promise<LabelDefinitionRecord[]> {
  const res = await http.get("/api/v1/config/label-definitions");
  expect(res.ok(), `get label definitions: HTTP ${res.status()}`).toBe(true);
  return ((await res.json()) as { definitions: LabelDefinitionRecord[] }).definitions;
}

/** PUT replaces the whole set, so pass back exactly what *fetchLabelDefinitions* returned. */
export async function putLabelDefinitions(http: StudioHttp, definitions: LabelDefinitionRecord[]): Promise<void> {
  const res = await http.put("/api/v1/config/label-definitions", { data: { definitions } });
  expect(res.ok(), `set label definitions: HTTP ${res.status()}`).toBe(true);
}

/** The definition for *key*, or undefined when it isn't configured. */
export function findLabelDefinition(definitions: LabelDefinitionRecord[], key: string): LabelDefinitionRecord | undefined {
  return definitions.find((d) => d.key === key);
}
