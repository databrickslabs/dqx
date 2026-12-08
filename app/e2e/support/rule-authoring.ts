import { expect, type Locator, type Page } from "@playwright/test";

import { E2E_TAG, runTag } from "./names";
import type { StudioHttp } from "./studio-api";
import { openStudio } from "./ui";

// Helpers for the rule-authoring journeys: the About tab's tag editor, the
// Rules list, and the pending-approval banner on a rule's page.

/** The Tags editor on a rule's About tab, expanded. */
export async function openTagsEditor(page: Page): Promise<Locator> {
  await page.getByRole("tab", { name: "About" }).click();
  const panel = page.getByRole("tabpanel", { name: "About" });
  const toggle = panel.getByRole("button").filter({ has: page.getByText("Tags", { exact: true }) });
  // The editor starts open when the rule already has tags (or there are mandatory ones).
  // A collapsed section keeps "Add label" mounted, clipped to no height, so read the
  // open state from the content wrapper (grid rows 1fr open, 0fr closed); the toggle
  // has no aria-expanded.
  const addLabel = panel.getByRole("button", { name: /^Add label/ });
  const content = toggle.locator("xpath=following-sibling::div[1]");
  const isOpen = async () => /grid-rows-\[1fr\]/.test((await content.getAttribute("class")) ?? "");
  if (!(await isOpen())) await toggle.click();
  await expect(content).toHaveClass(/grid-rows-\[1fr\]/);
  await expect(addLabel).toBeVisible();
  return panel;
}

/**
 * Adds a free-text tag *key* = *value*. With admin-managed tag definitions the
 * "Add label" button opens a key picker with an "Or enter a custom key" box;
 * without definitions it adds an empty key/value row directly.
 */
export async function addCustomTag(page: Page, key: string, value: string): Promise<void> {
  const panel = await openTagsEditor(page);
  await panel.getByRole("button", { name: /^Add label/ }).click();
  const popover = page.locator("[data-radix-popper-content-wrapper]").filter({ hasText: "Or enter a custom key" });
  if (await popover.isVisible().catch(() => false)) {
    await popover.getByPlaceholder("custom key…").fill(key);
    await popover.getByRole("button", { name: "Set" }).click();
  } else {
    await panel.getByPlaceholder("custom key…").last().fill(key);
  }
  await tagValueInput(page, key).fill(value);
}

/** The value box of the free-text tag row whose key is *key*. */
export function tagValueInput(page: Page, key: string): Locator {
  const row = page
    .getByRole("tabpanel", { name: "About" })
    .locator("div.flex.items-center.gap-1\\.5")
    .filter({ has: page.locator(`input[value="${key}"]`) });
  return row.getByPlaceholder("custom value (blank → true)…");
}

/** Opens a rule from the Rules list by searching for its name and clicking it. */
export async function openRuleFromList(page: Page, name: string): Promise<void> {
  await openStudio(page, "/registry-rules");
  await page.getByPlaceholder("Search rules…").fill(name);
  const row = page.getByRole("row").filter({ hasText: name });
  await expect(row).toHaveCount(1);
  await row.getByText(name, { exact: true }).click();
  await page.waitForURL(/\/registry-rules\/(?!new)[^/?]+/);
}

/** The amber pending-approval banner under a pending rule's title. */
export function pendingBanner(page: Page): Locator {
  return page
    .locator("div.rounded-lg.border")
    .filter({ hasText: "This rule's changes have been submitted and are awaiting an approver's review." })
    .last();
}

/**
 * A value for every mandatory tag that has no default, so rules created through
 * the API can be submitted on a deployment whose admins made tags mandatory
 * (Studio rejects the submit otherwise). Defaults are applied by Studio itself.
 */
export async function mandatoryTagValues(http: StudioHttp): Promise<Record<string, string>> {
  const res = await http.get("/api/v1/config/label-definitions");
  expect(res.ok(), `get label definitions: HTTP ${res.status()}`).toBe(true);
  const { definitions } = (await res.json()) as {
    definitions: { key: string; required?: boolean; default_value?: string | null; values?: string[] }[];
  };
  const values: Record<string, string> = {};
  for (const d of definitions) {
    if (d.required && !d.default_value) values[d.key] = d.values?.[0] ?? "true";
  }
  return values;
}

export interface AuthoredRuleSpec {
  name: string;
  description?: string;
  mode: "dqx_native" | "sql";
  body: Record<string, unknown>;
  slots: { name: string; family: string }[];
  parameters?: { name: string; type: string; value: unknown }[];
}

/** Creates a draft registry rule (with any mandatory tag values) and returns its id. */
export async function createDraftRule(http: StudioHttp, spec: AuthoredRuleSpec): Promise<string> {
  const res = await http.post("/api/v1/registry-rules", {
    data: {
      mode: spec.mode,
      ...(spec.mode === "sql" ? { polarity: "pass" } : {}),
      definition: {
        body: spec.body,
        slots: spec.slots.map((s, i) => ({ name: s.name, family: s.family, position: i, cardinality: "one" })),
        parameters: spec.parameters ?? [],
      },
      user_metadata: {
        name: spec.name,
        description: spec.description ?? "Created by the Studio Playwright suite.",
        severity: "High",
        dimension: "Validity",
        [E2E_TAG]: runTag(),
        ...(await mandatoryTagValues(http)),
      },
      allow_duplicate: true,
    },
  });
  expect(res.ok(), `create rule ${spec.name}: HTTP ${res.status()} ${await res.text()}`).toBe(true);
  return ((await res.json()) as { rule: { rule_id: string } }).rule.rule_id;
}
