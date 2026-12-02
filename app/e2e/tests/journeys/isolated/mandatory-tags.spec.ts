import type { Locator, Page } from "@playwright/test";

import { expect, test } from "../../../fixtures";
import { knownBug } from "../../../support/known-bugs";
import { fetchLabelDefinitions, findLabelDefinition, putLabelDefinitions } from "../../../support/label-definitions";
import { E2E_LABEL_KEY_PREFIX, e2eName, runTag } from "../../../support/names";
import type { StudioHttp } from "../../../support/studio-api";
import { openStudio, startNewRule } from "../../../support/ui";

// Mandatory tags (Settings → Tags → Mandatory, with an optional Default value).
// Tag definitions are app-wide, so this runs in the isolated project and restores
// the original definition set in cleanup, even when a step fails. A new rule is
// seeded with a mandatory tag's default, and a rule missing a mandatory value can
// be saved as a draft but not submitted.

/** The Settings card for the tag definition *key*. */
function tagCard(page: Page, key: string): Locator {
  return page.locator("div.p-3.rounded-md.border", { has: page.locator(`input[value="${key}"]`) }).last();
}

/** Adds a new tag key on Settings → Tags and returns its card. */
async function addTagKey(page: Page, key: string): Promise<Locator> {
  const tab = page.getByRole("tabpanel", { name: "Tags" });
  await tab.getByRole("button", { name: "Add new key" }).click();
  const keyInput = tab.getByPlaceholder("e.g. team").last();
  await keyInput.fill(key);
  await keyInput.blur();
  const card = tagCard(page, key);
  await expect(card).toBeVisible();
  return card;
}

/**
 * Adds an allowed value to *card*. The new value row opens expanded, so its Value
 * input is the only input in the expanded area.
 */
async function addValue(card: Locator, value: string): Promise<void> {
  await card.getByRole("button", { name: "Add value" }).click();
  const valueInput = card.locator("div.border-t input").first();
  await valueInput.fill(value);
  await valueInput.blur();
}

/** The saved state of a tag definition, as the settings API returns it. */
async function savedTag(http: StudioHttp, key: string) {
  const def = findLabelDefinition(await fetchLabelDefinitions(http), key);
  return {
    values: def?.values ?? [],
    required: def?.required ?? false,
    default_value: def?.default_value ?? null,
  };
}

test.describe("Mandatory tags", () => {
  test("an admin marks a tag mandatory; new rules start with its default; a missing value blocks submit", async ({
    page,
    api,
    cleanup,
    studio,
  }, testInfo) => {
    const original = await fetchLabelDefinitions(api);
    cleanup.defer("restore label definitions", () => putLabelDefinitions(api, original));
    const withDefault = `${E2E_LABEL_KEY_PREFIX}${runTag()}_default`;
    const withoutDefault = `${E2E_LABEL_KEY_PREFIX}${runTag()}_blank`;
    const defaultValue = "gold";
    const blankValue = "alpha";
    const ruleName = (label: string) => e2eName(label, testInfo.workerIndex);

    await test.step("mark a tag mandatory with a default value", async () => {
      await openStudio(page, "/settings");
      await page.getByRole("tab", { name: "Tags" }).click();
      const card = await addTagKey(page, withDefault);
      await addValue(card, defaultValue);
      await card.locator("div.border-t").getByRole("checkbox", { name: "Default" }).check();
      await card.getByRole("checkbox", { name: "Mandatory" }).check();
      await expect
        .poll(() => savedTag(api, withDefault))
        .toEqual({ values: [defaultValue], required: true, default_value: defaultValue });
    });

    await test.step("mark a second tag mandatory with no default", async () => {
      const card = await addTagKey(page, withoutDefault);
      await addValue(card, blankValue);
      await card.getByRole("checkbox", { name: "Mandatory" }).check();
      await expect
        .poll(() => savedTag(api, withoutDefault))
        .toEqual({ values: [blankValue], required: true, default_value: null });
    });

    await test.step("a new rule is seeded with the default", async () => {
      await startNewRule(page, {
        name: ruleName("mandatory-seeded"),
        description: "Seeded with the mandatory tag default.",
        dimension: "Completeness",
        severity: "High",
        check: "is_not_null",
      });
      await page.getByRole("tab", { name: "About" }).click();
      await expect(page.getByLabel("Required").first()).toBeVisible();
      await expect(page.getByText(defaultValue, { exact: true }).first()).toBeVisible();

      await page.getByRole("button", { name: "Save as draft" }).click();
      await page.waitForURL(/\/registry-rules\/(?!new)[^/?]+/);
      const ruleId = new URL(page.url()).pathname.split("/").pop()!;
      cleanup.rule(ruleId);
      const rule = await studio.getRule(ruleId);
      expect(rule.status).toBe("draft");
      expect(rule.user_metadata[withDefault]).toBe(defaultValue);
    });

    await test.step("a rule missing a mandatory value saves as a draft but can't be submitted", async () => {
      await openStudio(page, "/registry-rules/new");
      await startNewRule(page, {
        name: ruleName("mandatory-missing"),
        description: "Leaves the mandatory tag blank.",
        dimension: "Completeness",
        severity: "High",
        check: "is_not_null",
      });
      await page.getByRole("tab", { name: "About" }).click();
      await expect(page.getByText(withoutDefault, { exact: true })).toBeVisible();

      const submit = page.getByRole("button", { name: "Save & submit" });
      await expect(submit).toBeDisabled();
      // A disabled button doesn't take pointer events; its tooltip trigger wrapper does.
      await page.locator('[data-slot="tooltip-trigger"]').filter({ has: submit }).hover();
      await expect(page.getByText(`Mandatory tag values (${withoutDefault})`).first()).toBeVisible();

      await page.getByRole("button", { name: "Save as draft" }).click();
      await page.waitForURL(/\/registry-rules\/(?!new)[^/?]+/);
      const ruleId = new URL(page.url()).pathname.split("/").pop()!;
      cleanup.rule(ruleId);
      expect((await studio.getRule(ruleId)).status).toBe("draft");
    });
  });

  test("adding a second allowed value keeps the first", async ({ page, api, cleanup }) => {
    const original = await fetchLabelDefinitions(api);
    cleanup.defer("restore label definitions", () => putLabelDefinitions(api, original));
    const key = `${E2E_LABEL_KEY_PREFIX}${runTag()}_two`;

    await openStudio(page, "/settings");
    await page.getByRole("tab", { name: "Tags" }).click();
    const card = await addTagKey(page, key);
    await addValue(card, "bronze");
    await addValue(card, "gold");

    // Known Studio bug: adding a second allowed value to a tag drops the first one, both
    // in the Settings card and on the server, so the tag ends up with only the second.
    await knownBug("adding a second allowed value to a tag drops the first value", async () => {
      await expect
        .poll(async () => (await savedTag(api, key)).values, { timeout: 15_000 })
        .toEqual(["bronze", "gold"]);
    });
  });
});
