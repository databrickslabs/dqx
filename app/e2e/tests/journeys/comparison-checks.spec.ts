import type { StudioHttp } from "../../support/studio-api";
import { expect, test } from "../../fixtures";
import { E2E_TAG, e2eName, runTag } from "../../support/names";
import { openStudio, pickFromCombobox } from "../../support/ui";

// Journey: the comparison checks (is_greater_than, is_less_than) are listed
// with their numeric siblings, and the Rule Test tab runs them against a
// samples table instead of reporting that tests aren't available.

const COMPARISON_CHECKS = ["is_greater_than", "is_less_than"] as const;
const GROUP = "Numeric & Comparable";
// s_number_employees is an integer column; a limit of 0 splits the store rows.
const TABLE = { catalog: "samples", schema: "tpcds_sf1", table: "store", column: "s_number_employees" };

/**
 * Creates an unpublished native rule whose *limit* is a Variable Parameter
 * (the arguments hold {{limit}}, the shape the registry form saves when an
 * author sets the limit). StudioApi.createNativeRule can't express this: it
 * strips parameter names out of the arguments.
 */
async function createComparisonRule(http: StudioHttp, name: string, fn: (typeof COMPARISON_CHECKS)[number]): Promise<string> {
  const res = await http.post("/api/v1/registry-rules", {
    data: {
      mode: "dqx_native",
      definition: {
        body: { function: fn, arguments: { column: "{{column}}", limit: "{{limit}}" } },
        slots: [{ name: "column", family: "any", position: 0, cardinality: "one" }],
        parameters: [{ name: "limit", type: "number", value: 0 }],
      },
      user_metadata: {
        name,
        description: "Created by the Studio Playwright suite.",
        severity: "High",
        dimension: "Validity",
        [E2E_TAG]: runTag(),
      },
      allow_duplicate: true,
    },
  });
  expect(res.ok(), `create rule ${name}: HTTP ${res.status()}`).toBe(true);
  return ((await res.json()) as { rule: { rule_id: string } }).rule.rule_id;
}

test.describe("Comparison checks", () => {
  test("is_greater_than and is_less_than are listed under Numeric & Comparable", async ({ page }) => {
    await openStudio(page, "/registry-rules/new");
    await page.getByRole("tab", { name: "Implementation" }).click();
    const panel = page.getByRole("tabpanel", { name: "Implementation" });
    await panel.locator("button[data-slot=select-trigger]").last().click();

    const numericGroup = page.locator("[cmdk-group]").filter({
      has: page.locator("[cmdk-group-heading]", { hasText: GROUP }),
    });
    for (const check of COMPARISON_CHECKS) {
      await expect(numericGroup.locator(`[cmdk-item][data-value="${check}"]`)).toHaveCount(1);
    }
    // Listed beside the other comparison checks, not in a catch-all group.
    await expect(numericGroup.locator('[cmdk-item][data-value="is_not_less_than"]')).toHaveCount(1);
    await page.keyboard.press("Escape");
  });

  test("Rule Test runs the comparison checks on a samples table", async ({ page, api, cleanup }, testInfo) => {
    test.setTimeout(10 * 60_000);
    for (const check of COMPARISON_CHECKS) {
      await test.step(`Rule Test runs ${check}`, async () => {
        const ruleId = await createComparisonRule(
          api,
          e2eName(`${check.replace(/_/g, "-")}-test`, testInfo.workerIndex),
          check,
        );
        cleanup.rule(ruleId);

        await openStudio(page, `/registry-rules/${ruleId}`);
        await page.getByRole("tab", { name: "Test" }).click();
        await expect(page.getByText(/Rule tests aren't available/)).toHaveCount(0);

        await page.getByRole("button", { name: "Table Test" }).click();
        await pickFromCombobox(page, "Select catalogs…", TABLE.catalog);
        await pickFromCombobox(page, "Select schemas…", TABLE.schema);
        await pickFromCombobox(page, "Select tables…", TABLE.table);
        // Column rows also show their type, so match the name element rather than the whole row label.
        await page.getByRole("combobox").filter({ hasText: "Select a column…" }).click();
        await page.locator("[cmdk-item]").filter({ has: page.getByText(TABLE.column, { exact: true }) }).click();

        // limit is bound from the parameter default (0). allow_nulls has no stored value,
        // and every parameter must be bound before a test runs; DQX core's default is true.
        // Boolean parameters use the app's dropdown (not a native select): open it, pick "true".
        await page.locator('[aria-label="allow_nulls"] [role="combobox"]').click();
        await page.getByRole("option", { name: "true", exact: true }).click();
        await page.getByRole("button", { name: "Run test" }).click();

        // A verdict grid renders once the run returns; a rejected run shows an error toast.
        await expect(page.getByRole("table")).toBeVisible({ timeout: 5 * 60_000 });
        await expect(page.getByText(/Rule tests aren't available/)).toHaveCount(0);
      });
    }
  });
});
