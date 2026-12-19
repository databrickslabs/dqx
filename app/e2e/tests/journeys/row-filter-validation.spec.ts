import type { Locator, Page } from "@playwright/test";

import { expect, test } from "../../fixtures";
import { e2eName } from "../../support/names";
import { createDraftRule } from "../../support/rule-authoring";
import { openStudio } from "../../support/ui";

// Journey: a table-level row filter is checked against the table while it is
// typed, so a mistake shows up inline instead of as a failed run (issue #1823).
// Studio runs the filter through Spark analysis against the table and shows the
// Spark error class, plus the same hint a failed run gives for it, under the
// editor; Submit for review stays disabled while the filter is invalid. Two
// mistakes are covered: a quoted date-part unit (dateadd('year', ...)) and a
// column the table doesn't have. The message never repeats the filter's text.
//
// A rule's own default filter has no table, so the rule editor analyses it
// against a typed NULL column per declared slot. The types are only approximate,
// so a failure there is an amber warning and Save as draft stays enabled.

const TABLE = "samples.tpcds_sf1.customer";

const FILTER_QUOTED_UNIT = "c_birth_year < year(dateadd('year', -30, current_date()))";
const FILTER_MISSING_COLUMN = "no_such_column = 1";
const FILTER_VALID = "c_birth_year < year(dateadd(YEAR, -30, current_date()))";

/** Opens the rule's card and its "Rule logic" disclosure, and returns the row filter editor. */
async function openRowFilterEditor(page: Page, ruleName: string): Promise<Locator> {
  const applyRules = page.getByRole("tabpanel", { name: "Apply Rules" });
  await expect(applyRules.getByText(ruleName).first()).toBeVisible({ timeout: 60_000 });
  const logic = applyRules.getByRole("button", { name: "Rule logic" });
  // The by-rule lens is a single-open accordion; open this card if it isn't already.
  if (!(await logic.isVisible())) await applyRules.getByText(ruleName).first().click();
  if ((await logic.getAttribute("aria-expanded")) !== "true") await logic.click();
  const editor = applyRules.getByRole("textbox", { name: "Filter" });
  await expect(editor).toBeVisible();
  return editor;
}

test.describe("Row filter validation", () => {
  test.beforeAll(async ({ studio }) => {
    test.skip(
      (await studio.approvalsMode()) !== "enabled",
      "these journeys assume approvals mode 'Require approval'",
    );
  });

  test("an invalid table-level row filter shows an inline error and blocks submit", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    test.slow();
    const rule = await studio.createPublishedRule({
      name: e2eName("row-filter-inline-check", testInfo.workerIndex),
      fn: "is_not_null",
      dimension: "Completeness",
    });
    cleanup.rule(rule.rule_id);
    const table = await studio.approvedTable(TABLE, [{ ruleId: rule.rule_id, column: "c_customer_id" }]);
    cleanup.table(table.binding_id);
    const ruleName = rule.user_metadata.name as string;

    await openStudio(page, `/monitored-tables/${table.binding_id}?tab=apply-rules`);
    const editor = await openRowFilterEditor(page, ruleName);
    const applyRules = page.getByRole("tabpanel", { name: "Apply Rules" });
    const inlineError = applyRules.getByRole("alert");
    const submit = page.getByRole("button", { name: "Submit for review" });

    await test.step("a quoted date unit is reported with the runner's hint", async () => {
      await editor.fill(FILTER_QUOTED_UNIT);
      // The check runs on the SQL warehouse, which may need to start first.
      await expect(inlineError).toContainText("INVALID_PARAMETER_VALUE.DATETIME_UNIT", { timeout: 120_000 });
      await expect(inlineError).toContainText("must be written without quotes");
      await expect(inlineError).not.toContainText("c_birth_year");
      await expect(submit).toBeDisabled();
    });

    await test.step("a missing column is reported", async () => {
      await editor.fill(FILTER_MISSING_COLUMN);
      await expect(inlineError).toContainText("UNRESOLVED_COLUMN", { timeout: 120_000 });
      await expect(inlineError).not.toContainText("no_such_column");
      await expect(submit).toBeDisabled();
    });

    await test.step("a valid filter clears the error", async () => {
      await editor.fill(FILTER_VALID);
      await expect(applyRules.getByText("The filter works on this table.")).toBeVisible({ timeout: 120_000 });
      await expect(inlineError).toHaveCount(0);
    });
  });
});

test.describe("Rule default filter analysis", () => {
  test("a rule's default filter that Spark can't analyse shows a warning but can still be saved", async ({
    page,
    api,
    cleanup,
  }, testInfo) => {
    test.slow();
    const ruleId = await createDraftRule(api, {
      name: e2eName("rule-filter-warning", testInfo.workerIndex),
      mode: "sql",
      body: { predicate: "{{birth_date}} IS NOT NULL" },
      slots: [{ name: "birth_date", family: "temporal" }],
    });
    cleanup.rule(ruleId);

    await openStudio(page, `/registry-rules/${ruleId}`);
    await page.getByRole("button", { name: "Advanced" }).first().click();
    const editor = page.getByRole("textbox", { name: "Row filter" });
    await expect(editor).toBeVisible({ timeout: 60_000 });
    const warning = page.getByRole("status").filter({ hasText: "may not run on the tables this rule is applied to" });
    const saveDraft = page.getByRole("button", { name: "Save as draft" });

    await test.step("a quoted date unit is a warning with the runner's hint", async () => {
      await editor.fill("{{birth_date}} >= dateadd('year', -30, current_date())");
      // The check runs on the SQL warehouse, which may need to start first.
      await expect(warning).toContainText("INVALID_PARAMETER_VALUE.DATETIME_UNIT", { timeout: 120_000 });
      await expect(warning).toContainText("must be written without quotes");
      await expect(saveDraft).toBeEnabled();
    });

    await test.step("an unknown function is a warning too", async () => {
      await editor.fill("no_such_function({{birth_date}})");
      await expect(warning).toContainText("UNRESOLVED_ROUTINE", { timeout: 120_000 });
      await expect(warning).not.toContainText("no_such_function");
      await expect(saveDraft).toBeEnabled();
    });

    await test.step("a valid filter clears the warning", async () => {
      await editor.fill("{{birth_date}} >= dateadd(YEAR, -30, current_date())");
      await expect(warning).toHaveCount(0, { timeout: 120_000 });
    });
  });
});
