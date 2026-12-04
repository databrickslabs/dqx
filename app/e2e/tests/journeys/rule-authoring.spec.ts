import { expect, test } from "../../fixtures";
import { e2eName, runTag } from "../../support/names";
import {
  addCustomTag,
  createDraftRule,
  openRuleFromList,
  openTagsEditor,
  pendingBanner,
  tagValueInput,
} from "../../support/rule-authoring";
import { SAMPLE_TABLES } from "../../support/sample-tables";
import { expectToast, openStudio, pickFromCombobox, startNewRule } from "../../support/ui";

// Rule authoring and the rule page in Studio 0.1.3:
// - a draft's tags survive Save as draft and reopening it (#1792),
// - a pending rule's review actions sit in the banner under its title, and an
//   approver can edit a pending rule and approve it in one step (#1792, #1665),
// - Rule Test: Boolean cells use the app's dropdown, and Table Test results
//   have a column picker and a sticky header (#1792, #1692),
// - SQL rule Variable Parameters are filled per mapping group on a table's
//   apply page (#1663).

const TABLE = SAMPLE_TABLES.ruleAuthoring;
const NOT_NULL = {
  mode: "dqx_native" as const,
  body: { function: "is_not_null", arguments: { column: "{{column}}" } },
  slots: [{ name: "column", family: "any" }],
};
const [CATALOG, SCHEMA, TABLE_NAME] = TABLE.split(".");

test.describe("Rule authoring", () => {
  test.beforeAll(async ({ studio }) => {
    test.skip((await studio.approvalsMode()) !== "enabled", "these journeys assume approvals mode 'Require approval'");
  });

  test("a draft keeps its tags after Save as draft and reopening it", async ({ page, studio, cleanup, problems }, testInfo) => {
    const name = e2eName("draft-tags", testInfo.workerIndex);
    const tagKey = `e2e_${runTag()}_team`;
    let ruleId = "";

    await test.step("author a rule with a tag and save it as a draft", async () => {
      await startNewRule(page, {
        name,
        description: "Draft that carries a tag.",
        dimension: "Completeness",
        severity: "High",
        check: "is_not_null",
      });
      await addCustomTag(page, tagKey, "alpha");
      await page.getByRole("button", { name: "Save as draft" }).click();
      await page.waitForURL(/\/registry-rules\/(?!new)[^/?]+/);
      ruleId = new URL(page.url()).pathname.split("/").pop()!;
      cleanup.rule(ruleId);
      const rule = await studio.getRule(ruleId);
      expect(rule.status).toBe("draft");
      expect(rule.user_metadata[tagKey]).toBe("alpha");
    });

    for (const value of ["beta", "gamma"]) {
      await test.step(`change the tag to ${value}, save, and reopen the draft from the list`, async () => {
        await openRuleFromList(page, name);
        await openTagsEditor(page);
        const input = tagValueInput(page, tagKey);
        await expect(input).toHaveValue(/^(alpha|beta)$/);
        await input.fill(value);
        await page.getByRole("button", { name: "Save as draft" }).click();
        await expectToast(page, "Rule updated.");
        await expect.poll(async () => (await studio.getRule(ruleId)).user_metadata[tagKey]).toBe(value);

        // Reopening must show the saved value, not the copy cached before the save.
        await openRuleFromList(page, name);
        await openTagsEditor(page);
        await expect(tagValueInput(page, tagKey)).toHaveValue(value);
      });
    }
    await problems.settle();
    expect(problems.drain()).toEqual([]);
  });

  test("a pending rule's review actions sit in the banner, and Approve there publishes it", async ({
    page,
    api,
    studio,
    cleanup,
  }, testInfo) => {
    const name = e2eName("banner-approve", testInfo.workerIndex);
    const rule = { rule_id: await createDraftRule(api, { name, ...NOT_NULL }) };
    cleanup.rule(rule.rule_id);
    await studio.submitRule(rule.rule_id);

    await openStudio(page, `/registry-rules/${rule.rule_id}`);
    const banner = pendingBanner(page);
    await expect(banner).toBeVisible();
    await expect(banner).toContainText("Pending approval");
    for (const action of ["View changes", "Approve", "Reject"]) {
      await expect(banner.getByRole("button", { name: action, exact: true })).toBeVisible();
    }
    // The pending rule's own Save buttons are replaced by the banner's Approve.
    await expect(page.getByRole("button", { name: "Save as draft" })).toHaveCount(0);
    await expect(page.getByRole("button", { name: "Approve", exact: true })).toHaveCount(1);

    await banner.getByRole("button", { name: "Approve", exact: true }).click();
    await expectToast(page, "Rule approved and published.");
    await expect.poll(async () => (await studio.getRule(rule.rule_id)).status).toBe("approved");
    await expect(pendingBanner(page)).toHaveCount(0);
  });

  test("an approver edits a pending rule and approves it in one step", async ({ page, api, studio, cleanup }, testInfo) => {
    const name = e2eName("edit-and-approve", testInfo.workerIndex);
    const rule = { rule_id: await createDraftRule(api, { name, ...NOT_NULL, description: "Before the approver's edit." }) };
    cleanup.rule(rule.rule_id);
    await studio.submitRule(rule.rule_id);

    await openStudio(page, `/registry-rules/${rule.rule_id}`);
    const banner = pendingBanner(page);
    await expect(banner.getByRole("button", { name: "Approve", exact: true })).toBeVisible();

    const edited = `Edited by the approver ${runTag()}.`;
    await page.getByRole("tab", { name: "About" }).click();
    await page.getByPlaceholder("What this rule checks and why.").fill(edited);
    const editAndApprove = banner.getByRole("button", { name: "Edit and approve" });
    await expect(editAndApprove).toBeVisible();
    await editAndApprove.click();
    await expectToast(page, "Rule approved and published.");

    await expect.poll(async () => (await studio.getRule(rule.rule_id)).status).toBe("approved");
    const approved = await studio.getRule(rule.rule_id);
    expect(approved.user_metadata.description).toBe(edited);
  });

  test("Manual Test: Boolean cells use the app's dropdown and each row gets a verdict", async ({ page, api, cleanup }, testInfo) => {
    test.setTimeout(5 * 60_000);
    const name = e2eName("manual-boolean", testInfo.workerIndex);
    const ruleId = await createDraftRule(api, {
      name,
      mode: "sql",
      body: { predicate: "{{employed}} = true" },
      slots: [{ name: "employed", family: "boolean" }],
    });
    cleanup.rule(ruleId);

    await openStudio(page, `/registry-rules/${ruleId}`);
    await page.getByRole("tab", { name: "Test" }).click();
    const panel = page.getByRole("tabpanel", { name: "Test" });
    await expect(panel.getByRole("button", { name: "Manual Test" })).toBeVisible();

    // Two rows: true (passes) and false (fails). Boolean cells are the app's Radix select, not a native <select>.
    const inputGrid = panel.locator("table").first();
    while ((await inputGrid.locator("tbody tr").count()) < 2) await panel.getByRole("button", { name: "Add row" }).click();
    const cells = inputGrid.getByRole("combobox", { name: "Boolean value" });
    await expect(cells).toHaveCount(await inputGrid.locator("tbody tr").count());
    await expect(inputGrid.locator("select")).toHaveCount(0);
    for (const [i, value] of (["true", "false"] as const).entries()) {
      await cells.nth(i).click();
      await page.getByRole("option", { name: value, exact: true }).click();
      await expect(cells.nth(i)).toHaveText(value);
    }

    await panel.getByRole("button", { name: "Run test" }).click();
    const rows = inputGrid.locator("tbody tr");
    await expect(rows.nth(0)).toHaveClass(/bg-green-500/, { timeout: 4 * 60_000 });
    await expect(rows.nth(1)).toHaveClass(/bg-red-500/);
  });

  test("Table Test results have a column picker and a sticky header", async ({ page, api, cleanup }, testInfo) => {
    test.setTimeout(6 * 60_000);
    const rule = { rule_id: await createDraftRule(api, { name: e2eName("table-test-columns", testInfo.workerIndex), ...NOT_NULL }) };
    cleanup.rule(rule.rule_id);

    await openStudio(page, `/registry-rules/${rule.rule_id}`);
    await page.getByRole("tab", { name: "Test" }).click();
    await page.getByRole("button", { name: "Table Test" }).click();
    await pickFromCombobox(page, "Select catalogs…", CATALOG);
    await pickFromCombobox(page, "Select schemas…", SCHEMA);
    await pickFromCombobox(page, "Select tables…", TABLE_NAME);
    await page.getByRole("combobox").filter({ hasText: "Select a column…" }).click();
    await page.locator("[cmdk-item]").filter({ has: page.getByText("email", { exact: true }) }).click();
    await page.getByRole("button", { name: "Run test" }).click();

    const results = page.getByRole("table").filter({ has: page.locator("thead.sticky") });
    await expect(results).toBeVisible({ timeout: 5 * 60_000 });
    const header = (column: string) => results.locator("thead th", { hasText: new RegExp(`^${column}$`) });
    await expect(header("email")).toBeVisible();
    await expect(header("country")).toBeVisible();

    await test.step("hide and show a column from Edit View", async () => {
      await page.getByRole("button", { name: "Edit View" }).click();
      await page.getByRole("menuitemcheckbox", { name: "country" }).click();
      await page.keyboard.press("Escape");
      await expect(header("country")).toHaveCount(0);
      await expect(header("email")).toBeVisible();

      await page.getByRole("button", { name: "Edit View" }).click();
      await page.getByRole("menuitemcheckbox", { name: "country" }).click();
      await page.keyboard.press("Escape");
      await expect(header("country")).toBeVisible();
    });

    await test.step("the header stays in view while the results scroll", async () => {
      const box = results.locator("xpath=..");
      const scrollable = await box.evaluate((el) => el.scrollHeight > el.clientHeight + 10);
      test.skip(!scrollable, "the sample returned too few rows to scroll");
      await box.evaluate((el) => el.scrollTo({ top: el.scrollHeight }));
      const [boxTop, headTop] = await Promise.all([
        box.evaluate((el) => el.getBoundingClientRect().top),
        results.locator("thead").evaluate((el) => el.getBoundingClientRect().top),
      ]);
      expect(Math.abs(headTop - boxTop), "thead top vs scroll box top").toBeLessThan(3);
    });
  });

  test("a SQL rule's Variable Parameter is filled per mapping group on the apply page", async ({
    page,
    api,
    studio,
    cleanup,
  }, testInfo) => {
    test.setTimeout(3 * 60_000);
    const ruleName = e2eName("sql-max-length", testInfo.workerIndex);
    const rule = {
      rule_id: await createDraftRule(api, {
        name: ruleName,
        mode: "sql",
        body: { predicate: "length({{text}}) <= {{max_length}}" },
        slots: [{ name: "text", family: "text" }],
        parameters: [{ name: "max_length", type: "integer", value: null }],
      }),
    };
    cleanup.rule(rule.rule_id);
    await studio.submitRule(rule.rule_id);
    await studio.approveRule(rule.rule_id);
    const table = await studio.monitorTable(TABLE);
    cleanup.table(table.binding_id);
    // One application, two mapping groups: name and email.
    // Applying leaves an unbound parameter empty; saving the table later requires it.
    const applied = await api.post(`/api/v1/monitored-tables/${table.binding_id}/applied-rules`, {
      data: { rule_id: rule.rule_id, column_mapping: [{ text: "name" }, { text: "email" }] },
    });
    expect(applied.ok(), `apply rule: HTTP ${applied.status()} ${await applied.text()}`).toBe(true);

    await openStudio(page, `/monitored-tables/${table.binding_id}?tab=apply-rules`);
    await expect(page.getByText(ruleName).first()).toBeVisible({ timeout: 60_000 });
    const inputs = page.locator('[aria-label="max_length"] input');
    await expect(inputs).toHaveCount(2);
    await inputs.nth(0).fill("40");
    await inputs.nth(1).fill("80");
    await page.getByRole("button", { name: "Save as draft" }).click();
    await expectToast(page, "Applied rules saved as draft.");

    const saved = (await studio.getMonitoredTableDetail(table.binding_id)).applied_rules.find((r) => r.rule_id === rule.rule_id);
    expect(saved?.parameter_values).toEqual({
      [JSON.stringify({ text: "name" })]: { max_length: 40 },
      [JSON.stringify({ text: "email" })]: { max_length: 80 },
    });

    // The values survive a reload of the page.
    await page.reload();
    await expect(page.locator('[aria-label="max_length"] input')).toHaveCount(2, { timeout: 60_000 });
    await expect(page.locator('[aria-label="max_length"] input').nth(0)).toHaveValue("40");
    await expect(page.locator('[aria-label="max_length"] input').nth(1)).toHaveValue("80");
  });
});
