import type { Page } from "@playwright/test";

import { expect, test } from "../../fixtures";
import { e2eName, runTag } from "../../support/names";
import { dialogWithHeading, openStudio } from "../../support/ui";

// Journey: an approved registry rule is edited in place. Its unapproved edit is
// then compared with the approved version ("View changes"), and the History tab
// keeps the approved version and the saved draft step. Comparisons run through
// the same changes panel for rules, tables and collections, so only the rule
// surfaces are covered here.

/** Finds a registry rule's row on the Rules list by searching for its name. */
async function ruleRow(page: Page, name: string) {
  await openStudio(page, "/registry-rules");
  await page.getByPlaceholder("Search rules…").fill(name);
  const row = page.getByRole("row").filter({ hasText: name });
  await expect(row).toHaveCount(1);
  return row;
}

test.describe("Rule comparisons", () => {
  test.beforeAll(async ({ studio }) => {
    test.skip((await studio.approvalsMode()) !== "enabled", "these journeys assume approvals mode 'Require approval'");
  });

  test("edit an approved rule, compare it with the approved version, then read its history", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    const name = e2eName("compare-approved", testInfo.workerIndex);
    const editedDescription = `Edited by the Studio Playwright suite (${runTag()}).`;
    const rule = await studio.createPublishedRule({ name, fn: "is_not_null" });
    cleanup.rule(rule.rule_id);

    await test.step("edit the approved rule and save the change as a draft", async () => {
      await openStudio(page, `/registry-rules/${rule.rule_id}`);
      const description = page.getByPlaceholder("What this rule checks and why.");
      await description.fill(editedDescription);
      await page.getByRole("button", { name: "Save as draft" }).click();
      await expect(page.getByRole("button", { name: "Save as draft" })).toBeDisabled();
    });

    await test.step("the list shows the rule as modified since its approved version", async () => {
      const row = await ruleRow(page, name);
      await expect(row).toContainText(/Modified since/);
    });

    await test.step("View changes compares the approved version with the proposed edit", async () => {
      const row = await ruleRow(page, name);
      await row.getByRole("button", { name: "View changes" }).click();
      const dialog = dialogWithHeading(page, "Pending changes");
      await expect(dialog).toBeVisible();
      await expect(dialog.getByText("Proposed changes")).toBeVisible();
      // The approved version is the left side of the comparison; the removed and added lines show the edit.
      await expect(dialog.getByText("v1", { exact: true })).toBeVisible();
      await expect(dialog.getByText(`description: ${editedDescription}`)).toBeVisible();
      await page.keyboard.press("Escape");
      await expect(dialog).toBeHidden();
    });

    await test.step("History lists the approved version and the saved draft step", async () => {
      await openStudio(page, `/registry-rules/${rule.rule_id}`);
      await page.getByRole("tab", { name: "History" }).click();
      const timeline = page.getByRole("navigation", { name: "Version history" });
      await expect(timeline.getByText("Approved (v1)", { exact: true })).toBeVisible();
      await expect(timeline.getByText("Edited", { exact: true })).toBeVisible();
    });
  });
});
