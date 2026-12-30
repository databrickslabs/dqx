import type { Locator, Page } from "@playwright/test";

import { expect, test } from "../../fixtures";
import { e2eName, runTag } from "../../support/names";
import { openStudio } from "../../support/ui";

// Journey: the Rules page Status filter and Group by Status. The Status pill is
// hidden by default and is turned on from Edit View > Filters. Two rules are
// created with e2e names, one approved and one left as a draft; the filter must
// show only the matching one, and Group by Status lists groups in lifecycle order.

const STATUS_FILTER = "Statuses";

/** The Rules table row for a rule, by its (unique) name. */
function ruleRow(page: Page, name: string): Locator {
  return page.getByRole("row").filter({ hasText: name });
}

/** Chooses one entry of the Status select (its trigger shows the current choice). */
async function chooseStatus(
  page: Page,
  current: string,
  option: string,
): Promise<void> {
  await page.getByRole("combobox").filter({ hasText: current }).first().click();
  await page.getByRole("option", { name: option, exact: true }).click();
}

test.describe("Rules status filter", () => {
  test("enable the Status filter, filter to a status, and group by status", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    const approvedName = e2eName("status-approved", testInfo.workerIndex);
    const draftName = e2eName("status-draft", testInfo.workerIndex);

    const approved = await studio.createPublishedRule({
      name: approvedName,
      fn: "is_not_null",
      dimension: "Completeness",
    });
    cleanup.rule(approved.rule_id);
    // A rule that is only created stays a draft until it is submitted.
    const draft = await studio.createNativeRule({
      name: draftName,
      fn: "is_not_null",
      dimension: "Completeness",
    });
    cleanup.rule(draft.rule_id);

    await test.step("the Status filter is hidden until it is turned on in Edit View", async () => {
      await openStudio(page, "/registry-rules");
      await expect(
        page.getByRole("combobox").filter({ hasText: "All statuses" }),
      ).toHaveCount(0);

      await page
        .getByRole("button", { name: "Edit View", exact: true })
        .click();
      await page.getByRole("radio", { name: "Filters", exact: true }).click();
      const toggle = page.getByRole("menuitemcheckbox", {
        name: STATUS_FILTER,
        exact: true,
      });
      await expect(toggle).toHaveAttribute("aria-checked", "false");
      await toggle.click();
      await expect(toggle).toHaveAttribute("aria-checked", "true");
      // Group by is pinned but also hidden until it is turned on; it is needed below.
      const groupByToggle = page.getByRole("menuitemcheckbox", {
        name: "Group by",
        exact: true,
      });
      await groupByToggle.click();
      await expect(groupByToggle).toHaveAttribute("aria-checked", "true");
      await page.keyboard.press("Escape");

      await expect(
        page.getByRole("combobox").filter({ hasText: "All statuses" }),
      ).toBeVisible();
    });

    // Narrow the table to this run's rules. Both rules carry the run tag, so the
    // search keeps other journeys' rules out of view.
    await page.getByPlaceholder("Search rules…").fill(runTag());

    await test.step("filtering to Approved shows only the approved rule", async () => {
      await chooseStatus(page, "All statuses", "Approved");
      await expect(ruleRow(page, approvedName)).toBeVisible();
      await expect(ruleRow(page, draftName)).toHaveCount(0);
    });

    await test.step("filtering to Draft shows only the draft rule", async () => {
      await chooseStatus(page, "Approved", "Draft");
      await expect(ruleRow(page, draftName)).toBeVisible();
      await expect(ruleRow(page, approvedName)).toHaveCount(0);
    });

    await test.step("clearing the filter shows both rules again", async () => {
      await chooseStatus(page, "Draft", "All statuses");
      await expect(ruleRow(page, approvedName)).toBeVisible();
      await expect(ruleRow(page, draftName)).toBeVisible();
    });

    await test.step("Group by Status lists groups in lifecycle order", async () => {
      await page.getByRole("combobox", { name: "Group by" }).click();
      await page.getByRole("option", { name: "Status", exact: true }).click();

      // Group headers are the expandable rows; their text is the label plus a count badge.
      const headers = page.locator("tr button[aria-expanded]");
      await expect(headers.filter({ hasText: /^Approved/ })).toHaveCount(1);
      await expect(headers.filter({ hasText: /^Draft/ })).toHaveCount(1);

      const labels = (await headers.allTextContents()).map((text) =>
        text.replace(/\d+$/, "").trim(),
      );
      // Lifecycle order: Approved, Modified, Pending approval, Draft, Rejected, Deprecated.
      const lifecycle = [
        "Approved",
        "Modified",
        "Pending approval",
        "Draft",
        "Rejected",
        "Deprecated",
      ];
      const present = lifecycle.filter((label) => labels.includes(label));
      expect(labels.filter((label) => lifecycle.includes(label))).toEqual(
        present,
      );
      expect(present.indexOf("Approved")).toBeLessThan(
        present.indexOf("Draft"),
      );
    });
  });
});
