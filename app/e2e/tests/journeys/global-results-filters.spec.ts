import type { Page } from "@playwright/test";

import { expect, test } from "../../fixtures";
import { openStudio } from "../../support/ui";

// Journey: the Global Results page (Results in the sidebar). Its Edit View is
// Filters-only; "Outcomes" was renamed "Alerts", and the Owner, Collection and
// DQ score filter bubbles are hidden until they are turned on. This is read-only
// apart from the view state, which is reset at the end and never saved.

/** Opens Edit View and returns the open filters menu (Global Results has no Columns list). */
async function openFilterMenu(page: Page): Promise<void> {
  await page.getByRole("button", { name: "Edit View", exact: true }).click();
  await expect(
    page.getByRole("menuitemcheckbox", { name: "Alerts", exact: true }),
  ).toBeVisible();
}

function filterToggle(page: Page, name: string) {
  return page.getByRole("menuitemcheckbox", { name, exact: true });
}

test.describe("Global Results filters", () => {
  test("Alerts is the renamed outcome filter, and Owner, Collection and DQ score can be enabled", async ({
    page,
  }) => {
    await openStudio(page, "/results");

    await test.step("the Edit View lists Alerts (not Outcomes) and the new bubbles start hidden", async () => {
      await openFilterMenu(page);
      await expect(
        page.getByRole("menuitemcheckbox", { name: "Outcomes", exact: true }),
      ).toHaveCount(0);
      await expect(filterToggle(page, "Alerts")).toHaveAttribute(
        "aria-checked",
        "true",
      );
      for (const name of ["Owner", "Collection", "DQ score"]) {
        await expect(filterToggle(page, name)).toHaveAttribute(
          "aria-checked",
          "false",
        );
      }
      await page.keyboard.press("Escape");
    });

    await test.step("enabling Owner, Collection and DQ score adds their bubbles", async () => {
      await openFilterMenu(page);
      for (const name of ["Owner", "Collection", "DQ score"]) {
        await filterToggle(page, name).click();
        await expect(filterToggle(page, name)).toHaveAttribute(
          "aria-checked",
          "true",
        );
      }
      await page.keyboard.press("Escape");

      for (const name of ["Owner", "Collection", "DQ score", "Alerts"]) {
        await expect(
          page
            .getByRole("combobox")
            .filter({ hasText: name })
            .or(page.getByRole("button", { name }))
            .first(),
        ).toBeVisible();
      }
    });

    await test.step("the view state is reset so nothing is left saved or dirty", async () => {
      await openFilterMenu(page);
      await page.getByRole("menuitem", { name: /Saved Views/ }).click();
      await page.getByRole("menuitem", { name: "Reset", exact: true }).click();
      await page.keyboard.press("Escape");
      await openFilterMenu(page);
      await expect(filterToggle(page, "Owner")).toHaveAttribute(
        "aria-checked",
        "false",
      );
      await page.keyboard.press("Escape");
    });
  });
});
