import type { Locator, Page } from "@playwright/test";

import { expect, test } from "../../fixtures";
import { e2eName } from "../../support/names";
import {
  deleteSavedViewsNamed,
  savedViewsNamed,
} from "../../support/saved-views";
import { dialogWithHeading, openStudio } from "../../support/ui";

// Journey: personal saved views on the Rules page. A user changes the Edit View
// (hides the Dimensions filter), saves that as a new view, and then reloads,
// switches between Default and the saved view, makes it their default and
// deletes it. Only personal views are touched: organisation views and org
// defaults are shared with other specs on this deployment.

const DIMENSIONS_FILTER = "Dimensions";

/** Opens Edit View on the Rules page and switches to its Filters list. */
async function openFiltersMenu(page: Page): Promise<void> {
  await page.getByRole("button", { name: "Edit View", exact: true }).click();
  await page.getByRole("radio", { name: "Filters", exact: true }).click();
}

/** The Edit View's Saved Views entry; its text shows the view Studio loaded. */
function savedViewsEntry(page: Page): Locator {
  return page.getByRole("menuitem", { name: /Saved Views/ });
}

/** Reads the view Studio loaded from the top-level Edit View menu (its Saved Views entry shows the name). */
async function expectLoadedView(
  page: Page,
  name: string,
  loaded: boolean,
): Promise<void> {
  await page.getByRole("button", { name: "Edit View", exact: true }).click();
  if (loaded) await expect(savedViewsEntry(page)).toContainText(name);
  else await expect(savedViewsEntry(page)).not.toContainText(name);
  await page.keyboard.press("Escape");
}

/** Whether the Dimensions filter is on, read from the open Filters list. */
async function expectDimensionsFilter(page: Page, on: boolean): Promise<void> {
  await openFiltersMenu(page);
  await expect(
    page.getByRole("menuitemcheckbox", {
      name: DIMENSIONS_FILTER,
      exact: true,
    }),
  ).toHaveAttribute("aria-checked", on ? "true" : "false");
  await page.keyboard.press("Escape");
}

/** Opens Saved Views and returns the row for the view named *name*. */
async function openSavedViewRow(page: Page, name: string): Promise<Locator> {
  await page.getByRole("button", { name: "Edit View", exact: true }).click();
  await savedViewsEntry(page).click();
  const item = page.getByRole("menuitem").filter({ hasText: name }).first();
  await expect(item).toBeVisible();
  // The row wraps the name, the star and the "View actions" submenu; take the innermost wrapper.
  return page.locator("div").filter({ has: item }).last();
}

async function switchToView(page: Page, name: string): Promise<void> {
  await openSavedViewRow(page, name);
  await page.getByRole("menuitem").filter({ hasText: name }).first().click();
  // The menu stays open on the Saved Views page after a switch. Radix closes it on a
  // pointer press outside the menu, so press on blank page space (Escape only backs out a level).
  await page.mouse.click(600, 115);
}

/** Opens the "View actions" submenu of a saved view's row and picks *action*. */
async function viewAction(
  page: Page,
  name: string,
  action: string,
): Promise<void> {
  const row = await openSavedViewRow(page, name);
  await row.getByRole("menuitem", { name: "View actions" }).click();
  await page.getByRole("menuitem", { name: action, exact: true }).click();
}

test.describe("Saved views", () => {
  test("save, switch, default and delete a personal view on the Rules page", async ({
    page,
    api,
    cleanup,
  }, testInfo) => {
    test.slow();
    const viewName = e2eName("saved-view", testInfo.workerIndex);
    cleanup.defer(`delete saved view ${viewName}`, () =>
      deleteSavedViewsNamed(api, viewName),
    );

    await test.step("change the Edit View and save it as a new personal view", async () => {
      await openStudio(page, "/registry-rules");
      await openFiltersMenu(page);
      await page
        .getByRole("menuitemcheckbox", { name: DIMENSIONS_FILTER, exact: true })
        .click();
      await expect(
        page.getByRole("menuitemcheckbox", {
          name: DIMENSIONS_FILTER,
          exact: true,
        }),
      ).toHaveAttribute("aria-checked", "false");
      // Back to the Saved Views page, then "Save as new" (the dialog defaults to "Only me").
      await savedViewsEntry(page).click();
      await page
        .getByRole("menuitem", { name: "Save as new", exact: true })
        .click();
      const dialog = dialogWithHeading(page, "Save as new view");
      await dialog.getByPlaceholder("My Custom View").fill(viewName);
      await dialog.getByRole("radio", { name: "Only me" }).click();
      await dialog.getByRole("button", { name: "Save", exact: true }).click();
      await expect(dialog).toBeHidden();
      await expect
        .poll(
          () => savedViewsNamed(api, viewName).then((views) => views.length),
          { timeout: 15_000 },
        )
        .toBe(1);
    });

    await test.step("a reload loads Default, and switching to the saved view applies its filters", async () => {
      await openStudio(page, "/registry-rules");
      await expectDimensionsFilter(page, true);
      await switchToView(page, viewName);
      await expectLoadedView(page, viewName, true);
      await expectDimensionsFilter(page, false);
    });

    await test.step("switching back to Default restores the Dimensions filter", async () => {
      await switchToView(page, "Default");
      await expectLoadedView(page, viewName, false);
      await expectDimensionsFilter(page, true);
    });

    await test.step("setting the view as my default makes it load after a reload", async () => {
      await viewAction(page, viewName, "Set as my default");
      await openStudio(page, "/registry-rules");
      await expect
        .poll(async () => {
          await page
            .getByRole("button", { name: "Edit View", exact: true })
            .click();
          const text = (await savedViewsEntry(page).textContent()) ?? "";
          await page.keyboard.press("Escape");
          return text.includes(viewName);
        })
        .toBe(true);
      await expectDimensionsFilter(page, false);
    });

    await test.step("deleting the view removes it and the default falls back to Default", async () => {
      await viewAction(page, viewName, "Delete…");
      await page
        .getByRole("alertdialog")
        .getByRole("button", { name: "Delete", exact: true })
        .click();
      await expect
        .poll(() =>
          savedViewsNamed(api, viewName).then((views) => views.length),
        )
        .toBe(0);
      await openStudio(page, "/registry-rules");
      await expectLoadedView(page, viewName, false);
      await expectDimensionsFilter(page, true);
    });
  });
});
