import { expect, test } from "../../fixtures";
import {
  columnCells,
  createViewViaApi,
  deleteViewsTagged,
  mockListScores,
  pickOption,
} from "../../support/edge-views";
import { knownBug } from "../../support/known-bugs";
import { e2eName, runTag } from "../../support/names";
import {
  closeEditView,
  deleteViewInUi,
  editViewButton,
  expectLoadedView,
  flipToggle,
  listSavedViews,
  openEditViewList,
  openOverview,
  openSavedViews,
  savedViewsEntry,
  savedViewsSection,
  saveAsNewView,
  switchToView,
  viewAction,
  viewToggle,
} from "../../support/saved-views-pages";
import { dialogWithHeading } from "../../support/ui";

// Edge cases around the 0.1.3 saved views (#1682) and the list pages they drive:
// odd view names, saved values that no longer match anything, views combined with
// the Status filter and Group by (#1720), hiding every column (#1729), navigation and
// deleting the active default, and the DQ score filter. Only personal views are
// created here; org-wide cases live in isolated/edge-views-shared.spec.ts.

const SEARCH_PAGES = [
  { label: "Tables", path: "/monitored-tables", key: "monitored_tables", search: "Search tables…" },
  { label: "Rules", path: "/registry-rules", key: "registry_rules", search: "Search rules…" },
  { label: "Collections", path: "/collections", key: "collections", search: "Search collections…" },
  { label: "Schedules", path: "/schedules", key: "schedules", search: "Search schedules" },
] as const;

test.describe("Saved views edge cases", () => {
  for (const target of SEARCH_PAGES) {
    test(`search typed before the saved views load is kept on ${target.label}`, async ({ page, problems }) => {
      // Hold the saved-views list until the user has typed, as on a slow connection.
      let release!: () => void;
      const gate = new Promise<void>((resolve) => (release = resolve));
      await page.route(/\/api\/v1\/saved-views\?/, async (route) => {
        await gate;
        await route.fallback();
      });
      await openOverview(page, target.path);
      const searchBox = page.getByPlaceholder(target.search, { exact: true });
      await searchBox.fill("typed-before-views-load");
      const listed = page.waitForResponse((res) => res.url().includes("/api/v1/saved-views?"));
      release();
      expect((await listed).ok()).toBe(true);
      await problems.settle();

      // BUG: useSavedViews adopts the resolved default view the moment the list
      // arrives and replaces the working state, so whatever was typed or picked
      // before then is wiped (seen live without any delay: ~200ms after page load).
      await knownBug(`${target.label}: input typed before the saved views list loads is wiped when it arrives`, () =>
        expect(searchBox).toHaveValue("typed-before-views-load", { timeout: 2_000 }),
      );
      expect(problems.drain(), "browser errors or 5xx responses").toEqual([]);
    });
  }

  for (const target of [
    { label: "Tables", path: "/monitored-tables", list: /\/api\/v1\/monitored-tables(\?.*)?$/ },
    { label: "Collections", path: "/collections", list: /\/api\/v1\/data-products(\?.*)?$/ },
  ]) {
    test(`the DQ score filter agrees with the score shown on ${target.label}`, async ({ page, studio, cleanup, problems }, testInfo) => {
      // Scores are mocked, so any two rows will do; collections are cheap to create, so
      // that page always has its own (tables are skipped when fewer than two are monitored).
      if (target.label === "Collections") {
        for (const label of ["score-a", "score-b"]) {
          const collection = await studio.createCollection(e2eName(`edge-views-${label}`, testInfo.workerIndex));
          cleanup.defer(`delete collection ${collection.product_id}`, () => studio.deleteCollection(collection.product_id));
        }
      }
      // 74.6% and 24.96% are shown rounded, as "75%" and "25%"; the first two rows get them.
      await mockListScores(page, target.list, [0.746, 0.2496, 0.9996, 0.5]);
      await openOverview(page, target.path);
      await problems.settle();
      test.skip((await page.locator("tbody tr").count()) < 2, `needs at least two ${target.label.toLowerCase()} on the deployment`);

      await pickOption(page, "Any DQ score", "75–100%");
      const high = await columnCells(page, "DQ Score");
      await pickOption(page, "75–100%", "50–75%");
      const mid = await columnCells(page, "DQ Score");
      await pickOption(page, "50–75%", "0–25%");
      const low = await columnCells(page, "DQ Score");

      // BUG: the label rounds (Math.round) but the bucket compares the raw score, so a
      // table showing "75%" is listed under 50–75% and missing from 75–100%, and one
      // showing "25%" is listed under 0–25%.
      await knownBug(`${target.label}: a score shown as 75% falls in the 50–75% bucket (label rounds, filter doesn't)`, async () => {
        expect(high, "75–100% rows").toContain("75%");
        expect(mid, "50–75% rows").not.toContain("75%");
        expect(low, "0–25% rows").not.toContain("25%");
      });
      await problems.settle();
      expect(problems.drain(), "browser errors or 5xx responses").toEqual([]);
    });
  }

  test("view names: blank, HTML-like, duplicate in another case, and the length limit", async ({
    page,
    api,
    problems,
    cleanup,
  }, testInfo) => {
    const tag = e2eName("names", testInfo.workerIndex);
    cleanup.defer("delete views", () => deleteViewsTagged(api, "collections", tag));
    const dialogs: string[] = [];
    page.on("dialog", (dialog) => {
      dialogs.push(dialog.message());
      void dialog.dismiss();
    });
    await openOverview(page, "/collections");

    const openSaveDialog = async () => {
      await openSavedViews(page);
      await page.getByRole("menuitem", { name: "Save as new", exact: true }).click();
      const dialog = dialogWithHeading(page, "Save as new view");
      await expect(dialog).toBeVisible();
      return dialog;
    };
    const nameError = (dialog: ReturnType<typeof dialogWithHeading>) => dialog.locator("p[id$='-error']");

    await test.step("a whitespace-only name can't be saved", async () => {
      const dialog = await openSaveDialog();
      await dialog.getByPlaceholder("My Custom View").fill("   \t  ");
      await expect(dialog.getByRole("button", { name: "Save", exact: true })).toBeDisabled();
      await page.keyboard.press("Escape");
      await closeEditView(page);
    });

    const htmlName = `<img src=x onerror=alert(1)> ${tag}`;
    await test.step("an HTML-like name is saved and shown as plain text", async () => {
      await saveAsNewView(page, htmlName);
      await openSavedViews(page);
      await expect(savedViewsSection(page, "My views").getByRole("menuitem", { name: htmlName, exact: true })).toBeVisible();
      await expect(page.getByRole("menu").locator("img[src='x']")).toHaveCount(0);
      await closeEditView(page);
      await expectLoadedView(page, htmlName);
      expect(dialogs, "no script ran").toEqual([]);
    });

    await test.step("the same name in another case is rejected inline", async () => {
      const dialog = await openSaveDialog();
      await dialog.getByPlaceholder("My Custom View").fill(htmlName.toUpperCase());
      await expect(nameError(dialog)).toHaveText("A view with this name already exists");
      await dialog.getByRole("button", { name: "Save", exact: true }).click();
      await expect(dialog).toBeVisible();
      await page.keyboard.press("Escape");
      await closeEditView(page);
    });

    await test.step("80 characters is allowed and 81 is not", async () => {
      const exactly80 = `${tag} ${"y".repeat(80 - tag.length - 1)}`;
      let dialog = await openSaveDialog();
      await dialog.getByPlaceholder("My Custom View").fill(`${exactly80}z`);
      await expect(nameError(dialog)).toHaveText("Use 80 characters or fewer");
      await page.keyboard.press("Escape");
      await closeEditView(page);
      dialog = await openSaveDialog();
      await dialog.getByPlaceholder("My Custom View").fill(exactly80);
      await dialog.getByRole("button", { name: "Save", exact: true }).click();
      await expect(dialog).toBeHidden();
      await closeEditView(page);
    });

    const names = (await listSavedViews(api, "collections")).views.filter((v) => v.name.includes(tag)).map((v) => v.name);
    expect(names.sort()).toEqual([`${tag} ${"y".repeat(80 - tag.length - 1)}`, htmlName].sort());
    await problems.settle();
    expect(problems.drain(), "browser errors or 5xx responses").toEqual([]);
  });

  test("a view whose saved values match nothing loads with those filters cleared", async ({
    page,
    api,
    studio,
    problems,
    cleanup,
  }, testInfo) => {
    const tag = e2eName("stale", testInfo.workerIndex);
    cleanup.defer("delete Tables views", () => deleteViewsTagged(api, "monitored_tables", tag));
    cleanup.defer("delete Results views", () => deleteViewsTagged(api, "global_results", tag));

    await test.step("Tables: an owner, catalog, schema, score and group that don't exist", async () => {
      const name = `${tag} ghost`;
      await createViewViaApi(api, "monitored_tables", name, {
        owner: "nobody@example.invalid",
        catalog: "no_such_catalog",
        schema: "no_such_schema",
        dqScore: "not-a-bucket",
        groupBy: "not-a-group",
      });
      await openOverview(page, "/monitored-tables");
      await switchToView(page, name);
      await expectLoadedView(page, name);
      for (const pill of ["All catalogs", "All schemas", "All owners", "Any DQ score"]) {
        await expect(page.getByRole("combobox").filter({ hasText: pill }), pill).toHaveCount(1);
      }
      // Clearing the stale values is not an unsaved edit.
      await editViewButton(page).click();
      await expect(savedViewsEntry(page).getByRole("img", { name: "Unsaved changes" })).toHaveCount(0);
      await closeEditView(page);
    });

    await test.step("Global Results: a view on a collection that was then deleted", async () => {
      const collection = await studio.createCollection(`${tag}-gone`);
      let deleted = false;
      cleanup.defer("delete collection", async () => {
        if (!deleted) await studio.deleteCollection(collection.product_id);
      });
      const name = `${tag} gone-collection`;
      await createViewViaApi(api, "global_results", name, { collection: [collection.product_id] });
      await studio.deleteCollection(collection.product_id);
      deleted = true;

      await openOverview(page, "/results");
      await switchToView(page, name);
      await expectLoadedView(page, name);
      await openEditViewList(page, "Filters", false);
      const collectionToggle = viewToggle(page, "Collection");
      if ((await collectionToggle.getAttribute("aria-checked")) !== "true") await collectionToggle.click();
      await closeEditView(page);
      await expect(page.getByRole("combobox").filter({ hasText: "All collections" })).toHaveCount(1);
      await expect(page.getByText(/^Organization-wide score across \d+ tables?$/i)).toBeVisible();
    });

    await problems.settle();
    expect(problems.drain(), "browser errors or 5xx responses").toEqual([]);
  });

  test("Rules: Status filter, Group by Status and search are saved together; every column can be hidden", async ({
    page,
    api,
    studio,
    problems,
    cleanup,
  }, testInfo) => {
    test.slow();
    const tag = e2eName("combo", testInfo.workerIndex);
    cleanup.defer("delete views", () => deleteViewsTagged(api, "registry_rules", tag));
    const draft = await studio.createNativeRule({ name: `${tag}-draft`, fn: "is_not_null" });
    cleanup.rule(draft.rule_id);
    // The Columns list runs past a 720px viewport, so make every toggle reachable.
    await page.setViewportSize({ width: 1280, height: 1300 });
    const search = page.getByPlaceholder("Search rules…", { exact: true });
    const combo = `${tag} draft-by-status`;

    await test.step("turn on Statuses and Group by, filter to Draft, group by Status, search, save", async () => {
      await openOverview(page, "/registry-rules");
      await openEditViewList(page, "Filters");
      for (const name of ["Statuses", "Group by"]) {
        const toggle = viewToggle(page, name);
        if ((await toggle.getAttribute("aria-checked")) !== "true") await toggle.click();
        await expect(toggle).toHaveAttribute("aria-checked", "true");
      }
      await closeEditView(page);
      await search.fill(runTag());
      await pickOption(page, "All statuses", "Draft");
      await page.getByRole("combobox", { name: "Group by" }).click();
      await page.getByRole("option", { name: "Status", exact: true }).click();
      await expect(page.locator("tr button[aria-expanded]").filter({ hasText: /^Draft/ })).toHaveCount(1);
      await saveAsNewView(page, combo);
      const [saved] = (await listSavedViews(api, "registry_rules")).views.filter((v) => v.name === combo);
      expect(saved.payload?.values).toMatchObject({ search: runTag(), status: "draft", groupBy: "status" });
    });

    await test.step("after a reload, switching to the view restores all three", async () => {
      await page.reload();
      await expect(editViewButton(page)).toBeVisible();
      await switchToView(page, combo);
      await expect(search).toHaveValue(runTag());
      await expect(page.getByRole("combobox").filter({ hasText: "Draft" })).toHaveCount(1);
      await expect(page.getByRole("combobox", { name: "Group by" })).toHaveText("Status");
      const groups = (await page.locator("tr button[aria-expanded]").allTextContents()).map((t) => t.replace(/\d+$/, "").trim());
      expect(groups).toEqual(["Draft"]);
    });

    const bare = `${tag} name-only`;
    await test.step("hiding every column that can be hidden leaves Name, and survives a reload", async () => {
      await switchToView(page, "Default");
      await openEditViewList(page, "Columns");
      const toggles = page.getByRole("menu").getByRole("menuitemcheckbox");
      for (const toggle of await toggles.all()) {
        const locked = (await toggle.getAttribute("aria-disabled")) === "true";
        if (!locked && (await toggle.getAttribute("aria-checked")) === "true") await toggle.click();
      }
      await closeEditView(page);
      const visible = (await page.getByRole("columnheader").allTextContents()).map((h) => h.trim()).filter(Boolean);
      expect(visible).toEqual(["Name"]);
      await saveAsNewView(page, bare);
      await page.reload();
      await expect(editViewButton(page)).toBeVisible();
      await switchToView(page, bare);
      expect((await page.getByRole("columnheader").allTextContents()).map((h) => h.trim()).filter(Boolean)).toEqual(["Name"]);
      await switchToView(page, "Default");
      await expect(page.getByRole("columnheader", { name: "Actions", exact: true })).toBeVisible();
    });

    await problems.settle();
    expect(problems.drain(), "browser errors or 5xx responses").toEqual([]);
  });

  test("Tables: the view survives opening a table and going back; deleting it while it is my default falls back to Default", async ({
    page,
    api,
    problems,
    cleanup,
  }, testInfo) => {
    const tag = e2eName("nav", testInfo.workerIndex);
    cleanup.defer("delete views", () => deleteViewsTagged(api, "monitored_tables", tag));
    // Restore the personal default even if the test stops half-way.
    const defaultBefore = (await listSavedViews(api, "monitored_tables")).views.find((v) => v.is_my_default)?.id ?? null;
    cleanup.defer("restore my default", async () => {
      const res = await api.put("/api/v1/saved-views/defaults/me", { data: { page: "monitored_tables", view_id: defaultBefore } });
      if (!res.ok() && res.status() !== 404) throw new Error(`restore my default: HTTP ${res.status()}`);
    });
    const name = `${tag} no-version`;

    await openOverview(page, "/monitored-tables");
    await expect(page.locator("tbody tr").first()).toBeVisible();
    await flipToggle(page, "Columns", "Version");
    await saveAsNewView(page, name);

    await test.step("open a table, go back: still on the view", async () => {
      await page.locator("tbody tr").first().click();
      await page.waitForURL(/\/monitored-tables\/[^/?]+/);
      await page.goBack();
      await expect(editViewButton(page)).toBeVisible();
      await expectLoadedView(page, name);
      await expect(page.getByRole("columnheader", { name: "Version", exact: true })).toHaveCount(0);
    });

    await test.step("an unsaved change is dropped, not kept, when switching away and back", async () => {
      await flipToggle(page, "Columns", "Version");
      await editViewButton(page).click();
      await expect(savedViewsEntry(page).getByRole("img", { name: "Unsaved changes" })).toBeVisible();
      await closeEditView(page);
      await switchToView(page, "Default");
      await switchToView(page, name);
      await expect(page.getByRole("columnheader", { name: "Version", exact: true })).toHaveCount(0);
    });

    await test.step("make it my default, then delete it while it is showing", async () => {
      await viewAction(page, name, "Set as my default");
      await expect
        .poll(async () => {
          const list = await listSavedViews(api, "monitored_tables");
          return list.views.find((v) => v.id === list.effective_default_id)?.name;
        })
        .toBe(name);
      await closeEditView(page);
      await deleteViewInUi(page, name);
      await expectLoadedView(page, "Default");
      const list = await listSavedViews(api, "monitored_tables");
      expect(list.views.find((v) => v.id === list.effective_default_id)?.is_builtin).toBe(true);
      await page.reload();
      await expect(editViewButton(page)).toBeVisible();
      await expectLoadedView(page, "Default");
      await expect(page.getByRole("columnheader", { name: "Version", exact: true })).toBeVisible();
    });

    await problems.settle();
    expect(problems.drain(), "browser errors or 5xx responses").toEqual([]);
  });
});
