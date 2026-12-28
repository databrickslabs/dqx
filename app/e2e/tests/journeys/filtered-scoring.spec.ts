import type { Page } from "@playwright/test";

import { expect, test } from "../../fixtures";
import type { StudioApi } from "../../support/studio-api";
import { e2eName } from "../../support/names";
import {
  expectNewSuccessfulRun,
  expectToast,
  openStudio,
} from "../../support/ui";

// Journey: a row-level check with a filter is scored against the rows its filter
// selects, not every row in the table. Three rules run the same check on one
// table: one unfiltered, and two filters that split the table into complementary
// halves (state = TX, and everything else including NULL). The two halves must add
// up to the unfiltered total, so the assertion needs no knowledge of row counts.
// A second table gets a filter that references a column the table doesn't have;
// the run must fail rather than succeed. A filter that quotes the unit of a
// date function (dateadd('year', ...)) is not valid Spark SQL: that run fails too,
// and Runs History must say why (Spark error class and a hint). The same filter
// with the unit unquoted is valid, so its run succeeds. Finally, a filter entered
// where a rule is applied to a table replaces the rule's default filter: the two
// halves of the table again add up to the whole, and an invalid table-level filter
// fails the run instead of being ignored in favour of the default.

const TABLE = "samples.tpcds_sf1.customer_address";
const TABLE_WITH_BAD_FILTER = "samples.tpcds_sf1.customer";

const FILTER_TEXAS = "ca_state = 'TX'";
const FILTER_OTHERS = "ca_state <> 'TX' OR ca_state IS NULL";

// Spark rejects a quoted date-part unit; the unquoted form is the valid spelling.
const FILTER_QUOTED_UNIT =
  "c_birth_year < year(dateadd('year', -30, current_date()))";
const FILTER_UNQUOTED_UNIT =
  "c_birth_year < year(dateadd(YEAR, -30, current_date()))";

/** Starts the table's checks from the UI and returns the id of the run it creates. */
async function runTableFromUi(
  page: Page,
  studio: StudioApi,
  bindingId: string,
  tableFqn: string,
): Promise<string> {
  const before = await studio.runIdsFor(tableFqn);
  await openStudio(page, `/monitored-tables/${bindingId}`);
  await page
    .getByRole("group", { name: "Run this table's checks" })
    .getByRole("button", { name: /^Run now/ })
    .click();
  await expectToast(page, "Run started.");
  let runId: string | undefined;
  await expect
    .poll(
      async () => {
        runId = (await studio.listRuns()).find(
          (r) => r.source_table_fqn === tableFqn && !before.has(r.run_id),
        )?.run_id;
        return runId ?? "";
      },
      {
        message: "the run never appeared in Runs History",
        intervals: [5_000],
        timeout: 60_000,
      },
    )
    .not.toBe("");
  return runId!;
}

/** The by-rule row's tests total for a rule, parsed from its "total tests" cell. */
async function totalTestsFor(
  page: Page,
  rule: string,
): Promise<number | undefined> {
  const results = page.getByRole("tabpanel", { name: "Results" });
  await results.getByPlaceholder("Search rule…").fill(rule);
  const row = results
    .getByRole("button")
    .filter({ has: page.getByRole("cell", { name: rule, exact: true }) });
  // The by-rule table loads after the page does; give the row a moment to appear.
  const visible = await row
    .waitFor({ state: "visible", timeout: 10_000 })
    .then(() => true)
    .catch(() => false);
  if (!visible || (await row.count()) !== 1) return undefined;
  const text = (await row.getByRole("cell").nth(3).innerText())
    .replace(/,/g, "")
    .trim();
  return /^\d+$/.test(text) ? Number(text) : undefined;
}

test.describe("Filtered scoring", () => {
  test.beforeAll(async ({ studio }) => {
    test.skip(
      (await studio.approvalsMode()) !== "enabled",
      "these journeys assume approvals mode 'Require approval'",
    );
  });

  test("a filtered check is scored only on the rows its filter selects", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    test.slow();
    test.setTimeout(15 * 60_000);
    const workerIndex = testInfo.workerIndex;
    const everyRow = await studio.createPublishedRule({
      name: e2eName("zip-present-all-rows", workerIndex),
      fn: "is_not_null",
      dimension: "Completeness",
    });
    cleanup.rule(everyRow.rule_id);
    const texas = await studio.createPublishedRule({
      name: e2eName("zip-present-texas", workerIndex),
      fn: "is_not_null",
      filter: FILTER_TEXAS,
      dimension: "Completeness",
    });
    cleanup.rule(texas.rule_id);
    const others = await studio.createPublishedRule({
      name: e2eName("zip-present-other-states", workerIndex),
      fn: "is_not_null",
      filter: FILTER_OTHERS,
      dimension: "Completeness",
    });
    cleanup.rule(others.rule_id);

    const table = await studio.approvedTable(TABLE, [
      { ruleId: everyRow.rule_id, column: "ca_zip" },
      { ruleId: texas.rule_id, column: "ca_zip" },
      { ruleId: others.rule_id, column: "ca_zip" },
    ]);
    cleanup.table(table.binding_id);

    const names = {
      everyRow: everyRow.user_metadata.name as string,
      texas: texas.user_metadata.name as string,
      others: others.user_metadata.name as string,
    };

    await test.step("run the table's approved checks", async () => {
      const before = await studio.runIdsFor(TABLE);
      await openStudio(page, `/monitored-tables/${table.binding_id}`);
      await page
        .getByRole("group", { name: "Run this table's checks" })
        .getByRole("button", { name: /^Run now/ })
        .click();
      await expectToast(page, "Run started.");
      await expectNewSuccessfulRun(page, studio, TABLE, before);
    });

    await test.step("the filtered rules count only the rows their filters select", async () => {
      await openStudio(
        page,
        `/monitored-tables/${table.binding_id}?tab=results`,
      );
      // Scores are computed after the run reports success; reload until this run's
      // rules have both totals and they agree (the halves add up to the whole).
      await expect
        .poll(
          async () => {
            await page.reload();
            await expect(page.getByText("A run is in progress.")).toBeHidden({
              timeout: 60_000,
            });
            await expect(
              page.getByRole("tabpanel", { name: "Results" }),
            ).toContainText("Overall score", { timeout: 30_000 });
            const all = await totalTestsFor(page, names.everyRow);
            const tx = await totalTestsFor(page, names.texas);
            const rest = await totalTestsFor(page, names.others);
            if (all === undefined || tx === undefined || rest === undefined)
              return false;
            return tx > 0 && tx < all && tx + rest === all;
          },
          {
            message:
              "filtered rules never showed totals that split the unfiltered total",
            intervals: [5_000],
            timeout: 5 * 60_000,
          },
        )
        .toBe(true);
    });
  });

  test("a filter that references a missing column fails the run", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    test.slow();
    test.setTimeout(15 * 60_000);
    const badFilter = await studio.createPublishedRule({
      name: e2eName("filter-missing-column", testInfo.workerIndex),
      fn: "is_not_null",
      filter: "no_such_column = 1",
      dimension: "Completeness",
    });
    cleanup.rule(badFilter.rule_id);
    const table = await studio.approvedTable(TABLE_WITH_BAD_FILTER, [
      { ruleId: badFilter.rule_id, column: "c_customer_id" },
    ]);
    cleanup.table(table.binding_id);

    const before = await studio.runIdsFor(TABLE_WITH_BAD_FILTER);
    await openStudio(page, `/monitored-tables/${table.binding_id}`);
    await page
      .getByRole("group", { name: "Run this table's checks" })
      .getByRole("button", { name: /^Run now/ })
      .click();
    await expectToast(page, "Run started.");

    let runId: string | undefined;
    await expect
      .poll(
        async () => {
          runId = (await studio.listRuns()).find(
            (r) =>
              r.source_table_fqn === TABLE_WITH_BAD_FILTER &&
              !before.has(r.run_id),
          )?.run_id;
          return runId ?? "";
        },
        {
          message: "the run never appeared in Runs History",
          intervals: [5_000],
          timeout: 60_000,
        },
      )
      .not.toBe("");

    expect(await studio.waitForRunStatus(runId!)).toBe("FAILED");

    await openStudio(page, "/runs-history");
    await expect(
      page.getByRole("row").filter({ hasText: TABLE_WITH_BAD_FILTER }).first(),
    ).toContainText("Failed");
  });
  test("a filter with a quoted date unit fails the run and says why", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    test.slow();
    test.setTimeout(15 * 60_000);
    const rule = await studio.createPublishedRule({
      name: e2eName("filter-quoted-date-unit", testInfo.workerIndex),
      fn: "is_not_null",
      filter: FILTER_QUOTED_UNIT,
      dimension: "Completeness",
    });
    cleanup.rule(rule.rule_id);
    const table = await studio.approvedTable(TABLE_WITH_BAD_FILTER, [
      { ruleId: rule.rule_id, column: "c_customer_id" },
    ]);
    cleanup.table(table.binding_id);

    const runId = await runTableFromUi(
      page,
      studio,
      table.binding_id,
      TABLE_WITH_BAD_FILTER,
    );
    expect(await studio.waitForRunStatus(runId)).toBe("FAILED");

    await openStudio(page, "/runs-history");
    await expect(page.getByText("Loading...")).toBeHidden({ timeout: 60_000 });
    const row = page
      .getByRole("row")
      .filter({ hasText: TABLE_WITH_BAD_FILTER })
      .first();
    await expect(row).toContainText("Failed");
    await row.click();
    const failure = page
      .getByText("Run failed", { exact: true })
      .locator("xpath=..");
    await expect(failure).toContainText(/the filter could not be analysed/);
    await expect(failure).toContainText(
      "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
    );
    await expect(failure).toContainText("must be written without quotes");
    // The error names the rule, never the filter text.
    await expect(failure).toContainText(rule.user_metadata.name as string);
    await expect(failure).not.toContainText("c_birth_year");
  });

  test("the same filter with an unquoted date unit runs successfully", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    test.slow();
    test.setTimeout(15 * 60_000);
    const rule = await studio.createPublishedRule({
      name: e2eName("filter-unquoted-date-unit", testInfo.workerIndex),
      fn: "is_not_null",
      filter: FILTER_UNQUOTED_UNIT,
      dimension: "Completeness",
    });
    cleanup.rule(rule.rule_id);
    const table = await studio.approvedTable(TABLE_WITH_BAD_FILTER, [
      { ruleId: rule.rule_id, column: "c_customer_id" },
    ]);
    cleanup.table(table.binding_id);

    const runId = await runTableFromUi(
      page,
      studio,
      table.binding_id,
      TABLE_WITH_BAD_FILTER,
    );
    expect(await studio.waitForRunStatus(runId)).toBe("SUCCESS");
  });
  test("a table-level row filter replaces the rule's default filter", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    test.slow();
    test.setTimeout(15 * 60_000);
    const workerIndex = testInfo.workerIndex;
    const everyRow = await studio.createPublishedRule({
      name: e2eName("override-all-rows", workerIndex),
      fn: "is_not_null",
      dimension: "Completeness",
    });
    cleanup.rule(everyRow.rule_id);
    // Both rules default to Texas only; one keeps it, the other is applied with the complement.
    const keepsDefault = await studio.createPublishedRule({
      name: e2eName("override-keeps-default", workerIndex),
      fn: "is_not_null",
      filter: FILTER_TEXAS,
      dimension: "Completeness",
    });
    cleanup.rule(keepsDefault.rule_id);
    const overridden = await studio.createPublishedRule({
      name: e2eName("override-replaced", workerIndex),
      fn: "is_not_null",
      filter: FILTER_TEXAS,
      dimension: "Completeness",
    });
    cleanup.rule(overridden.rule_id);

    const table = await studio.approvedTable(TABLE, [
      { ruleId: everyRow.rule_id, column: "ca_zip" },
      { ruleId: keepsDefault.rule_id, column: "ca_zip" },
      {
        ruleId: overridden.rule_id,
        column: "ca_zip",
        rowFilter: FILTER_OTHERS,
      },
    ]);
    cleanup.table(table.binding_id);

    const names = {
      everyRow: everyRow.user_metadata.name as string,
      keepsDefault: keepsDefault.user_metadata.name as string,
      overridden: overridden.user_metadata.name as string,
    };

    await test.step("run the table's approved checks", async () => {
      const runId = await runTableFromUi(page, studio, table.binding_id, TABLE);
      expect(await studio.waitForRunStatus(runId)).toBe("SUCCESS");
    });

    await test.step("the table-level filter, not the default, selects the rows", async () => {
      await openStudio(
        page,
        `/monitored-tables/${table.binding_id}?tab=results`,
      );
      // The Texas rows plus the complement make up the table, so the rule that
      // kept its default and the one that replaced it must add up to the unfiltered total.
      // If the table-level filter were ignored, both would count only the Texas rows.
      await expect
        .poll(
          async () => {
            await page.reload();
            await expect(page.getByText("A run is in progress.")).toBeHidden({
              timeout: 60_000,
            });
            await expect(
              page.getByRole("tabpanel", { name: "Results" }),
            ).toContainText("Overall score", { timeout: 30_000 });
            const all = await totalTestsFor(page, names.everyRow);
            const texas = await totalTestsFor(page, names.keepsDefault);
            const replaced = await totalTestsFor(page, names.overridden);
            if (
              all === undefined ||
              texas === undefined ||
              replaced === undefined
            )
              return false;
            return texas > 0 && replaced > 0 && texas + replaced === all;
          },
          {
            message:
              "the table-level filter never replaced the rule's default filter",
            intervals: [5_000],
            timeout: 5 * 60_000,
          },
        )
        .toBe(true);
    });
  });

  test("an invalid table-level row filter fails the run instead of being ignored", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    test.slow();
    test.setTimeout(15 * 60_000);
    // The rule's own default filter is valid, so the run can only fail through the table-level one.
    const rule = await studio.createPublishedRule({
      name: e2eName("override-invalid-filter", testInfo.workerIndex),
      fn: "is_not_null",
      filter: "c_birth_year > 0",
      dimension: "Completeness",
    });
    cleanup.rule(rule.rule_id);
    const table = await studio.approvedTable(TABLE_WITH_BAD_FILTER, [
      {
        ruleId: rule.rule_id,
        column: "c_customer_id",
        rowFilter: "no_such_column = 1",
      },
    ]);
    cleanup.table(table.binding_id);

    const runId = await runTableFromUi(
      page,
      studio,
      table.binding_id,
      TABLE_WITH_BAD_FILTER,
    );
    expect(await studio.waitForRunStatus(runId)).toBe("FAILED");
  });
});
