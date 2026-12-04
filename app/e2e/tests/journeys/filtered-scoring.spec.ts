import type { Page } from "@playwright/test";

import { expect, test } from "../../fixtures";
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
// the run must fail rather than succeed.

const TABLE = "samples.tpcds_sf1.customer_address";
const TABLE_WITH_BAD_FILTER = "samples.tpcds_sf1.customer";

const FILTER_TEXAS = "ca_state = 'TX'";
const FILTER_OTHERS = "ca_state <> 'TX' OR ca_state IS NULL";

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
});
