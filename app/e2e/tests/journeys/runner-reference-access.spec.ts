import { expect, test } from "../../fixtures";
import { e2eName } from "../../support/names";
import { startNewRule } from "../../support/ui";

// Journey: a SQL rule whose query JOINs another table reads that table as the
// task-runner service principal when it runs. Studio checks that access while
// the rule is being written and shows an advisory notice. The notice never
// blocks saving: the rule can still be saved as a draft. The notice can show
// three states, depending on the deployment: access missing (with GRANT
// statements), access blocked for a table the task runner can't read yet, or
// access that couldn't be checked (warehouse, permissions or setup).

// Joins system.access.audit. The task-runner service principal has no grant on the
// system catalog in the deployment this runs against, so Studio reports missing
// access with the GRANT statements. Tables the runner can read (samples.*) show no notice.
const JOIN_QUERY =
  "SELECT COUNT(*) > 0 AS condition FROM samples.tpcds_sf1.store s " +
  "JOIN system.access.audit a ON a.request_id = CAST(s.s_store_sk AS STRING) " +
  "WHERE s.s_number_employees < 0";

const MISSING_ACCESS_TITLE = "The task runner needs access first";

test.describe("Task-runner access for tables a rule reads", () => {
  test("a SQL rule that joins another table shows the access notice and still saves as a draft", async ({
    page,
    studio,
    cleanup,
  }, testInfo) => {
    const name = e2eName("store-nation-join", testInfo.workerIndex);

    await test.step("write the joining query as a table-level SQL rule", async () => {
      const panel = await startNewRule(page, {
        name,
        description: "Stores whose headcount is negative must not exist.",
        dimension: "Consistency",
        severity: "High",
        check: "__sql_condition__",
      });
      // No column variables: the query names its own tables.
      await panel.getByRole("button", { name: "Remove" }).first().click();
      await panel.locator(".cm-content").first().click();
      await page.keyboard.type(JOIN_QUERY);
      await panel.getByRole("radio", { name: "Table-level" }).click();
    });

    await test.step("the task-runner access notice renders, advisory only", async () => {
      // The check runs after the query settles (debounced), so allow for the warehouse round trip.
      const notice = page.getByRole("alert").filter({ hasText: MISSING_ACCESS_TITLE });
      await expect(notice).toBeVisible({ timeout: 60_000 });
      // It names the missing grant on the system catalog, with a retry control.
      await expect(notice).toContainText(/needs USE CATALOG on system/);
      // The notice is an advisory box: it has no dismiss control that blocks the form.
      await expect(page.getByRole("button", { name: "Save as draft" })).toBeEnabled();
    });

    await test.step("saving as a draft is not blocked by the notice", async () => {
      await page.getByRole("button", { name: "Save as draft" }).click();
      await page.waitForURL(/\/registry-rules\/(?!new)[^/?]+/);
      const ruleId = new URL(page.url()).pathname.split("/").pop()!;
      cleanup.rule(ruleId);
      const rule = await studio.getRule(ruleId);
      expect(rule.status).toBe("draft");
      expect(rule.definition.body.sql_query).toBe(JOIN_QUERY);
    });
  });
});
