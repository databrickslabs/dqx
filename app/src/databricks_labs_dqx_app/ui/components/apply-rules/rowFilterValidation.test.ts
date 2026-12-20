import { describe, expect, test } from "bun:test";
import type { AppliedRuleOut, RegistryRuleOut, RowFilterValidationOut } from "@/lib/api";
import {
  countInvalidRowFilters,
  hasPendingRowFilter,
  planRowFilterValidation,
  rowFilterCheckBaseline,
  runnableTargetKeys,
  summarizeRuleValidation,
  type RuleRowFilterValidation,
} from "./rowFilterValidation";

function registryRule(ruleId: string, filter: string | null, slots: string[] = []): RegistryRuleOut {
  return {
    rule_id: ruleId,
    definition: { filter, slots: slots.map((name) => ({ name, family: "any", cardinality: "one" })) },
  } as unknown as RegistryRuleOut;
}

function applied(
  ruleId: string,
  rowFilter: string | null,
  columnMapping: Record<string, string>[] = [],
): AppliedRuleOut {
  return { rule_id: ruleId, row_filter: rowFilter, column_mapping: columnMapping } as unknown as AppliedRuleOut;
}

function byId(...rules: RegistryRuleOut[]): Map<string, RegistryRuleOut> {
  return new Map(rules.map((r) => [r.rule_id, r]));
}

function answer(status: RowFilterValidationOut["status"], extra: Partial<RowFilterValidationOut> = {}) {
  return { status, message: "", ...extra } as RowFilterValidationOut;
}

describe("planRowFilterValidation", () => {
  test("an unchanged filter is not checked, so opening a table runs nothing", () => {
    const rows = [applied("r1", "state = 'TX'")];
    const plan = planRowFilterValidation(rows, rows, byId(registryRule("r1", null)));
    expect(plan.targets).toEqual([]);
    expect(plan.keysByRule.size).toBe(0);
  });

  test("an edited override is checked as typed", () => {
    const plan = planRowFilterValidation(
      [applied("r1", "state = 'CA'")],
      [applied("r1", "state = 'TX'")],
      byId(registryRule("r1", null)),
    );
    expect(plan.targets.map((t) => t.rowFilter)).toEqual(["state = 'CA'"]);
    expect(plan.inheritedRules.has("r1")).toBe(false);
  });

  test("clearing an override checks the rule's default it now inherits", () => {
    const plan = planRowFilterValidation(
      [applied("r1", null)],
      [applied("r1", "state = 'TX'")],
      byId(registryRule("r1", "year > 2000")),
    );
    expect(plan.targets.map((t) => t.rowFilter)).toEqual(["year > 2000"]);
    expect(plan.inheritedRules.has("r1")).toBe(true);
  });

  test("a newly applied rule's default filter is checked", () => {
    const plan = planRowFilterValidation([applied("r1", null)], [], byId(registryRule("r1", "year > 2000")));
    expect(plan.targets).toHaveLength(1);
  });

  test("a slot the filter names is mapped per group, and remapping it re-checks", () => {
    const rule = registryRule("r1", "{{col}} IS NOT NULL AND {{col}} <> ''", ["col"]);
    const plan = planRowFilterValidation(
      [applied("r1", null, [{ col: "a" }, { col: "b" }])],
      [applied("r1", null, [{ col: "a" }])],
      byId(rule),
    );
    // Group "a" is unchanged; only the new mapping is checked.
    expect(plan.targets.map((t) => t.columnMapping)).toEqual([{ col: "b" }]);
  });

  test("a filter naming no slot is checked once however many groups the rule maps", () => {
    const plan = planRowFilterValidation(
      [applied("r1", "state = 'TX'", [{ col: "a" }, { col: "b" }])],
      [],
      byId(registryRule("r1", null, ["col"])),
    );
    expect(plan.targets).toHaveLength(1);
    expect(plan.targets[0].columnMapping).toEqual({});
  });

  test("a group missing a slot the filter names, or a rule not yet mapped, is skipped", () => {
    const rule = registryRule("r1", "{{col}} > 0", ["col", "other"]);
    expect(planRowFilterValidation([applied("r1", null, [{ other: "x" }])], [], byId(rule)).targets).toEqual([]);
    expect(planRowFilterValidation([applied("r1", null, [])], [], byId(rule)).targets).toEqual([]);
  });

  test("identical filters across rules are sent once", () => {
    const plan = planRowFilterValidation(
      [applied("r1", "x > 0"), applied("r2", "x > 0")],
      [],
      byId(registryRule("r1", null), registryRule("r2", null)),
    );
    expect(plan.targets).toHaveLength(1);
    expect(plan.keysByRule.get("r1")).toEqual(plan.keysByRule.get("r2"));
  });
});

describe("summarizeRuleValidation", () => {
  test("any invalid group makes the rule invalid with that group's error and hint", () => {
    const state = summarizeRuleValidation(
      [
        answer("valid"),
        answer("invalid", {
          reason: "analysis_error",
          error_class: "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
          hint: "unquoted unit",
        }),
        "pending",
      ],
      false,
    );
    expect(state).toEqual({
      status: "invalid",
      inherited: false,
      reason: "analysis_error",
      errorClass: "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
      hint: "unquoted unit",
    });
  });

  test("pending, then unavailable, then unverified win over valid", () => {
    expect(summarizeRuleValidation([answer("valid"), "pending"], true).status).toBe("pending");
    expect(summarizeRuleValidation([answer("valid"), "unavailable"], true).status).toBe("unavailable");
    expect(
      summarizeRuleValidation([answer("valid"), answer("unverified", { reason: "table_unavailable" })], true),
    ).toEqual({ status: "unverified", inherited: true, reason: "table_unavailable" });
    expect(summarizeRuleValidation([answer("valid")], false)).toEqual({ status: "valid", inherited: false });
  });
});

describe("countInvalidRowFilters", () => {
  test("counts only invalid rules", () => {
    const states = new Map<string, RuleRowFilterValidation>([
      ["a", { status: "invalid", inherited: false }],
      ["b", { status: "unverified", inherited: false }],
      ["c", { status: "invalid", inherited: true }],
      ["d", { status: "pending", inherited: false }],
    ]);
    expect(countInvalidRowFilters(states)).toBe(2);
  });
});

describe("rowFilterCheckBaseline", () => {
  test("a filter saved in a draft is checked again, so Submit can't skip it", () => {
    const saved = [applied("r1", "state = ")];
    const plan = planRowFilterValidation(saved, rowFilterCheckBaseline(saved, false), byId(registryRule("r1", null)));
    expect(plan.targets.map((t) => t.rowFilter)).toEqual(["state ="]);
    expect(plan.keysByRule.has("r1")).toBe(true);
  });

  test("an approved rule set is not checked again, so opening it runs nothing", () => {
    const saved = [applied("r1", "state = 'TX'")];
    const plan = planRowFilterValidation(saved, rowFilterCheckBaseline(saved, true), byId(registryRule("r1", null)));
    expect(plan.targets).toEqual([]);
  });
});

describe("hasPendingRowFilter", () => {
  test("a check still running blocks Submit; finished ones do not", () => {
    const finished = new Map<string, RuleRowFilterValidation>([
      ["a", { status: "valid", inherited: false }],
      ["b", { status: "unavailable", inherited: false }],
    ]);
    expect(hasPendingRowFilter(finished, false)).toBe(false);
    finished.set("c", { status: "pending", inherited: false });
    expect(hasPendingRowFilter(finished, false)).toBe(true);
  });

  test("checks not planned yet block Submit, so a rule's default filter can't be skipped", () => {
    expect(hasPendingRowFilter(new Map(), true)).toBe(true);
  });
});

describe("runnableTargetKeys", () => {
  test("runs answered checks from the cache and at most the cap of the waiting ones", () => {
    const answered = new Set(["a", "c"]);
    const runnable = runnableTargetKeys(["a", "b", "c", "d", "e", "f"], (k) => answered.has(k), 2);
    expect([...runnable]).toEqual(["a", "b", "c", "d"]);
  });

  test("a settled check frees a slot for the next waiting one", () => {
    const answered = new Set(["a", "b", "c"]);
    const runnable = runnableTargetKeys(["a", "b", "c", "d", "e", "f"], (k) => answered.has(k), 2);
    expect([...runnable]).toEqual(["a", "b", "c", "d", "e"]);
  });
});
