import { describe, expect, test } from "bun:test";
import type { AppliedRuleOut, RegistryRuleOut, RowFilterValidationOut } from "@/lib/api";
import {
  countInvalidRowFilters,
  hasPendingRowFilter,
  planRowFilterValidation,
  rowFilterCheckBaseline,
  runnableTargetKeys,
  shownRowFilterValidation,
  summarizeRuleValidation,
  type RuleRowFilterValidation,
} from "./rowFilterValidation";

function registryRule(ruleId: string, filter: string | null, slots: string[] = [], version = 1): RegistryRuleOut {
  return {
    rule_id: ruleId,
    version,
    // The live definition; the server checks the snapshot of the version the application runs.
    definition: { filter, slots: slots.map((name) => ({ name, family: "any", cardinality: "one" })) },
  } as unknown as RegistryRuleOut;
}

function applied(
  ruleId: string,
  rowFilter: string | null,
  columnMapping: Record<string, string>[] = [],
  pinnedVersion: number | null = null,
): AppliedRuleOut {
  return {
    rule_id: ruleId,
    row_filter: rowFilter,
    column_mapping: columnMapping,
    pinned_version: pinnedVersion,
  } as unknown as AppliedRuleOut;
}

function byId(...rules: RegistryRuleOut[]): Map<string, RegistryRuleOut> {
  return new Map(rules.map((r) => [r.rule_id, r]));
}

function answer(status: RowFilterValidationOut["status"], extra: Partial<RowFilterValidationOut> = {}) {
  return { status, message: "", ...extra } as RowFilterValidationOut;
}

describe("planRowFilterValidation", () => {
  test("an unchanged application is not checked, so opening an approved table runs nothing", () => {
    const rows = [applied("r1", "state = 'TX'", [], 1)];
    const plan = planRowFilterValidation(rows, rows, byId(registryRule("r1", null, [], 2)));
    expect(plan.targets).toEqual([]);
    expect(plan.keysByRule.size).toBe(0);
  });

  test("an edited override is sent as the filter to check", () => {
    const plan = planRowFilterValidation(
      [applied("r1", "state = 'CA'")],
      [applied("r1", "state = 'TX'")],
      byId(registryRule("r1", null)),
    );
    expect(plan.targets.map((t) => t.rowFilter)).toEqual(["state = 'CA'"]);
    expect(plan.inheritedRules.has("r1")).toBe(false);
  });

  test("clearing an override sends no filter, so the server checks the version's filter it now inherits", () => {
    const plan = planRowFilterValidation(
      [applied("r1", null)],
      [applied("r1", "state = 'TX'")],
      byId(registryRule("r1", "year > 2000")),
    );
    expect(plan.targets.map((t) => t.rowFilter)).toEqual([null]);
    expect(plan.inheritedRules.has("r1")).toBe(true);
  });

  test("an application pinned to v1 is sent with v1, not the rule's current v2", () => {
    const plan = planRowFilterValidation([applied("r1", null, [], 1)], [], byId(registryRule("r1", "v2 filter", [], 2)));
    expect(plan.targets.map((t) => [t.ruleId, t.pinnedVersion, t.rowFilter])).toEqual([["r1", 1, null]]);
  });

  test("changing the pin from v1 to v2 is checked, though the override is unchanged", () => {
    const plan = planRowFilterValidation(
      [applied("r1", null, [], 2)],
      [applied("r1", null, [], 1)],
      byId(registryRule("r1", "v2 filter", [], 2)),
    );
    expect(plan.targets.map((t) => t.pinnedVersion)).toEqual([2]);
  });

  test("moving from a pin to following latest is checked", () => {
    const plan = planRowFilterValidation(
      [applied("r1", null)],
      [applied("r1", null, [], 1)],
      byId(registryRule("r1", "v2 filter", [], 2)),
    );
    expect(plan.targets.map((t) => t.pinnedVersion)).toEqual([null]);
  });

  test("remapping a group re-checks the application with all its groups", () => {
    const plan = planRowFilterValidation(
      [applied("r1", null, [{ col: "a" }, { col: "b" }])],
      [applied("r1", null, [{ col: "a" }])],
      byId(registryRule("r1", "{{col}} > 0", ["col"])),
    );
    expect(plan.targets.map((t) => t.columnMappings)).toEqual([[{ col: "a" }, { col: "b" }]]);
  });

  test("the same mapping written in another key order is not a change", () => {
    const plan = planRowFilterValidation(
      [applied("r1", null, [{ b: "y", a: "x" }])],
      [applied("r1", null, [{ a: "x", b: "y" }])],
      byId(registryRule("r1", "{{a}} > {{b}}", ["a", "b"])),
    );
    expect(plan.targets).toEqual([]);
  });

  test("every application is sent, since the server knows which versions have a filter", () => {
    const plan = planRowFilterValidation(
      [applied("r1", null), applied("r2", null)],
      [],
      byId(registryRule("r1", null), registryRule("r2", null)),
    );
    expect(plan.targets.map((t) => t.ruleId)).toEqual(["r1", "r2"]);
    expect(plan.keysByRule.get("r1")).not.toEqual(plan.keysByRule.get("r2"));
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
    expect(summarizeRuleValidation([answer("valid"), "pending"], true)?.status).toBe("pending");
    expect(summarizeRuleValidation([answer("valid"), "unavailable"], true)?.status).toBe("unavailable");
    expect(
      summarizeRuleValidation([answer("valid"), answer("unverified", { reason: "table_unavailable" })], true),
    ).toEqual({ status: "unverified", inherited: true, reason: "table_unavailable" });
    expect(summarizeRuleValidation([answer("valid")], false)).toEqual({ status: "valid", inherited: false });
  });

  test("a rule that runs with no filter shows nothing", () => {
    expect(summarizeRuleValidation([answer("valid", { reason: "not_applicable" })], true)).toBeNull();
    expect(summarizeRuleValidation(["pending"], true)?.status).toBe("pending");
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

describe("shownRowFilterValidation", () => {
  const pending: RuleRowFilterValidation = { status: "pending", inherited: true };
  const unavailable: RuleRowFilterValidation = { status: "unavailable", inherited: true };
  const invalid: RuleRowFilterValidation = { status: "invalid", inherited: true, errorClass: "X" };

  test("a card with no filter in view shows no pending or unavailable line", () => {
    expect(shownRowFilterValidation(pending, null, null)).toBeUndefined();
    expect(shownRowFilterValidation(unavailable, "  ", "")).toBeUndefined();
  });

  test("a card with a filter in view shows the check as it runs", () => {
    expect(shownRowFilterValidation(pending, "state = 'TX'", null)).toBe(pending);
    expect(shownRowFilterValidation(unavailable, null, "year > 2000")).toBe(unavailable);
  });

  test("an answer always shows, as a pinned version can hold a filter the rule no longer has", () => {
    expect(shownRowFilterValidation(invalid, null, null)).toBe(invalid);
  });
});
