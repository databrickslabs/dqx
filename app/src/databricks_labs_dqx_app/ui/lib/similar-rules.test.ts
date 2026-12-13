import { describe, expect, test } from "bun:test";
import type { RegistryRuleOut } from "@/lib/api";
import type { BatchImportRuleMatch } from "@/lib/api-custom";
import { defaultReuseRuleIds, groupSimilarRules, parameterSummary, reuseRuleIdsAfterLookup } from "./similar-rules";

function rule(ruleId: string): RegistryRuleOut {
  return { rule_id: ruleId } as RegistryRuleOut;
}

describe("groupSimilarRules", () => {
  test("groups inputs under their best similar rule", () => {
    const matches: BatchImportRuleMatch[] = [
      { index: 0, similar: [rule("trimmed"), rule("other")] },
      { index: 2, similar: [rule("trimmed")] },
      { index: 3, similar: [rule("limit")] },
    ];
    expect(groupSimilarRules(matches, []).map((c) => [c.rule.rule_id, c.inputIndexes])).toEqual([
      ["trimmed", [0, 2]],
      ["limit", [3]],
    ]);
  });

  test("skips inputs that already have an identical rule", () => {
    const matches: BatchImportRuleMatch[] = [{ index: 0, exact: rule("same"), similar: [rule("trimmed")] }];
    expect(groupSimilarRules(matches, [])).toEqual([]);
  });

  test("prefers a similar rule whose settings don't conflict", () => {
    const upper = { ...rule("upper"), definition: { parameters: [{ name: "case", type: "string", value: "upper" }] } };
    const lower = { ...rule("lower"), definition: { parameters: [{ name: "case", type: "string", value: "lower" }] } };
    const matches = [{ index: 0, similar: [upper, lower] }] as BatchImportRuleMatch[];
    const inputs = [{ definition: { parameters: [{ name: "case", type: "string" as const, value: "lower" }] } }];
    expect(groupSimilarRules(matches, inputs).map((c) => c.rule.rule_id)).toEqual(["lower"]);
  });
});

describe("defaultReuseRuleIds", () => {
  const trim = (value: boolean | null) => ({
    parameters: [{ name: "trim_strings", type: "boolean" as const, value }],
  });
  const caseOf = (value: string) => ({ parameters: [{ name: "case", type: "string" as const, value }] });

  test("reuses a rule only when parameters match exactly", () => {
    const choices = [{ rule: { ...rule("trimmed"), definition: trim(true) } as RegistryRuleOut, inputIndexes: [0] }];
    // Candidate fills in trim_strings when the import left it blank — opt-in, not default.
    expect([...defaultReuseRuleIds(choices, [{ definition: trim(null) }])]).toEqual([]);
    expect([...defaultReuseRuleIds(choices, [{ definition: trim(true) }])]).toEqual(["trimmed"]);
  });

  test("does not reuse a rule that sets a parameter to a different value", () => {
    const choices = [{ rule: { ...rule("upper"), definition: caseOf("upper") } as RegistryRuleOut, inputIndexes: [0] }];
    expect([...defaultReuseRuleIds(choices, [{ definition: caseOf("lower") }])]).toEqual([]);
  });
});

describe("reuseRuleIdsAfterLookup", () => {
  const allowed = (values: string[]) => ({ parameters: [{ name: "allowed", type: "list" as const, value: values }] });
  const existing = { ...rule("plans"), definition: allowed(["free", "pro"]) } as RegistryRuleOut;
  const inputs = [{ definition: allowed(["free", "trial"]) }];
  const choices = [{ rule: existing, inputIndexes: [0] }];

  test("keeps the user's ticks when the same rules are looked up again", () => {
    // Different allowed values: reuse is opt-in, so the default is unticked.
    expect([...defaultReuseRuleIds(choices, inputs)]).toEqual([]);
    const ticked = new Set(["plans"]);
    // e.g. the YAML box loses focus and the unchanged text is parsed again.
    const again = [{ definition: allowed(["free", "trial"]) }];
    expect([...reuseRuleIdsAfterLookup({ inputs, selection: ticked }, choices, again)]).toEqual(["plans"]);
  });

  test("keeps an untick of a default reuse when the same rules are looked up again", () => {
    const equal = [{ definition: allowed(["free", "pro"]) }];
    expect([...defaultReuseRuleIds(choices, equal)]).toEqual(["plans"]);
    expect([...reuseRuleIdsAfterLookup({ inputs: equal, selection: new Set() }, choices, equal)]).toEqual([]);
  });

  test("drops ticks for rules that are no longer offered", () => {
    const selection = new Set(["plans", "gone"]);
    expect([...reuseRuleIdsAfterLookup({ inputs, selection }, choices, inputs)]).toEqual(["plans"]);
  });

  test("falls back to the defaults when the imported rules changed", () => {
    const edited = [{ definition: allowed(["free", "pro"]) }];
    expect([...reuseRuleIdsAfterLookup({ inputs, selection: new Set() }, choices, edited)]).toEqual(["plans"]);
  });
});

describe("parameterSummary", () => {
  test("lists parameters that are set", () => {
    expect(
      parameterSummary({
        parameters: [
          { name: "trim_strings", type: "boolean", value: true },
          { name: "limit", type: "number", value: 0 },
          { name: "unset", type: "string", value: null },
        ],
      }),
    ).toBe("trim_strings: true, limit: 0");
  });

  test("returns null when everything is left at its default", () => {
    expect(parameterSummary({ parameters: [{ name: "trim_strings", type: "boolean", value: null }] })).toBeNull();
    expect(parameterSummary(undefined)).toBeNull();
  });
});
