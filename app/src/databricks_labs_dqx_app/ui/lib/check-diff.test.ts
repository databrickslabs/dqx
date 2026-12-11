import { describe, expect, test } from "bun:test";
import { inlineChange } from "./yaml-diff";
import {
  checkLabel,
  checkRows,
  countByStatus,
  mappedColumnsKey,
  matchChecks,
  renamedFrom,
  ruleNameOf,
} from "./check-diff";

const idCheck = {
  name: "id_not_null",
  criticality: "error",
  check: { function: "is_not_null", arguments: { column: "id" } },
  user_metadata: { mapped_columns: '["id"]' },
};
const amountCheck = {
  name: "amount_range",
  criticality: "warn",
  check: { function: "is_in_range", arguments: { column: "amount", min_limit: 0 } },
  user_metadata: { mapped_columns: '["amount"]' },
};

describe("adding a check", () => {
  test("1 -> 2 checks: exactly one added check, the original is unchanged with zero changed lines", () => {
    const pairs = matchChecks([idCheck], [idCheck, amountCheck]);
    expect(pairs.map((p) => p.status)).toEqual(["unchanged", "added"]);

    const original = checkRows(pairs[0]);
    expect(original.every((r) => r.left?.tag === "equal" && r.right?.tag === "equal")).toBe(true);

    const added = checkRows(pairs[1]);
    expect(added.every((r) => r.left === null && r.right?.tag === "added")).toBe(true);
  });
});

describe("renaming a check", () => {
  test("a rename is one modified line, with the changed word marked on each side", () => {
    const pairs = matchChecks([idCheck], [{ ...idCheck, name: "id_check" }]);
    expect(pairs.map((p) => p.status)).toEqual(["modified"]);

    const changed = checkRows(pairs[0]).filter((r) => r.left?.tag === "removed" && r.right?.tag === "added");
    expect(changed).toHaveLength(1);
    const [row] = changed;
    expect(row.left?.text).toBe("name: id_not_null");
    expect(row.right?.text).toBe("name: id_check");
    expect(inlineChange(row.left?.text ?? "", row.right?.text ?? "").changed).toBe("id_not_null");
    expect(inlineChange(row.right?.text ?? "", row.left?.text ?? "").changed).toBe("id_check");
  });
});

describe("matching checks", () => {
  test("checks are matched by mapped columns despite reordering", () => {
    const a = { name: "a", check: { function: "f", arguments: { column: "id" } }, user_metadata: { mapped_columns: '["id"]' } };
    const b = { name: "b", check: { function: "g", arguments: { column: "amount" } }, user_metadata: { mapped_columns: '["amount"]' } };
    const pairs = matchChecks([a, b], [{ ...b, name: "b2" }, { ...a, name: "a2" }]);
    expect(pairs.map((p) => p.status)).toEqual(["modified", "modified"]);
    expect(pairs[0].before).toBe(b);
    expect(pairs[1].before).toBe(a);
  });

  test("mapped columns compare regardless of their order", () => {
    const before = { name: "old", user_metadata: { mapped_columns: '["amount","id"]' } };
    const after = { name: "new", user_metadata: { mapped_columns: '["id","amount"]' } };
    const pairs = matchChecks([before], [after]);
    expect(pairs.map((p) => [p.status, p.before === before])).toEqual([["modified", true]]);
    expect(mappedColumnsKey(before)).toBe(mappedColumnsKey(after));
  });

  test("a check with no mapped columns falls back to its name", () => {
    const before = [
      { name: "keep", check: { function: "f", arguments: { column: "c1" } } },
      { name: "other", check: { function: "g", arguments: { column: "c2" } } },
    ];
    const after = [
      { name: "other", check: { function: "g", arguments: { column: "c3" } } },
      { name: "keep", check: { function: "f", arguments: { column: "c1" } } },
    ];
    const pairs = matchChecks(before, after);
    expect(pairs.map((p) => p.status)).toEqual(["modified", "unchanged"]);
    expect(pairs[0].before).toBe(before[1]);
  });

  test("whatever is left unmatched is paired by position, the rest are removed or added", () => {
    const before = [
      { name: "p", check: { function: "f", arguments: { column: "c1" } } },
      { name: "q", check: { function: "g", arguments: { column: "c2" } } },
    ];
    const after = [{ name: "r", check: { function: "f", arguments: { column: "c9" } } }];
    const pairs = matchChecks(before, after);
    expect(pairs.map((p) => p.status)).toEqual(["modified", "removed"]);
    expect(pairs[0].before).toBe(before[0]);
    expect(pairs[1].before).toBe(before[1]);
  });
});

describe("rule names and roll-ups", () => {
  test("the rule name is the metadata name, else the check name", () => {
    expect(ruleNameOf([{ name: "Check", user_metadata: { name: "Meta" } }])).toBe("Meta");
    expect(ruleNameOf([{ name: "Check" }])).toBe("Check");
  });

  test("a rename is reported only when both sides name the rule differently", () => {
    expect(renamedFrom([{ name: "old" }], [{ name: "new" }])).toEqual({ from: "old", to: "new" });
    expect(renamedFrom([{ name: "same" }], [{ name: "same" }])).toBeNull();
  });

  test("a check's label falls back to its function", () => {
    expect(checkLabel({ check: { function: "is_not_null" } })).toBe("is_not_null");
    // A check's own name tells apart the checks of one rule, which share the rule's name.
    expect(checkLabel({ name: "Value is present (order_id)", user_metadata: { name: "Value is present" } })).toBe(
      "Value is present (order_id)",
    );
  });

  test("the roll-up counts each status", () => {
    const pairs = matchChecks([idCheck], [idCheck, amountCheck]);
    expect(countByStatus(pairs)).toEqual({ added: 1, modified: 0, removed: 0, unchanged: 1 });
  });
});
