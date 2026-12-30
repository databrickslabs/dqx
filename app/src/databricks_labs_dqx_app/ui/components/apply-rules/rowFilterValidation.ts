// Row-filter validation planning for the Apply Rules tab (issue #1823).
//
// A rule applied to a table runs with its *effective* filter: the table-level
// override when one is set, otherwise the filter of the rule version the
// application runs (its pinned version, else the rule's current published one),
// with every `{{slot}}` replaced by each mapping group's column. The server
// resolves that version as the materializer does, so each applied rule is sent
// to `POST /row-filters/validate` as (rule, pinned version, override, mapping
// groups) and checked through Spark analysis against the table. On an approved
// table only the applications the author is changing are checked, so opening it
// never starts the SQL warehouse. A draft or a table with unapproved changes has
// every application checked, so a filter saved in a draft can't reach Submit
// unchecked.

import type { AppliedRuleOut, RegistryRuleOut, RowFilterValidationOut } from "@/lib/api";
import { groupAppliedRulesByRuleId, mergeRuleRowGroup } from "./shared";

/** One applied rule to check, as the endpoint resolves it. */
export interface RowFilterValidationTarget {
  key: string;
  ruleId: string;
  /** The pinned version, or null to follow the rule's current published version. */
  pinnedVersion: number | null;
  /** The table-level override, or null to inherit the version's filter. */
  rowFilter: string | null;
  columnMappings: Record<string, string>[];
}

export interface RowFilterValidationPlan {
  /** Applied rules to check, in first-seen order. */
  targets: RowFilterValidationTarget[];
  /** Target keys per rule_id. */
  keysByRule: Map<string, string[]>;
  /** Rules whose effective filter is the version's default (no table-level override). */
  inheritedRules: Set<string>;
}

/** One target's outcome: the endpoint's answer, still waiting, or the check could not run. */
export type RowFilterTargetResult = RowFilterValidationOut | "pending" | "unavailable";

/** What the Apply Rules tab shows under a rule's filter, and whether it blocks submit. */
export interface RuleRowFilterValidation {
  status: "valid" | "invalid" | "unverified" | "pending" | "unavailable";
  /** True when the filter checked is the rule's default, not a table-level override. */
  inherited: boolean;
  reason?: RowFilterValidationOut["reason"];
  errorClass?: string | null;
  hint?: string | null;
}

function targetForRule(rule: AppliedRuleOut, registryRule: RegistryRuleOut | undefined): RowFilterValidationTarget {
  const override = (rule.row_filter ?? "").trim() || null;
  const pinnedVersion = rule.pinned_version ?? null;
  // Following latest runs the rule's current version, so a new publish is a different check.
  const version = pinnedVersion ?? `latest:${registryRule?.version ?? "?"}`;
  const columnMappings = (rule.column_mapping ?? []).map((group) =>
    Object.fromEntries(Object.entries(group).sort(([a], [b]) => a.localeCompare(b))),
  );
  return {
    key: JSON.stringify([rule.rule_id, version, override, columnMappings]),
    ruleId: rule.rule_id,
    pinnedVersion,
    rowFilter: override,
    columnMappings,
  };
}

/**
 * The rows whose filters count as already checked. Only an approved rule set has
 * been through review; saved draft filters are checked again.
 */
export function rowFilterCheckBaseline(savedRows: AppliedRuleOut[], savedRulesApproved: boolean): AppliedRuleOut[] {
  return savedRulesApproved ? savedRows : [];
}

/**
 * The applied rules to check: every staged application whose rule, version,
 * override or mapping groups differ from the saved *baseline* for the same rule.
 */
export function planRowFilterValidation(
  stagedRows: AppliedRuleOut[],
  baselineRows: AppliedRuleOut[],
  ruleById: Map<string, RegistryRuleOut>,
): RowFilterValidationPlan {
  const savedKeys = new Map<string, string>();
  for (const group of groupAppliedRulesByRuleId(baselineRows)) {
    const rule = mergeRuleRowGroup(group);
    savedKeys.set(rule.rule_id, targetForRule(rule, ruleById.get(rule.rule_id)).key);
  }

  const targets: RowFilterValidationTarget[] = [];
  const keysByRule = new Map<string, string[]>();
  const inheritedRules = new Set<string>();
  for (const group of groupAppliedRulesByRuleId(stagedRows)) {
    const rule = mergeRuleRowGroup(group);
    const target = targetForRule(rule, ruleById.get(rule.rule_id));
    if (savedKeys.get(rule.rule_id) === target.key) continue;
    keysByRule.set(rule.rule_id, [target.key]);
    if (target.rowFilter === null) inheritedRules.add(rule.rule_id);
    targets.push(target);
  }
  return { targets, keysByRule, inheritedRules };
}

/**
 * Fold a rule's results into one state: any invalid one makes the rule invalid
 * (the first one's error is shown); otherwise still-pending, then unavailable,
 * then unverified win over valid. Null when the rule runs with no filter to check.
 */
export function summarizeRuleValidation(
  results: RowFilterTargetResult[],
  inherited: boolean,
): RuleRowFilterValidation | null {
  const answered = results.filter((r): r is RowFilterValidationOut => typeof r !== "string");
  if (answered.length === results.length && answered.every((r) => r.reason === "not_applicable")) return null;
  const invalid = answered.find((r) => r.status === "invalid");
  if (invalid) {
    return {
      status: "invalid",
      inherited,
      reason: invalid.reason,
      errorClass: invalid.error_class,
      hint: invalid.hint,
    };
  }
  if (results.includes("pending")) return { status: "pending", inherited };
  if (results.includes("unavailable")) return { status: "unavailable", inherited };
  const unverified = answered.find((r) => r.status === "unverified");
  if (unverified) return { status: "unverified", inherited, reason: unverified.reason };
  return { status: "valid", inherited };
}

/** How many rules have a filter Spark could not analyse against the table. */
export function countInvalidRowFilters(validations: Map<string, RuleRowFilterValidation>): number {
  let count = 0;
  for (const v of validations.values()) if (v.status === "invalid") count++;
  return count;
}

/**
 * The checks allowed to run now: every one that already has an answer (it is read
 * from the cache) plus the first *maxInFlight* still waiting, so opening a draft
 * with many filters doesn't send them all to the warehouse at once. The rest stay
 * pending until a slot frees up.
 */
export function runnableTargetKeys(
  keys: string[],
  isSettled: (key: string) => boolean,
  maxInFlight: number,
): Set<string> {
  const runnable = new Set<string>();
  let waiting = 0;
  for (const key of keys) {
    if (isSettled(key)) runnable.add(key);
    else if (waiting < maxInFlight) {
      runnable.add(key);
      waiting++;
    }
  }
  return runnable;
}

/**
 * Whether a filter check is still to come: the checks aren't planned yet, or one is
 * waiting for typing to pause or for the warehouse.
 */
export function hasPendingRowFilter(validations: Map<string, RuleRowFilterValidation>, planning: boolean): boolean {
  if (planning) return true;
  for (const v of validations.values()) if (v.status === "pending") return true;
  return false;
}

/**
 * The validation a rule card shows under its filter editor. While a check is
 * still running or couldn't run, a card with no filter in view (no override, and
 * none on the rule) shows nothing: the check almost always finds no filter, and
 * a "Checking…" line under an empty editor would only be noise. Answers always show.
 */
export function shownRowFilterValidation(
  validation: RuleRowFilterValidation | undefined,
  override: string | null | undefined,
  ruleFilter: string | null | undefined,
): RuleRowFilterValidation | undefined {
  if (!validation || (validation.status !== "pending" && validation.status !== "unavailable")) return validation;
  return (override ?? "").trim() || (ruleFilter ?? "").trim() ? validation : undefined;
}
