// Row-filter validation planning for the Apply Rules tab (issue #1823).
//
// A rule applied to a table runs with its *effective* filter: the table-level
// override when one is set, otherwise the rule's default filter, with every
// `{{slot}}` replaced by the mapping group's column. Each distinct effective
// filter is sent to `POST /row-filters/validate`, which runs it through Spark
// analysis against the table. On an approved table only the filters the author
// is changing are checked, so opening it never starts the SQL warehouse. A draft
// or a table with unapproved changes has every filter checked, so a filter saved
// in a draft can't reach Submit unchecked.

import type { AppliedRuleOut, RegistryRuleOut, RowFilterValidationOut } from "@/lib/api";
import { findRefs } from "@/lib/columnRefs";
import { groupAppliedRulesByRuleId, mergeRuleRowGroup } from "./shared";

/** One filter to check: the effective filter text plus the mapping for the slots it names. */
export interface RowFilterValidationTarget {
  key: string;
  rowFilter: string;
  columnMapping: Record<string, string>;
}

export interface RowFilterValidationPlan {
  /** Distinct filters to check, in first-seen order. */
  targets: RowFilterValidationTarget[];
  /** Target keys per rule_id (a rule maps one filter per mapping group). */
  keysByRule: Map<string, string[]>;
  /** Rules whose effective filter is the rule's default (no table-level override). */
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

function targetsForRule(
  rule: AppliedRuleOut,
  registryRule: RegistryRuleOut | undefined,
): { targets: RowFilterValidationTarget[]; inherited: boolean } {
  const override = (rule.row_filter ?? "").trim();
  const rowFilter = override || (registryRule?.definition.filter ?? "").trim();
  if (!rowFilter) return { targets: [], inherited: false };
  const slotNames = new Set((registryRule?.definition.slots ?? []).map((s) => s.name));
  const mappingGroups = rule.column_mapping ?? [];
  // A rule with column slots but nothing mapped yet produces no check, so there is nothing to run.
  if (slotNames.size > 0 && mappingGroups.length === 0) return { targets: [], inherited: !override };
  const referenced = findRefs(rowFilter).filter((name) => slotNames.has(name));
  const groups: Record<string, string>[] = referenced.length === 0 ? [{}] : mappingGroups;
  const targets: RowFilterValidationTarget[] = [];
  for (const group of groups) {
    // A group that hasn't mapped every slot the filter names can't be checked yet;
    // the card already flags the incomplete mapping.
    if (!referenced.every((slot) => Boolean(group[slot]))) continue;
    const mapping: Record<string, string> = {};
    for (const slot of [...referenced].sort()) mapping[slot] = group[slot];
    targets.push({ key: JSON.stringify([rowFilter, mapping]), rowFilter, columnMapping: mapping });
  }
  return { targets, inherited: !override };
}

/**
 * The rows whose filters count as already checked. Only an approved rule set has
 * been through review; saved draft filters are checked again.
 */
export function rowFilterCheckBaseline(savedRows: AppliedRuleOut[], savedRulesApproved: boolean): AppliedRuleOut[] {
  return savedRulesApproved ? savedRows : [];
}

/**
 * The filters to check for the staged rules: every effective filter (per rule and
 * mapping group) that is not already in the saved *baseline* for the same rule.
 */
export function planRowFilterValidation(
  stagedRows: AppliedRuleOut[],
  baselineRows: AppliedRuleOut[],
  ruleById: Map<string, RegistryRuleOut>,
): RowFilterValidationPlan {
  const savedKeys = new Map<string, Set<string>>();
  for (const group of groupAppliedRulesByRuleId(baselineRows)) {
    const rule = mergeRuleRowGroup(group);
    const { targets } = targetsForRule(rule, ruleById.get(rule.rule_id));
    savedKeys.set(rule.rule_id, new Set(targets.map((t) => t.key)));
  }

  const targets: RowFilterValidationTarget[] = [];
  const seen = new Set<string>();
  const keysByRule = new Map<string, string[]>();
  const inheritedRules = new Set<string>();
  for (const group of groupAppliedRulesByRuleId(stagedRows)) {
    const rule = mergeRuleRowGroup(group);
    const planned = targetsForRule(rule, ruleById.get(rule.rule_id));
    const saved = savedKeys.get(rule.rule_id);
    const changed = planned.targets.filter((t) => !saved?.has(t.key));
    if (changed.length === 0) continue;
    keysByRule.set(
      rule.rule_id,
      changed.map((t) => t.key),
    );
    if (planned.inherited) inheritedRules.add(rule.rule_id);
    for (const target of changed) {
      if (seen.has(target.key)) continue;
      seen.add(target.key);
      targets.push(target);
    }
  }
  return { targets, keysByRule, inheritedRules };
}

/**
 * Fold a rule's per-group results into one state: any invalid group makes the
 * rule invalid (the first one's error is shown); otherwise still-pending, then
 * unavailable, then unverified win over valid.
 */
export function summarizeRuleValidation(
  results: RowFilterTargetResult[],
  inherited: boolean,
): RuleRowFilterValidation {
  const answered = results.filter((r): r is RowFilterValidationOut => typeof r !== "string");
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
