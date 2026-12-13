import { alignKeys, diffLines, itemStatus, toYaml, type DiffRow } from "./yaml-diff";

/**
 * Check-level comparison for the change dialogs. A rule's checks are matched
 * across the two sides one by one, so adding a check reads as one added check
 * and renaming a check reads as one modified line, instead of the whole rule
 * changing. Each check is diffed as its own YAML document.
 */

export type CheckStatus = ReturnType<typeof itemStatus>;

/** One check paired across the two sides; a side is null where the check is absent. */
export interface CheckPair {
  before: unknown | null;
  after: unknown | null;
  status: CheckStatus;
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

function metadataOf(check: unknown): Record<string, unknown> {
  if (!isPlainObject(check)) return {};
  return isPlainObject(check.user_metadata) ? check.user_metadata : {};
}

/** The check's name as the backend names a rule: its user metadata name, else its own name. */
export function checkName(check: unknown): string {
  if (!isPlainObject(check)) return "";
  for (const value of [metadataOf(check).name, check.name]) {
    if (typeof value === "string" && value !== "") return value;
  }
  return "";
}

/**
 * A check's own name, which tells apart the checks of one rule: the check's
 * *name* (for example "Value is present (order_id)"), else its rule's name.
 */
export function ownCheckName(check: unknown): string {
  if (!isPlainObject(check)) return "";
  for (const value of [check.name, metadataOf(check).name]) {
    if (typeof value === "string" && value !== "") return value;
  }
  return "";
}

/** A check's label in the UI: its own name, else the function it calls. */
export function checkLabel(check: unknown): string {
  const name = ownCheckName(check);
  if (name) return name;
  if (isPlainObject(check) && isPlainObject(check.check) && typeof check.check.function === "string") {
    return check.check.function;
  }
  return "";
}

/** The rule's name: the first of its checks that has one (as the backend's `_rule_name`). */
export function ruleNameOf(checks: unknown[]): string {
  for (const check of checks) {
    const name = checkName(check);
    if (name) return name;
  }
  return "";
}

/** The rule's name on each side, when the two sides name it differently. */
export function renamedFrom(before: unknown[], after: unknown[]): { from: string; to: string } | null {
  const from = ruleNameOf(before);
  const to = ruleNameOf(after);
  return from && to && from !== to ? { from, to } : null;
}

/**
 * The mapped columns a check applies to, normalised so the order of the
 * columns doesn't matter. The value is a JSON array string
 * (`user_metadata.mapped_columns`). Null when the check maps no columns.
 */
export function mappedColumnsKey(check: unknown): string | null {
  const raw = metadataOf(check).mapped_columns;
  if (raw === undefined || raw === null || raw === "") return null;
  let value: unknown = raw;
  if (typeof raw === "string") {
    try {
      value = JSON.parse(raw);
    } catch {
      value = raw.trim();
    }
  }
  if (Array.isArray(value)) value = value.map(String).sort();
  const key = JSON.stringify(value);
  return key === "[]" || key === '""' ? null : key;
}

type Matcher = (check: unknown) => string | null;

/** Pairs still-unmatched checks whose keys are equal, in order. */
function pairByKey(
  matcher: Matcher,
  before: unknown[],
  after: unknown[],
  afterOfBefore: (number | null)[],
  beforeOfAfter: (number | null)[],
): void {
  before.forEach((check, i) => {
    if (afterOfBefore[i] !== null) return;
    const key = matcher(check);
    if (key === null) return;
    const j = after.findIndex((candidate, idx) => beforeOfAfter[idx] === null && matcher(candidate) === key);
    if (j >= 0) {
      afterOfBefore[i] = j;
      beforeOfAfter[j] = i;
    }
  });
}

function pairOf(before: unknown | null, after: unknown | null): CheckPair {
  const status: CheckStatus =
    before === null ? "added" : after === null ? "removed" : itemStatus([before], [after]);
  return { before, after, status };
}

/**
 * Matches a rule's checks across the two sides. Each check is matched to at most
 * one check on the other side, in three passes: by mapped columns (order
 * insensitive), then by name, then by position for whatever is left. The
 * result follows the after side's order; a removed check is placed before the
 * next check that came after it on the before side.
 */
export function matchChecks(before: unknown[], after: unknown[]): CheckPair[] {
  const afterOfBefore: (number | null)[] = before.map(() => null);
  const beforeOfAfter: (number | null)[] = after.map(() => null);
  pairByKey(mappedColumnsKey, before, after, afterOfBefore, beforeOfAfter);
  pairByKey(
    (check) => ownCheckName(check) || null,
    before,
    after,
    afterOfBefore,
    beforeOfAfter,
  );
  const freeBefore = before.map((_, i) => i).filter((i) => afterOfBefore[i] === null);
  const freeAfter = after.map((_, j) => j).filter((j) => beforeOfAfter[j] === null);
  freeBefore.forEach((i, k) => {
    const j = freeAfter[k];
    if (j === undefined) return;
    afterOfBefore[i] = j;
    beforeOfAfter[j] = i;
  });

  const out: CheckPair[] = [];
  let nextBefore = 0;
  const emitRemovedBefore = (upTo: number) => {
    for (; nextBefore < upTo; nextBefore++) {
      if (afterOfBefore[nextBefore] === null) out.push(pairOf(before[nextBefore], null));
    }
  };
  after.forEach((check, j) => {
    const i = beforeOfAfter[j];
    if (i !== null) emitRemovedBefore(i);
    out.push(pairOf(i === null ? null : before[i], check));
  });
  emitRemovedBefore(before.length);
  return out;
}

const docYaml = (value: unknown): string => toYaml(value).trim();

/** The line diff of one paired check, its two sides as separate YAML documents. */
export function checkRows(pair: CheckPair): DiffRow[] {
  return diffLines(
    pair.before === null ? "" : docYaml(pair.before),
    pair.after === null ? "" : docYaml(alignKeys(pair.after, pair.before ?? undefined)),
  );
}

/** How many checks have each status (the roll-up of a rule's checks). */
export function countByStatus(pairs: CheckPair[]): Record<CheckStatus, number> {
  const out: Record<CheckStatus, number> = { added: 0, modified: 0, removed: 0, unchanged: 0 };
  for (const pair of pairs) out[pair.status] += 1;
  return out;
}
