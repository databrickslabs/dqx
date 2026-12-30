import yaml from "js-yaml";

/**
 * YAML rendering and line diffs for the change dialogs (rule drafts, table
 * versions, table changes). No diff library is bundled with the app.
 */

export function toYaml(value: unknown): string {
  if (value === null || value === undefined) return "";
  try {
    return yaml.dump(value, { sortKeys: false, noRefs: true, lineWidth: 100 });
  } catch {
    return String(value);
  }
}

// ---------------------------------------------------------------------------
// Line-level diff (in-house LCS): the longest-common-subsequence of the two
// line arrays, back-tracked into removed/added/equal operations. Removed and
// added lines within the same change hunk are then paired row-for-row so a
// modified line sits opposite its replacement — the alignment that makes a
// split diff readable (null cells pad the shorter side).
// ---------------------------------------------------------------------------

export type LineTag = "equal" | "removed" | "added";
export interface DiffCell {
  text: string;
  tag: LineTag;
}
export interface DiffRow {
  left: DiffCell | null;
  right: DiffCell | null;
}

/** A diff line with the YAML key path it sits under (see yamlKeyPaths). */
interface Op {
  text: string;
  tag: LineTag;
  path: string;
}

const YAML_KEY = /^("[^"]*"|'[^']*'|[^\s"'#][^:]*?):(?=\s|$)/;

/**
 * The YAML key path of each line: `check.arguments.column` for the line
 * `column: id` under `check:` / `arguments:`. A list item's content sits
 * after its dash, so `- name: x` is a key at that column. A line with no key
 * (a list scalar) takes its parent's path with `[]` appended.
 */
export function yamlKeyPaths(lines: string[]): string[] {
  const stack: { column: number; key: string }[] = [];
  return lines.map((line) => {
    const indent = /^ */.exec(line)?.[0].length ?? 0;
    const dashes = /^ *((?:- +)*)/.exec(line)?.[1].length ?? 0;
    const column = indent + dashes;
    while (stack.length && stack[stack.length - 1].column >= column) stack.pop();
    const ancestors = stack.map((entry) => entry.key);
    const match = YAML_KEY.exec(line.slice(column));
    if (!match) return `${ancestors.join(".")}[]`;
    const key = match[1].replace(/^["']|["']$/g, "");
    stack.push({ column, key });
    return [...ancestors, key].join(".");
  });
}

/**
 * Pairs the removed and added lines of one change hunk. Lines under the same
 * key path (a `name:` line with a `name:` line) are paired first, in order,
 * so a changed value meets its own key even when the hunk also holds an
 * unrelated removed line. The lines between those pairs are paired by position.
 */
function pairHunk(removed: Op[], added: Op[]): DiffRow[] {
  const anchors: [number, number][] = [];
  let from = 0;
  removed.forEach((line, ri) => {
    const ai = added.findIndex((candidate, idx) => idx >= from && candidate.path === line.path);
    if (ai >= 0) {
      anchors.push([ri, ai]);
      from = ai + 1;
    }
  });
  const stops: [number, number][] = [...anchors, [removed.length, added.length]];
  const rows: DiffRow[] = [];
  let r0 = 0;
  let a0 = 0;
  for (const [ri, ai] of stops) {
    const gapRemoved = removed.slice(r0, ri);
    const gapAdded = added.slice(a0, ai);
    const max = Math.max(gapRemoved.length, gapAdded.length);
    for (let k = 0; k < max; k++) {
      rows.push({
        left: gapRemoved[k] ? toCell(gapRemoved[k]) : null,
        right: gapAdded[k] ? toCell(gapAdded[k]) : null,
      });
    }
    if (ri < removed.length) rows.push({ left: toCell(removed[ri]), right: toCell(added[ai]) });
    r0 = ri + 1;
    a0 = ai + 1;
  }
  return rows;
}

function toCell(op: Op): DiffCell {
  return { text: op.text, tag: op.tag };
}

export function diffLines(previous: string, proposed: string): DiffRow[] {
  const a = previous.length ? previous.split("\n") : [];
  const b = proposed.length ? proposed.split("\n") : [];
  const n = a.length;
  const m = b.length;
  const pathsA = yamlKeyPaths(a);
  const pathsB = yamlKeyPaths(b);

  // lcs[i][j] = length of LCS of a[i:] and b[j:]
  const lcs: number[][] = Array.from({ length: n + 1 }, () => new Array<number>(m + 1).fill(0));
  for (let i = n - 1; i >= 0; i--) {
    for (let j = m - 1; j >= 0; j--) {
      lcs[i][j] = a[i] === b[j] ? lcs[i + 1][j + 1] + 1 : Math.max(lcs[i + 1][j], lcs[i][j + 1]);
    }
  }

  const ops: Op[] = [];
  let i = 0;
  let j = 0;
  while (i < n && j < m) {
    if (a[i] === b[j]) {
      ops.push({ text: a[i], tag: "equal", path: pathsA[i] });
      i++;
      j++;
    } else if (lcs[i + 1][j] >= lcs[i][j + 1]) {
      ops.push({ text: a[i], tag: "removed", path: pathsA[i] });
      i++;
    } else {
      ops.push({ text: b[j], tag: "added", path: pathsB[j] });
      j++;
    }
  }
  while (i < n) {
    ops.push({ text: a[i], tag: "removed", path: pathsA[i] });
    i++;
  }
  while (j < m) {
    ops.push({ text: b[j], tag: "added", path: pathsB[j] });
    j++;
  }

  const rows: DiffRow[] = [];
  let k = 0;
  while (k < ops.length) {
    if (ops[k].tag === "equal") {
      const cell = toCell(ops[k]);
      rows.push({ left: cell, right: cell });
      k++;
      continue;
    }
    // Gather the contiguous run of non-equal ops (one change hunk) and pair its lines.
    const removed: Op[] = [];
    const added: Op[] = [];
    while (k < ops.length && ops[k].tag !== "equal") {
      if (ops[k].tag === "removed") removed.push(ops[k]);
      else added.push(ops[k]);
      k++;
    }
    rows.push(...pairHunk(removed, added));
  }
  return rows;
}

/** One row of a unified diff: an unchanged line once, else the removed line then the added one. */
export function unifiedRows(rows: DiffRow[]): DiffCell[] {
  const out: DiffCell[] = [];
  for (const row of rows) {
    if (row.left && row.right && row.left.tag === "equal") {
      out.push(row.left);
      continue;
    }
    if (row.left) out.push(row.left);
    if (row.right) out.push(row.right);
  }
  return out;
}

const WORD_CHAR = /[A-Za-z0-9_]/;

/**
 * The changed middle of a line against its counterpart, widened to whole
 * words (`line_no` → `line_number` marks the word, not `o` / `umber`). The
 * common prefix and suffix outside it are left plain.
 */
export function inlineChange(line: string, other: string): { before: string; changed: string; after: string } {
  let start = 0;
  while (start < line.length && start < other.length && line[start] === other[start]) start++;
  let end = 0;
  while (
    end < line.length - start &&
    end < other.length - start &&
    line[line.length - 1 - end] === other[other.length - 1 - end]
  ) {
    end++;
  }
  if (start === line.length && start === other.length) return { before: line, changed: "", after: "" };
  while (start > 0 && WORD_CHAR.test(line[start - 1])) start--;
  while (end > 0 && WORD_CHAR.test(line[line.length - end])) end--;
  return { before: line.slice(0, start), changed: line.slice(start, line.length - end), after: line.slice(line.length - end) };
}

/** One side of a change (zero, one or several checks) as YAML. */
export function sideYaml(side: unknown[]): string {
  return side.length ? toYaml(side.length === 1 ? side[0] : side).trim() : "";
}

function canonical(value: unknown): unknown {
  if (Array.isArray(value)) return value.map(canonical);
  if (value && typeof value === "object") {
    return Object.fromEntries(
      Object.keys(value as Record<string, unknown>)
        .sort()
        .map((k) => [k, canonical((value as Record<string, unknown>)[k])]),
    );
  }
  return value;
}

/**
 * The status of an item from its two sides, as the server-side comparisons
 * report it. Key order doesn't count as a change.
 */
export function itemStatus(before: unknown[], after: unknown[]): "added" | "removed" | "modified" | "unchanged" {
  if (!before.length) return "added";
  if (!after.length) return "removed";
  return JSON.stringify(canonical(before)) === JSON.stringify(canonical(after)) ? "unchanged" : "modified";
}

/**
 * *value* with its object keys put in *reference*'s order, at every level (keys
 * *reference* lacks go last, in their own order). Two sides of a diff can list
 * the same keys in a different order (a frozen version and a live rendering,
 * say); a line diff would read that as changes, so the after side is laid out
 * like the before side first. Arrays are aligned element by element.
 */
export function alignKeys(value: unknown, reference: unknown): unknown {
  if (Array.isArray(value)) {
    const ref = Array.isArray(reference) ? reference : [];
    return value.map((item, i) => alignKeys(item, ref[i]));
  }
  if (!isPlainObject(value)) return value;
  const ref = isPlainObject(reference) ? reference : {};
  const keys = [...Object.keys(ref).filter((k) => k in value), ...Object.keys(value).filter((k) => !(k in ref))];
  return Object.fromEntries(keys.map((k) => [k, alignKeys(value[k], ref[k])]));
}

function isPlainObject(value: unknown): value is Record<string, unknown> {
  return !!value && typeof value === "object" && !Array.isArray(value);
}

/** The line diff of an item's two sides, with the after side laid out like the before side. */
export function itemRows(before: unknown[], after: unknown[]): DiffRow[] {
  return diffLines(sideYaml(before), sideYaml(alignKeys(after, before) as unknown[]));
}
