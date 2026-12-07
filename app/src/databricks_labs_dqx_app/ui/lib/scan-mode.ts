/** Incremental (Change Data Feed) scan helpers shared by the scheduling tabs,
 *  the Run menu and run history. */
import type { TFunction } from "i18next";

export type ScanMode = "full" | "incremental";

export const DEFAULT_SCAN_MODE: ScanMode = "full";

/** Scan mode of the default Run action (Run now). */
export const DEFAULT_RUN_SCAN_MODE: ScanMode = "incremental";

export const SCAN_MODES: ScanMode[] = ["full", "incremental"];

/** Fallback reasons the backend and task runner record; anything else is shown raw. */
export const KNOWN_FALLBACK_REASONS = [
  "no_row_key",
  "no_base_run",
  "fingerprint_changed",
  "fingerprint_unavailable",
  "schema_changed",
  "rebaseline_due",
  "history_unavailable",
  "table_rewritten",
  "cdf_unavailable",
  "cdf_out_of_range",
  "cdf_schema_change",
  "row_count_mismatch",
  "state_mismatch",
  "concurrent_state_write",
  "base_run_superseded",
  "retry_after_partial_write",
  "row_key_not_unique",
  "subquery_filter",
  "global_verdict_changed",
  "dataset_state_missing",
] as const;

export interface ScanProvenance {
  scan_mode?: string | null;
  start_version?: number | null;
  end_version?: number | null;
  changed_rows?: number | null;
  fallback_reason?: string | null;
  dataset_check_modes?: DatasetCheckModes | null;
}

/** Which dataset-level checks an incremental run evaluated incrementally and which it re-ran on the full table. */
export interface DatasetCheckModes {
  incremental: string[];
  full_table: string[];
}

/** Translated label of a fallback reason, or the raw reason when it isn't known. */
export function fallbackReasonLabel(reason: string, t: TFunction): string {
  return (KNOWN_FALLBACK_REASONS as readonly string[]).includes(reason) ? t(`scan.reason.${reason}`) : reason;
}

/** Classes of the run-history scan badge (the app's light-blue badge palette). */
export const SCAN_BADGE_CLASS =
  "bg-blue-50/60 text-blue-700 border-blue-100 dark:bg-blue-950/20 dark:text-blue-300 dark:border-blue-900/40";

/** Compare two scan badge labels in *dir* (1 ascending, -1 descending); runs without a label sort last either way. */
export function compareScanLabels(a: string | null, b: string | null, dir: number): number {
  if (a === b) return 0;
  if (a === null) return 1;
  if (b === null) return -1;
  return a.localeCompare(b) * dir;
}

/** Run-history scan badge: "Incremental" without a tooltip, or "Full" with why it ran in full. Null for runs without a scan mode. */
export function scanBadge(run: ScanProvenance, t: TFunction): { label: string; tooltip: string | null } | null {
  if (run.scan_mode === "incremental") return { label: t("scan.badgeIncremental"), tooltip: null };
  if (run.scan_mode === "full") {
    return {
      label: t("scan.badgeFull"),
      tooltip: run.fallback_reason ? fallbackReasonLabel(run.fallback_reason, t) : t("scan.fullByUser"),
    };
  }
  return null;
}

/** Parse a comma-separated row-key input into trimmed, de-duplicated column names. */
export function parseRowKeyColumns(text: string): string[] {
  const names = text
    .split(",")
    .map((name) => name.trim())
    .filter(Boolean);
  return names.filter((name, index) => names.indexOf(name) === index);
}

/** Incremental scans read every changed row, so they can't be sampled. */
export function sampleSizeForScanMode(mode: ScanMode, sampleSize: number): number {
  return mode === "incremental" ? 0 : sampleSize;
}

/** The re-baseline interval typed into Settings, or null unless it is a whole number of days from 1 to *max*. */
export function parseRebaselineDays(text: string, max: number): number | null {
  const trimmed = text.trim();
  if (!/^\d+$/.test(trimmed)) return null;
  const days = Number(trimmed);
  return days >= 1 && days <= max ? days : null;
}

/** The uncertainty threshold typed into Settings, or null unless it is a percent from 0 to *max*. */
export function parseUncertaintyThreshold(text: string, max: number): number | null {
  const trimmed = text.trim();
  if (!/^\d+(\.\d+)?$/.test(trimmed)) return null;
  const percent = Number(trimmed);
  return percent <= max ? percent : null;
}

/** Marker a run mutation resolves to when the run found no new table versions. */
export const NO_CHANGES = "no_changes" as const;

/** Whether a run request failed because the table has no new versions since its last scan (HTTP 409). */
export function isNoChangesError(err: unknown): boolean {
  return (err as { response?: { status?: number } })?.response?.status === 409;
}

/** Outcome of a collection run response: some members started, none changed, or none started. */
export function collectionRunOutcome(data: {
  submitted?: unknown[] | null;
  unchanged?: unknown[] | null;
}): "started" | "no_changes" | "none_started" {
  if ((data.submitted?.length ?? 0) > 0) return "started";
  return (data.unchanged?.length ?? 0) > 0 ? NO_CHANGES : "none_started";
}
