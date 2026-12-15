import { describe, expect, test } from "bun:test";
import type { TFunction } from "i18next";
import en from "@/lib/i18n/locales/en.json";
import es from "@/lib/i18n/locales/es.json";
import fr from "@/lib/i18n/locales/fr.json";
import it from "@/lib/i18n/locales/it.json";
import ptBR from "@/lib/i18n/locales/pt-BR.json";
import {
  collectionRunOutcome,
  compareScanLabels,
  fallbackReasonLabel,
  KNOWN_FALLBACK_REASONS,
  NO_CHANGES,
  NO_NEW_VERSIONS_CODE,
  parseRebaselineDays,
  parseRowKeyColumns,
  parseUncertaintyThreshold,
  RUN_IN_PROGRESS,
  RUN_SKIP_TOAST,
  runSkipReason,
  sampleSizeForScanMode,
  scanBadge,
} from "./scan-mode";

const t = ((key: string, options?: Record<string, unknown>) =>
  options ? `${key}:${JSON.stringify(options)}` : key) as unknown as TFunction;

describe("scanBadge", () => {
  test("labels an incremental run without a tooltip", () => {
    expect(scanBadge({ scan_mode: "incremental", fallback_reason: null }, t)).toEqual({
      label: "scan.badgeIncremental",
      tooltip: null,
    });
  });

  test("labels a full run that fell back with its translated reason as tooltip", () => {
    expect(scanBadge({ scan_mode: "full", fallback_reason: "no_row_key" }, t)).toEqual({
      label: "scan.badgeFull",
      tooltip: "scan.reason.no_row_key",
    });
  });

  test("shows an unknown fallback reason as-is", () => {
    expect(scanBadge({ scan_mode: "full", fallback_reason: "something_new" }, t)).toEqual({
      label: "scan.badgeFull",
      tooltip: "something_new",
    });
  });

  test("a full run without a fallback reason was triggered by the user", () => {
    expect(scanBadge({ scan_mode: "full" }, t)).toEqual({ label: "scan.badgeFull", tooltip: "scan.fullByUser" });
    expect(scanBadge({ scan_mode: "full", fallback_reason: null }, t)).toEqual({
      label: "scan.badgeFull",
      tooltip: "scan.fullByUser",
    });
  });

  test("every full badge has a tooltip", () => {
    for (const fallback_reason of [null, "no_row_key", "something_new"]) {
      expect(scanBadge({ scan_mode: "full", fallback_reason }, t)?.tooltip).toBeTruthy();
    }
  });

  test("runs without a scan mode get no badge", () => {
    expect(scanBadge({ scan_mode: null }, t)).toBeNull();
    expect(scanBadge({}, t)).toBeNull();
  });
});

describe("fallbackReasonLabel", () => {
  test("translates known reasons only", () => {
    expect(fallbackReasonLabel("rebaseline_due", t)).toBe("scan.reason.rebaseline_due");
    expect(fallbackReasonLabel("nope", t)).toBe("nope");
  });
});

describe("parseRowKeyColumns", () => {
  test("trims, drops blanks and duplicates, keeps order", () => {
    expect(parseRowKeyColumns(" order_id, line_no ,, order_id ")).toEqual(["order_id", "line_no"]);
    expect(parseRowKeyColumns("")).toEqual([]);
  });
});

describe("sampleSizeForScanMode", () => {
  test("incremental schedules always scan every changed row", () => {
    expect(sampleSizeForScanMode("incremental", 1000)).toBe(0);
    expect(sampleSizeForScanMode("full", 1000)).toBe(1000);
  });
});

describe("parseRebaselineDays", () => {
  test("accepts whole numbers of days within the bounds", () => {
    expect(parseRebaselineDays("7", 365)).toBe(7);
    expect(parseRebaselineDays(" 1 ", 365)).toBe(1);
    expect(parseRebaselineDays("365", 365)).toBe(365);
  });

  test("rejects zero, negatives, fractions, text and values above the maximum", () => {
    for (const text of ["", "0", "-3", "2.5", "1e2", "seven", "366"]) {
      expect(parseRebaselineDays(text, 365)).toBeNull();
    }
  });
});

describe("parseUncertaintyThreshold", () => {
  test("accepts percents from zero to the maximum", () => {
    expect(parseUncertaintyThreshold("1", 50)).toBe(1);
    expect(parseUncertaintyThreshold(" 0 ", 50)).toBe(0);
    expect(parseUncertaintyThreshold("0.5", 50)).toBe(0.5);
    expect(parseUncertaintyThreshold("50", 50)).toBe(50);
  });

  test("rejects negatives, text, exponents and values above the maximum", () => {
    for (const text of ["", "-1", "1e1", "one", "50.1", "."]) {
      expect(parseUncertaintyThreshold(text, 50)).toBeNull();
    }
  });
});

describe("runSkipReason", () => {
  test("a 409 with the no-new-versions code means no changes", () => {
    const err = { response: { status: 409, data: { detail: { code: NO_NEW_VERSIONS_CODE, message: "m" } } } };
    expect(runSkipReason(err)).toBe(NO_CHANGES);
  });

  test("a 423 means a run is in progress", () => {
    expect(runSkipReason({ response: { status: 423, data: { detail: "busy" } } })).toBe(RUN_IN_PROGRESS);
  });

  test("any other 409, such as a never-approved table, is an error", () => {
    expect(runSkipReason({ response: { status: 409, data: { detail: "never approved" } } })).toBeNull();
    expect(runSkipReason({ response: { status: 409, data: { detail: { code: "other" } } } })).toBeNull();
    expect(runSkipReason({ response: { status: 409 } })).toBeNull();
  });

  test("other errors are errors", () => {
    expect(runSkipReason({ response: { status: 500 } })).toBeNull();
    expect(runSkipReason(new Error("network"))).toBeNull();
    expect(runSkipReason(undefined)).toBeNull();
  });

  test("every skip reason has a toast in every locale", () => {
    for (const locale of [en, es, fr, it, ptBR]) {
      const scan: Record<string, unknown> = locale.scan;
      for (const key of Object.values(RUN_SKIP_TOAST)) {
        expect(typeof scan[key.replace("scan.", "")]).toBe("string");
      }
      expect(typeof scan.toastRunInProgressCount_one).toBe("string");
      expect(typeof scan.toastRunInProgressCount_other).toBe("string");
    }
  });
});

describe("collectionRunOutcome", () => {
  test("started when any member was submitted", () => {
    expect(collectionRunOutcome({ submitted: ["a"], unchanged: ["b"] })).toBe("started");
  });

  test("no changes when nothing was submitted and members were unchanged", () => {
    expect(collectionRunOutcome({ submitted: [], unchanged: ["b"] })).toBe(NO_CHANGES);
  });

  test("run in progress when nothing was submitted and a member had a run in progress", () => {
    expect(collectionRunOutcome({ submitted: [], unchanged: ["b"], in_progress: ["c"] })).toBe(RUN_IN_PROGRESS);
  });

  test("none started when nothing was submitted or unchanged", () => {
    expect(collectionRunOutcome({ submitted: [], unchanged: [] })).toBe("none_started");
    expect(collectionRunOutcome({})).toBe("none_started");
  });
});

describe("fallback reason labels", () => {
  test("every known reason is a complete sentence in every locale", () => {
    for (const locale of [en, es, fr, it, ptBR]) {
      const reasons: Record<string, string> = locale.scan.reason;
      for (const reason of KNOWN_FALLBACK_REASONS) {
        expect(reasons[reason]).toMatch(/^[\p{Lu}\p{Nd}].*[.!]$/u);
      }
      expect(locale.scan.fullByUser).toMatch(/^\p{Lu}.*\.$/u);
    }
  });
});

describe("compareScanLabels", () => {
  test("orders Full and Incremental by label in either direction", () => {
    expect(["Incremental", "Full"].sort((a, b) => compareScanLabels(a, b, 1))).toEqual(["Full", "Incremental"]);
    expect(["Full", "Incremental"].sort((a, b) => compareScanLabels(a, b, -1))).toEqual(["Incremental", "Full"]);
  });

  test("runs without a scan mode sort last in both directions", () => {
    const labels = [null, "Incremental", null, "Full"];
    expect([...labels].sort((a, b) => compareScanLabels(a, b, 1))).toEqual(["Full", "Incremental", null, null]);
    expect([...labels].sort((a, b) => compareScanLabels(a, b, -1))).toEqual(["Incremental", "Full", null, null]);
  });

  test("equal labels compare equal", () => {
    expect(compareScanLabels("Full", "Full", 1)).toBe(0);
    expect(compareScanLabels(null, null, -1)).toBe(0);
  });
});
