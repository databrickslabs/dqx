import { describe, expect, it } from "bun:test";
import type { DataProductOut, MonitoredTableOut } from "@/lib/api";
import {
  collectionTarget,
  initialScan,
  matchesTargetSearch,
  NEW_SCHEDULE_SCAN_MODE,
  scheduleInitialScan,
  schedulePayload,
  tableTarget,
} from "./schedule-target";

function table(overrides: Partial<MonitoredTableOut> = {}): MonitoredTableOut {
  return {
    binding_id: "b1",
    table_fqn: "main.sales.orders",
    status: "approved",
    owner: "ana@example.com",
    ...overrides,
  } as MonitoredTableOut;
}

function product(overrides: Partial<DataProductOut> = {}): DataProductOut {
  return {
    product_id: "p1",
    name: "Sales",
    owner: "bo@example.com",
    members: [],
    ...overrides,
  } as DataProductOut;
}

describe("tableTarget", () => {
  it("uses the short table name and the FQN as detail", () => {
    const target = tableTarget(table());
    expect(target).toMatchObject({ kind: "table", id: "b1", name: "orders", detail: "main.sales.orders" });
    expect(target.tableFqns).toEqual(["main.sales.orders"]);
  });

  it("has no existing schedule without a cron", () => {
    expect(tableTarget(table()).existing).toBeNull();
  });

  it("carries the existing schedule, defaulting timezone and sample size", () => {
    const target = tableTarget(table({ schedule_cron: "0 6 * * *", schedule_kind: "dq_only" }));
    expect(target.existing).toEqual({
      cron: "0 6 * * *",
      timezone: "UTC",
      kind: "dq_only",
      sampleSize: 0,
      scanMode: "full",
    });
  });

  it("prefers the owner display name", () => {
    expect(tableTarget(table({ owner_display_name: "Ana" })).owner).toBe("Ana");
  });
});

describe("collectionTarget", () => {
  it("preflights only real member tables, not cross-table SQL checks", () => {
    const target = collectionTarget(
      product({
        members: [{ table_fqn: "a.b.c" }, { table_fqn: "__sql_check__/dupes" }] as DataProductOut["members"],
      }),
      "2 tables",
    );
    expect(target.tableFqns).toEqual(["a.b.c"]);
    expect(target.detail).toBe("2 tables");
  });

  it("carries the existing schedule", () => {
    const target = collectionTarget(
      product({
        schedule_cron: "0 * * * *",
        schedule_tz: "Europe/London",
        schedule_sample_size: 500,
        schedule_scan_mode: "incremental",
      }),
      "0 tables",
    );
    expect(target.existing).toEqual({
      cron: "0 * * * *",
      timezone: "Europe/London",
      kind: null,
      sampleSize: 500,
      scanMode: "incremental",
    });
  });
});

describe("matchesTargetSearch", () => {
  it("matches name, detail and owner case-insensitively", () => {
    const target = tableTarget(table());
    expect(matchesTargetSearch(target, "")).toBe(true);
    expect(matchesTargetSearch(target, "SALES")).toBe(true);
    expect(matchesTargetSearch(target, "ana@")).toBe(true);
    expect(matchesTargetSearch(target, "inventory")).toBe(false);
  });
});

describe("schedulePayload", () => {
  it("saves the scan mode with the schedule", () => {
    expect(schedulePayload("0 6 * * *", "UTC", "dq_only", 1000, "full")).toEqual({
      schedule_cron: "0 6 * * *",
      schedule_tz: "UTC",
      schedule_kind: "dq_only",
      schedule_sample_size: 1000,
      schedule_scan_mode: "full",
    });
  });

  it("never samples an incremental schedule", () => {
    expect(schedulePayload("0 6 * * *", "UTC", "dq_only", 1000, "incremental")).toMatchObject({
      schedule_sample_size: 0,
      schedule_scan_mode: "incremental",
    });
  });
});

describe("new schedules", () => {
  it("default to an incremental scan of every changed row", () => {
    expect(NEW_SCHEDULE_SCAN_MODE).toBe("incremental");
    expect(schedulePayload("0 6 * * *", "UTC", "dq_only", 1000, NEW_SCHEDULE_SCAN_MODE)).toMatchObject({
      schedule_scan_mode: "incremental",
      schedule_sample_size: 0,
    });
  });

  it("reset to the defaults when switching from a scheduled full target to an unscheduled one", () => {
    const scheduled = tableTarget(
      table({ schedule_cron: "0 6 * * *", schedule_scan_mode: "full", schedule_sample_size: 500 }),
    );
    const unscheduled = tableTarget(table({ binding_id: "b2" }));
    expect(initialScan(scheduled)).toEqual({ scanMode: "full", sampleSize: 500 });
    expect(initialScan(unscheduled)).toEqual({ scanMode: NEW_SCHEDULE_SCAN_MODE, sampleSize: 0 });
  });

  it("keep the scan mode of a target's existing schedule", () => {
    expect(tableTarget(table({ schedule_cron: "0 6 * * *", schedule_scan_mode: "full" })).existing?.scanMode).toBe(
      "full",
    );
  });
});

describe("scheduleInitialScan", () => {
  it("seeds an unscheduled table or collection with the new-schedule defaults", () => {
    expect(scheduleInitialScan({})).toEqual({ scanMode: NEW_SCHEDULE_SCAN_MODE, sampleSize: 0 });
    expect(scheduleInitialScan(table({ schedule_scan_mode: "full", schedule_sample_size: 500 }))).toEqual({
      scanMode: "incremental",
      sampleSize: 0,
    });
  });

  it("keeps an existing schedule's scan mode and sample size", () => {
    expect(
      scheduleInitialScan(product({ schedule_cron: "0 6 * * *", schedule_scan_mode: "full", schedule_sample_size: 500 })),
    ).toEqual({ scanMode: "full", sampleSize: 500 });
    expect(scheduleInitialScan(table({ schedule_cron: "0 6 * * *", schedule_scan_mode: "incremental" }))).toEqual({
      scanMode: "incremental",
      sampleSize: 0,
    });
  });

  it("reads an existing schedule without a stored scan mode as full", () => {
    expect(scheduleInitialScan(table({ schedule_cron: "0 6 * * *" })).scanMode).toBe("full");
  });
});
