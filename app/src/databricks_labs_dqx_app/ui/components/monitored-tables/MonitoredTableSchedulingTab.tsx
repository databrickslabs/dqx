/** Monitored Table Schedule tab (P21 item 14; back in the tab strip per P25
 *  item 1, reverting P23 item 13's move into the header ⋮ menu). Reuses the
 *  shared `ScheduleEditor` composition (empty-state → picker → remove) that
 *  the Table Space Schedule tab uses, but persists on its own: schedule is
 *  operational config orthogonal to the applied-rules draft/submit lifecycle,
 *  so it has a dedicated Save button (PATCH `/monitored-tables/{id}/schedule`)
 *  instead of riding the header's Save-as-draft. Only approved tables with a
 *  schedule fire on the in-app scheduler — the footer note says so.
 *
 *  Removing a saved schedule takes effect straight away, after a confirmation,
 *  the same as on the Schedules page; removing an unsaved draft just discards it.
 */
import { useMemo, useState } from "react";
import { useTranslation } from "react-i18next";
import { useQueryClient } from "@tanstack/react-query";
import { Link } from "@tanstack/react-router";
import { toast } from "sonner";
import { CalendarClock, Loader2, Save } from "lucide-react";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import { ScheduleEditor, DEFAULT_SCHEDULE_KIND, type ScheduleKind } from "@/components/common/ScheduleEditor";
import { ScheduleApprovalNotice } from "@/components/common/ScheduleApprovalNotice";
import { ScheduleGrantWarning } from "@/components/common/ScheduleGrantWarning";
import { useScheduleGrantPreflight } from "@/components/schedules/useScheduleGrantPreflight";
import {
  useListDataProducts,
  useUpdateMonitoredTableRowKey,
  useUpdateMonitoredTableSchedule,
  type MonitoredTableOut,
} from "@/lib/api";
import { NEW_SCHEDULE_SCAN_MODE, scheduleInitialScan } from "@/components/schedules/schedule-target";
import { DEFAULT_SCAN_MODE, parseRowKeyColumns, sampleSizeForScanMode, type ScanMode } from "@/lib/scan-mode";
import { invalidateAfterMonitoredTableChange } from "@/lib/monitored-table-invalidation";
import { cronHint } from "@/lib/cron";

const DEFAULT_TZ = "UTC";

function extractApiError(err: unknown, fallback: string): string {
  const axErr = err as { response?: { data?: { detail?: string } } };
  return axErr?.response?.data?.detail ?? fallback;
}

export function MonitoredTableSchedulingTab({
  table,
  canEdit,
}: {
  table: MonitoredTableOut;
  canEdit: boolean;
}) {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const bindingId = table.binding_id;

  // Local buffer, seeded from the persisted schedule. `null` cron = no schedule.
  const [cron, setCron] = useState<string | null>(table.schedule_cron ?? null);
  const [tz, setTz] = useState<string>(table.schedule_tz ?? DEFAULT_TZ);
  const [scheduleKind, setScheduleKind] = useState<ScheduleKind>(table.schedule_kind ?? DEFAULT_SCHEDULE_KIND);
  const initial = scheduleInitialScan(table);
  // 0 = scan the whole table, which is what a schedule with no stored scope did.
  const [sampleSize, setSampleSize] = useState<number>(initial.sampleSize);
  const [scanMode, setScanMode] = useState<ScanMode>(initial.scanMode);
  const serverRowKey = (table.row_key_columns ?? []).join(", ");
  const [rowKeyText, setRowKeyText] = useState(serverRowKey);
  const [cronInvalid, setCronInvalid] = useState(false);
  const [confirmRemove, setConfirmRemove] = useState(false);

  const serverCron = table.schedule_cron ?? null;
  const serverTz = table.schedule_tz ?? DEFAULT_TZ;
  const serverKind: ScheduleKind = table.schedule_kind ?? DEFAULT_SCHEDULE_KIND;
  const serverSampleSize = table.schedule_sample_size ?? 0;
  const serverScanMode: ScanMode = table.schedule_scan_mode ?? DEFAULT_SCAN_MODE;
  const dirty =
    cron !== serverCron ||
    (cron !== null &&
      (tz !== serverTz ||
        scheduleKind !== serverKind ||
        sampleSize !== serverSampleSize ||
        scanMode !== serverScanMode));

  // Preflight: scheduled runs read this table as a service account, so setting
  // up a schedule requires the caller to be able to grant those SPs SELECT.
  // When they can't, we hard-block the save and show a warning naming who can.
  // Gated on scheduling intent, not merely on edit rights (see the hook).
  const tableFqns = useMemo(() => [table.table_fqn], [table.table_fqn]);
  const preflight = useScheduleGrantPreflight(tableFqns, canEdit && cron !== null);
  // Only block when a schedule is actually being set/kept — clearing it (null
  // cron) needs no grant, matching the backend gate.
  const blockForSchedule = preflight.hasGrantIssue && cron !== null;

  // While the preflight for a newly-set cron is still in flight we do not yet
  // know whether to block, so hold the save rather than let it through to a
  // backend 403.
  const preflightPending = cron !== null && preflight.isFetching;
  const canSave = dirty && !cronInvalid && !blockForSchedule && !preflightPending;

  const updateMut = useUpdateMonitoredTableSchedule({ mutation: { onError: () => {} } });
  const rowKeyMut = useUpdateMonitoredTableRowKey({ mutation: { onError: () => {} } });
  const rowKeyDirty = parseRowKeyColumns(rowKeyText).join(", ") !== serverRowKey;

  const handleSaveRowKey = () => {
    rowKeyMut.mutate(
      { bindingId, data: { row_key_columns: parseRowKeyColumns(rowKeyText) } },
      {
        onSuccess: () => {
          toast.success(t("scan.rowKeySaved"));
          invalidateAfterMonitoredTableChange(queryClient, bindingId);
        },
        onError: (err) => {
          toast.error(extractApiError(err, t("scan.rowKeySaveFailed")), { duration: 6000 });
        },
      },
    );
  };

  // Cross-schedule visibility (item 21): a parent Table Space that includes
  // this table can carry its own schedule, which the in-app scheduler runs
  // against every member — including this table — independently of any
  // schedule set here. Surface those so the owner isn't surprised by
  // "extra" runs. Resolved client-side from the products list, which already
  // returns every product's members fully populated (see
  // `DataProductService.list_products`), so no dedicated reverse-lookup
  // endpoint is needed. Ported from dqlake's `BindingSchedulingTab`
  // "Scheduled by data products" section (dqlake surfaces the same list via a
  // backend `scheduling_data_products` field; DQX derives it here instead).
  const { data: productsData } = useListDataProducts();
  const schedulingSpaces = useMemo(
    () =>
      (productsData?.data ?? []).filter(
        (p) => !!p.schedule_cron && (p.members ?? []).some((m) => m.binding_id === bindingId),
      ),
    [productsData, bindingId],
  );

  const handleSave = () => {
    updateMut.mutate(
      {
        bindingId,
        data: {
          schedule_cron: cron,
          schedule_tz: cron !== null ? tz : null,
          schedule_kind: scheduleKind,
          schedule_sample_size: cron !== null ? sampleSizeForScanMode(scanMode, sampleSize) : null,
          schedule_scan_mode: scanMode,
        },
      },
      {
        onSuccess: () => {
          toast.success(t("monitoredTables.scheduleToastSaved"));
          invalidateAfterMonitoredTableChange(queryClient, bindingId);
        },
        onError: (err) => {
          toast.error(extractApiError(err, t("monitoredTables.scheduleToastSaveFailed")), { duration: 6000 });
        },
      },
    );
  };

  const clearSchedule = () => {
    setCron(null);
    setTz(DEFAULT_TZ);
    setScanMode(NEW_SCHEDULE_SCAN_MODE);
    setSampleSize(0);
    setCronInvalid(false);
  };

  const handleRemove = () => {
    // Nothing is saved yet, so there is nothing to remove on the server.
    if (serverCron === null) {
      clearSchedule();
      return true;
    }
    // Deferred until confirmed: the cron on screen keeps its validity, so
    // cancelling cannot leave an invalid cron saveable.
    setConfirmRemove(true);
    return false;
  };

  const confirmRemoval = () => {
    setConfirmRemove(false);
    updateMut.mutate(
      {
        bindingId,
        data: {
          schedule_cron: null,
          schedule_tz: null,
          schedule_kind: serverKind,
          schedule_sample_size: null,
        },
      },
      {
        onSuccess: () => {
          clearSchedule();
          toast.success(t("schedules.removed"));
          invalidateAfterMonitoredTableChange(queryClient, bindingId);
        },
        onError: (err) => {
          toast.error(extractApiError(err, t("monitoredTables.scheduleToastSaveFailed")), { duration: 6000 });
        },
      },
    );
  };

  return (
    <div className="pt-4 space-y-8">
      <ScheduleEditor
        key={cron === null ? "unscheduled" : "scheduled"}
        cron={cron}
        timezone={tz}
        canEdit={canEdit}
        scheduleKind={scheduleKind}
        sampleSize={sampleSize}
        onChange={(nextCron, nextTz) => {
          setCron(nextCron);
          setTz(nextTz);
        }}
        onKindChange={setScheduleKind}
        onSampleSizeChange={setSampleSize}
        scanMode={scanMode}
        onScanModeChange={setScanMode}
        onRemove={handleRemove}
        onValidityChange={(valid) => setCronInvalid(!valid)}
        banner={
          !table.version || blockForSchedule ? (
            <div className="space-y-3">
              {!table.version ? <ScheduleApprovalNotice entity="table" /> : null}
              {blockForSchedule ? <ScheduleGrantWarning entity="table" preflight={preflight} /> : null}
            </div>
          ) : undefined
        }
        footerNote={t("monitoredTables.scheduleFooterNote")}
        emptyText={t("monitoredTables.scheduleEmptyText")}
        actions={
          canEdit ? (
            <Button size="sm" onClick={handleSave} disabled={!canSave || updateMut.isPending} className="gap-2">
              {updateMut.isPending ? <Loader2 className="h-4 w-4 animate-spin" /> : <Save className="h-4 w-4" />}
              {t("monitoredTables.scheduleSaveButton")}
            </Button>
          ) : undefined
        }
      />

      <section className="space-y-3 border-t pt-6 max-w-xl">
        <h3 className="text-sm font-medium">{t("scan.rowKeyTitle")}</h3>
        <p className="text-xs text-muted-foreground">{t("scan.rowKeyDescription")}</p>
        <div className="space-y-2">
          <Label htmlFor="row-key-columns">{t("scan.rowKeyLabel")}</Label>
          <div className="flex gap-2">
            <Input
              id="row-key-columns"
              value={rowKeyText}
              onChange={(e) => setRowKeyText(e.target.value)}
              placeholder={t("scan.rowKeyPlaceholder")}
              disabled={!canEdit}
            />
            {canEdit && (
              <Button
                size="sm"
                variant="outline"
                onClick={handleSaveRowKey}
                disabled={!rowKeyDirty || rowKeyMut.isPending}
                className="gap-2 shrink-0"
              >
                {rowKeyMut.isPending ? <Loader2 className="h-4 w-4 animate-spin" /> : <Save className="h-4 w-4" />}
                {t("scan.rowKeySaveButton")}
              </Button>
            )}
          </div>
        </div>
      </section>

      {schedulingSpaces.length > 0 && (
        <section className="space-y-3 border-t pt-6 max-w-xl">
          <h3 className="text-sm font-medium">{t("monitoredTables.scheduleCrossTitle")}</h3>
          <p className="text-xs text-muted-foreground">{t("monitoredTables.scheduleCrossDescription")}</p>
          <ul className="space-y-2">
            {schedulingSpaces.map((sp) => (
              <li
                key={sp.product_id}
                className="flex items-center justify-between gap-3 rounded-md border bg-muted/30 px-3 py-2"
              >
                <div className="min-w-0 space-y-0.5">
                  <div className="flex items-center gap-1.5 text-sm font-medium">
                    <CalendarClock className="h-3.5 w-3.5 shrink-0 text-muted-foreground" />
                    <span className="truncate">{sp.name}</span>
                  </div>
                  <div className="text-xs text-muted-foreground">
                    {cronHint(sp.schedule_cron ?? "", sp.schedule_tz, t)}
                  </div>
                </div>
                <Button variant="outline" size="sm" asChild className="shrink-0">
                  <Link to="/collections/$productId" params={{ productId: sp.product_id }} search={{ tab: "scheduling" }}>
                    {t("monitoredTables.scheduleCrossManage")}
                  </Link>
                </Button>
              </li>
            ))}
          </ul>
        </section>
      )}
      <AlertDialog open={confirmRemove} onOpenChange={setConfirmRemove}>
        <AlertDialogContent aria-describedby={undefined}>
          <AlertDialogHeader>
            <AlertDialogTitle>{t("schedules.removeConfirm", { name: table.table_fqn })}</AlertDialogTitle>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t("common.cancel")}</AlertDialogCancel>
            <AlertDialogAction className="bg-destructive text-white hover:bg-destructive/90" onClick={confirmRemoval}>
              {t("dataProducts.scheduleRemoveButton")}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>
    </div>
  );
}
