/**
 * Ported from dqlake's `routes/_sidebar/products/useEditProductState.ts`.
 * Adapted to this app's flatter data model: members are keyed by
 * `binding_id` (dqlake keys by catalog.schema.table because it has no
 * separate binding concept), the schedule buffer is a flat
 * `schedule_cron`/`schedule_tz` pair (no nested cadence object — that
 * shape is reconstructed from/to a 5-field cron string by Task 9's
 * `ProductSchedulingTab`), and owner is a plain string field rather than
 * a principal-search result.
 */
import { useCallback, useEffect, useMemo, useRef, useState } from "react";
import { useQueryClient } from "@tanstack/react-query";
import { useTranslation } from "react-i18next";
import { toast } from "sonner";
import { DEFAULT_SCHEDULE_KIND, type ScheduleKind } from "@/components/common/ScheduleEditor";
import { NEW_SCHEDULE_SCAN_MODE, scheduleInitialScan } from "@/components/schedules/schedule-target";
import { DEFAULT_SCAN_MODE, sampleSizeForScanMode, type ScanMode } from "@/lib/scan-mode";
import {
  useSaveDataProduct,
  useSetObjectGrant,
  useRemoveObjectGrant,
  getGetDataProductQueryKey,
  getListDataProductsQueryKey,
  getListRunSetsQueryKey,
  getListObjectGrantsQueryKey,
  type DataProductOut,
  type DataProductMemberOut,
  type UpdateDataProductIn,
} from "@/lib/api";
import { useSubmitDataProductWithRationale } from "@/lib/api-custom";
import { createSaveGate, runWhilePersisting, saveThenRefetch } from "./saveGate";
import type { OwnerGrantIntent } from "@/components/permissions/PermissionsTab";

function extractApiError(err: unknown, fallback: string): string {
  const axErr = err as { response?: { data?: { detail?: string } } };
  return axErr?.response?.data?.detail ?? fallback;
}

function memberKey(m: DataProductMemberOut): string {
  return m.binding_id;
}

export function useEditProductState(product: DataProductOut) {
  const { t } = useTranslation();
  const qc = useQueryClient();

  // --- Server snapshots (seed + diff baseline) ---
  const serverMemberKeys = useMemo<Set<string>>(() => {
    const s = new Set<string>();
    for (const m of product.members ?? []) s.add(memberKey(m));
    return s;
  }, [product.members]);

  // Server pin per member key, used to detect a pin-only edit on save.
  const serverMemberPins = useMemo<Map<string, number | null>>(() => {
    const m = new Map<string, number | null>();
    for (const x of product.members ?? []) m.set(memberKey(x), x.pinned_version ?? null);
    return m;
  }, [product.members]);

  // --- Local buffered state, seeded once from the server snapshot ---
  const [name, setName] = useState(product.name);
  const [description, setDescription] = useState(product.description ?? "");
  const [owner, setOwnerLocal] = useState(product.owner ?? "");
  const [ownerDisplayName, setOwnerDisplayNameLocal] = useState(product.owner_display_name ?? "");
  // Pending owner grant intent — stashed when the user confirms the
  // OwnerGrantDialog, consumed and cleared in `persist`.
  const [ownerGrantIntent, setOwnerGrantIntent] = useState<OwnerGrantIntent | null>(null);
  const [scheduleCron, setScheduleCronLocal] = useState<string | null>(product.schedule_cron ?? null);
  const [scheduleTz, setScheduleTzLocal] = useState<string>(product.schedule_tz ?? "UTC");
  const [scheduleKind, setScheduleKindLocal] = useState<ScheduleKind>(product.schedule_kind ?? DEFAULT_SCHEDULE_KIND);
  const initialScan = scheduleInitialScan(product);
  // Rows a due run samples per member; 0 = whole table (the pre-column default).
  const [scheduleSampleSize, setScheduleSampleSizeLocal] = useState<number>(initialScan.sampleSize);
  const [scheduleScanMode, setScheduleScanModeLocal] = useState<ScanMode>(initialScan.scanMode);
  // Set by Task 9's ProductSchedulingTab/SchedulePicker while the raw-cron
  // (custom) editor holds an expression the backend scheduler would reject.
  // Gates the header's Save buttons below so a malformed cron never reaches
  // the scheduler's malformed-cron backoff path.
  const [scheduleCronInvalid, setScheduleCronInvalid] = useState(false);
  const [members, setMembers] = useState<DataProductMemberOut[]>(() => product.members ?? []);

  const setOwner = useCallback((v: string) => setOwnerLocal(v), []);
  const setOwnerDisplayName = useCallback((v: string) => setOwnerDisplayNameLocal(v), []);
  const setSchedule = useCallback((cron: string | null, tz?: string) => {
    setScheduleCronLocal(cron);
    if (tz) setScheduleTzLocal(tz);
    if (cron === null) {
      setScheduleScanModeLocal(NEW_SCHEDULE_SCAN_MODE);
      setScheduleSampleSizeLocal(0);
    }
  }, []);
  const setScheduleKind = useCallback((kind: ScheduleKind) => setScheduleKindLocal(kind), []);
  const setScheduleSampleSize = useCallback((size: number) => setScheduleSampleSizeLocal(size), []);
  const setScheduleScanMode = useCallback((mode: ScanMode) => setScheduleScanModeLocal(mode), []);

  /** Add a member to the buffer. Newly added members carry no id yet and no
   *  counts — those land after save + refetch. */
  const addMember = useCallback((m: DataProductMemberOut) => {
    setMembers((prev) => {
      const key = memberKey(m);
      if (prev.some((x) => memberKey(x) === key)) return prev;
      return [...prev, m];
    });
  }, []);

  /** Drop a member from the buffer by its binding id. */
  const removeMember = useCallback((m: DataProductMemberOut) => {
    setMembers((prev) => prev.filter((x) => memberKey(x) !== memberKey(m)));
  }, []);

  /** Pin a member to a specific version, or null to follow latest approved.
   *  Writes to the buffer only; the change is flushed on save. */
  const setMemberPin = useCallback((m: DataProductMemberOut, version: number | null) => {
    setMembers((prev) => prev.map((x) => (memberKey(x) === memberKey(m) ? { ...x, pinned_version: version } : x)));
  }, []);

  // Set right after a successful save/submit so the NEXT server refetch is
  // adopted wholesale into the buffer, overriding the pin-preserving bail
  // below. Right after a save the buffer *is* the just-persisted state, so
  // there is no unsaved edit to protect — and the server may have resolved a
  // value the buffer sent optimistically (most importantly a "follow latest"
  // `pinned_version: null` that the backend pins to a concrete version when
  // `default_auto_upgrade` is off). Without adopting the server's resolved
  // value the buffer clings to its optimistic one and `isDirty` never settles
  // back to false, leaving the space permanently "dirty" (and the nav guard's
  // bypass permanently stuck). See B2-66. Consumed (cleared) by the re-seed
  // effect on the first refetch it sees.
  const resyncRef = useRef(false);

  // Re-seed the buffer from the server after a save/publish refetch, so a
  // just-added member's real rule/check counts populate without a manual
  // refresh. Only adopt when the buffered member SET (keys + pins) already
  // matches the server — i.e. there is no unsaved structural edit to clobber.
  useEffect(() => {
    const serverMembers = product.members ?? [];
    setMembers((prev) => {
      // Post-save resync: adopt the server's resolved member state verbatim
      // (real ids, server-resolved pins, refreshed counts). Safe because it
      // only fires on the refetch that immediately follows an explicit save.
      if (resyncRef.current) {
        resyncRef.current = false;
        return serverMembers;
      }
      if (prev.length !== serverMembers.length) return prev;
      const serverByKey = new Map(serverMembers.map((m) => [memberKey(m), m]));
      for (const m of prev) {
        const s = serverByKey.get(memberKey(m));
        if (!s) return prev;
        if ((m.pinned_version ?? null) !== (s.pinned_version ?? null)) return prev;
      }
      return prev.map((m) => {
        const s = serverByKey.get(memberKey(m))!;
        return { ...s, pinned_version: m.pinned_version ?? null };
      });
    });
  }, [product.members]);

  // --- Dirty detection vs server ---
  const ownerDirty = owner !== (product.owner ?? "");

  const scheduleDirty = useMemo(() => {
    const serverCron = product.schedule_cron ?? null;
    const serverTz = product.schedule_tz ?? "UTC";
    const serverKind: ScheduleKind = product.schedule_kind ?? DEFAULT_SCHEDULE_KIND;
    const serverSampleSize = product.schedule_sample_size ?? 0;
    const serverScanMode: ScanMode = product.schedule_scan_mode ?? DEFAULT_SCAN_MODE;
    if (scheduleCron !== serverCron) return true;
    // Timezone, scope-kind, run scope and scan mode only matter while a schedule exists.
    if (
      scheduleCron !== null &&
      (scheduleTz !== serverTz ||
        scheduleKind !== serverKind ||
        scheduleSampleSize !== serverSampleSize ||
        scheduleScanMode !== serverScanMode)
    ) {
      return true;
    }
    return false;
  }, [
    scheduleCron,
    scheduleTz,
    scheduleKind,
    scheduleSampleSize,
    scheduleScanMode,
    product.schedule_cron,
    product.schedule_tz,
    product.schedule_kind,
    product.schedule_sample_size,
    product.schedule_scan_mode,
  ]);

  const membersDirty = useMemo(() => {
    const cur = new Set(members.map(memberKey));
    if (cur.size !== serverMemberKeys.size) return true;
    for (const k of cur) if (!serverMemberKeys.has(k)) return true;
    for (const m of members) {
      const k = memberKey(m);
      if (serverMemberKeys.has(k) && (m.pinned_version ?? null) !== (serverMemberPins.get(k) ?? null)) {
        return true;
      }
    }
    return false;
  }, [members, serverMemberKeys, serverMemberPins]);

  const isDirty = useMemo(() => {
    if (name !== product.name) return true;
    if (description !== (product.description ?? "")) return true;
    if (ownerDirty) return true;
    if (scheduleDirty) return true;
    if (membersDirty) return true;
    return false;
  }, [name, description, product.name, product.description, ownerDirty, scheduleDirty, membersDirty]);

  // Save is blocked while the Schedule tab's raw-cron editor holds an
  // expression the backend scheduler can't parse — otherwise a PATCH would
  // persist a cron that lands the product in the scheduler's malformed-cron
  // backoff instead of ticking.
  const canSave = isDirty && !scheduleCronInvalid;

  // Bypasses the unsaved-changes nav guard right after a successful save.
  // The local buffer (name/description/owner/schedule/members) is only
  // reconciled against the server via an async invalidate+refetch, so between
  // a save resolving and that refetch settling, `isDirty` is transiently TRUE
  // (buffer != still-stale query data) even though the user JUST saved and
  // has nothing to lose. Without this, navigating in that window fires a
  // spurious "unsaved changes" prompt (B10). Set on save success; cleared once
  // the buffer settles clean again (below), so a genuine later edit still
  // engages the guard.
  const bypassGuardRef = useRef(false);
  useEffect(() => {
    if (!isDirty) bypassGuardRef.current = false;
  }, [isDirty]);

  // --- Mutations ---
  // Suppress the global mutation onError toast — errors are surfaced locally.
  // One save is one request (the changed settings plus the full member list),
  // so it's one edit in the collection's History, and a table that can't join
  // is refused before anything is saved.
  const saveMut = useSaveDataProduct({ mutation: { onError: () => {} } });
  const submitMut = useSubmitDataProductWithRationale({ mutation: { onError: () => {} } });
  const setGrantMut = useSetObjectGrant({ mutation: { onError: () => {} } });
  const removeGrantMut = useRemoveObjectGrant({ mutation: { onError: () => {} } });

  /** Refetch the product and related lists. Resolves once the product detail
   *  (the snapshot `persist` diffs against) has been refetched. */
  const invalidate = useCallback(async () => {
    const detail = qc.invalidateQueries({ queryKey: getGetDataProductQueryKey(product.product_id) });
    qc.invalidateQueries({ queryKey: getListDataProductsQueryKey() });
    qc.invalidateQueries({ queryKey: getListRunSetsQueryKey() });
    await detail;
  }, [qc, product.product_id]);

  // Save and Submit both diff the buffer against `product`, which only updates
  // once the post-save refetch lands. The gate keeps them from overlapping, and
  // `persisting` keeps both buttons disabled until that refetch has landed, so
  // a quick Submit after Save can't replay Save's removals against a stale
  // snapshot (which the server rejects as "member not found").
  const saveGateRef = useRef(createSaveGate());
  const [persisting, setPersisting] = useState(false);

  /** Persist all buffered edits: PATCH name/description/owner/schedule, then
   *  reconcile members (add new, remove dropped, re-add pin-only changes).
   *  Throws on failure. */
  const persist = useCallback(async () => {
    if (scheduleCronInvalid) {
      throw new Error(t("dataProducts.scheduleCronInvalid"));
    }

    const patch: UpdateDataProductIn = {};
    let patchNeeded = false;

    if (name !== product.name) {
      patch.name = name;
      patchNeeded = true;
    }
    if (description !== (product.description ?? "")) {
      patch.description = description;
      patchNeeded = true;
    }
    if (ownerDirty) {
      patch.owner = owner.trim() || null;
      patch.owner_display_name = ownerDisplayName.trim() || null;
      patchNeeded = true;
    }
    if (scheduleDirty) {
      patch.schedule_cron = scheduleCron;
      patch.schedule_tz = scheduleCron !== null ? scheduleTz : (product.schedule_tz ?? "UTC");
      // Only send the scope kind while a schedule exists; clearing the cron
      // leaves the stored kind untouched (the backend never nulls it) and
      // clears the run scope on its own.
      if (scheduleCron !== null) {
        patch.schedule_kind = scheduleKind;
        patch.schedule_sample_size = sampleSizeForScanMode(scheduleScanMode, scheduleSampleSize);
        patch.schedule_scan_mode = scheduleScanMode;
      }
      patchNeeded = true;
    }

    // Members: the full list after the save (the server adds, re-pins and
    // removes to match), or left alone when they're unchanged.
    const membersChanged =
      members.length !== serverMemberKeys.size ||
      members.some((m) => {
        const k = memberKey(m);
        return !serverMemberKeys.has(k) || (m.pinned_version ?? null) !== (serverMemberPins.get(k) ?? null);
      });
    if (patchNeeded || membersChanged) {
      await saveMut.mutateAsync({
        productId: product.product_id,
        data: {
          updates: patchNeeded ? patch : null,
          members: membersChanged
            ? members.map((m) => ({ binding_id: m.binding_id, pinned_version: m.pinned_version ?? null }))
            : null,
        },
      });
    }

    // Write owner grant(s) after the product is persisted.  Fires only when
    // the user confirmed the OwnerGrantDialog; errors are toasted but do NOT
    // roll back the product save.
    if (ownerGrantIntent) {
      const capturedIntent = ownerGrantIntent;
      setOwnerGrantIntent(null);
      try {
        await setGrantMut.mutateAsync({
          objectType: "data_product",
          objectId: product.product_id,
          data: {
            principal_id: capturedIntent.newPrincipalId,
            principal_type: capturedIntent.newPrincipalType,
            principal_name: capturedIntent.newPrincipalName,
            privileges: ["ALL_PRIVILEGES"],
            inherit: true,
          },
        });
        if (capturedIntent.removeOldPrincipalId) {
          await removeGrantMut.mutateAsync({
            objectType: "data_product",
            objectId: product.product_id,
            principalId: capturedIntent.removeOldPrincipalId,
          });
        }
        // Refresh the grants table in the Permissions tab so the newly
        // written ALL_PRIVILEGES grant (and any removed old-owner grant)
        // appear immediately without requiring a navigate-away.
        qc.invalidateQueries({
          queryKey: getListObjectGrantsQueryKey("data_product", product.product_id),
        });
      } catch (grantErr) {
        const axErr = grantErr as { response?: { data?: { detail?: string } } };
        toast.error(axErr?.response?.data?.detail ?? t("permissions.ownerGrantFailed"), {
          duration: 6000,
        });
      }
    }
  }, [
    scheduleCronInvalid,
    t,
    name,
    description,
    owner,
    ownerDisplayName,
    ownerDirty,
    scheduleCron,
    scheduleTz,
    scheduleKind,
    scheduleDirty,
    members,
    serverMemberKeys,
    serverMemberPins,
    product,
    ownerGrantIntent,
    saveMut,
    setGrantMut,
    removeGrantMut,
  ]);

  /** Run a save-like action through the gate, keeping `persisting` set until
   *  the product has been refetched (see `saveThenRefetch`). Returns false if
   *  another save is already running. */
  const runPersisting = useCallback(
    (work: () => Promise<boolean>): Promise<boolean> => runWhilePersisting(saveGateRef.current, setPersisting, work),
    [],
  );

  const handleSaveDraft = useCallback(
    (): Promise<boolean> =>
      runPersisting(() =>
        saveThenRefetch({
          save: persist,
          refetch: invalidate,
          onFailed: (e) => toast.error(extractApiError(e, t("dataProducts.toastSaveFailed")), { duration: 6000 }),
          onSaved: () => {
            bypassGuardRef.current = true;
            resyncRef.current = true;
            toast.success(t("dataProducts.toastSavedDraft"));
          },
        }),
      ),
    [runPersisting, persist, invalidate, t],
  );

  /** Persist any staged edits, then submit the space for review
   *  (draft/rejected -> pending_approval). Mirrors the monitored-table
   *  "Submit for review" flow. Optional change rationale is stored on the
   *  lifecycle event (pending_rationale), not in the comment thread. */
  const handleSubmit = useCallback(
    (rationale?: string | null): Promise<boolean> =>
      runPersisting(() =>
        saveThenRefetch({
          save: async () => {
            await persist();
            await submitMut.mutateAsync({ productId: product.product_id, rationale: rationale ?? null });
          },
          refetch: invalidate,
          onFailed: (e) => toast.error(extractApiError(e, t("dataProducts.toastSubmitFailed")), { duration: 6000 }),
          onSaved: () => {
            bypassGuardRef.current = true;
            resyncRef.current = true;
            toast.success(t("dataProducts.toastSubmitted"));
          },
        }),
      ),
    [runPersisting, persist, submitMut, product.product_id, invalidate, t],
  );

  // Called by the approve handlers (the space-level approve banner AND the
  // member-level review popover) after a successful approval — but ONLY when
  // the buffer was clean beforehand (the caller checks `isDirty`). Approval
  // refetches the product; between the mutation resolving and that refetch
  // settling, the buffer can momentarily disagree with the still-stale query
  // data and trip a spurious "unsaved changes" guard (the same window B10 fixed
  // for the save path). Engaging the bypass suppresses that, and the resync
  // adopts the refreshed server truth so `isDirty` settles cleanly afterwards.
  // Both are safe precisely because the caller only invokes this when there was
  // nothing unsaved to lose — a genuine unsaved edit takes the `isDirty` branch
  // and never calls this, so the guard still fires for it. (B2-66)
  const markApprovedWhenClean = useCallback(() => {
    bypassGuardRef.current = true;
    resyncRef.current = true;
  }, []);

  // A save is one request and then a refetch; treat the whole sequence as
  // "save pending" (not just the request in flight).
  const savePending = persisting || saveMut.isPending;

  return {
    name,
    description,
    setName,
    setDescription,

    owner,
    setOwner,
    ownerDisplayName,
    setOwnerDisplayName,
    setOwnerGrantIntent,

    scheduleCron,
    scheduleTz,
    setSchedule,
    scheduleKind,
    setScheduleKind,
    scheduleSampleSize,
    setScheduleSampleSize,
    scheduleScanMode,
    setScheduleScanMode,
    scheduleCronInvalid,
    setScheduleCronInvalid,

    members,
    addMember,
    removeMember,
    setMemberPin,

    isDirty,
    canSave,
    bypassGuardRef,
    markApprovedWhenClean,
    handleSaveDraft,
    handleSubmit,
    savePending,
    submitPending: savePending || submitMut.isPending,
  };
}

export type EditProductState = ReturnType<typeof useEditProductState>;
