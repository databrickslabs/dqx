import { createFileRoute, useNavigate } from "@tanstack/react-router";
import { useCallback, useMemo, useState, Suspense, type ReactNode } from "react";
import { useTranslation } from "react-i18next";
import { QueryErrorResetBoundary, useQueryClient } from "@tanstack/react-query";
import { ErrorBoundary } from "react-error-boundary";
import { toast } from "sonner";
import { PageBreadcrumb } from "@/components/layout/PageBreadcrumb";
import { FadeIn } from "@/components/anim/FadeIn";
import { Button } from "@/components/ui/button";
import { Input } from "@/components/ui/input";
import { Skeleton } from "@/components/ui/skeleton";
import { Tooltip, TooltipContent, TooltipTrigger } from "@/components/ui/tooltip";
import {
  Select,
  SelectContent,
  SelectItem,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  AlertCircle,
  Library,
  Plus,
  Upload,
  RotateCcw,
  Search,
  XCircle,
  Archive,
  ArchiveRestore,
  SendHorizonal,
  CheckCircle2,
  Trash2,
  Loader2,
  Undo2,
  GitCompare,
  FileDown,
} from "lucide-react";
import {
  AlertDialog,
  AlertDialogAction,
  AlertDialogCancel,
  AlertDialogContent,
  AlertDialogDescription,
  AlertDialogFooter,
  AlertDialogHeader,
  AlertDialogTitle,
} from "@/components/ui/alert-dialog";
import {
  useListRegistryRules,
  getListRegistryRulesQueryKey,
  useSubmitRegistryRule,
  useApproveRegistryRule,
  useRejectRegistryRule,
  useDeprecateRegistryRule,
  useUndeprecateRegistryRule,
  useDeleteRegistryRule,
  useRevokeRegistryRule,
  useCurrentUser,
  useListCheckFunctions,
  SavedViewPage,
  type RegistryRuleOut,
} from "@/lib/api";
import { RuleChangesDialog, type RuleChangesTarget } from "@/components/changes/RuleChangesDialog";
import selector from "@/lib/selector";
import type { User as UserType } from "@/lib/api";
import { useLabelDefinitions, exportRegistryRules } from "@/lib/api-custom";
import { ExportDialog } from "@/components/ExportDialog";
import { TagFilter } from "@/components/tags/TagFilter";
import { itemTags, tagId, tagsMatchSelection, type TagOption } from "@/components/tags/tag-filter";
import { usePermissions } from "@/hooks/use-permissions";
import { invalidateAfterRegistryRuleApprovalChange } from "@/lib/registry-rule-invalidation";
import { cn } from "@/lib/utils";
import { Pagination } from "@/components/Pagination";
import { FILTER_TRIGGER_CLASS, FILTER_TRIGGER_PICKED_CLASS } from "@/components/data-table/filter-bar";
import { BulkActionBar } from "@/components/data-table/BulkActionBar";
import { SearchableSelect } from "@/components/data-table/SearchableSelect";
import { GroupBySelect } from "@/components/data-table/GroupBySelect";
import { FilterPills } from "@/components/data-table/FilterToolbar";
import { compareSeverityGroups } from "@/components/rules/severity-group-order";
import { filterLayoutMenuConfig } from "@/components/data-table/filter-layout";
import { MAX_VIEW_STRING_LENGTH, oneOf, stringArrayValue, stringValue } from "@/components/data-table/saved-views";
import { useSavedViews } from "@/components/data-table/useSavedViews";
import { usePageResetOn } from "@/components/data-table/usePageResetOn";
import {
  RULES_FILTERS as FILTERS,
  RULES_FILTER_ALL as ALL,
  RULE_GROUP_BY_VALUES,
  RULE_STATUS_VALUES,
  buildRegistryRulesViewDefs,
  ruleTagSelectionFromValue,
  ruleTagSelectionToValue,
  type RuleGroupBy,
  type RuleStatusValue,
  type RulesFilterKey,
} from "@/components/rules/registry-rules-view";
import {
  RULES_TABLE_COLUMN_LAYOUT,
  RulesTable,
  getRulesTableSortValue,
  getRulesTableSortConfig,
  type RulesTableGroup,
  type RulesTableSortKey,
  type RulesTableSelection,
} from "@/components/rules/RulesTable";
import {
  RULE_LEVEL_ORDER,
  compareRuleColumnTypeGroups,
  datasetCheckFunctionNames,
  ruleColumnTypeGroup,
  ruleLevel,
  type RuleLevel,
} from "@/lib/rule-taxonomy";
import { compareSortValues } from "@/components/data-table/sort";
import {
  RESERVED_NAME_KEY,
  RESERVED_DIMENSION_KEY,
  RESERVED_SEVERITY_KEY,
  orderSeverityValuesForDisplay,
  getTag,
  freeTags,
  colorFor,
  ColorDot,
  STATUS_LABEL_KEYS,
  type LabelColorDefinition,
} from "@/components/RegistryRuleBadges";

export const Route = createFileRoute("/_sidebar/registry-rules/")({
  component: () => (
    <QueryErrorResetBoundary>
      {({ reset }) => (
        <ErrorBoundary onReset={reset} FallbackComponent={RegistryRulesError}>
          <Suspense fallback={<RegistryRulesSkeleton />}>
            <RegistryRulesPage />
          </Suspense>
        </ErrorBoundary>
      )}
    </QueryErrorResetBoundary>
  ),
});

function RegistryRulesError({ resetErrorBoundary }: { resetErrorBoundary: () => void }) {
  const { t } = useTranslation();
  return (
    <div className="flex flex-col items-center justify-center py-16 text-center">
      <AlertCircle className="h-12 w-12 text-destructive/30 mb-3" />
      <p className="text-muted-foreground text-sm mb-1">{t("common.loadFailed")}</p>
      <p className="text-muted-foreground/70 text-xs mb-3">{t("common.retryHint")}</p>
      <Button variant="outline" size="sm" onClick={resetErrorBoundary} className="gap-2">
        <RotateCcw className="h-3 w-3" />
        {t("common.retry")}
      </Button>
    </div>
  );
}

function RegistryRulesSkeleton() {
  return (
    <div className="space-y-6">
      <div className="space-y-2">
        <Skeleton className="h-6 w-24" />
        <Skeleton className="h-8 w-48" />
        <Skeleton className="h-4 w-64" />
      </div>
      <Skeleton className="h-64 w-full" />
    </div>
  );
}

const PAGE_SIZE = 25;
const FILTER_CLASS = FILTER_TRIGGER_CLASS;
const GROUP_BY_OPTIONS: readonly { value: RuleGroupBy; labelKey: string }[] = [
  { value: "none", labelKey: "rulesRegistry.groupByNone" },
  { value: "columnType", labelKey: "rulesRegistry.groupByColumnType" },
  { value: "status", labelKey: "rulesRegistry.groupByStatus" },
  { value: "dimension", labelKey: "rulesRegistry.groupByDimension" },
  { value: "severity", labelKey: "rulesRegistry.groupBySeverity" },
  { value: "mode", labelKey: "rulesRegistry.groupByRuleType" },
  { value: "level", labelKey: "rulesRegistry.groupByLevel" },
  { value: "owner", labelKey: "rulesRegistry.groupByOwner" },
];

function isRuleStatusValue(status: string): status is RuleStatusValue {
  return (RULE_STATUS_VALUES as readonly string[]).includes(status);
}

/** Group order for the Status group-by; an unknown status sorts last. */
function statusRank(status: string): number {
  return isRuleStatusValue(status) ? RULE_STATUS_VALUES.indexOf(status) : RULE_STATUS_VALUES.length;
}

/** Group order for the Level group-by; an unknown (still loading) level sorts last. */
function levelRank(level: RuleLevel | null): number {
  return level ? RULE_LEVEL_ORDER.indexOf(level) : RULE_LEVEL_ORDER.length;
}

function RegistryRulesPage() {
  const { t } = useTranslation();
  const perms = usePermissions();
  const navigate = useNavigate();
  const queryClient = useQueryClient();
  // Non-suspense: currentUserEmail is used only for ownership comparison in
  // isRuleAuthor (to gate revoke for the rule's own author). The query hits a
  // warm cache (AuthGuard has already fetched this) so it resolves synchronously
  // in practice, and isRuleAuthor already guards against the empty-string case.
  const { data: currentUserData } = useCurrentUser(selector<UserType>());
  const currentUserEmail = currentUserData?.user_name ?? "";

  const { data: labelDefsData } = useLabelDefinitions();
  const labelDefinitions = useMemo(() => labelDefsData?.definitions ?? [], [labelDefsData]);
  const dimensionValues = useMemo(
    () => labelDefinitions.find((d) => d.key === RESERVED_DIMENSION_KEY)?.values ?? [],
    [labelDefinitions],
  );
  const severityValues = useMemo(
    () => orderSeverityValuesForDisplay(labelDefinitions.find((d) => d.key === RESERVED_SEVERITY_KEY)?.values ?? []),
    [labelDefinitions],
  );

  // Saved views own the column layout, filter layout and every filter value
  // (search and Group by included). A saved dimension/severity that is no
  // longer defined is dropped once the label definitions load.
  const labelDefsLoaded = labelDefsData !== undefined;
  const viewDefs = useMemo(
    () =>
      buildRegistryRulesViewDefs(RULES_TABLE_COLUMN_LAYOUT, {
        dimensions: labelDefsLoaded ? dimensionValues : null,
        severities: labelDefsLoaded ? severityValues : null,
      }),
    [labelDefsLoaded, dimensionValues, severityValues],
  );
  const views = useSavedViews(SavedViewPage.registry_rules, viewDefs);
  const { values, setValue } = views;
  const statusFilter = stringValue(values.status, ALL);
  const dimensionFilter = stringValue(values.dimension, ALL);
  const severityFilter = stringValue(values.severity, ALL);
  const ownerFilter = stringValue(values.owner, ALL);
  const nameSearch = stringValue(values.search, "");
  const groupBy: RuleGroupBy = oneOf(values.groupBy, RULE_GROUP_BY_VALUES, "none");
  const tagFilter = useMemo(() => ruleTagSelectionFromValue(stringArrayValue(values.labels)), [values.labels]);
  // Any filter edit (or switching view) starts the list from page 1.
  const [page, setPage] = usePageResetOn(values);

  // Only dimension/severity are pushed to the server. Owner, free-text tags
  // (via the shared TagFilter) and the name search are all derived from
  // and filtered over the server-filtered result set client-side — the same
  // one-fetch-then-filter approach the old dqx Active Rules list used. Moving
  // tag filtering client-side (it was previously a single free-text `tag`
  // server param matching key presence) is what lets the tag filter offer
  // key + value multi-select without a new backend query shape.
  const serverParams = useMemo(
    () => ({
      dimension: dimensionFilter === ALL ? undefined : dimensionFilter,
      severity: severityFilter === ALL ? undefined : severityFilter,
    }),
    [dimensionFilter, severityFilter],
  );

  // Non-suspense on purpose: a failed or still-loading list fetch resolves to
  // `data === undefined` rather than suspending/throwing — which historically
  // rendered as a misleading empty "No rules yet" table (P19 bug #3: with a
  // cold cache the empty state showed for the entire fetch, reading as "my
  // rules are gone"). `isPending` (true only while there is no cached data)
  // renders a skeleton and `isError` renders the retry UI instead.
  const { data, isPending, isError, refetch } = useListRegistryRules(serverParams);
  const serverFilteredRules = useMemo(() => data?.data ?? [], [data]);

  const ownerValues = useMemo(() => {
    const set = new Set<string>();
    for (const r of serverFilteredRules) {
      if (r.owner) set.add(r.owner);
    }
    return Array.from(set).sort();
  }, [serverFilteredRules]);

  // Distinct free-text (non-reserved) tags across the server-filtered set,
  // feeding the tag filter. Reserved keys (dimension/severity) are excluded —
  // they have their own dedicated Select facets above.
  const tagOptions = useMemo((): TagOption[] => {
    const seen = new Set<string>();
    const out: TagOption[] = [];
    for (const r of serverFilteredRules) {
      for (const [key, value] of Object.entries(freeTags(r))) {
        const id = tagId("rule", key);
        if (!seen.has(`${id}=${value}`)) {
          seen.add(`${id}=${value}`);
          out.push({ id, value });
        }
      }
    }
    return out;
  }, [serverFilteredRules]);

  const rules = useMemo(() => {
    const q = nameSearch.trim().toLowerCase();
    return serverFilteredRules.filter((r) => {
      if (statusFilter !== ALL && r.display_status !== statusFilter) return false;
      if (ownerFilter !== ALL && (r.owner ?? "") !== ownerFilter) return false;
      const tags = itemTags(Object.entries(freeTags(r)).map(([key, value]) => [tagId("rule", key), value] as const));
      if (!tagsMatchSelection(tags, tagFilter)) return false;
      if (!q) return true;
      const name = getTag(r, RESERVED_NAME_KEY).toLowerCase();
      return name.includes(q) || r.rule_id.toLowerCase().includes(q);
    });
  }, [serverFilteredRules, statusFilter, ownerFilter, tagFilter, nameSearch]);

  // Each check function's registered rule type (row / dataset) drives the
  // Level column and group-by; until the list loads the level is unknown.
  const { data: checkFunctionsData } = useListCheckFunctions();
  const datasetFunctions = useMemo(() => {
    const functions = checkFunctionsData?.data?.functions;
    return functions ? datasetCheckFunctionNames(functions) : null;
  }, [checkFunctionsData]);
  const levelForRule = useCallback(
    (rule: RegistryRuleOut): RuleLevel | null => (datasetFunctions ? ruleLevel(rule, datasetFunctions) : null),
    [datasetFunctions],
  );

  const [sortKey, setSortKey] = useState<RulesTableSortKey | null>("modified");
  const [sortDir, setSortDir] = useState<"asc" | "desc">("desc");

  const handleHeaderClick = useCallback(
    (key: RulesTableSortKey) => {
      // First click uses the column's owner-first default direction (B2-92);
      // repeat clicks toggle to the opposite direction, then clear.
      const { dir } = getRulesTableSortConfig(key);
      if (sortKey !== key) {
        setSortKey(key);
        setSortDir(dir);
        return;
      }
      if (sortDir === dir) {
        setSortDir(dir === "asc" ? "desc" : "asc");
        return;
      }
      setSortKey(null);
    },
    [sortKey, sortDir],
  );

  const groupForRule = useCallback(
    (rule: RegistryRuleOut): RulesTableGroup => {
      switch (groupBy) {
        case "columnType": {
          const value = ruleColumnTypeGroup(rule);
          return { key: value, label: t(`rulesRegistry.columnTypeGroup.${value}`) };
        }
        case "status": {
          const status = rule.display_status;
          return {
            key: status,
            label: isRuleStatusValue(status) ? t(STATUS_LABEL_KEYS[status]) : status,
          };
        }
        case "dimension":
        case "severity": {
          const value = getTag(rule, groupBy === "dimension" ? RESERVED_DIMENSION_KEY : RESERVED_SEVERITY_KEY);
          return { key: value || "__uncategorized", label: value || t("rulesRegistry.groupUncategorized") };
        }
        case "mode":
          return {
            key: rule.mode,
            label:
              rule.mode === "dqx_native"
                ? t("rulesRegistry.modeDqxNative")
                : rule.mode === "lowcode"
                  ? t("rulesRegistry.coreConditionBuilder")
                  : t("rulesRegistry.coreSql"),
          };
        case "level": {
          const level = levelForRule(rule);
          if (!level) return { key: "__pending", label: "—" };
          return {
            key: level,
            label: level === "table" ? t("rulesRegistry.levelTable") : t("rulesRegistry.levelRow"),
          };
        }
        case "owner":
          return {
            key: rule.owner || "__unowned",
            label: rule.owner_display_name || rule.owner || t("rulesRegistry.groupUnowned"),
          };
        case "none":
          return { key: "all", label: "" };
      }
    },
    [groupBy, levelForRule, t],
  );

  // Grouped views sort by group first (so each group's rows are contiguous
  // under one header), then by the active column within a group.
  const sortedRules = useMemo(() => {
    if (!sortKey && groupBy === "none") return rules;
    const sortConfig = sortKey ? getRulesTableSortConfig(sortKey) : null;
    const copy = [...rules];
    copy.sort((a, b) => {
      if (groupBy !== "none") {
        const groupOrder =
          groupBy === "columnType"
            ? compareRuleColumnTypeGroups(a, b)
            : groupBy === "status"
              ? // Lifecycle order (as the Status filter lists it), not alphabetical.
                statusRank(a.display_status) - statusRank(b.display_status)
              : groupBy === "severity"
                ? // Settings order (as the admin editor and severity filter list it), not alphabetical.
                  compareSeverityGroups(
                    getTag(a, RESERVED_SEVERITY_KEY),
                    getTag(b, RESERVED_SEVERITY_KEY),
                    severityValues,
                  )
                : groupBy === "level"
                  ? // Row before Table in every locale, not alphabetical.
                    levelRank(levelForRule(a)) - levelRank(levelForRule(b))
                  : groupForRule(a).label.localeCompare(groupForRule(b).label);
        if (groupOrder !== 0) return groupOrder;
      }
      if (!sortKey || !sortConfig) return 0;
      return compareSortValues(
        getRulesTableSortValue(sortKey, a),
        getRulesTableSortValue(sortKey, b),
        sortDir,
        sortConfig.nullsFirst,
      );
    });
    return copy;
  }, [rules, sortKey, sortDir, groupBy, groupForRule, levelForRule, severityValues]);

  const pagedRules = useMemo(() => {
    const start = (page - 1) * PAGE_SIZE;
    return sortedRules.slice(start, start + PAGE_SIZE);
  }, [sortedRules, page]);
  // Groups collapse to headers, so the grouped view lists every rule unpaginated.
  const visibleRules = groupBy === "none" ? pagedRules : sortedRules;

  const hasActiveFilters =
    statusFilter !== ALL ||
    dimensionFilter !== ALL ||
    severityFilter !== ALL ||
    ownerFilter !== ALL ||
    tagFilter.size > 0 ||
    nameSearch.trim() !== "";

  const invalidate = useCallback(
    () => queryClient.invalidateQueries({ queryKey: getListRegistryRulesQueryKey() }),
    [queryClient],
  );

  // Approve/reject can re-materialize monitored tables the rule is applied
  // to server-side, so those two actions invalidate the wider
  // monitored-tables surface in addition to the registry rules list — see
  // helper doc for why we can't target specific binding IDs here.
  const invalidateAfterApprovalChange = useCallback(
    () => invalidateAfterRegistryRuleApprovalChange(queryClient),
    [queryClient],
  );

  const applyFilter = useCallback(
    (key: RulesFilterKey) => (v: string) => setValue(key, v),
    [setValue],
  );

  const [pendingRuleId, setPendingRuleId] = useState<string | null>(null);
  const [deleteTarget, setDeleteTarget] = useState<RegistryRuleOut | null>(null);
  const [diffTarget, setDiffTarget] = useState<RuleChangesTarget | null>(null);
  const [selectedIds, setSelectedIds] = useState<Set<string>>(new Set());
  const [bulkBusy, setBulkBusy] = useState(false);
  const [bulkApproveOpen, setBulkApproveOpen] = useState(false);
  const [bulkRejectOpen, setBulkRejectOpen] = useState(false);
  const [bulkDeprecateOpen, setBulkDeprecateOpen] = useState(false);
  const [bulkRevokeOpen, setBulkRevokeOpen] = useState(false);
  const [bulkDeleteOpen, setBulkDeleteOpen] = useState(false);
  const [exportOpen, setExportOpen] = useState(false);

  const isRuleAuthor = useCallback(
    (rule: RegistryRuleOut) => {
      if (!currentUserEmail) return false;
      const author = (rule.updated_by ?? rule.created_by ?? "").toLowerCase();
      return author === currentUserEmail.toLowerCase();
    },
    [currentUserEmail],
  );

  const canRevokeRule = useCallback(
    (rule: RegistryRuleOut) =>
      rule.status === "pending_approval" && (perms.canApproveRules || (perms.canCreateRules && isRuleAuthor(rule))),
    [perms.canApproveRules, perms.canCreateRules, isRuleAuthor],
  );

  // Terminal-state rules (deprecated / rejected) are cleanup candidates: an
  // author/approver can select them to export or delete. Mirrors the per-row
  // delete gate (rejected → canCreateRules; deprecated → canApproveRules).
  const canDeleteRule = useCallback(
    (rule: RegistryRuleOut) =>
      (rule.status === "rejected" && perms.canCreateRules) ||
      (rule.status === "deprecated" && perms.canApproveRules) ||
      (rule.status === "draft" && perms.canCreateRules),
    [perms.canCreateRules, perms.canApproveRules],
  );

  const selectableRuleIds = useMemo(() => {
    const ids = new Set<string>();
    for (const r of sortedRules) {
      if (r.is_builtin) continue;
      if (
        (r.status === "pending_approval" && perms.canApproveRules) ||
        (r.status === "approved" && perms.canApproveRules) ||
        canRevokeRule(r) ||
        canDeleteRule(r)
      ) {
        ids.add(r.rule_id);
      }
    }
    return ids;
  }, [sortedRules, perms.canApproveRules, canRevokeRule, canDeleteRule]);

  const selectedRules = useMemo(
    () => sortedRules.filter((r) => selectedIds.has(r.rule_id)),
    [sortedRules, selectedIds],
  );

  const toggleSelect = useCallback((id: string) => {
    setSelectedIds((prev) => {
      const next = new Set(prev);
      if (next.has(id)) next.delete(id);
      else next.add(id);
      return next;
    });
  }, []);

  const toggleSelectAll = useCallback(() => {
    setSelectedIds((prev) => {
      if (prev.size === selectableRuleIds.size) return new Set();
      return new Set(selectableRuleIds);
    });
  }, [selectableRuleIds]);

  const tableSelection = useMemo<RulesTableSelection>(
    () => ({
      selectedIds,
      selectableRuleIds,
      onToggle: toggleSelect,
      onToggleAll: toggleSelectAll,
    }),
    [selectedIds, selectableRuleIds, toggleSelect, toggleSelectAll],
  );

  const submitMutation = useSubmitRegistryRule();
  const approveMutation = useApproveRegistryRule();
  const rejectMutation = useRejectRegistryRule();
  const deprecateMutation = useDeprecateRegistryRule();
  const undeprecateMutation = useUndeprecateRegistryRule();
  const deleteMutation = useDeleteRegistryRule();
  const revokeMutation = useRevokeRegistryRule();

  const bulkAction = useCallback(
    async (
      rulesToAct: RegistryRuleOut[],
      mutate: (ruleId: string) => Promise<unknown>,
      successMsg: string,
      onSuccessInvalidate: () => void = invalidate,
    ) => {
      if (bulkBusy || rulesToAct.length === 0) return;
      setBulkBusy(true);
      let ok = 0;
      let fail = 0;
      let lastDetail = "";
      for (const rule of rulesToAct) {
        try {
          await mutate(rule.rule_id);
          ok++;
        } catch (err: unknown) {
          fail++;
          const detail = (err as { response?: { data?: { detail?: string } } })?.response?.data?.detail;
          if (detail) lastDetail = detail;
        }
      }
      setBulkBusy(false);
      setSelectedIds(new Set());
      onSuccessInvalidate();
      if (fail === 0) {
        toast.success(t("rulesRegistry.bulkSucceeded", { count: ok, msg: successMsg }));
      } else {
        toast.warning(
          t("rulesRegistry.bulkPartial", {
            ok,
            fail,
            reason: lastDetail ? ` — ${lastDetail}` : "",
          }),
        );
      }
    },
    [bulkBusy, invalidate, t],
  );

  const confirmBulkApprove = () => {
    setBulkApproveOpen(false);
    const eligible = selectedRules.filter((r) => r.status === "pending_approval");
    bulkAction(
      eligible,
      (ruleId) => approveMutation.mutateAsync({ ruleId, data: null }),
      t("rulesRegistry.bulkApproved"),
      invalidateAfterApprovalChange,
    );
  };

  const confirmBulkReject = () => {
    setBulkRejectOpen(false);
    const eligible = selectedRules.filter((r) => r.status === "pending_approval");
    bulkAction(
      eligible,
      (ruleId) => rejectMutation.mutateAsync({ ruleId, data: null }),
      t("rulesRegistry.bulkRejected"),
      invalidateAfterApprovalChange,
    );
  };

  const confirmBulkDeprecate = () => {
    setBulkDeprecateOpen(false);
    const eligible = selectedRules.filter((r) => r.status === "approved");
    bulkAction(
      eligible,
      (ruleId) => deprecateMutation.mutateAsync({ ruleId }),
      t("rulesRegistry.bulkDeprecated"),
    );
  };

  const confirmBulkRevoke = () => {
    setBulkRevokeOpen(false);
    const eligible = selectedRules.filter((r) => canRevokeRule(r));
    bulkAction(
      eligible,
      (ruleId) => revokeMutation.mutateAsync({ ruleId }),
      t("rulesRegistry.bulkRevoked"),
    );
  };

  const confirmBulkDelete = () => {
    setBulkDeleteOpen(false);
    const eligible = selectedRules.filter((r) => canDeleteRule(r));
    bulkAction(
      eligible,
      (ruleId) => deleteMutation.mutateAsync({ ruleId }),
      t("rulesRegistry.bulkDeleted"),
    );
  };

  const runAction = useCallback(
    (
      ruleId: string,
      mutate: () => Promise<unknown>,
      successMsg: string,
      errorMsg: string,
      onSuccessInvalidate: () => void = invalidate,
    ) => {
      if (pendingRuleId) return;
      setPendingRuleId(ruleId);
      mutate()
        .then(() => {
          toast.success(successMsg);
          onSuccessInvalidate();
        })
        .catch((err: unknown) => {
          const detail = (err as { response?: { data?: { detail?: string } } })?.response?.data?.detail;
          toast.error(detail || errorMsg, { duration: 6000 });
        })
        .finally(() => setPendingRuleId(null));
    },
    [pendingRuleId, invalidate],
  );

  const handleSubmit = (rule: RegistryRuleOut) =>
    runAction(
      rule.rule_id,
      () => submitMutation.mutateAsync({ ruleId: rule.rule_id, data: null }),
      t("rulesRegistry.toastSubmitted"),
      t("rulesRegistry.toastSubmitFailed"),
    );
  const handleApprove = (rule: RegistryRuleOut) =>
    runAction(
      rule.rule_id,
      () => approveMutation.mutateAsync({ ruleId: rule.rule_id, data: null }),
      t("rulesRegistry.toastApproved"),
      t("rulesRegistry.toastApproveFailed"),
      invalidateAfterApprovalChange,
    );
  const handleReject = (rule: RegistryRuleOut) =>
    runAction(
      rule.rule_id,
      () => rejectMutation.mutateAsync({ ruleId: rule.rule_id, data: null }),
      t("rulesRegistry.toastRejected"),
      t("rulesRegistry.toastRejectFailed"),
      invalidateAfterApprovalChange,
    );
  const handleDeprecate = (rule: RegistryRuleOut) =>
    runAction(
      rule.rule_id,
      () => deprecateMutation.mutateAsync({ ruleId: rule.rule_id }),
      t("rulesRegistry.toastDeprecated"),
      t("rulesRegistry.toastDeprecateFailed"),
    );
  const handleUndeprecate = (rule: RegistryRuleOut) =>
    runAction(
      rule.rule_id,
      () => undeprecateMutation.mutateAsync({ ruleId: rule.rule_id }),
      t("rulesRegistry.toastUndeprecated"),
      t("rulesRegistry.toastUndeprecateFailed"),
    );
  const handleRevoke = (rule: RegistryRuleOut) =>
    runAction(
      rule.rule_id,
      () => revokeMutation.mutateAsync({ ruleId: rule.rule_id }),
      t("rulesRegistry.toastRevoked"),
      t("rulesRegistry.toastRevokeFailed"),
    );
  const confirmDelete = () => {
    if (!deleteTarget) return;
    const rule = deleteTarget;
    setDeleteTarget(null);
    runAction(
      rule.rule_id,
      () => deleteMutation.mutateAsync({ ruleId: rule.rule_id }),
      t("rulesRegistry.toastDeleted"),
      t("rulesRegistry.toastDeleteFailed"),
    );
  };

  const openRule = (rule: RegistryRuleOut) => {
    navigate({ to: "/registry-rules/$ruleId", params: { ruleId: rule.rule_id } });
  };

  const renderActionsCell = useCallback(
    (rule: RegistryRuleOut): ReactNode => {
      const busy = pendingRuleId === rule.rule_id;
      if (busy) {
        return <Loader2 className="h-3.5 w-3.5 animate-spin text-muted-foreground inline-block" />;
      }
      return (
        <div className="flex items-center justify-end gap-1">
          {rule.status === "draft" && perms.canCreateRules && (
            <>
              <Tooltip>
                <TooltipTrigger asChild>
                  <Button
                    variant="ghost"
                    size="sm"
                    className="h-7 w-7 p-0 text-blue-600"
                    aria-label={t("rulesRegistry.actionSubmit")}
                    onClick={() => handleSubmit(rule)}
                  >
                    <SendHorizonal className="h-3.5 w-3.5" />
                  </Button>
                </TooltipTrigger>
                <TooltipContent>{t("rulesRegistry.actionSubmit")}</TooltipContent>
              </Tooltip>
              <Tooltip>
                <TooltipTrigger asChild>
                  <Button
                    variant="ghost"
                    size="sm"
                    className="h-7 w-7 p-0 text-destructive"
                    aria-label={t("rulesRegistry.actionDelete")}
                    onClick={() => setDeleteTarget(rule)}
                  >
                    <Trash2 className="h-3.5 w-3.5" />
                  </Button>
                </TooltipTrigger>
                <TooltipContent>{t("rulesRegistry.actionDelete")}</TooltipContent>
              </Tooltip>
            </>
          )}
          {rule.status === "pending_approval" && perms.canApproveRules && (
            <>
              <Tooltip>
                <TooltipTrigger asChild>
                  <Button
                    variant="ghost"
                    size="sm"
                    className="h-7 w-7 p-0 text-emerald-600"
                    aria-label={t("rulesRegistry.actionApprove")}
                    onClick={() => handleApprove(rule)}
                  >
                    <CheckCircle2 className="h-3.5 w-3.5" />
                  </Button>
                </TooltipTrigger>
                <TooltipContent>{t("rulesRegistry.actionApprove")}</TooltipContent>
              </Tooltip>
              <Tooltip>
                <TooltipTrigger asChild>
                  <Button
                    variant="ghost"
                    size="sm"
                    className="h-7 w-7 p-0 text-destructive"
                    aria-label={t("rulesRegistry.actionReject")}
                    onClick={() => handleReject(rule)}
                  >
                    <XCircle className="h-3.5 w-3.5" />
                  </Button>
                </TooltipTrigger>
                <TooltipContent>{t("rulesRegistry.actionReject")}</TooltipContent>
              </Tooltip>
            </>
          )}
          {/* An approved rule carrying unpublished edit-in-place changes needs
              the SAME send-for-review affordance a draft gets — without it the
              only way to publish a revision as vN+1 was to open the rule's
              detail page, so the row read as a dead end ("Modified since vN"
              with nothing to act on). Backend accepts approved →
              pending_approval for exactly this (RegistryService.submit). */}
          {rule.display_status === "modified" && perms.canCreateRules && (
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-7 w-7 p-0 text-blue-600"
                  aria-label={t("rulesRegistry.submitForReview")}
                  onClick={() => handleSubmit(rule)}
                >
                  <SendHorizonal className="h-3.5 w-3.5" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>{t("rulesRegistry.submitForReview")}</TooltipContent>
            </Tooltip>
          )}
          {/* View changes before Revoke — same order as Tables/Collections
              (Approve → Reject → Diff → Revert). */}
          {(rule.display_status === "modified" || rule.status === "pending_approval") && (
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-7 w-7 p-0 text-purple-600 dark:text-purple-400 dark:hover:text-accent-foreground"
                  aria-label={t("rulesDrafts.diff.viewChanges")}
                  onClick={() =>
                    setDiffTarget({
                      ruleId: rule.rule_id,
                      name: getTag(rule, RESERVED_NAME_KEY) || rule.rule_id,
                      version: rule.version,
                      proposed: rule,
                    })
                  }
                >
                  <GitCompare className="h-3.5 w-3.5" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>{t("rulesDrafts.diff.viewChanges")}</TooltipContent>
            </Tooltip>
          )}
          {canRevokeRule(rule) && (
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-7 w-7 p-0 text-amber-600"
                  aria-label={t("rulesRegistry.actionRevoke")}
                  onClick={() => handleRevoke(rule)}
                >
                  <Undo2 className="h-3.5 w-3.5" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>{t("rulesRegistry.actionRevoke")}</TooltipContent>
            </Tooltip>
          )}
          {rule.status === "approved" && perms.canApproveRules && (
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-7 w-7 p-0"
                  aria-label={t("rulesRegistry.actionDeprecate")}
                  onClick={() => handleDeprecate(rule)}
                >
                  <Archive className="h-3.5 w-3.5" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>{t("rulesRegistry.actionDeprecate")}</TooltipContent>
            </Tooltip>
          )}
          {rule.status === "deprecated" && perms.canApproveRules && (
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-7 w-7 p-0"
                  aria-label={t("rulesRegistry.actionUndeprecate")}
                  onClick={() => handleUndeprecate(rule)}
                >
                  <ArchiveRestore className="h-3.5 w-3.5" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>{t("rulesRegistry.actionUndeprecate")}</TooltipContent>
            </Tooltip>
          )}
          {rule.status === "rejected" && perms.canCreateRules && (
            <Tooltip>
              <TooltipTrigger asChild>
                <Button
                  variant="ghost"
                  size="sm"
                  className="h-7 w-7 p-0 text-destructive"
                  aria-label={t("rulesRegistry.actionDelete")}
                  onClick={() => setDeleteTarget(rule)}
                >
                  <Trash2 className="h-3.5 w-3.5" />
                </Button>
              </TooltipTrigger>
              <TooltipContent>{t("rulesRegistry.actionDelete")}</TooltipContent>
            </Tooltip>
          )}
        </div>
      );
    },
    // eslint-disable-next-line react-hooks/exhaustive-deps
    [pendingRuleId, perms, canRevokeRule],
  );

  // Canonical action order across all three overviews (bug-bash-v4 item 14):
  // Run (where applicable) → Approve → Reject → View changes →
  // [Deprecate → Revoke: rules-only] → Export → Delete → Clear.
  // Rules has no Run; Tables/Collections have no Deprecate.
  const bulkToolbar = (
    <BulkActionBar
      count={selectedIds.size}
      label={t("rulesRegistry.selectedCount", { count: selectedIds.size })}
      busy={bulkBusy}
      onClear={() => setSelectedIds(new Set())}
      clearLabel={t("rulesRegistry.clearSelection")}
    >
      {perms.canApproveRules && selectedRules.some((r) => r.status === "pending_approval") && (
        <Button
          size="sm"
          variant="outline"
          className="gap-1 h-7 text-xs text-emerald-600"
          onClick={() => setBulkApproveOpen(true)}
        >
          <CheckCircle2 className="h-3 w-3" />
          {t("rulesRegistry.bulkApprove")}
        </Button>
      )}
      {perms.canApproveRules && selectedRules.some((r) => r.status === "pending_approval") && (
        <Button
          size="sm"
          variant="outline"
          className="gap-1 h-7 text-xs text-destructive"
          onClick={() => setBulkRejectOpen(true)}
        >
          <XCircle className="h-3 w-3" />
          {t("rulesRegistry.bulkReject")}
        </Button>
      )}
      {perms.canApproveRules && selectedRules.some((r) => r.status === "approved") && (
        <Button
          size="sm"
          variant="outline"
          className="gap-1 h-7 text-xs"
          onClick={() => setBulkDeprecateOpen(true)}
        >
          <Archive className="h-3 w-3" />
          {t("rulesRegistry.bulkDeprecate")}
        </Button>
      )}
      {selectedRules.some((r) => canRevokeRule(r)) && (
        <Button
          size="sm"
          variant="outline"
          className="gap-1 h-7 text-xs text-amber-600"
          onClick={() => setBulkRevokeOpen(true)}
        >
          <Undo2 className="h-3 w-3" />
          {t("rulesRegistry.bulkRevoke")}
        </Button>
      )}
      {/* Export moved off the always-on header into this selection action
          bar — it exports exactly the ticked rows (rule_id[] filter). */}
      <Button
        size="sm"
        variant="outline"
        className="gap-1 h-7 text-xs"
        onClick={() => setExportOpen(true)}
      >
        <FileDown className="h-3 w-3" />
        {t("exportYaml.button")}
      </Button>
      {selectedRules.some((r) => canDeleteRule(r)) && (
        <Button
          size="sm"
          variant="outline"
          className="gap-1 h-7 text-xs text-destructive"
          onClick={() => setBulkDeleteOpen(true)}
        >
          <Trash2 className="h-3 w-3" />
          {t("rulesRegistry.bulkDelete")}
        </Button>
      )}
    </BulkActionBar>
  );

  // Which filter pills show, and in what order (Edit View > Filters). Hiding a
  // filter clears it (useSavedViews) so it can't keep narrowing the list unseen.
  const { filterLayout } = views;

  const filterPills: Record<RulesFilterKey, ReactNode> = {
    search: (
      <div className="relative w-56">
        <Search className="absolute left-2 top-1/2 -translate-y-1/2 h-3.5 w-3.5 text-muted-foreground" />
        <Input
          placeholder={t("rulesRegistry.searchPlaceholder")}
          value={nameSearch}
          maxLength={MAX_VIEW_STRING_LENGTH}
          onChange={(e) => setValue("search", e.target.value)}
          className="h-8 text-xs pl-7"
        />
      </div>
    ),
    status: (
      <Select value={statusFilter} onValueChange={applyFilter("status")}>
        <SelectTrigger
          className={cn(FILTER_CLASS, statusFilter !== ALL && FILTER_TRIGGER_PICKED_CLASS)}
          aria-label={t("rulesRegistry.filterStatuses")}
        >
          <SelectValue>
            {statusFilter === ALL
              ? t("rulesRegistry.allStatuses")
              : `${t("rulesRegistry.colStatus")}: ${isRuleStatusValue(statusFilter) ? t(STATUS_LABEL_KEYS[statusFilter]) : statusFilter}`}
          </SelectValue>
        </SelectTrigger>
        <SelectContent>
          <SelectItem value={ALL} className="text-xs">{t("rulesRegistry.allStatuses")}</SelectItem>
          {RULE_STATUS_VALUES.map((v) => (
            <SelectItem key={v} value={v} className="text-xs">
              {t(STATUS_LABEL_KEYS[v])}
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    ),
    dimension: (
      <Select value={dimensionFilter} onValueChange={applyFilter("dimension")}>
        <SelectTrigger className={cn(FILTER_CLASS, dimensionFilter !== ALL && FILTER_TRIGGER_PICKED_CLASS)} aria-label={t("rulesRegistry.colDimension")}>
          <SelectValue>
            {dimensionFilter === ALL
              ? t("rulesRegistry.allDimensions")
              : `${t("rulesRegistry.colDimension")}: ${dimensionFilter}`}
          </SelectValue>
        </SelectTrigger>
        <SelectContent>
          <SelectItem value={ALL} className="text-xs">{t("rulesRegistry.allDimensions")}</SelectItem>
          {dimensionValues.map((v) => (
            <SelectItem key={v} value={v} className="text-xs">
              <span className="flex items-center gap-1.5">
                <ColorDot color={colorFor(labelDefinitions as LabelColorDefinition[], RESERVED_DIMENSION_KEY, v)} />
                {v}
              </span>
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    ),
    severity: (
      <Select value={severityFilter} onValueChange={applyFilter("severity")}>
        <SelectTrigger className={cn(FILTER_CLASS, severityFilter !== ALL && FILTER_TRIGGER_PICKED_CLASS)} aria-label={t("resultsUi.filterLabelSeverity")}>
          <SelectValue>
            {severityFilter === ALL
              ? t("rulesRegistry.allSeverities")
              : `${t("resultsUi.filterLabelSeverity")}: ${severityFilter}`}
          </SelectValue>
        </SelectTrigger>
        <SelectContent>
          <SelectItem value={ALL} className="text-xs">{t("rulesRegistry.allSeverities")}</SelectItem>
          {severityValues.map((v) => (
            <SelectItem key={v} value={v} className="text-xs">
              <span className="flex items-center gap-1.5">
                <ColorDot color={colorFor(labelDefinitions as LabelColorDefinition[], RESERVED_SEVERITY_KEY, v)} />
                {v}
              </span>
            </SelectItem>
          ))}
        </SelectContent>
      </Select>
    ),
    owner: (
      <SearchableSelect
        value={ownerFilter}
        onChange={applyFilter("owner")}
        options={ownerValues.map((v) => {
          // Best-effort: find a rule with this owner to get its display name.
          const match = serverFilteredRules.find((r) => r.owner === v);
          return { value: v, label: match?.owner_display_name || v };
        })}
        allValue={ALL}
        allLabel={t("rulesRegistry.allOwners")}
        searchPlaceholder={t("common.search")}
        emptyText={t("common.noMatches")}
        ariaLabel={t("rulesRegistry.ownerPlaceholder")}
        label={t("rulesRegistry.ownerPlaceholder")}
      />
    ),
    labels: (
      <TagFilter
        options={tagOptions}
        selected={tagFilter}
        onChange={(next) => setValue("labels", ruleTagSelectionToValue(next))}
      />
    ),
    groupBy: (
      <GroupBySelect
        value={groupBy}
        onChange={(value) => setValue("groupBy", value)}
        options={GROUP_BY_OPTIONS.map(({ value, labelKey }) => ({ value, label: t(labelKey) }))}
      />
    ),
  };

  const filterControls = (
    <>
      <FilterPills
        keys={filterLayout.visibleKeys}
        isPinned={filterLayout.isPinned}
        renderPill={(key) => filterPills[key]}
      />
      {hasActiveFilters && (
        <Button
          variant="ghost"
          size="sm"
          className="h-8 text-xs"
          onClick={() => {
            setValue("status", ALL);
            setValue("dimension", ALL);
            setValue("severity", ALL);
            setValue("owner", ALL);
            setValue("labels", []);
            setValue("search", "");
          }}
        >
          {t("common.clearFilters")}
        </Button>
      )}
    </>
  );

  return (
    <FadeIn>
      <div className="space-y-6">
        <PageBreadcrumb page={t("rulesRegistry.title")} />

        <div className="flex flex-wrap items-start justify-between gap-3">
          <div>
            <h1 className="text-2xl font-semibold tracking-tight">{t("rulesRegistry.title")}</h1>
            <p className="text-sm text-muted-foreground mt-1">{t("rulesRegistry.description")}</p>
          </div>
          <div className="flex items-center gap-2">
            {/* Export lives in the selection action bar (exports the ticked
                rows), not this always-on header. */}
            {perms.canCreateRules && (
              <>
                <Button
                  variant="outline"
                  onClick={() => navigate({ to: "/registry-rules/import" })}
                  className="gap-2"
                >
                  <Upload className="h-4 w-4" />
                  {t("rulesRegistry.importRules")}
                </Button>
                <Button onClick={() => navigate({ to: "/registry-rules/new" })} className="gap-2">
                  <Plus className="h-4 w-4" />
                  {t("rulesRegistry.newRule")}
                </Button>
              </>
            )}
          </div>
        </div>

        {isError ? (
          <RegistryRulesError resetErrorBoundary={() => void refetch()} />
        ) : (
          <>
            {/* ExportDialog lives outside BulkActionBar so it stays mounted even
                when selection drops to 0 (BulkActionBar returns null when count≤0,
                which would abruptly unmount a dialog opened while deselecting). */}
            <ExportDialog
              open={exportOpen}
              onOpenChange={setExportOpen}
              fetchDqx={() => exportRegistryRules({ rule_id: [...selectedIds] })}
            />
            <div className="relative">
              {bulkToolbar}
              {/* Always render the table shell (filters + Edit Columns + headers)
                  and show the loading state as a spinning body row while the list
                  is pending — matching the Tables and Collections pages, which
                  paint the shell immediately and only spin the contents (rather
                  than swapping the whole region for a skeleton block). */}
              <RulesTable
              rows={isPending ? [] : visibleRules}
              labelDefinitions={labelDefinitions}
              groupForRule={groupBy === "none" ? undefined : groupForRule}
              levelForRule={levelForRule}
              forceGroupsExpanded={nameSearch.trim().length > 0}
              sortKey={sortKey}
              sortDir={sortDir}
              onHeaderClick={handleHeaderClick}
              onRowClick={openRule}
              renderActions={renderActionsCell}
              toolbarExtra={filterControls}
              selection={tableSelection}
              columnLayout={views.columnLayout!}
              filterLayout={filterLayoutMenuConfig(filterLayout, (key) => t(FILTERS[key].labelKey))}
              savedViews={views.menuConfig}
              emptyMessage={
                isPending ? (
                  <div className="flex items-center justify-center gap-2 text-sm text-muted-foreground py-4">
                    <Loader2 className="h-4 w-4 animate-spin" />
                    {t("common.loading")}
                  </div>
                ) : (
                  <div className="flex flex-col items-center justify-center text-center">
                    {/* h-12 w-12: an integer 2× of lucide's 24px grid renders
                        crisp 4px strokes; 40px (h-10) is a fractional 5/3 scale
                        whose 3.33px strokes anti-alias soft (P23 item 18). */}
                    <Library className="h-12 w-12 text-muted-foreground/30 mb-3" />
                    <p className="text-sm text-muted-foreground">
                      {hasActiveFilters
                        ? t("rulesRegistry.emptyState")
                        : perms.canCreateRules
                          ? t("rulesRegistry.emptyStateNoRulesCta")
                          : t("rulesRegistry.emptyStateNoRules")}
                    </p>
                  </div>
                )
              }
              />
            </div>
            {groupBy === "none" && (
              <Pagination page={page} totalItems={rules.length} pageSize={PAGE_SIZE} onPageChange={setPage} />
            )}
          </>
        )}
      </div>

      <AlertDialog open={deleteTarget !== null} onOpenChange={(open) => !open && setDeleteTarget(null)}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>{t("rulesRegistry.deleteConfirmTitle")}</AlertDialogTitle>
            <AlertDialogDescription>
              {t("rulesRegistry.deleteConfirmDescription", { name: deleteTarget ? getTag(deleteTarget, RESERVED_NAME_KEY) || deleteTarget.rule_id : "" })}
            </AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t("common.cancel")}</AlertDialogCancel>
            <AlertDialogAction className={cn("bg-destructive text-white hover:bg-destructive/90")} onClick={confirmDelete}>
              {t("rulesRegistry.actionDelete")}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <AlertDialog open={bulkApproveOpen} onOpenChange={setBulkApproveOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t("rulesRegistry.bulkApproveTitle", {
                count: selectedRules.filter((r) => r.status === "pending_approval").length,
              })}
            </AlertDialogTitle>
            <AlertDialogDescription>{t("rulesRegistry.bulkApproveBody")}</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t("common.cancel")}</AlertDialogCancel>
            <AlertDialogAction onClick={confirmBulkApprove}>{t("rulesRegistry.actionApprove")}</AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <AlertDialog open={bulkRejectOpen} onOpenChange={setBulkRejectOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t("rulesRegistry.bulkRejectTitle", {
                count: selectedRules.filter((r) => r.status === "pending_approval").length,
              })}
            </AlertDialogTitle>
            <AlertDialogDescription>{t("rulesRegistry.bulkRejectBody")}</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t("common.cancel")}</AlertDialogCancel>
            <AlertDialogAction
              onClick={confirmBulkReject}
              className="bg-destructive text-white hover:bg-destructive/90"
            >
              {t("rulesRegistry.actionReject")}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <AlertDialog open={bulkDeprecateOpen} onOpenChange={setBulkDeprecateOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t("rulesRegistry.bulkDeprecateTitle", {
                count: selectedRules.filter((r) => r.status === "approved").length,
              })}
            </AlertDialogTitle>
            <AlertDialogDescription>{t("rulesRegistry.bulkDeprecateBody")}</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t("common.cancel")}</AlertDialogCancel>
            <AlertDialogAction onClick={confirmBulkDeprecate}>{t("rulesRegistry.actionDeprecate")}</AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <AlertDialog open={bulkRevokeOpen} onOpenChange={setBulkRevokeOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t("rulesRegistry.bulkRevokeTitle", {
                count: selectedRules.filter((r) => canRevokeRule(r)).length,
              })}
            </AlertDialogTitle>
            <AlertDialogDescription>{t("rulesRegistry.bulkRevokeBody")}</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t("common.cancel")}</AlertDialogCancel>
            <AlertDialogAction onClick={confirmBulkRevoke}>{t("rulesRegistry.actionRevoke")}</AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <AlertDialog open={bulkDeleteOpen} onOpenChange={setBulkDeleteOpen}>
        <AlertDialogContent>
          <AlertDialogHeader>
            <AlertDialogTitle>
              {t("rulesRegistry.bulkDeleteTitle", {
                count: selectedRules.filter((r) => canDeleteRule(r)).length,
              })}
            </AlertDialogTitle>
            <AlertDialogDescription>{t("rulesRegistry.bulkDeleteBody")}</AlertDialogDescription>
          </AlertDialogHeader>
          <AlertDialogFooter>
            <AlertDialogCancel>{t("common.cancel")}</AlertDialogCancel>
            <AlertDialogAction
              onClick={confirmBulkDelete}
              className="bg-destructive text-white hover:bg-destructive/90"
            >
              {t("rulesRegistry.actionDelete")}
            </AlertDialogAction>
          </AlertDialogFooter>
        </AlertDialogContent>
      </AlertDialog>

      <RuleChangesDialog target={diffTarget} onClose={() => setDiffTarget(null)} />
    </FadeIn>
  );
}
