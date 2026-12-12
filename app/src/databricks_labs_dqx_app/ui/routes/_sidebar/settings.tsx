import { createFileRoute, useNavigate } from "@tanstack/react-router";
import { QueryErrorResetBoundary, useQueryClient } from "@tanstack/react-query";
import { ErrorBoundary } from "react-error-boundary";
import { useTranslation } from "react-i18next";
import { Button } from "@/components/ui/button";
import { PageBreadcrumb } from "@/components/layout/PageBreadcrumb";
import { AlertCircle, AlertTriangle, BarChart3, CheckCircle2, Clock, Cpu, Database, ExternalLink, FlaskConical, Globe, KeyRound, Loader2, Lock, Palette, Scale, Search, SlidersHorizontal, Tags, Plus, Trash2, Users, X, ShieldCheck, Sparkles } from "lucide-react";
import { FadeIn } from "@/components/anim/FadeIn";
import { ShinyText } from "@/components/anim/ShinyText";
import { RoleManagement } from "@/components/RoleManagement";
import {
  Card,
  CardContent,
  CardHeader,
  CardTitle,
} from "@/components/ui/card";
import { Input } from "@/components/ui/input";
import { Label } from "@/components/ui/label";
import { Badge } from "@/components/ui/badge";
import { Checkbox } from "@/components/ui/checkbox";
import { Textarea } from "@/components/ui/textarea";
import { Switch } from "@/components/ui/switch";
import {
  useTimezone,
  useSaveTimezone,
  getTimezoneQueryKey,
  useLabelDefinitions,
  useSaveLabelDefinitions,
  getLabelDefinitionsQueryKey,
  useRetentionSettings,
  useSaveRetentionSettings,
  getRetentionSettingsQueryKey,
  useRunReviewStatuses,
  useSaveRunReviewStatuses,
  getRunReviewStatusesQueryKey,
  type RetentionSettingsOut,
  type RunReviewStatusOption,
  useWorkspaceHost,
} from "@/lib/api-custom";
import {
  HEX_COLOR_RE,
  LABEL_KEY_RE,
  SELF_GATED_TAG_KEYS,
  defToDraft,
  draftToDef,
  labelDraftsSaveable,
  reconcileSavedLabelDrafts,
  shouldCloseExpandedValue,
  type CriticalityValue,
  type DraftDefinition,
} from "@/lib/label-definition-drafts";
import { resolveCriticality } from "@/lib/registry-rule-conversion";
import { GovernedKeyPicker, type GovernedKeySeed } from "@/components/settings/GovernedKeyPicker";
import { BrandingCard, ThemeCard } from "@/components/settings/styling";
import {
  useGetAiSettings,
  useSaveAiSettings,
  getGetAiSettingsQueryKey,
  useListModelServices,
  useGetRulesRegistrySettings,
  useSaveRulesRegistrySettings,
  getGetRulesRegistrySettingsQueryKey,
  useGetApprovalsMode,
  useSaveApprovalsMode,
  getGetApprovalsModeQueryKey,
  useGetComputeSettings,
  useSaveComputeSettings,
  getGetComputeSettingsQueryKey,
  useGetRequireDraftRunSettings,
  useSaveRequireDraftRunSettings,
  getGetRequireDraftRunSettingsQueryKey,
  useGetDraftRunSampleLimit,
  useGetIncrementalRebaselineDays,
  useSaveIncrementalRebaselineDays,
  getGetIncrementalRebaselineDaysQueryKey,
  useGetIncrementalUncertaintyThreshold,
  useSaveIncrementalUncertaintyThreshold,
  getGetIncrementalUncertaintyThresholdQueryKey,
  useGetProfilerSample,
  useSaveProfilerSample,
  useSaveDraftRunSampleLimit,
  getGetDraftRunSampleLimitQueryKey,
  getGetProfilerSampleQueryKey,
  useGetShareTablesWithWorkspaceUsers,
  useSaveShareTablesWithWorkspaceUsers,
  getGetShareTablesWithWorkspaceUsersQueryKey,
  useListComputeWarehouses,
  useGetWarehouseAccess,
  getGetWarehouseAccessQueryKey,
  useGrantWarehouseAccess,
  type AiSettingsIn,
  type RulesRegistrySettingsIn,
  type ComputeSettingsIn,
  type JobsComputeModel,
  type WarehouseOut,
} from "@/lib/api";
import {
  Select,
  SelectContent,
  SelectGroup,
  SelectItem,
  SelectLabel,
  SelectTrigger,
  SelectValue,
} from "@/components/ui/select";
import {
  Dialog,
  DialogContent,
  DialogDescription,
  DialogFooter,
  DialogHeader,
  DialogTitle,
} from "@/components/ui/dialog";
import { useResetDatabase, useResetStatus, getResetStatusQueryKey } from "@/lib/api";
import { resetJustFinished, resetPollInterval } from "@/lib/resetCompletion";
import type { AxiosError } from "axios";
import { toast } from "sonner";
import { useCurrentUserRoleSuspense } from "@/hooks/use-suspense-queries";
import { usePermissions } from "@/hooks/use-permissions";
import { sampleValueForKind } from "@/lib/sampling";
import { parseRebaselineDays, parseUncertaintyThreshold } from "@/lib/scan-mode";
import { Fragment, Suspense, useMemo, useState, useRef, useEffect, useCallback, type ComponentType, type ReactNode, type RefObject } from "react";
import { Skeleton } from "@/components/ui/skeleton";
import { Tabs, TabsContent, TabsList, TabsTrigger } from "@/components/ui/tabs";
import { cn } from "@/lib/utils";
import {
  Popover,
  PopoverContent,
  PopoverTrigger,
} from "@/components/ui/popover";
import {
  Tooltip,
  TooltipContent,
  TooltipProvider,
  TooltipTrigger,
} from "@/components/ui/tooltip";
import { ChevronDown, Check } from "lucide-react";
import { motion, AnimatePresence } from "motion/react";
import { AI_ICON_COLOR, AI_TEXT_GRADIENT } from "@/lib/ai-style";
import { extractApiError } from "@/lib/api-error";
import { SampleSelector, type SampleKind } from "@/components/rules/test/RuleTestPanel";

export const Route = createFileRoute("/_sidebar/settings")({
  component: () => <ConfigPage />,
});

function getAllTimezones(): { value: string; label: string; offset: string }[] {
  let zones: string[];
  try {
    zones = (Intl as unknown as { supportedValuesOf(k: string): string[] }).supportedValuesOf("timeZone");
  } catch {
    zones = [];
  }
  if (!zones.includes("UTC")) zones = ["UTC", ...zones];

  const now = new Date();
  return zones.map((tz) => {
    const short = new Intl.DateTimeFormat("en-US", {
      timeZone: tz,
      timeZoneName: "short",
    })
      .formatToParts(now)
      .find((p) => p.type === "timeZoneName")?.value ?? "";
    const offset = new Intl.DateTimeFormat("en-US", {
      timeZone: tz,
      timeZoneName: "longOffset",
    })
      .formatToParts(now)
      .find((p) => p.type === "timeZoneName")?.value ?? "";
    const city = tz.split("/").pop()?.replace(/_/g, " ") ?? tz;
    return {
      value: tz,
      label: `${tz} (${short})`,
      offset,
      _city: city,
      _region: tz.split("/")[0] ?? "",
    };
  });
}

const ALL_TIMEZONES = getAllTimezones();

function SectionError({
  resetErrorBoundary,
}: {
  resetErrorBoundary: () => void;
}) {
  const { t } = useTranslation();
  return (
    <div className="flex flex-col gap-2 items-start">
      <p className="text-sm text-destructive flex items-center gap-1">
        <AlertCircle className="h-4 w-4" /> {t("config.sectionLoadFailed")}
      </p>
      <Button variant="outline" size="sm" onClick={resetErrorBoundary}>
        {t("common.retry")}
      </Button>
    </div>
  );
}

function TimezoneSettings() {
  const { t } = useTranslation();
  const { data: tz, isLoading } = useTimezone();
  const saveMutation = useSaveTimezone();
  const queryClient = useQueryClient();
  const { data: role } = useCurrentUserRoleSuspense();
  const isAdmin = role?.data?.role === "admin";

  const currentTz = (tz as { timezone: string } | undefined)?.timezone ?? "UTC";

  const [open, setOpen] = useState(false);
  const [search, setSearch] = useState("");
  const inputRef = useRef<HTMLInputElement>(null);

  useEffect(() => {
    if (open) setTimeout(() => inputRef.current?.focus(), 50);
  }, [open]);

  const filtered = useMemo(() => {
    if (!search) return ALL_TIMEZONES;
    const q = search.toLowerCase();
    return ALL_TIMEZONES.filter(
      (tz) =>
        tz.value.toLowerCase().includes(q) ||
        tz.label.toLowerCase().includes(q) ||
        tz.offset.toLowerCase().includes(q),
    );
  }, [search]);

  const handleSelect = (value: string) => {
    setOpen(false);
    setSearch("");
    if (value === currentTz) return;
    saveMutation.mutate(
      { data: { timezone: value } },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getTimezoneQueryKey() });
          toast.success(t("config.timezoneUpdated", { value }));
        },
        onError: () => toast.error(t("config.failedToSaveTimezone")),
      },
    );
  };

  if (isLoading) return <Skeleton className="h-10 w-64" />;

  const currentLabel = ALL_TIMEZONES.find((t) => t.value === currentTz)?.label ?? currentTz;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Globe className="h-5 w-5" />
          {t("config.timezoneTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="flex items-center gap-3">
          <Popover open={open} onOpenChange={setOpen}>
            <PopoverTrigger asChild>
              <Button
                variant="outline"
                role="combobox"
                aria-expanded={open}
                className="w-96 justify-between font-normal"
                disabled={!isAdmin || saveMutation.isPending}
              >
                <span className="truncate">{currentLabel}</span>
                <ChevronDown className="ml-2 h-4 w-4 shrink-0 opacity-50" />
              </Button>
            </PopoverTrigger>
            <PopoverContent className="w-96 p-0" align="start">
              <div className="flex items-center border-b px-3 py-2">
                <Search className="mr-2 h-4 w-4 shrink-0 opacity-50" />
                <Input
                  ref={inputRef}
                  placeholder={t("config.searchTimezones")}
                  value={search}
                  onChange={(e) => setSearch(e.target.value)}
                  className="h-8 border-0 p-0 shadow-none focus-visible:ring-0"
                />
              </div>
              <div className="max-h-72 overflow-y-auto">
                {filtered.length === 0 && (
                  <p className="px-3 py-4 text-sm text-muted-foreground text-center">{t("config.noTimezoneFound")}</p>
                )}
                {filtered.map((opt) => (
                  <button
                    key={opt.value}
                    type="button"
                    className={cn(
                      "flex w-full items-center gap-2 px-3 py-2 text-sm hover:bg-accent hover:text-accent-foreground cursor-pointer",
                      opt.value === currentTz && "bg-accent/50 font-medium",
                    )}
                    onClick={() => handleSelect(opt.value)}
                  >
                    <Check className={cn("h-4 w-4 shrink-0", opt.value === currentTz ? "opacity-100 text-green-500" : "opacity-0")} />
                    <span className="truncate">{opt.label}</span>
                    <span className="ml-auto text-xs text-muted-foreground shrink-0">{opt.offset}</span>
                  </button>
                ))}
              </div>
            </PopoverContent>
          </Popover>
          {saveMutation.isPending && <Loader2 className="h-4 w-4 animate-spin text-muted-foreground" />}
          {!isAdmin && (
            <span className="text-xs text-muted-foreground">{t("config.adminOnly")}</span>
          )}
        </div>
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Label Definitions — admin-managed catalog of label keys + allowed values.
// Drives the constrained label picker on rule authoring pages, including the
// reserved ``weight`` key (which controls the weight selector / row).
// ─────────────────────────────────────────────────────────────────────────────

const RESERVED_WEIGHT_KEY = "weight";
const RESERVED_SEVERITY_KEY = "severity";

/** Red asterisk marking a required field — pair with a label, no annotation needed for optional fields. */
function RequiredAsterisk() {
  return (
    <span className="text-destructive" aria-hidden="true">
      *
    </span>
  );
}

/** Small padlock affordance explaining why a reserved field is locked, on hover/focus. */
function LockedFieldHint({ text }: { text: string }) {
  return (
    <TooltipProvider>
      <Tooltip>
        <TooltipTrigger asChild>
          <span
            className="inline-flex items-center justify-center text-muted-foreground hover:text-foreground cursor-help"
            aria-label={text}
            tabIndex={0}
          >
            <Lock className="h-3 w-3" />
          </span>
        </TooltipTrigger>
        <TooltipContent className="max-w-xs text-xs">
          <p>{text}</p>
        </TooltipContent>
      </Tooltip>
    </TooltipProvider>
  );
}

// Draft <-> API mapping (`DraftDefinition` / `defToDraft` / `draftToDef`)
// lives in `lib/label-definition-drafts.ts` so it's unit-testable without
// rendering this route.

function LabelDefinitionsSettings() {
  const { t } = useTranslation();
  const { data, isLoading } = useLabelDefinitions();
  const queryClient = useQueryClient();
  const saveMutation = useSaveLabelDefinitions();

  const [drafts, setDrafts] = useState<DraftDefinition[]>([]);
  const [hydrated, setHydrated] = useState(false);

  useEffect(() => {
    if (data && !hydrated) {
      setDrafts((data.definitions ?? []).map(defToDraft));
      setHydrated(true);
    }
  }, [data, hydrated]);

  const validation = useMemo(() => {
    const errors: string[] = [];
    const seen = new Set<string>();
    for (const d of drafts) {
      const k = d.key.trim();
      if (!k) {
        // A keyless draft is silently not-yet-saveable (the auto-save guard
        // skips it); we don't surface a warning for it.
        continue;
      }
      if (!LABEL_KEY_RE.test(k)) {
        errors.push(t("config.labelKeyInvalid", { key: k }));
      }
      if (seen.has(k)) errors.push(t("config.labelKeyDuplicate", { key: k }));
      seen.add(k);
    }
    return errors;
  }, [drafts, t]);

  // Auto-save: debounced 600ms after any change, guarded by validation.
  const saveTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);
  // Every edit increments this, including invalid/new blank drafts. Save
  // responses may only reconcile the exact revision they were issued for.
  const editRevisionRef = useRef(0);

  const triggerAutoSave = useCallback(
    (nextDrafts: DraftDefinition[]) => {
      editRevisionRef.current += 1;
      const saveRevision = editRevisionRef.current;
      // An invalid draft (e.g. a new blank card) must not cancel a pending
      // save of the last valid state, or an edit made just before it is lost.
      // The bumped revision still marks that save's response as stale.
      if (!labelDraftsSaveable(nextDrafts)) return;
      if (saveTimerRef.current) clearTimeout(saveTimerRef.current);
      saveTimerRef.current = setTimeout(() => {
        const definitions = nextDrafts.map(draftToDef);
        saveMutation.mutate(
          { data: { definitions } },
          {
            onSuccess: (resp) => {
              queryClient.invalidateQueries({ queryKey: getLabelDefinitionsQueryKey() });
              setDrafts((current) =>
                reconcileSavedLabelDrafts(
                  current,
                  resp.data.definitions,
                  saveRevision,
                  editRevisionRef.current,
                ),
              );
              toast.success(
                definitions.length === 0
                  ? t("config.clearedLabels")
                  : t("config.savedLabels", { count: definitions.length }),
              );
            },
            onError: (err: unknown) => {
              const axErr = err as AxiosError<{ detail?: string }>;
              toast.error(axErr?.response?.data?.detail ?? t("config.failedSaveLabels"));
            },
          },
        );
      }, 600);
    },
    [saveMutation, queryClient, t],
  );

  // Clean up timer on unmount.
  useEffect(() => () => { if (saveTimerRef.current) clearTimeout(saveTimerRef.current); }, []);

  // Compute the next drafts from the rendered state, then set and save them.
  // Side effects stay out of setDrafts updaters, which React may run twice.
  const commitDrafts = (next: DraftDefinition[]) => {
    setDrafts(next);
    triggerAutoSave(next);
  };

  const updateDraft = (draftId: string, patch: Partial<DraftDefinition>) => {
    commitDrafts(drafts.map((d) => (d.draftId === draftId ? { ...d, ...patch } : d)));
  };

  const removeDraft = (draftId: string) => {
    commitDrafts(drafts.filter((d) => d.draftId !== draftId));
  };

  const addDraft = () => {
    // Empty keys don't save, but registering the edit prevents an older
    // in-flight response from discarding this new blank card.
    commitDrafts([
      ...drafts,
      {
        draftId: crypto.randomUUID(),
        key: "",
        description: "",
        values: [],
        allow_custom_values: false,
        value_colors: null,
        value_descriptions: null,
        value_criticality: null,
        is_builtin: false,
      },
    ]);
  };

  // Seed a normal, editable custom-tag draft from a Unity Catalog governed tag.
  // Import-time population only — the key/description/allowed values are copied
  // once, then it behaves like any hand-authored draft (no ongoing sync).
  const addGovernedDraft = (seed: GovernedKeySeed) => {
    // Guard against a governed key that already exists as a draft.
    if (drafts.some((d) => d.key.trim() === seed.key.trim())) return;
    // Governed key is valid and non-empty, so a save can fire immediately.
    commitDrafts([
      ...drafts,
      {
        draftId: crypto.randomUUID(),
        key: seed.key,
        description: seed.description,
        values: [...seed.values],
        allow_custom_values: false,
        value_colors: null,
        value_descriptions: null,
        value_criticality: null,
        is_builtin: false,
      },
    ]);
  };

  if (isLoading) {
    return <Skeleton className="h-40 w-full" />;
  }

  const isBuiltinDef = (d: DraftDefinition) =>
    !!d.is_builtin || d.key === RESERVED_WEIGHT_KEY || d.key === RESERVED_SEVERITY_KEY;

  const builtinDrafts = drafts.filter(isBuiltinDef);
  const customDrafts = drafts.filter((d) => !isBuiltinDef(d));

  return (
    <div className="space-y-6">
      {/* Built-in tags */}
      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2">
            <Tags className="h-5 w-5" />
            {t("config.builtinTagsTitle")}
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-3">
          {builtinDrafts.length === 0 && (
            <div className="rounded-md border border-dashed p-6 text-center text-sm text-muted-foreground">
              {t("config.noLabelDefinitions")}
            </div>
          )}
          {builtinDrafts.map((d) => (
            <DefinitionEditorCard
              key={d.draftId}
              draft={d}
              onChange={(patch) => updateDraft(d.draftId, patch)}
              onRemove={() => removeDraft(d.draftId)}
            />
          ))}
        </CardContent>
      </Card>

      {/* Custom tags */}
      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2">
            <Tags className="h-5 w-5" />
            {t("config.customTagsTitle")}
          </CardTitle>
        </CardHeader>
        <CardContent className="space-y-3">
          {customDrafts.length === 0 && (
            <div className="rounded-md border border-dashed p-6 text-center text-sm text-muted-foreground">
              {t("config.noLabelDefinitions")}
            </div>
          )}
          {customDrafts.map((d) => (
            <DefinitionEditorCard
              key={d.draftId}
              draft={d}
              onChange={(patch) => updateDraft(d.draftId, patch)}
              onRemove={() => removeDraft(d.draftId)}
            />
          ))}
          <div className="flex flex-wrap items-center gap-2">
            <Button variant="outline" size="sm" onClick={() => addDraft()} className="gap-1.5">
              <Plus className="h-3.5 w-3.5" />
              {t("config.addLabelDefinition")}
            </Button>
            <GovernedKeyPicker
              existingKeys={drafts.map((d) => d.key)}
              onPick={addGovernedDraft}
            />
          </div>
          {validation.length > 0 && (
            <div className="rounded-md border border-destructive/30 bg-destructive/5 p-3 space-y-1">
              {validation.map((msg, i) => (
                <p key={i} className="text-xs text-destructive flex items-start gap-1.5">
                  <AlertCircle className="h-3.5 w-3.5 shrink-0 mt-0.5" />
                  <span>{msg}</span>
                </p>
              ))}
            </div>
          )}
        </CardContent>
      </Card>
    </div>
  );
}

interface DefinitionEditorCardProps {
  draft: DraftDefinition;
  onChange: (patch: Partial<DraftDefinition>) => void;
  onRemove: () => void;
}

/**
 * Color dot that opens a small popover (native color input + hex field) on
 * click — replaces the old always-visible color box so the collapsed value
 * row stays compact and the picker only appears when needed.
 */
function ValueColorEditor({
  value,
  color,
  onSetColor,
}: {
  value: string;
  color: string | undefined;
  onSetColor: (color: string | null) => void;
}) {
  const { t } = useTranslation();
  const [open, setOpen] = useState(false);
  const [hexText, setHexText] = useState(color ?? "");

  useEffect(() => {
    setHexText(color ?? "");
  }, [color]);

  const commitHex = (raw: string) => {
    const trimmed = raw.trim();
    if (!trimmed) {
      onSetColor(null);
      return;
    }
    const normalised = trimmed.startsWith("#") ? trimmed : `#${trimmed}`;
    if (HEX_COLOR_RE.test(normalised)) {
      onSetColor(normalised);
    } else {
      // Invalid input — revert the text box rather than persisting garbage.
      setHexText(color ?? "");
    }
  };

  const swatchColor = color && HEX_COLOR_RE.test(color) ? color : undefined;

  return (
    <Popover open={open} onOpenChange={setOpen}>
      <PopoverTrigger asChild>
        <button
          type="button"
          onClick={(e) => e.stopPropagation()}
          aria-label={t("config.valueColorAria", { value })}
          title={t("config.valueColorTitle", { value })}
          className={cn(
            "h-3.5 w-3.5 shrink-0 rounded-full border cursor-pointer transition-transform hover:scale-125",
            !swatchColor && "border-dashed",
          )}
          style={{ backgroundColor: swatchColor ?? "transparent" }}
        />
      </PopoverTrigger>
      <PopoverContent
        className="w-48 p-2"
        align="start"
        onClick={(e) => e.stopPropagation()}
      >
        <div className="flex items-center gap-2">
          <input
            type="color"
            aria-label={t("config.valueColorAria", { value })}
            value={swatchColor ?? "#94a3b8"}
            onChange={(e) => onSetColor(e.target.value)}
            className="h-7 w-8 cursor-pointer rounded border p-0"
          />
          <Input
            value={hexText}
            onChange={(e) => setHexText(e.target.value)}
            onBlur={(e) => commitHex(e.target.value)}
            onKeyDown={(e) => {
              if (e.key === "Enter") {
                e.preventDefault();
                commitHex(e.currentTarget.value);
              }
            }}
            placeholder={t("config.valueColorPlaceholder")}
            className="h-7 flex-1 text-xs font-mono"
          />
        </div>
      </PopoverContent>
    </Popover>
  );
}

function nextAutoValueName(existing: string[]): string {
  const taken = new Set(existing);
  let i = 1;
  while (taken.has(`value_${i}`)) i++;
  return `value_${i}`;
}

/**
 * Row-based allowed-values editor, modeled on dqlake's ColumnsUsedPanel:
 * each value is a collapsed row (color dot + name + optional description
 * preview) that expands on click into name/color/description inputs.
 * Replaces the old "type a value + press Enter" text box.
 */
export function AllowedValuesEditor({
  draft,
  onChange,
  outsideClickRootRef,
}: {
  draft: DraftDefinition;
  onChange: (patch: Partial<DraftDefinition>) => void;
  outsideClickRootRef: RefObject<HTMLDivElement | null>;
}) {
  const { t } = useTranslation();
  const [expanded, setExpanded] = useState<number | null>(null);

  useEffect(() => {
    if (expanded === null) return;
    const handler = (e: MouseEvent) => {
      const target = e.target as HTMLElement | null;
      if (shouldCloseExpandedValue(target, outsideClickRootRef.current)) setExpanded(null);
    };
    document.addEventListener("mousedown", handler);
    return () => document.removeEventListener("mousedown", handler);
  }, [expanded, outsideClickRootRef]);

  const values = draft.values;
  const colors = draft.value_colors ?? {};
  const descriptions = draft.value_descriptions ?? {};
  const criticalities = draft.value_criticality ?? {};

  // Severity values are stored/seeded lowest-first (Low..Critical) so they
  // read as an ascending scale when authored, but every display surface
  // wants highest-first — see `orderSeverityValuesForDisplay` in
  // RegistryRuleBadges.tsx, which this mirrors for the admin editor. Only
  // the *display* order flips; `patchValue`/`removeAt` below still index
  // into the underlying `values` array by its stored position.
  const isSeverity = draft.key.trim() === RESERVED_SEVERITY_KEY;
  const displayIndices = isSeverity
    ? values.map((_, i) => i).reverse()
    : values.map((_, i) => i);

  const patchValue = (
    i: number,
    patch: {
      name?: string;
      color?: string | null;
      description?: string;
      criticality?: CriticalityValue;
      isDefault?: boolean;
    },
  ) => {
    const current = values[i];
    if (current === undefined) return;
    let nextValues = values;
    let nextColors = colors;
    let nextDescriptions = descriptions;
    let nextCriticalities = criticalities;
    let nextDefault = draft.default_value ?? null;

    if (patch.name !== undefined && patch.name !== current) {
      nextValues = values.map((v, idx) => (idx === i ? patch.name! : v));
      if (nextDefault === current) nextDefault = patch.name;
      if (colors[current] !== undefined) {
        nextColors = { ...colors };
        nextColors[patch.name] = nextColors[current];
        delete nextColors[current];
      }
      if (descriptions[current] !== undefined) {
        nextDescriptions = { ...descriptions };
        nextDescriptions[patch.name] = nextDescriptions[current];
        delete nextDescriptions[current];
      }
      if (criticalities[current] !== undefined) {
        nextCriticalities = { ...criticalities };
        nextCriticalities[patch.name] = nextCriticalities[current];
        delete nextCriticalities[current];
      }
    }
    const targetKey = patch.name ?? current;

    if (patch.color !== undefined) {
      nextColors = { ...nextColors };
      if (patch.color) nextColors[targetKey] = patch.color;
      else delete nextColors[targetKey];
    }
    if (patch.description !== undefined) {
      nextDescriptions = { ...nextDescriptions };
      if (patch.description.trim()) nextDescriptions[targetKey] = patch.description;
      else delete nextDescriptions[targetKey];
    }
    if (patch.criticality !== undefined) {
      nextCriticalities = { ...nextCriticalities, [targetKey]: patch.criticality };
    }
    if (patch.isDefault !== undefined) {
      // One default per tag: ticking a value replaces any previous default.
      nextDefault = patch.isDefault ? targetKey : nextDefault === targetKey ? null : nextDefault;
    }

    onChange({
      values: nextValues,
      default_value: nextDefault,
      value_colors: Object.keys(nextColors).length > 0 ? nextColors : null,
      value_descriptions: Object.keys(nextDescriptions).length > 0 ? nextDescriptions : null,
      value_criticality: Object.keys(nextCriticalities).length > 0 ? nextCriticalities : null,
    });
  };

  const removeAt = (i: number) => {
    const current = values[i];
    const nextColors = { ...colors };
    delete nextColors[current];
    const nextDescriptions = { ...descriptions };
    delete nextDescriptions[current];
    const nextCriticalities = { ...criticalities };
    delete nextCriticalities[current];
    onChange({
      values: values.filter((_, idx) => idx !== i),
      default_value: draft.default_value === current ? null : (draft.default_value ?? null),
      value_colors: Object.keys(nextColors).length > 0 ? nextColors : null,
      value_descriptions: Object.keys(nextDescriptions).length > 0 ? nextDescriptions : null,
      value_criticality: Object.keys(nextCriticalities).length > 0 ? nextCriticalities : null,
    });
    if (expanded === i) setExpanded(null);
  };

  const addValue = () => {
    const name = nextAutoValueName(values);
    onChange({ values: [...values, name] });
    setExpanded(values.length);
  };

  // The name column is as wide as the longest value (monospace, so in ch), so
  // every description starts at the same x and no name is cut off.
  const nameColumnCh = Math.max(1, ...values.map((value) => value.length));

  return (
    <div className="space-y-1.5">
      {displayIndices.map((i) => {
        const v = values[i];
        const isOpen = expanded === i;
        const color = colors[v];
        const description = descriptions[v] ?? "";
        const isDefault = !!v && draft.default_value === v;
        return (
          <div
            key={i}
            className={cn(
              "rounded-md border bg-muted/30 cursor-pointer transition-colors",
              isOpen && "bg-background border-primary/40",
            )}
            onClick={() => setExpanded(isOpen ? null : i)}
          >
            <div
              className={cn(
                // Clicking the expand/collapse row must not select its text.
                "grid items-center gap-2 px-2.5 py-1.5 select-none",
                isSeverity ? "grid-cols-[auto_1fr_auto_auto]" : "grid-cols-[auto_1fr_auto]",
              )}
            >
              <ValueColorEditor value={v} color={color} onSetColor={(c) => patchValue(i, { color: c })} />
              <span className="flex items-center gap-2 min-w-0">
                <span className="font-mono text-xs shrink-0" style={{ width: `${nameColumnCh}ch` }}>
                  {v}
                </span>
                <Badge
                  variant="secondary"
                  className={cn("h-4 px-1.5 text-[10px] font-normal shrink-0", !isDefault && "invisible")}
                  aria-hidden={!isDefault}
                >
                  {t("config.defaultValueBadge")}
                </Badge>
                {description && !isOpen && (
                  <span className="truncate text-xs text-muted-foreground">{description}</span>
                )}
              </span>
              {/* Severity values additionally carry the admin-editable DQX
                  criticality they materialize as (warn/error) — read by the
                  backend's `resolve_criticality`; unset values fall back to
                  the built-in defaults, which is what `resolveCriticality`
                  renders here so the selector always shows the effective
                  criticality. */}
              {isSeverity && (
                <span onClick={(e) => e.stopPropagation()}>
                  <Select
                    value={resolveCriticality(v, draft.value_criticality)}
                    onValueChange={(next) => patchValue(i, { criticality: next as CriticalityValue })}
                  >
                    <SelectTrigger
                      aria-label={t("config.valueCriticalityAria", { value: v })}
                      title={t("config.valueCriticalityTitle", { value: v })}
                      className="h-6 w-24 text-xs"
                    >
                      <SelectValue />
                    </SelectTrigger>
                    <SelectContent>
                      <SelectItem value="warn" className="text-xs">
                        {t("config.criticalityWarn")}
                      </SelectItem>
                      <SelectItem value="error" className="text-xs">
                        {t("config.criticalityError")}
                      </SelectItem>
                    </SelectContent>
                  </Select>
                </span>
              )}
              <button
                type="button"
                aria-label={t("config.removeValueAria", { value: v })}
                className="text-muted-foreground hover:text-destructive transition-colors"
                onClick={(e) => {
                  e.stopPropagation();
                  removeAt(i);
                }}
              >
                <X className="h-3.5 w-3.5" />
              </button>
            </div>
            <AnimatePresence initial={false}>
              {isOpen && (
                <motion.div
                  key="expanded"
                  initial={{ height: 0, opacity: 0 }}
                  animate={{ height: "auto", opacity: 1 }}
                  exit={{ height: 0, opacity: 0 }}
                  transition={{ duration: 0.18, ease: "easeInOut" }}
                  className="overflow-hidden"
                  onClick={(e) => e.stopPropagation()}
                >
                  <div className="border-t px-2.5 pb-2.5 pt-2">
                    <div className="flex items-end gap-2">
                      <div className="space-y-1 shrink-0">
                        <Label className="text-xs text-muted-foreground">
                          {t("config.valueLabel")} <RequiredAsterisk />
                        </Label>
                        <Input
                          value={v}
                          onChange={(e) => patchValue(i, { name: e.target.value })}
                          className="h-7 w-40 text-xs font-mono"
                        />
                      </div>
                      <div className="flex-1 space-y-1">
                        <Label className="text-xs text-muted-foreground">{t("config.descriptionLabel")}</Label>
                        <Textarea
                          value={description}
                          onChange={(e) => patchValue(i, { description: e.target.value })}
                          placeholder={t("config.valueDescriptionPlaceholder")}
                          className="w-full text-xs min-h-[28px] py-1 resize-none"
                          rows={1}
                        />
                      </div>
                      <label
                        className="flex h-7 shrink-0 cursor-pointer items-center gap-1.5 text-xs select-none"
                        title={t("config.defaultValueHint")}
                      >
                        <Checkbox
                          checked={isDefault}
                          onCheckedChange={(c) => patchValue(i, { isDefault: c === true })}
                        />
                        <span>{t("config.defaultValueLabel")}</span>
                      </label>
                    </div>
                  </div>
                </motion.div>
              )}
            </AnimatePresence>
          </div>
        );
      })}
      <Button type="button" variant="outline" size="sm" onClick={addValue} className="h-7 gap-1.5 text-xs">
        <Plus className="h-3.5 w-3.5" />
        {t("config.addValue")}
      </Button>
    </div>
  );
}

/** Per-tag options. Reserved dimension/severity keys have fixed values and
 * dedicated submit-gated fields, so both options render locked for them. */
function TagOptionsEditor({
  draft,
  onChange,
}: {
  draft: DraftDefinition;
  onChange: (patch: Partial<DraftDefinition>) => void;
}) {
  const { t } = useTranslation();
  const selfGated = SELF_GATED_TAG_KEYS.has(draft.key.trim());
  const customLocked = !!draft.is_builtin;
  const option = (
    checked: boolean,
    locked: boolean,
    onToggle: (checked: boolean) => void,
    label: string,
    hint: string,
  ) => (
    <label
      className={cn(
        "flex items-center gap-1.5 text-sm select-none",
        locked ? "text-muted-foreground" : "cursor-pointer",
      )}
      title={hint}
    >
      <Checkbox checked={checked} onCheckedChange={(c) => onToggle(c === true)} disabled={locked} />
      <span>{label}</span>
    </label>
  );
  return (
    <div className="flex flex-wrap items-center gap-x-5 gap-y-1.5">
      {option(
        customLocked ? false : draft.allow_custom_values,
        customLocked,
        (c) => onChange({ allow_custom_values: c }),
        t("config.allowCustomValues"),
        t("config.allowCustomValuesHint"),
      )}
      {option(
        selfGated ? true : !!draft.required,
        selfGated,
        (c) => onChange({ required: c }),
        t("config.mandatoryTag"),
        selfGated ? t("config.mandatoryTagBuiltinHint") : t("config.mandatoryTagHint"),
      )}
    </div>
  );
}

function DefinitionEditorCard({ draft, onChange, onRemove }: DefinitionEditorCardProps) {
  const { t } = useTranslation();
  const cardRef = useRef<HTMLDivElement>(null);
  const keyValid = !draft.key || LABEL_KEY_RE.test(draft.key.trim());
  const isWeight = draft.key.trim() === RESERVED_WEIGHT_KEY;
  const isSeverityDef = draft.key.trim() === RESERVED_SEVERITY_KEY;
  const isBuiltin = !!draft.is_builtin;
  const isLocked = isWeight || isBuiltin;

  const descriptionPlaceholder = isWeight
    ? t("config.weightDescriptionPlaceholder")
    : isSeverityDef
      ? t("config.severityDescriptionPlaceholder")
      : t("config.descriptionPlaceholder");

  return (
    <div ref={cardRef} className="rounded-md border bg-muted/30 p-3 space-y-3">
      {/* Key + Description + delete on one row */}
      <div className="flex items-end gap-2">
        <div className="space-y-1 shrink-0">
          <Label className="text-sm flex items-center gap-1.5">
            {t("config.key")}
            {!isLocked && <RequiredAsterisk />}
            {isLocked && (
              <LockedFieldHint text={isWeight ? t("config.weightHint") : t("config.builtinKeyLockedTooltip")} />
            )}
          </Label>
          <Input
            value={draft.key}
            onChange={(e) => onChange({ key: e.target.value })}
            placeholder={t("config.keyPlaceholder")}
            disabled={isBuiltin}
            className={cn("h-8 w-40 text-xs font-mono", !keyValid && "border-destructive")}
          />
        </div>
        <div className="flex-1 space-y-1">
          <Label className="text-sm">{t("config.descriptionLabel")}</Label>
          <Textarea
            value={draft.description ?? ""}
            onChange={(e) => onChange({ description: e.target.value })}
            placeholder={descriptionPlaceholder}
            disabled={isLocked}
            className="w-full text-xs min-h-[32px] py-1.5 resize-none"
            rows={1}
          />
        </div>
        <Button
          type="button"
          variant="ghost"
          size="icon"
          className="h-8 w-8 shrink-0 text-destructive hover:text-destructive disabled:opacity-30 mb-0"
          onClick={onRemove}
          disabled={isBuiltin}
          title={isBuiltin ? t("config.builtinCannotDelete") : undefined}
          aria-label={t("config.removeDefinition")}
        >
          <Trash2 className="h-3.5 w-3.5" />
        </Button>
      </div>
      {!keyValid && <p className="text-xs text-destructive">{t("config.keyHint")}</p>}
      <div className="space-y-1.5">
        <Label className="text-sm">{t("config.allowedValues")}</Label>
        <AllowedValuesEditor draft={draft} onChange={onChange} outsideClickRootRef={cardRef} />
      </div>
      <div className="space-y-1.5">
        <Label className="text-sm">{t("config.tagOptions")}</Label>
        <TagOptionsEditor draft={draft} onChange={onChange} />
      </div>
    </div>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Retention Settings — admin-controlled DELETE windows for the daily sweep.
// Two knobs: a global retention applied to dq_validation_runs, dq_metrics,
// dq_profiling_results + the OLTP history tables; and a tighter
// quarantine-specific retention applied only to dq_quarantine_records (which
// holds full source row payloads + errors/warnings). The split exists so PII
// can age out faster than trend tables that the dashboards look back on.
// ─────────────────────────────────────────────────────────────────────────────

type RetentionUnit = "days" | "months" | "years";

function daysToUnit(days: number): { value: number; unit: RetentionUnit } {
  if (days % 365 === 0) return { value: days / 365, unit: "years" };
  if (days % 30 === 0) return { value: days / 30, unit: "months" };
  return { value: days, unit: "days" };
}

function toDays(value: number, unit: RetentionUnit): number {
  if (unit === "years") return value * 365;
  if (unit === "months") return value * 30;
  return value;
}

function RetentionSettings() {
  const { t } = useTranslation();
  const { data, isLoading } = useRetentionSettings();
  const queryClient = useQueryClient();
  const saveMutation = useSaveRetentionSettings();
  const { data: role } = useCurrentUserRoleSuspense();
  const isAdmin = role?.data?.role === "admin";

  const settings = data as RetentionSettingsOut | undefined;

  const [globalValue, setGlobalValue] = useState<string>("");
  const [globalUnit, setGlobalUnit] = useState<RetentionUnit>("months");
  const [quarantineValue, setQuarantineValue] = useState<string>("");
  const [quarantineUnit, setQuarantineUnit] = useState<RetentionUnit>("months");
  const [hydrated, setHydrated] = useState(false);

  useEffect(() => {
    if (settings && !hydrated) {
      const globalDays = settings.retention_days_set ? settings.retention_days : 90;
      const quarantineDays = settings.quarantine_retention_days_set ? settings.quarantine_retention_days : 30;
      const g = daysToUnit(globalDays);
      const q = daysToUnit(quarantineDays);
      setGlobalValue(String(g.value));
      setGlobalUnit(g.unit);
      setQuarantineValue(String(q.value));
      setQuarantineUnit(q.unit);
      setHydrated(true);
    }
  }, [settings, hydrated]);

  const min = settings?.retention_days_min ?? 7;
  const max = settings?.retention_days_max ?? 3650;

  const saveField = (
    field: "retention_days" | "quarantine_retention_days",
    rawValue: string,
    unit: RetentionUnit,
  ) => {
    if (!settings) return;
    const parsed = Number.parseInt(rawValue, 10);
    if (Number.isNaN(parsed) || parsed <= 0) return;
    const days = Math.min(max, Math.max(min, toDays(parsed, unit)));
    saveMutation.mutate(
      { data: { [field]: days } },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getRetentionSettingsQueryKey() });
          toast.success(t("config.retentionSaved"));
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.failedSaveRetention"));
        },
      },
    );
  };

  if (isLoading || !settings) return <Skeleton className="h-40 w-full" />;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Clock className="h-5 w-5" />
          {t("config.retentionTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <p className="text-xs text-muted-foreground leading-relaxed">
          How long runs and quarantined rows are kept
        </p>

        {/* Invalid results — mini card */}
        <div className="flex items-center justify-between gap-4 rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="retention-quarantine" className="text-sm">
              Invalid results
            </Label>
            <p className="text-[11px] text-muted-foreground">
              Applies to quarantined rows, which hold full source-row payloads.
            </p>
          </div>
          <div className="flex items-center gap-2 shrink-0">
            <Input
              id="retention-quarantine"
              type="number"
              min={1}
              step={1}
              value={quarantineValue}
              disabled={!isAdmin || saveMutation.isPending}
              onChange={(e) => setQuarantineValue(e.target.value)}
              onBlur={() => saveField("quarantine_retention_days", quarantineValue, quarantineUnit)}
              className="h-8 w-20"
            />
            <Select
              value={quarantineUnit}
              onValueChange={(v) => {
                const unit = v as RetentionUnit;
                setQuarantineUnit(unit);
                saveField("quarantine_retention_days", quarantineValue, unit);
              }}
              disabled={!isAdmin || saveMutation.isPending}
            >
              <SelectTrigger className="h-8 w-28">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="days">days</SelectItem>
                <SelectItem value="months">months</SelectItem>
                <SelectItem value="years">years</SelectItem>
              </SelectContent>
            </Select>
          </div>
        </div>

        {/* All other data — mini card */}
        <div className="flex items-center justify-between gap-4 rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="retention-global" className="text-sm">
              All other data
            </Label>
            <p className="text-[11px] text-muted-foreground">
              Includes run profiling results, history, and metrics.
            </p>
          </div>
          <div className="flex items-center gap-2 shrink-0">
            <Input
              id="retention-global"
              type="number"
              min={1}
              step={1}
              value={globalValue}
              disabled={!isAdmin || saveMutation.isPending}
              onChange={(e) => setGlobalValue(e.target.value)}
              onBlur={() => saveField("retention_days", globalValue, globalUnit)}
              className="h-8 w-20"
            />
            <Select
              value={globalUnit}
              onValueChange={(v) => {
                const unit = v as RetentionUnit;
                setGlobalUnit(unit);
                saveField("retention_days", globalValue, unit);
              }}
              disabled={!isAdmin || saveMutation.isPending}
            >
              <SelectTrigger className="h-8 w-28">
                <SelectValue />
              </SelectTrigger>
              <SelectContent>
                <SelectItem value="days">days</SelectItem>
                <SelectItem value="months">months</SelectItem>
                <SelectItem value="years">years</SelectItem>
              </SelectContent>
            </Select>
          </div>
        </div>
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Run review statuses — admin-managed catalogue surfaced as the per-run
// review dropdown (Runs detail page) and as a filter on the Runs History
// page. The backend enforces the invariant "exactly one entry has
// is_default == true"; the UI mirrors that with a single radio group
// rather than per-row toggles so the constraint is obvious and the save
// button can stay enabled.
//
// Colors are mapped through a small token table here so the catalogue
// data only ever stores token names ("amber", "green", ...) — the
// design system can rebrand without a data migration.
// ─────────────────────────────────────────────────────────────────────────────

// Token → tailwind classes. Adding a new color elsewhere in the UI
// means adding one entry here; everything else stays data-only.
// Legacy named tokens — retained only to resolve pre-hex stored values to a
// concrete hex (see REVIEW_STATUS_TOKEN_HEX). New colors are stored as #RRGGBB.
const REVIEW_STATUS_COLOR_TOKENS = ["gray", "amber", "green", "blue", "red", "purple"] as const;
type ReviewStatusColorToken = (typeof REVIEW_STATUS_COLOR_TOKENS)[number];

/** Normalise an arbitrary color string to a known token; unknown values fall back to gray. */
function normaliseReviewStatusColor(value: string | undefined | null): ReviewStatusColorToken {
  const lower = (value || "").trim().toLowerCase();
  return (REVIEW_STATUS_COLOR_TOKENS as readonly string[]).includes(lower)
    ? (lower as ReviewStatusColorToken)
    : "gray";
}

// Concrete hex for each legacy token, so a stored token ("gray", "amber", …)
// and a hex value ("#ef4444") both resolve to a hex we can render inline.
const REVIEW_STATUS_TOKEN_HEX: Record<ReviewStatusColorToken, string> = {
  gray: "#94a3b8",
  amber: "#f59e0b",
  green: "#22c55e",
  blue: "#3b82f6",
  red: "#ef4444",
  purple: "#a855f7",
};

/** Resolve a stored review-status color (hex OR legacy token) to a #RRGGBB hex. */
export function reviewStatusColorHex(color: string | undefined | null): string {
  const trimmed = (color || "").trim();
  if (HEX_COLOR_RE.test(trimmed)) return trimmed;
  return REVIEW_STATUS_TOKEN_HEX[normaliseReviewStatusColor(trimmed)];
}

/** Inline badge style derived from the resolved hex — a subtle tint that works
 *  for arbitrary hex colors (Tailwind classes can't encode a runtime hex). */
export function reviewStatusBadgeStyle(color: string | undefined | null): React.CSSProperties {
  const hex = reviewStatusColorHex(color);
  return { backgroundColor: `${hex}1f`, color: hex, borderColor: `${hex}66` };
}

export { REVIEW_STATUS_COLOR_TOKENS };

/** Normalise a draft array so exactly one entry has is_default=true.
 *  Priority: (1) "Pending review" row (case-insensitive trim),
 *            (2) first existing default,
 *            (3) first row.
 *  Returns a new array; safe to call with empty arrays (returns []).
 */
function normaliseReviewStatusDefaults(statuses: RunReviewStatusOption[]): RunReviewStatusOption[] {
  if (statuses.length === 0) return [];
  const pendingIdx = statuses.findIndex((s) => s.value.trim().toLowerCase() === "pending review");
  const existingDefaultIdx = statuses.findIndex((s) => s.is_default);
  const defaultIdx = pendingIdx >= 0 ? pendingIdx : existingDefaultIdx >= 0 ? existingDefaultIdx : 0;
  return statuses.map((s, i) => ({ ...s, is_default: i === defaultIdx }));
}

function RunReviewStatusesSettings() {
  const { t } = useTranslation();
  const { data, isLoading } = useRunReviewStatuses();
  const queryClient = useQueryClient();
  const saveMutation = useSaveRunReviewStatuses();
  const { data: role } = useCurrentUserRoleSuspense();
  const isAdmin = role?.data?.role === "admin";

  // Local working copy; never mutated in-place.
  const [draft, setDraft] = useState<RunReviewStatusOption[]>([]);
  const [hydrated, setHydrated] = useState(false);
  const [expanded, setExpanded] = useState<number | null>(null);
  const rootRef = useRef<HTMLDivElement>(null);

  useEffect(() => {
    if (data && !hydrated) {
      // Normalise on hydration: ensure exactly one default, preferring
      // "Pending review" → first existing default → first row.
      setDraft(normaliseReviewStatusDefaults(data.statuses.map((s) => ({ ...s }))));
      setHydrated(true);
    }
  }, [data, hydrated]);

  // Collapse expanded row when clicking outside.
  useEffect(() => {
    if (expanded === null) return;
    const handler = (e: MouseEvent) => {
      const target = e.target as HTMLElement | null;
      if (!target) return;
      if (rootRef.current?.contains(target)) return;
      if (target.closest("[data-radix-popper-content-wrapper]")) return;
      setExpanded(null);
    };
    document.addEventListener("mousedown", handler);
    return () => document.removeEventListener("mousedown", handler);
  }, [expanded]);

  // The save endpoint enforces exactly-one-default; mirror that in the
  // UI so auto-save is only triggered when the constraint is met.
  const validationError = useMemo<string | null>(() => {
    if (draft.length === 0) {
      return "At least one status is required.";
    }
    const seen = new Set<string>();
    for (const entry of draft) {
      const trimmed = entry.value.trim();
      if (!trimmed) return "Every status needs a value.";
      if (!/^[A-Za-z0-9][A-Za-z0-9 _\-/.]{0,79}$/.test(trimmed)) {
        return `Invalid value "${trimmed}". Use letters, digits, spaces, hyphens (max 80 chars).`;
      }
      if (seen.has(trimmed)) return `Duplicate value: "${trimmed}".`;
      seen.add(trimmed);
    }
    const defaults = draft.filter((d) => d.is_default).length;
    if (defaults === 0) return "Pick one status as the default.";
    if (defaults > 1) return "Only one status can be marked default.";
    return null;
  }, [draft]);

  // Auto-save: debounced 600ms after any change, guarded by validation.
  const saveTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const triggerAutoSave = useCallback(
    (nextDraft: RunReviewStatusOption[]) => {
      if (saveTimerRef.current) clearTimeout(saveTimerRef.current);
      // Run validation inline — same rules as validationError memo.
      if (nextDraft.length === 0) return;
      const seen = new Set<string>();
      for (const entry of nextDraft) {
        const trimmed = entry.value.trim();
        if (!trimmed) return;
        if (!/^[A-Za-z0-9][A-Za-z0-9 _\-/.]{0,79}$/.test(trimmed)) return;
        if (seen.has(trimmed)) return;
        seen.add(trimmed);
      }
      const defaults = nextDraft.filter((d) => d.is_default).length;
      if (defaults !== 1) return;
      saveTimerRef.current = setTimeout(() => {
        const cleaned = nextDraft.map((entry) => ({
          value: entry.value.trim(),
          description: (entry.description || "").trim(),
          // Persist a concrete #RRGGBB hex (resolving any legacy token too) so
          // the picker round-trips and the badges render the chosen color.
          color: reviewStatusColorHex(entry.color),
          is_default: Boolean(entry.is_default),
        }));
        saveMutation.mutate(
          { data: { statuses: cleaned } },
          {
            onSuccess: (resp) => {
              queryClient.invalidateQueries({ queryKey: getRunReviewStatusesQueryKey() });
              setDraft(resp.data.statuses.map((s) => ({ ...s })));
              toast.success(t("config.reviewStatusesSaved"));
            },
            onError: (err: unknown) => {
              const axErr = err as AxiosError<{ detail?: string }>;
              toast.error(axErr?.response?.data?.detail ?? t("config.failedSaveReviewStatuses"));
            },
          },
        );
      }, 600);
    },
    [saveMutation, queryClient, t],
  );

  // Clean up timer on unmount.
  useEffect(() => () => { if (saveTimerRef.current) clearTimeout(saveTimerRef.current); }, []);

  const handleAdd = () => {
    const next = [...draft, { value: "", description: "", color: "gray", is_default: false }];
    setDraft(next);
    setExpanded(next.length - 1);
    triggerAutoSave(next);
  };

  const handleRemove = (idx: number) => {
    const filtered = draft.filter((_, i) => i !== idx);
    // Re-assign default if we removed the default row.
    const next = normaliseReviewStatusDefaults(filtered);
    setDraft(next);
    if (expanded === idx) setExpanded(null);
    triggerAutoSave(next);
  };

  const handlePatch = (idx: number, patch: Partial<RunReviewStatusOption>) => {
    const next = draft.map((entry, i) => (i === idx ? { ...entry, ...patch } : entry));
    setDraft(next);
    triggerAutoSave(next);
  };

  if (isLoading || !data) {
    return <Skeleton className="h-40 w-full" />;
  }

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <ShieldCheck className="h-5 w-5" />
          {t("config.reviewStatusesTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <p className="text-xs text-muted-foreground leading-relaxed">
          Statuses used when reviewing results of each run via the Results tab
        </p>

        <div ref={rootRef} className="space-y-1.5">
          {draft.map((entry, idx) => {
            const isOpen = expanded === idx;
            return (
              <div
                key={idx}
                className={cn(
                  "rounded-md border bg-muted/30 cursor-pointer transition-colors",
                  isOpen && "bg-background border-primary/40",
                )}
                onClick={() => setExpanded(isOpen ? null : idx)}
              >
                {/* Collapsed row — swatch is a click-to-pick hex color, like the
                    Tags allowed-values editor. */}
                <div className="grid grid-cols-[auto_1fr_auto] items-center gap-2 px-2.5 py-1.5">
                  <ValueColorEditor
                    value={entry.value || t("config.reviewStatusFallback")}
                    color={reviewStatusColorHex(entry.color)}
                    onSetColor={(c) => handlePatch(idx, { color: c ?? reviewStatusColorHex(null) })}
                  />
                  <span className="flex items-baseline gap-2 min-w-0">
                    <span className="font-mono text-xs shrink-0">{entry.value || <span className="italic text-muted-foreground">{t("config.reviewStatusUnnamed")}</span>}</span>
                    {entry.description && !isOpen && (
                      <span className="truncate text-[11px] text-muted-foreground">{entry.description}</span>
                    )}
                  </span>
                  <button
                    type="button"
                    aria-label={t("config.reviewStatusRemoveAria", { value: entry.value || t("config.reviewStatusFallback") })}
                    className="text-muted-foreground hover:text-destructive transition-colors"
                    onClick={(e) => {
                      e.stopPropagation();
                      handleRemove(idx);
                    }}
                    disabled={!isAdmin || saveMutation.isPending || draft.length <= 1}
                  >
                    <X className="h-3.5 w-3.5" />
                  </button>
                </div>
                {/* Expanded inline editor */}
                <AnimatePresence initial={false}>
                  {isOpen && (
                    <motion.div
                      key="expanded"
                      initial={{ height: 0, opacity: 0 }}
                      animate={{ height: "auto", opacity: 1 }}
                      exit={{ height: 0, opacity: 0 }}
                      transition={{ duration: 0.18, ease: "easeInOut" }}
                      className="overflow-hidden"
                      onClick={(e) => e.stopPropagation()}
                    >
                      <div className="border-t px-2.5 pb-2.5 pt-2 space-y-2">
                        <div className="flex items-end gap-2">
                          {/* Value input (color is picked via the swatch on the
                              collapsed row, matching the Tags editor) */}
                          <div className="space-y-1 shrink-0">
                            <Label className="text-xs text-muted-foreground">
                              Value <RequiredAsterisk />
                            </Label>
                            <Input
                              value={entry.value}
                              onChange={(e) => handlePatch(idx, { value: e.target.value })}
                              placeholder="e.g. Confirmed"
                              maxLength={80}
                              disabled={!isAdmin || saveMutation.isPending}
                              className="h-7 w-40 text-xs font-mono"
                              autoComplete="off"
                            />
                          </div>
                          {/* Description input */}
                          <div className="flex-1 space-y-1">
                            <Label className="text-xs text-muted-foreground">Description</Label>
                            <Input
                              value={entry.description}
                              onChange={(e) => handlePatch(idx, { description: e.target.value })}
                              placeholder="Shown as a tooltip on the dropdown"
                              maxLength={200}
                              disabled={!isAdmin || saveMutation.isPending}
                              className="h-7 text-xs"
                            />
                          </div>
                        </div>
                        {/* Default indicator — locked ON for the default row, hidden for all others */}
                        {entry.is_default && (
                          <span className="flex items-center gap-1.5 text-xs text-primary font-medium">
                            <CheckCircle2 className="h-3.5 w-3.5" /> Default for new runs
                          </span>
                        )}
                      </div>
                    </motion.div>
                  )}
                </AnimatePresence>
              </div>
            );
          })}
        </div>

        <Button
          type="button"
          variant="outline"
          size="sm"
          onClick={handleAdd}
          disabled={!isAdmin || saveMutation.isPending}
          className="h-7 gap-1.5 text-xs"
        >
          <Plus className="h-3.5 w-3.5" />
          Add status
        </Button>

        {validationError && (
          <p className="text-[11px] text-destructive flex items-center gap-1">
            <AlertCircle className="h-3 w-3" />
            {validationError}
          </p>
        )}
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// AI settings (Rules Registry Phase 4.5, trimmed to essentials in 8B) — the
// kill-switch + serving endpoint for AIGateway (Build-with-AI / per-field
// suggest). ADMIN only — every AI affordance elsewhere in the app degrades
// to hidden/disabled while these are unset (see hooks/use-ai-availability.ts).
//
// The rule-mapping suggester uses in-app cosine retrieval over OLTP
// embeddings — no Vector Search settings are surfaced here. Embedding
// endpoint names auto-derive server-side (see ``AppSettingsService``), so
// the suggester is always-on whenever AI is enabled.
// ─────────────────────────────────────────────────────────────────────────────

// Sentinel values for Radix Select — it rejects empty-string item values.
const NO_ENDPOINT_VALUE = "__none__";

/**
 * SQL-warehouse dropdown. Groups warehouses into Serverless and Classic with
 * green/red status dots (mirrors dqlake EvalWarehouseCard). Always includes
 * the currently-configured id even when the workspace list hasn't loaded yet
 * (or the warehouse was since deleted), so Radix Select never receives a
 * value with no matching item.
 */
function WarehouseSelect({
  value,
  onChange,
  warehouses,
  defaultWarehouseId,
  disabled,
}: {
  value: string;
  onChange: (value: string) => void;
  warehouses: WarehouseOut[];
  defaultWarehouseId?: string;
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  // With no explicit override, show the effective/default warehouse as selected.
  const selectedId = value || defaultWarehouseId || "";
  const { serverless, classic } = useMemo(() => {
    const byId = new Map(warehouses.map((w) => [w.id, w]));
    // Ensure the selected id is always present in the list even if not in workspace
    if (selectedId && !byId.has(selectedId)) {
      byId.set(selectedId, { id: selectedId, name: selectedId, serverless: false, running: false });
    }
    const all = Array.from(byId.values()).sort((a, b) => a.name.localeCompare(b.name));
    return {
      serverless: all.filter((w) => w.serverless),
      classic: all.filter((w) => !w.serverless),
    };
  }, [warehouses, selectedId]);

  const optionSuffix = (w: WarehouseOut) => {
    if (defaultWarehouseId && w.id === defaultWarehouseId) {
      return ` ${t("config.computeWarehouseDefaultSuffix")}`;
    }
    if (w.id === selectedId && !warehouses.some((x) => x.id === selectedId)) {
      return ` (${t("config.computeWarehouseCustomOption")})`;
    }
    return "";
  };

  return (
    <Select
      value={selectedId || undefined}
      onValueChange={(v) => onChange(v)}
      disabled={disabled}
    >
      <SelectTrigger className="h-8 text-xs w-52">
        <SelectValue placeholder={t("config.computeWarehousePlaceholder")} />
      </SelectTrigger>
      <SelectContent>
        {serverless.length > 0 && (
          <SelectGroup>
            <SelectLabel className="text-[10px] uppercase tracking-wide text-muted-foreground px-2 pt-1">
              {t("config.computeWarehouseServerlessGroup")}
            </SelectLabel>
            {serverless.map((w) => (
              <SelectItem key={w.id} value={w.id} className="text-xs">
                <span className="flex items-center gap-1.5">
                  <span className="h-1.5 w-1.5 rounded-full bg-green-500 shrink-0" />
                  {w.name}
                  {optionSuffix(w)}
                </span>
              </SelectItem>
            ))}
          </SelectGroup>
        )}
        {classic.length > 0 && (
          <SelectGroup>
            <SelectLabel className="text-[10px] uppercase tracking-wide text-muted-foreground px-2 pt-1">
              {t("config.computeWarehouseClassicGroup")}
            </SelectLabel>
            {classic.map((w) => (
              <SelectItem key={w.id} value={w.id} className="text-xs">
                <span className="flex items-center gap-1.5">
                  <span className={cn("h-1.5 w-1.5 rounded-full shrink-0", w.running ? "bg-green-500" : "bg-red-500")} />
                  {w.name}
                  {optionSuffix(w)}
                </span>
              </SelectItem>
            ))}
          </SelectGroup>
        )}
        {serverless.length === 0 && classic.length === 0 && warehouses.length === 0 && (
          <SelectGroup>
            <SelectLabel className="font-normal">{t("config.computeNoWarehouses")}</SelectLabel>
          </SelectGroup>
        )}
      </SelectContent>
    </Select>
  );
}

/**
 * Model dropdown for the AI model field, listing the chat model services in
 * system.ai. Always includes the currently-configured value as an option even
 * if it's missing from the fetched list (e.g. a custom model service, or one
 * since removed) so saving doesn't silently blank out an existing setting.
 */
function ModelServiceSelect({
  value,
  onChange,
  endpoints,
  disabled,
}: {
  value: string;
  onChange: (value: string) => void;
  endpoints: string[];
  disabled?: boolean;
}) {
  const { t } = useTranslation();
  const options = useMemo(() => {
    const set = new Set(endpoints);
    if (value) set.add(value);
    return Array.from(set).sort();
  }, [endpoints, value]);

  const selectValue = value || NO_ENDPOINT_VALUE;

  return (
    <Select
      value={selectValue}
      onValueChange={(v) => onChange(v === NO_ENDPOINT_VALUE ? "" : v)}
      disabled={disabled}
    >
      <SelectTrigger className="h-8 text-xs font-mono w-full">
        <SelectValue placeholder={t("config.aiSettingsSelectEndpointPlaceholder")} />
      </SelectTrigger>
      <SelectContent>
        {options.length === 0 && (
          <SelectGroup>
            <SelectLabel className="font-normal">{t("config.aiSettingsNoEndpointsFound")}</SelectLabel>
          </SelectGroup>
        )}
        {options.map((name) => {
          const isCustom = !endpoints.includes(name);
          return (
            <SelectItem key={name} value={name} className="text-xs font-mono">
              {isCustom ? t("config.aiSettingsCustomEndpointOption", { value: name }) : name}
            </SelectItem>
          );
        })}
      </SelectContent>
    </Select>
  );
}

function AiSettingsCard() {
  const { t } = useTranslation();
  const { data: settingsResp, isLoading } = useGetAiSettings();
  const data = settingsResp?.data;
  const queryClient = useQueryClient();
  const saveMutation = useSaveAiSettings();
  const { data: role } = useCurrentUserRoleSuspense();
  const isAdmin = role?.data?.role === "admin";
  const { data: modelServicesResp } = useListModelServices();
  const modelServices = useMemo(() => modelServicesResp?.data.names ?? [], [modelServicesResp]);
  const { data: workspace } = useWorkspaceHost();
  const host = workspace?.workspace_host;

  const [aiEnabled, setAiEnabled] = useState(false);
  const [aiEndpoint, setAiEndpoint] = useState("");
  const [hydrated, setHydrated] = useState(false);

  useEffect(() => {
    if (data && !hydrated) {
      setAiEnabled(data.ai_enabled);
      setAiEndpoint(data.ai_endpoint_name);
      setHydrated(true);
    }
  }, [data, hydrated]);

  const doSave = (payload: AiSettingsIn) => {
    saveMutation.mutate(
      { data: payload },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getGetAiSettingsQueryKey() });
          toast.success(t("config.aiSettingsSaved"));
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.aiSettingsSaveFailed"));
        },
      },
    );
  };

  const handleEnabledChange = (checked: boolean) => {
    setAiEnabled(checked);
    doSave({ ai_enabled: checked, ai_endpoint_name: aiEndpoint.trim() });
  };

  const handleEndpointChange = (value: string) => {
    setAiEndpoint(value);
    doSave({ ai_enabled: aiEnabled, ai_endpoint_name: value.trim() });
  };

  if (isLoading || !data) {
    return <Skeleton className="h-40 w-full" />;
  }

  const manageHref = host ? `${host}/ml/ai-gateway` : undefined;

  return (
    <Card className="border-fuchsia-500/30 dark:border-fuchsia-400/30">
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Sparkles className={cn("h-5 w-5", AI_ICON_COLOR)} />
          <span className={cn("font-bold", AI_TEXT_GRADIENT)}>{t("config.aiSettingsTitle")}</span>
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="flex items-center justify-between rounded-md border border-fuchsia-500/30 dark:border-fuchsia-400/30 p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="ai-settings-enabled" className="text-sm">{t("config.aiSettingsEnabledLabel")}</Label>
            <p className="text-[11px] text-muted-foreground">{t("config.aiSettingsEnabledHint")}</p>
          </div>
          <Switch
            id="ai-settings-enabled"
            checked={aiEnabled}
            onCheckedChange={handleEnabledChange}
            disabled={!isAdmin || saveMutation.isPending}
            className="data-[state=checked]:bg-fuchsia-500"
          />
        </div>

        <div className="flex items-center justify-between gap-4 rounded-md border border-fuchsia-500/30 dark:border-fuchsia-400/30 p-3">
          <div className="space-y-0.5">
            <Label className="text-sm">{t("config.aiSettingsEndpointLabel")}</Label>
            <p className="text-[11px] text-muted-foreground">{t("config.aiSettingsEndpointHint")}</p>
            {manageHref && (
              <a
                href={manageHref}
                target="_blank"
                rel="noopener noreferrer"
                className="text-xs text-primary hover:underline inline-flex items-center gap-1"
              >
                {t("config.aiSettingsManageLink")}
                <ExternalLink className="h-3 w-3" />
              </a>
            )}
          </div>
          <div className="w-64 shrink-0">
            <ModelServiceSelect
              value={aiEndpoint}
              onChange={handleEndpointChange}
              endpoints={modelServices}
              disabled={!isAdmin || !aiEnabled || saveMutation.isPending}
            />
          </div>
        </div>

        {!isAdmin && <span className="text-xs text-muted-foreground">{t("config.aiSettingsAdminOnlyHint")}</span>}
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Rules Registry governance. ``defaultAutoUpgrade`` governs the pin chosen
// at ATTACH TIME for a brand-new rule application / data-product member.
// Automatic upgrades always require approval; that policy is no longer
// configurable.
// ─────────────────────────────────────────────────────────────────────────────

function RulesRegistrySettingsCard() {
  const { t } = useTranslation();
  const { data, isLoading } = useGetRulesRegistrySettings();
  const queryClient = useQueryClient();
  const saveMutation = useSaveRulesRegistrySettings();
  const { isAdmin } = usePermissions();

  const settings = data?.data;

  if (isLoading || !settings) return <Skeleton className="h-40 w-full" />;

  const save = (payload: RulesRegistrySettingsIn) => {
    saveMutation.mutate(
      { data: payload },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getGetRulesRegistrySettingsQueryKey() });
          toast.success(t("config.rulesRegistrySettingsSaved"));
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.rulesRegistrySettingsFailedSave"));
        },
      },
    );
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <ShieldCheck className="h-5 w-5" />
          {t("config.rulesRegistrySettingsTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <p className="text-xs text-muted-foreground leading-relaxed">
          {t("config.rulesRegistrySettingsDescription")}
        </p>

        <div className="flex items-center justify-between rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="default-auto-upgrade" className="text-sm">
              {t("config.defaultAutoUpgradeLabel")}
            </Label>
            <p className="text-[11px] text-muted-foreground">
              {settings.default_auto_upgrade
                ? t("config.defaultAutoUpgradeHint")
                : t("config.defaultAutoUpgradeHintOff")}
            </p>
          </div>
          <Switch
            id="default-auto-upgrade"
            checked={settings.default_auto_upgrade}
            onCheckedChange={(checked) => save({ default_auto_upgrade: checked })}
            disabled={!isAdmin || saveMutation.isPending}
          />
        </div>

        <div className="flex items-center justify-between rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="tag-auto-assign" className="text-sm">
              {t("config.tagAutoAssignLabel")}
            </Label>
            <p className="text-[11px] text-muted-foreground">{t("config.tagAutoAssignHint")}</p>
          </div>
          <Switch
            id="tag-auto-assign"
            checked={settings.tag_auto_apply}
            onCheckedChange={(checked) => save({ tag_auto_apply: checked })}
            disabled={!isAdmin || saveMutation.isPending}
          />
        </div>

        {!isAdmin && (
          <span className="text-xs text-muted-foreground">{t("config.rulesRegistrySettingsAdminOnlyHint")}</span>
        )}
      </CardContent>
    </Card>
  );
}

// Pass-threshold quality gates — its own settings card (split out of the Rules
// Registry card so the warn-when-<X%-pass gate is discoverable on its own).
// Shares the same GET/SAVE endpoint as the registry settings; the two fields
// (pass_threshold_enabled, default_pass_threshold) are independent columns, so
// a partial PATCH of just these keys is safe.
function PassThresholdSettingsCard() {
  const { t } = useTranslation();
  const { data, isLoading } = useGetRulesRegistrySettings();
  const queryClient = useQueryClient();
  const saveMutation = useSaveRulesRegistrySettings();
  const { isAdmin } = usePermissions();

  const settings = data?.data;

  // Local state for the threshold number input — hydrate once from server data.
  const [thresholdValue, setThresholdValue] = useState(70);
  const [thresholdHydrated, setThresholdHydrated] = useState(false);

  useEffect(() => {
    if (settings && !thresholdHydrated) {
      setThresholdValue(settings.default_pass_threshold);
      setThresholdHydrated(true);
    }
  }, [settings, thresholdHydrated]);

  if (isLoading || !settings) return <Skeleton className="h-40 w-full" />;

  const save = (payload: RulesRegistrySettingsIn) => {
    saveMutation.mutate(
      { data: payload },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getGetRulesRegistrySettingsQueryKey() });
          toast.success(t("config.rulesRegistrySettingsSaved"));
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.rulesRegistrySettingsFailedSave"));
        },
      },
    );
  };

  const handleThresholdChange = (e: React.ChangeEvent<HTMLInputElement>) => {
    const parsed = parseInt(e.target.value, 10);
    if (!isNaN(parsed)) {
      const clamped = Math.min(100, Math.max(0, parsed));
      setThresholdValue(clamped);
      save({ default_pass_threshold: clamped });
    }
  };

  const handleThresholdBlur = (e: React.FocusEvent<HTMLInputElement>) => {
    const parsed = parseInt(e.target.value, 10);
    const clamped = isNaN(parsed) ? thresholdValue : Math.min(100, Math.max(0, parsed));
    setThresholdValue(clamped);
    save({ default_pass_threshold: clamped });
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <AlertTriangle className="h-5 w-5" />
          {t("config.passThresholdSettingsTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <p className="text-xs text-muted-foreground leading-relaxed">
          {t("config.passThresholdSettingsDescription")}
        </p>

        <div className="flex items-center justify-between rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="pass-threshold-enabled" className="text-sm">
              {t("config.rulesRegistryPassThresholdEnabledLabel")}
            </Label>
            <p className="text-[11px] text-muted-foreground">{t("config.rulesRegistryPassThresholdEnabledHint")}</p>
          </div>
          <Switch
            id="pass-threshold-enabled"
            checked={settings.pass_threshold_enabled}
            onCheckedChange={(checked) => save({ pass_threshold_enabled: checked })}
            disabled={!isAdmin || saveMutation.isPending}
          />
        </div>

        <div className="flex items-center justify-between rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="default-pass-threshold" className="text-sm">
              {t("config.rulesRegistryDefaultPassThresholdLabel")}
            </Label>
            <p className="text-[11px] text-muted-foreground">{t("config.rulesRegistryDefaultPassThresholdHint")}</p>
          </div>
          <div className="flex items-center gap-1 shrink-0">
            <Input
              id="default-pass-threshold"
              type="number"
              min={0}
              max={100}
              step={1}
              value={thresholdValue}
              onChange={handleThresholdChange}
              onBlur={handleThresholdBlur}
              disabled={!isAdmin || saveMutation.isPending || !settings.pass_threshold_enabled}
              className="h-8 w-20"
            />
            <span className="text-sm text-muted-foreground">%</span>
          </div>
        </div>

        {!isAdmin && (
          <span className="text-xs text-muted-foreground">{t("config.rulesRegistrySettingsAdminOnlyHint")}</span>
        )}
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Approvals mode (#94) — the app-wide submit→approve gate. A 3-state select:
// enabled (author submits, approver approves), auto_bypass (submit auto-approves
// when the caller could approve it themselves), disabled (every submit
// auto-approves). Read by all submit/approve surfaces to pick the right button.
// ─────────────────────────────────────────────────────────────────────────────

const APPROVAL_MODES = ["enabled", "auto_bypass", "disabled"] as const;

function ApprovalsModeCard() {
  const { t } = useTranslation();
  const { data, isLoading } = useGetApprovalsMode();
  const queryClient = useQueryClient();
  const saveMutation = useSaveApprovalsMode();
  const { isAdmin } = usePermissions();

  const mode = data?.data?.mode;

  if (isLoading || !mode) return <Skeleton className="h-40 w-full" />;

  const save = (next: string) => {
    saveMutation.mutate(
      { data: { mode: next } },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getGetApprovalsModeQueryKey() });
          toast.success(t("config.approvalsModeSaved"));
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.approvalsModeFailedSave"));
        },
      },
    );
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <ShieldCheck className="h-5 w-5" />
          {t("config.approvalsModeTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <p className="text-xs text-muted-foreground leading-relaxed">
          {t("config.approvalsModeDescription")}
        </p>

        <div className="flex items-center justify-between rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="approvals-mode" className="text-sm">
              {t("config.approvalsModeLabel")}
            </Label>
            <p className="text-[11px] text-muted-foreground">
              {t(`config.approvalsMode_${mode}_hint`)}
            </p>
          </div>
          <Select value={mode} onValueChange={save} disabled={!isAdmin || saveMutation.isPending}>
            <SelectTrigger id="approvals-mode" className="h-8 w-52 text-xs">
              <SelectValue />
            </SelectTrigger>
            <SelectContent>
              {APPROVAL_MODES.map((m) => (
                <SelectItem key={m} value={m} className="text-xs">
                  {t(`config.approvalsMode_${m}_option`)}
                </SelectItem>
              ))}
            </SelectContent>
          </Select>
        </div>

        {!isAdmin && (
          <span className="text-xs text-muted-foreground">{t("config.approvalsModeAdminOnlyHint")}</span>
        )}
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Require a draft run before submit (issue B2-12). When on, a monitored table /
// table space / per-table rule cannot be submitted for review (nor take the
// approvals-mode auto-approve shortcut) until a draft run has been recorded for
// its target table(s). Registry rules and cross-table SQL checks are
// table-agnostic and are never gated.
// ─────────────────────────────────────────────────────────────────────────────

function RequireDraftRunSettingsCard() {
  const { t } = useTranslation();
  const { data, isLoading } = useGetRequireDraftRunSettings({ query: { select: (d) => d.data } });
  const queryClient = useQueryClient();
  const saveMutation = useSaveRequireDraftRunSettings();
  const { isAdmin } = usePermissions();

  if (isLoading || !data) return <Skeleton className="h-40 w-full" />;

  const save = (enabled: boolean) => {
    saveMutation.mutate(
      { data: { require_draft_run_before_submit: enabled } },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getGetRequireDraftRunSettingsQueryKey() });
          toast.success(t("config.requireDraftRunSaved"));
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.requireDraftRunFailedSave"));
        },
      },
    );
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <FlaskConical className="h-5 w-5" />
          {t("config.requireDraftRunTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="flex items-center justify-between rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="require-draft-run" className="text-sm">
              {t("config.requireDraftRunLabel")}
            </Label>
            <p className="text-[11px] text-muted-foreground">{t("config.requireDraftRunHint")}</p>
          </div>
          <Switch
            id="require-draft-run"
            checked={data.require_draft_run_before_submit}
            onCheckedChange={(checked) => save(checked)}
            disabled={!isAdmin || saveMutation.isPending}
          />
        </div>

        {!isAdmin && (
          <span className="text-xs text-muted-foreground">{t("config.requireDraftRunAdminOnlyHint")}</span>
        )}
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Draft-run sample limit — admin knob capping the rows a DRAFT monitored-table
// run reads (0 = whole table). Approved/published ("Run now") runs never sample;
// they always scan the full table, so there is deliberately no knob for them.
// ─────────────────────────────────────────────────────────────────────────────

/** Convert a stored draft_run_sample_limit (rows; 0 = whole table) → SampleSelector {kind, value}. */
function limitToSample(limit: number): { kind: SampleKind; value: number } {
  if (limit === 0) return { kind: "full", value: 1000 };
  return { kind: "records", value: limit };
}

/** Convert SampleSelector {kind, value} → a draft_run_sample_limit row count.
 *  Percent is disabled in this context (disablePercent), but guard here as
 *  belt-and-suspenders: any non-full kind stores the numeric value as rows. */
function sampleToLimit(kind: SampleKind, value: number): number {
  if (kind === "full") return 0;
  return value;
}

function IncrementalRebaselineSettings() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const { data: resp, isLoading } = useGetIncrementalRebaselineDays();
  const settings = resp?.data;
  const saveMutation = useSaveIncrementalRebaselineDays();
  const { isAdmin } = usePermissions();
  const [value, setValue] = useState("");
  const [hydrated, setHydrated] = useState(false);

  useEffect(() => {
    if (settings && !hydrated) {
      setValue(String(settings.incremental_rebaseline_days));
      setHydrated(true);
    }
  }, [settings, hydrated]);

  if (isLoading || !settings) return <Skeleton className="h-32 w-full" />;

  const max = settings.incremental_rebaseline_days_max ?? 365;
  const days = parseRebaselineDays(value, max);

  const handleSave = () => {
    if (days === null || days === settings.incremental_rebaseline_days) return;
    saveMutation.mutate(
      { data: { incremental_rebaseline_days: days } },
      {
        onSuccess: () => {
          void queryClient.invalidateQueries({ queryKey: getGetIncrementalRebaselineDaysQueryKey() });
          toast.success(t("config.incrementalRebaselineSaved"));
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.failedSaveIncrementalRebaseline"));
        },
      },
    );
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Clock className="h-5 w-5" />
          {t("config.incrementalRebaselineTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="flex items-center justify-between gap-4 rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="incremental-rebaseline-days" className="text-sm">
              {t("config.incrementalRebaselineLabel")}
            </Label>
            <p className="text-[11px] text-muted-foreground">
              {t("config.incrementalRebaselineHint", { days: settings.incremental_rebaseline_days_default ?? 7 })}
            </p>
          </div>
          <Input
            id="incremental-rebaseline-days"
            type="number"
            min={1}
            max={max}
            step={1}
            value={value}
            aria-invalid={days === null}
            disabled={!isAdmin || saveMutation.isPending}
            onChange={(e) => setValue(e.target.value)}
            onBlur={handleSave}
            className="h-8 w-20 shrink-0"
          />
        </div>
        {days === null && (
          <p className="text-xs text-destructive">{t("config.incrementalRebaselineInvalid", { max })}</p>
        )}
        <IncrementalUncertaintyThresholdRow />
      </CardContent>
    </Card>
  );
}

function IncrementalUncertaintyThresholdRow() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const { data: resp, isLoading } = useGetIncrementalUncertaintyThreshold();
  const settings = resp?.data;
  const saveMutation = useSaveIncrementalUncertaintyThreshold();
  const { isAdmin } = usePermissions();
  const [value, setValue] = useState("");
  const [hydrated, setHydrated] = useState(false);

  useEffect(() => {
    if (settings && !hydrated) {
      setValue(String(settings.incremental_uncertainty_threshold));
      setHydrated(true);
    }
  }, [settings, hydrated]);

  if (isLoading || !settings) return <Skeleton className="h-14 w-full" />;

  const max = settings.incremental_uncertainty_threshold_max ?? 50;
  const percent = parseUncertaintyThreshold(value, max);

  const handleSave = () => {
    if (percent === null || percent === settings.incremental_uncertainty_threshold) return;
    saveMutation.mutate(
      { data: { incremental_uncertainty_threshold: percent } },
      {
        onSuccess: () => {
          void queryClient.invalidateQueries({ queryKey: getGetIncrementalUncertaintyThresholdQueryKey() });
          toast.success(t("config.incrementalUncertaintySaved"));
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.failedSaveIncrementalUncertainty"));
        },
      },
    );
  };

  return (
    <>
      <div className="flex items-center justify-between gap-4 rounded-md border p-3">
        <div className="space-y-0.5 pr-4">
          <Label htmlFor="incremental-uncertainty-threshold" className="text-sm">
            {t("config.incrementalUncertaintyLabel")}
          </Label>
          <p className="text-[11px] text-muted-foreground">
            {t("config.incrementalUncertaintyHint", { percent: settings.incremental_uncertainty_threshold_default ?? 1 })}
          </p>
        </div>
        <Input
          id="incremental-uncertainty-threshold"
          type="number"
          min={0}
          max={max}
          step={0.1}
          value={value}
          aria-invalid={percent === null}
          disabled={!isAdmin || saveMutation.isPending}
          onChange={(e) => setValue(e.target.value)}
          onBlur={handleSave}
          className="h-8 w-20 shrink-0"
        />
      </div>
      {percent === null && (
        <p className="text-xs text-destructive">{t("config.incrementalUncertaintyInvalid", { max })}</p>
      )}
    </>
  );
}

function DraftRunSampleLimitSettings() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const { data: resp, isLoading } = useGetDraftRunSampleLimit();
  const settings = resp?.data;
  const saveMutation = useSaveDraftRunSampleLimit();
  const { isAdmin } = usePermissions();

  // Pre-hydration state matches the compiled-in default (whole table) so the
  // row does not flash "Random sample / 1000" before the query resolves.
  const [sampleKind, setSampleKind] = useState<SampleKind>("full");
  const [sampleValue, setSampleValue] = useState(1000);
  const [hydrated, setHydrated] = useState(false);

  useEffect(() => {
    if (settings && !hydrated) {
      const { kind, value } = limitToSample(settings.draft_run_sample_limit);
      setSampleKind(kind);
      setSampleValue(value);
      setHydrated(true);
    }
  }, [settings, hydrated]);

  const handleSave = useCallback(
    (kind: SampleKind, value: number) => {
      const limit = sampleToLimit(kind, value);
      saveMutation.mutate(
        { data: { draft_run_sample_limit: limit } },
        {
          onSuccess: () => {
            void queryClient.invalidateQueries({ queryKey: getGetDraftRunSampleLimitQueryKey() });
            toast.success(t("config.draftSampleSaved"));
          },
          onError: (err: unknown) => {
            const axErr = err as AxiosError<{ detail?: string }>;
            toast.error(axErr?.response?.data?.detail ?? t("config.failedSaveDraftSample"));
          },
        },
      );
    },
    [saveMutation, queryClient, t],
  );

  const handleKindChange = (k: SampleKind) => {
    setSampleKind(k);
    handleSave(k, sampleValue);
  };

  const handleValueChange = (n: number) => {
    setSampleValue(n);
    handleSave(sampleKind, n);
  };

  if (isLoading || !settings) return <Skeleton className="h-40 w-full" />;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Database className="h-5 w-5" />
          {t("config.draftSampleTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="flex items-center justify-between rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label className="text-sm">{t("config.draftSampleLabel")}</Label>
          </div>
          <SampleSelector
            kind={sampleKind}
            value={sampleValue}
            onKind={handleKindChange}
            onValue={handleValueChange}
            disablePercent
            compact
          />
        </div>
        {!isAdmin && (
          <span className="text-xs text-muted-foreground">{t("config.draftSampleAdminOnlyHint")}</span>
        )}
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Profiler sampling — admin knob controlling how much of a source table the
// profiler reads. Unlike the draft-run knob above this one allows a PERCENT
// unit as well as a row count, so `disablePercent` is deliberately NOT set.
// The two units are mutually exclusive: `kind` decides which one `value` means.
//
// This is the DEFAULT for both profiling entry points (the Profiler page and
// the Profile tab on a monitored table); the Profiler page can still override
// it for a single run. DQ runs are unaffected — scheduled runs always scan the
// full table so their pass rates stay meaningful.
// ─────────────────────────────────────────────────────────────────────────────

function ProfilerSampleSettings() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const { data: resp, isLoading } = useGetProfilerSample();
  const settings = resp?.data;
  const saveMutation = useSaveProfilerSample();
  const { isAdmin } = usePermissions();

  const [sampleKind, setSampleKind] = useState<SampleKind>("percent");
  const [sampleValue, setSampleValue] = useState(10);
  const [hydrated, setHydrated] = useState(false);

  useEffect(() => {
    if (settings && !hydrated) {
      setSampleKind(settings.sample_kind);
      // `full` stores 0, which is not a valid selector value — keep the
      // compiled-in default visible so switching back to a sample shows a
      // sensible number rather than 0.
      setSampleValue(settings.sample_value || settings.default_value || 10);
      setHydrated(true);
    }
  }, [settings, hydrated]);

  const handleSave = useCallback(
    (kind: SampleKind, value: number) => {
      saveMutation.mutate(
        { data: { sample_kind: kind, sample_value: kind === "full" ? null : value } },
        {
          onSuccess: () => {
            void queryClient.invalidateQueries({ queryKey: getGetProfilerSampleQueryKey() });
            toast.success(t("config.profilerSampleSaved"));
          },
          onError: (err: unknown) => {
            const axErr = err as AxiosError<{ detail?: string }>;
            toast.error(axErr?.response?.data?.detail ?? t("config.failedSaveProfilerSample"));
          },
        },
      );
    },
    [saveMutation, queryClient, t],
  );

  const handleKindChange = (k: SampleKind) => {
    setSampleKind(k);
    // Switching records → percent cannot reuse a row count; clamping it would
    // save 100% (the whole table) without the admin choosing that.
    const next = sampleValueForKind(k, sampleValue);
    setSampleValue(next);
    handleSave(k, next);
  };

  const handleValueChange = (n: number) => {
    setSampleValue(n);
    handleSave(sampleKind, n);
  };

  if (isLoading || !settings) return <Skeleton className="h-40 w-full" />;

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <BarChart3 className="h-5 w-5" />
          {t("config.profilerSampleTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="flex items-center justify-between rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label className="text-sm">{t("config.profilerSampleLabel")}</Label>
          </div>
          <SampleSelector
            kind={sampleKind}
            value={sampleValue}
            onKind={handleKindChange}
            onValue={handleValueChange}
            compact
          />
        </div>
        {!isAdmin && (
          <span className="text-xs text-muted-foreground">{t("config.profilerSampleAdminOnlyHint")}</span>
        )}
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Share new tables / collections with the workspace users group. When on,
// newly created monitored tables and collections get the default users-group
// grant. When off (default), only the owner is granted. Registry rules always
// seed the users-group grant regardless of this setting.
// ─────────────────────────────────────────────────────────────────────────────

function ShareTablesWithWorkspaceUsersCard() {
  const { t } = useTranslation();
  const { data, isLoading } = useGetShareTablesWithWorkspaceUsers({ query: { select: (d) => d.data } });
  const queryClient = useQueryClient();
  const saveMutation = useSaveShareTablesWithWorkspaceUsers();
  const { isAdmin } = usePermissions();

  if (isLoading || !data) return <Skeleton className="h-40 w-full" />;

  const save = (enabled: boolean) => {
    saveMutation.mutate(
      { data: { share_tables_with_workspace_users: enabled } },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getGetShareTablesWithWorkspaceUsersQueryKey() });
          toast.success(t("config.shareTablesWithUsersSaved"));
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.shareTablesWithUsersFailedSave"));
        },
      },
    );
  };

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Users className="h-5 w-5" />
          {t("config.shareTablesWithUsersTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="flex items-center justify-between rounded-md border p-3">
          <div className="space-y-0.5 pr-4">
            <Label htmlFor="share-tables-with-users" className="text-sm">
              {t("config.shareTablesWithUsersLabel")}
            </Label>
            <p className="text-[11px] text-muted-foreground">{t("config.shareTablesWithUsersHint")}</p>
          </div>
          <Switch
            id="share-tables-with-users"
            checked={data.share_tables_with_workspace_users}
            onCheckedChange={(checked) => save(checked)}
            disabled={!isAdmin || saveMutation.isPending}
          />
        </div>

        {!isAdmin && (
          <span className="text-xs text-muted-foreground">{t("config.shareTablesWithUsersAdminOnlyHint")}</span>
        )}
      </CardContent>
    </Card>
  );
}

function ComputeSettingsCard() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const { data: settingsResp, isLoading, isError: settingsError, refetch: refetchSettings } = useGetComputeSettings();
  const settings = settingsResp?.data;
  const { data: warehousesResp } = useListComputeWarehouses();
  const warehouses = useMemo(() => warehousesResp?.data ?? [], [warehousesResp]);
  const { isAdmin } = usePermissions();

  const saveMutation = useSaveComputeSettings();
  const grantMutation = useGrantWarehouseAccess();

  const [warehouseId, setWarehouseId] = useState("");
  const [hydrated, setHydrated] = useState(false);

  // Keep a ref so save() never reads stale closure state.
  const currentRef = useRef({ warehouseId: "" });
  currentRef.current = { warehouseId };

  // Jobs compute is serverless-only in the UI. Always persist that kind so a
  // warehouse change also clears any legacy existing_cluster selection.
  const save = useCallback((patch: { warehouseId?: string }) => {
    const resolvedWarehouse = patch.warehouseId ?? currentRef.current.warehouseId;
    const jobs_compute: JobsComputeModel = { kind: "serverless", cluster_id: null };
    const payload: ComputeSettingsIn = { sql_warehouse_id: resolvedWarehouse, jobs_compute };
    saveMutation.mutate(
      { data: payload },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getGetComputeSettingsQueryKey() });
          queryClient.invalidateQueries({ queryKey: getGetWarehouseAccessQueryKey({ warehouse_id: resolvedWarehouse }) });
          toast.success(t("config.computeSaved"));
        },
        onError: (err: unknown) => {
          toast.error(extractApiError(err, t("config.computeSaveFailed")));
        },
      },
    );
  }, [saveMutation, queryClient, t]);

  useEffect(() => {
    if (settings && !hydrated) {
      setWarehouseId(settings.sql_warehouse_id ?? "");
      setHydrated(true);
      // Migrate legacy all-purpose cluster settings to serverless on first load
      // (admins only — the save endpoint is admin-gated).
      if (isAdmin && settings.jobs_compute?.kind === "existing_cluster") {
        saveMutation.mutate(
          {
            data: {
              sql_warehouse_id: settings.sql_warehouse_id ?? "",
              jobs_compute: { kind: "serverless", cluster_id: null },
            },
          },
          {
            onSuccess: () => {
              queryClient.invalidateQueries({ queryKey: getGetComputeSettingsQueryKey() });
            },
          },
        );
      }
    }
  }, [settings, hydrated, isAdmin, saveMutation, queryClient]);

  // The warehouse whose SP access we check: the picked one, else the effective
  // (env-fallback) warehouse. Re-runs whenever the pick changes.
  const checkWarehouseId = warehouseId || settings?.effective_warehouse_id || "";
  const { data: accessResp } = useGetWarehouseAccess(
    { warehouse_id: checkWarehouseId },
    { query: { enabled: !!checkWarehouseId } },
  );
  const access = accessResp?.data;

  const handleWarehouseChange = (v: string) => {
    setWarehouseId(v);
    save({ warehouseId: v });
  };

  const handleGrant = () => {
    if (!checkWarehouseId) return;
    grantMutation.mutate(
      { data: { warehouse_id: checkWarehouseId } },
      {
        onSuccess: () => {
          queryClient.invalidateQueries({ queryKey: getGetWarehouseAccessQueryKey({ warehouse_id: checkWarehouseId }) });
          toast.success(t("config.computeGrantSucceeded"));
          // A pick rejected for missing app access was never saved; saving it now
          // also grants Studio users CAN USE on the new warehouse.
          if (warehouseId && warehouseId !== (settings?.sql_warehouse_id ?? "")) {
            save({ warehouseId });
          }
        },
        onError: (err: unknown) => {
          toast.error(extractApiError(err, t("config.computeGrantFailed")));
        },
      },
    );
  };

  if (isLoading) {
    return (
      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2">
            <Cpu className="h-5 w-5" />
            {t("config.computeTitle")}
          </CardTitle>
        </CardHeader>
        <CardContent>
          <Skeleton className="h-40 w-full" />
        </CardContent>
      </Card>
    );
  }

  // Only the compute *settings* fetch is load-bearing for this card. If it
  // fails we degrade to a soft, in-card notice with a retry rather than the
  // section-level error boundary (which reads as the whole tab failing).
  if (settingsError || !settings) {
    return (
      <Card>
        <CardHeader>
          <CardTitle className="flex items-center gap-2">
            <Cpu className="h-5 w-5" />
            {t("config.computeTitle")}
          </CardTitle>
        </CardHeader>
        <CardContent>
          <div className="flex flex-col items-start gap-2">
            <p className="text-sm text-muted-foreground flex items-center gap-1.5">
              <AlertCircle className="h-4 w-4" /> {t("config.computeSettingsLoadFailed")}
            </p>
            <Button variant="outline" size="sm" onClick={() => refetchSettings()}>
              {t("common.retry")}
            </Button>
          </div>
        </CardContent>
      </Card>
    );
  }

  return (
    <Card>
      <CardHeader>
        <CardTitle className="flex items-center gap-2">
          <Cpu className="h-5 w-5" />
          {t("config.computeTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
      {/* SQL warehouse */}
      <div className="flex items-center justify-between rounded-md border p-3">
        <div className="space-y-0.5 pr-4">
          <Label className="text-sm">{t("config.computeWarehouseLabel")}</Label>
          <p className="text-[11px] text-muted-foreground">{t("config.computeWarehouseHint")}</p>
        </div>
        <WarehouseSelect
          value={warehouseId}
          onChange={handleWarehouseChange}
          warehouses={warehouses}
          defaultWarehouseId={settings?.effective_warehouse_id ?? undefined}
          disabled={!isAdmin || saveMutation.isPending}
        />
      </div>

      {/* SP access warning */}
      {access?.status === "missing" && checkWarehouseId && (
        <div className="flex items-start gap-2 rounded-md border border-amber-300 bg-amber-50 px-3 py-2 text-xs text-amber-800 dark:border-amber-700 dark:bg-amber-950/30 dark:text-amber-300">
          <AlertTriangle className="h-3.5 w-3.5 shrink-0 text-amber-600 dark:text-amber-400 mt-0.5" />
          <div className="space-y-1.5">
            <p>{t("config.computeSpAccessMissing")}</p>
            <TooltipProvider>
              <Tooltip>
                <TooltipTrigger asChild>
                  <span className="inline-block">
                    <Button
                      size="sm"
                      variant="outline"
                      onClick={handleGrant}
                      disabled={!isAdmin || grantMutation.isPending}
                      className="gap-1.5 h-7 text-xs border-amber-400 text-amber-700 hover:bg-amber-100 dark:text-amber-300 dark:hover:bg-amber-900"
                    >
                      {grantMutation.isPending ? (
                        <Loader2 className="h-3.5 w-3.5 animate-spin" />
                      ) : (
                        <ShieldCheck className="h-3.5 w-3.5" />
                      )}
                      {t("config.computeGrantButton")}
                    </Button>
                  </span>
                </TooltipTrigger>
                {!isAdmin && <TooltipContent>{t("config.computeGrantAdminOnly")}</TooltipContent>}
              </Tooltip>
            </TooltipProvider>
          </div>
        </div>
      )}

      {/* Jobs compute — serverless only */}
      <div className="flex items-center justify-between rounded-md border p-3">
        <div className="space-y-0.5 pr-4">
          <Label className="text-sm">{t("config.computeJobsLabel")}</Label>
          <p className="text-[11px] text-muted-foreground">{t("config.computeJobsHint")}</p>
        </div>
        <div className="flex h-8 w-52 items-center gap-1.5 rounded-md border border-input bg-muted/40 px-3 text-xs text-foreground">
          <span className="h-1.5 w-1.5 rounded-full bg-green-500 shrink-0" />
          {t("config.computeJobsServerless")}
        </div>
      </div>

      {!isAdmin && <span className="text-xs text-muted-foreground">{t("config.computeAdminOnlyHint")}</span>}
      </CardContent>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Danger zone — the admin "Reset database" action. DESTRUCTIVE: wipes all
// DQX Studio-managed data. Guardrails are the point:
//   * The card + button are admin-only (the backend route is *also* hard-gated
//     to ADMIN; the UI gate is convenience, not the boundary).
//   * The final confirm button stays disabled until the admin types the exact
//     phrase, which is then sent to the backend as a confirmation token (the
//     server rejects a mismatch with 400 — defense-in-depth).
// The phrase MUST match RESET_CONFIRMATION_PHRASE in
// backend/services/database_reset_service.py — keep the two in lock-step.
// ─────────────────────────────────────────────────────────────────────────────

const RESET_DB_PHRASE = "reset dqx studio";

function DangerZoneCard() {
  const { t } = useTranslation();
  const queryClient = useQueryClient();
  const { isAdmin } = usePermissions();
  const [open, setOpen] = useState(false);
  const [typed, setTyped] = useState("");
  const resetMutation = useResetDatabase();

  // The reset now runs on a background thread and returns immediately; the POST
  // no longer carries the outcome. Poll the reset-status endpoint (like
  // DeployDemoRow polls demo/status) and drive the spinner + terminal toast off
  // the polled state, so a request that outlives the gateway idle timeout can no
  // longer strand the spinner forever.
  // Set from the moment the reset is accepted until the polled status reports a
  // terminal state. The POST only launches the background reset, so without this
  // the dialog would close (and unlock) while the database is still being cleared.
  const [awaitingReset, setAwaitingReset] = useState(false);
  const { data: statusResp } = useResetStatus({
    query: {
      // reset-status is an ADMIN-only endpoint — don't poll it for non-admins
      // (that would fire a 403 on every mount).
      enabled: isAdmin,
      refetchInterval: (query) => resetPollInterval({ state: query.state.data?.data?.state, awaitingReset }),
    },
  });
  const status = statusResp?.data;
  const isRunning = awaitingReset || status?.state === "running" || resetMutation.isPending;

  // Fire the success/failure toast when the polled status transitions OUT of
  // `running` into a terminal state. A ref-tracked previous state means we only
  // toast on a genuine running→terminal edge, never on mount over a stale
  // terminal status from an earlier reset.
  const prevResetStateRef = useRef<string | undefined>(undefined);
  // `started_at` of whatever status existed when this reset was launched. A
  // terminal status with a different `started_at` belongs to the new run, so a
  // reset that finishes before the poll ever sees `running` still completes.
  const launchStartedAtRef = useRef<string | undefined>(undefined);
  useEffect(() => {
    const state = status?.state;
    const prev = prevResetStateRef.current;
    prevResetStateRef.current = state;
    const finished = resetJustFinished({
      previousState: prev,
      state,
      startedAt: status?.started_at,
      awaitingReset,
      launchStartedAt: launchStartedAtRef.current,
    });
    if (!finished) return;
    // The reset is over: release the dialog so it closes with the outcome toast.
    setAwaitingReset(false);
    setOpen(false);
    setTyped("");
    if (state === "succeeded") {
      const failed = status?.failed_count ?? 0;
      if (failed > 0) {
        toast.warning(t("config.resetDbPartial", { count: failed }));
      } else {
        toast.success(t("config.resetDbSuccess", { count: status?.cleared_count ?? 0 }));
      }
      // Everything the app cached is now stale — refetch across the board.
      queryClient.invalidateQueries();
    } else if (state === "failed") {
      toast.error(status?.message || t("config.resetDbFailed"));
    }
  }, [
    status?.state,
    status?.started_at,
    status?.cleared_count,
    status?.failed_count,
    status?.message,
    awaitingReset,
    queryClient,
    t,
  ]);

  const canConfirm = typed.trim() === RESET_DB_PHRASE && !isRunning;

  const closeDialog = () => {
    setOpen(false);
    setTyped("");
  };

  const handleConfirm = () => {
    if (!canConfirm) return;
    launchStartedAtRef.current = status?.started_at;
    resetMutation.mutate(
      { data: { confirmation_phrase: RESET_DB_PHRASE } },
      {
        onSuccess: () => {
          // The reset has only started. Keep the dialog open and locked until the
          // polled status turns terminal (handled above), and kick the poll now
          // so it picks up the `running` state straight away.
          setAwaitingReset(true);
          queryClient.invalidateQueries({ queryKey: getResetStatusQueryKey() });
        },
        onError: (err: unknown) => {
          const axErr = err as AxiosError<{ detail?: string }>;
          toast.error(axErr?.response?.data?.detail ?? t("config.resetDbFailed"));
        },
      },
    );
  };

  // B2-121: dark mode dulls `--destructive` (a dark, muted red) so the Danger
  // Zone barely reads. Brighten the red in dark mode only via Tailwind `dark:`
  // red-palette variants (text→red-400, borders→red-500, button→solid red-600)
  // — light mode keeps the shared destructive tokens untouched.
  return (
    <Card className="border-destructive/50 dark:border-red-500/60">
      <CardHeader>
        <CardTitle className="flex items-center gap-2 text-destructive dark:text-red-400">
          <AlertTriangle className="h-5 w-5" />
          {t("config.resetDbTitle")}
        </CardTitle>
      </CardHeader>
      <CardContent className="space-y-4">
        <div className="space-y-2 rounded-md border border-destructive/40 bg-destructive/5 p-4 dark:border-red-500/50 dark:bg-red-950/40">
          <p className="flex items-center gap-2 text-sm font-semibold text-destructive dark:text-red-400">
            <AlertTriangle className="h-4 w-4 shrink-0" />
            {t("config.resetDbWarningHeading")}
          </p>
          <p className="text-xs leading-relaxed text-muted-foreground dark:text-red-100/80">{t("config.resetDbWarningBody")}</p>
        </div>
        <div className="flex items-center gap-3">
          <Button
            variant="destructive"
            size="sm"
            disabled={!isAdmin}
            onClick={() => {
              setTyped("");
              setOpen(true);
            }}
            className="gap-1.5 dark:bg-red-600 dark:hover:bg-red-500"
          >
            <Trash2 className="h-3.5 w-3.5" />
            {t("config.resetDbButton")}
          </Button>
          {!isAdmin && <span className="text-xs text-muted-foreground">{t("config.resetDbAdminOnly")}</span>}
        </div>
      </CardContent>

      <Dialog
        open={open}
        onOpenChange={(o) => {
          if (isRunning) return;
          if (o) setOpen(true);
          else closeDialog();
        }}
      >
        <DialogContent>
          <DialogHeader>
            <DialogTitle className="flex items-center gap-2 text-destructive dark:text-red-400">
              <AlertTriangle className="h-5 w-5" />
              {t("config.resetDbDialogTitle")}
            </DialogTitle>
            <DialogDescription>{t("config.resetDbDialogBody")}</DialogDescription>
          </DialogHeader>
          <div className="space-y-2">
            <Label htmlFor="reset-db-confirm" className="text-xs">
              {t("config.resetDbConfirmLabel", { phrase: RESET_DB_PHRASE })}
            </Label>
            <Input
              id="reset-db-confirm"
              value={typed}
              autoComplete="off"
              onChange={(e) => setTyped(e.target.value)}
              placeholder={t("config.resetDbConfirmPlaceholder")}
              disabled={isRunning}
              onKeyDown={(e) => {
                if (e.key === "Enter" && canConfirm) handleConfirm();
              }}
            />
          </div>
          <DialogFooter>
            <Button variant="ghost" size="sm" onClick={closeDialog} disabled={isRunning}>
              {t("config.resetDbCancel")}
            </Button>
            <Button variant="destructive" size="sm" onClick={handleConfirm} disabled={!canConfirm} className="gap-1.5 dark:bg-red-600 dark:hover:bg-red-500">
              {isRunning && <Loader2 className="h-3.5 w-3.5 animate-spin" />}
              {isRunning ? t("config.resetDbInProgress") : t("config.resetDbConfirmButton")}
            </Button>
          </DialogFooter>
        </DialogContent>
      </Dialog>
    </Card>
  );
}

// ─────────────────────────────────────────────────────────────────────────────
// Settings page shell — dqlake-style tabs, one card per setting, plus a
// client-side search that filters cards across every tab by title/keyword.
// The individual setting cards above are unchanged; this only regroups them.
// ─────────────────────────────────────────────────────────────────────────────

type SettingsTabId = "general" | "ai" | "compute" | "entitlements" | "governance" | "tags" | "theme" | "danger";

/** ErrorBoundary + Suspense wrapper shared by every setting card. */
function SettingSection({ reset, children }: { reset: () => void; children: ReactNode }) {
  return (
    <ErrorBoundary onReset={reset} FallbackComponent={SectionError}>
      <Suspense fallback={<Skeleton className="h-40 w-full" />}>{children}</Suspense>
    </ErrorBoundary>
  );
}

function ConfigPage() {
  const { t } = useTranslation();
  const { isAdmin } = usePermissions();
  const navigate = useNavigate();
  const [search, setSearch] = useState("");
  const [activeTab, setActiveTab] = useState<SettingsTabId>("general");

  useEffect(() => {
    if (!isAdmin) {
      navigate({ to: "/rules/active", replace: true });
    }
  }, [isAdmin, navigate]);

  const tabs = useMemo<{ id: SettingsTabId; label: string; icon: ComponentType<{ className?: string }> }[]>(
    () => [
      { id: "general", label: t("config.tabGeneral"), icon: SlidersHorizontal },
      { id: "ai", label: t("config.tabAi"), icon: Sparkles },
      { id: "compute", label: t("config.tabCompute"), icon: Cpu },
      { id: "entitlements", label: t("config.tabEntitlements"), icon: KeyRound },
      { id: "governance", label: t("config.tabGovernance"), icon: Scale },
      { id: "tags", label: t("config.tabTags"), icon: Tags },
      { id: "theme", label: t("config.tabTheme"), icon: Palette },
      { id: "danger", label: t("config.tabDanger"), icon: AlertTriangle },
    ],
    [t],
  );

  const entries = useMemo<
    { id: string; tab: SettingsTabId; title: string; keywords: string; render: () => ReactNode }[]
  >(
    () => [
      { id: "timezone", tab: "general", title: t("config.timezoneTitle"), keywords: t("config.kwTimezone"), render: () => <TimezoneSettings /> },
      { id: "reviewStatuses", tab: "governance", title: t("config.reviewStatusesTitle"), keywords: t("config.kwReviewStatuses"), render: () => <RunReviewStatusesSettings /> },
      { id: "ai", tab: "ai", title: t("config.aiSettingsTitle"), keywords: t("config.kwAi"), render: () => <AiSettingsCard /> },
      { id: "labels", tab: "tags", title: t("config.labelsTitle"), keywords: t("config.kwLabels"), render: () => <LabelDefinitionsSettings /> },
      { id: "rulesRegistry", tab: "governance", title: t("config.rulesRegistrySettingsTitle"), keywords: t("config.kwRulesRegistry"), render: () => <RulesRegistrySettingsCard /> },
      { id: "passThreshold", tab: "governance", title: t("config.passThresholdSettingsTitle"), keywords: t("config.kwPassThreshold"), render: () => <PassThresholdSettingsCard /> },
      { id: "approvalsMode", tab: "governance", title: t("config.approvalsModeTitle"), keywords: t("config.kwApprovalsMode"), render: () => <ApprovalsModeCard /> },
      { id: "requireDraftRun", tab: "governance", title: t("config.requireDraftRunTitle"), keywords: t("config.kwRequireDraftRun"), render: () => <RequireDraftRunSettingsCard /> },
      { id: "shareTablesWithUsers", tab: "governance", title: t("config.shareTablesWithUsersTitle"), keywords: t("config.kwShareTablesWithUsers"), render: () => <ShareTablesWithWorkspaceUsersCard /> },
      { id: "retention", tab: "governance", title: t("config.retentionTitle"), keywords: t("config.kwRetention"), render: () => <RetentionSettings /> },
      { id: "entitlements", tab: "entitlements", title: t("roleManagement.title"), keywords: t("config.kwEntitlements"), render: () => <RoleManagement /> },
      { id: "compute", tab: "compute", title: t("config.computeTitle"), keywords: t("config.kwCompute"), render: () => <ComputeSettingsCard /> },
      { id: "draftSample", tab: "compute", title: t("config.draftSampleTitle"), keywords: t("config.kwDraftSample"), render: () => <DraftRunSampleLimitSettings /> },
      { id: "profilerSample", tab: "compute", title: t("config.profilerSampleTitle"), keywords: t("config.kwProfilerSample"), render: () => <ProfilerSampleSettings /> },
      { id: "incrementalRebaseline", tab: "compute", title: t("config.incrementalRebaselineTitle"), keywords: t("config.kwIncrementalRebaseline"), render: () => <IncrementalRebaselineSettings /> },
      { id: "branding", tab: "theme", title: t("config.styling.brandingTitle"), keywords: t("config.kwBranding"), render: () => <BrandingCard /> },
      { id: "theme", tab: "theme", title: t("config.styling.themeTitle"), keywords: t("config.kwTheme"), render: () => <ThemeCard /> },
      { id: "resetDatabase", tab: "danger", title: t("config.resetDbTitle"), keywords: t("config.kwDanger"), render: () => <DangerZoneCard /> },
    ],
    [t],
  );

  if (!isAdmin) {
    return null;
  }

  const query = search.trim().toLowerCase();
  const matches = query
    ? entries.filter(
        (e) => e.title.toLowerCase().includes(query) || e.keywords.toLowerCase().includes(query),
      )
    : [];

  return (
    <FadeIn>
      <div className="space-y-6">
      <div className="space-y-2">
        <PageBreadcrumb page={t("config.breadcrumb")} />
        <div className="flex flex-col gap-4 sm:flex-row sm:items-start sm:justify-between">
          <div>
            <h1 className="text-2xl font-bold tracking-tight">
              <ShinyText text={t("config.title")} speed={6} className="font-bold" />
            </h1>
            <p className="text-muted-foreground">{t("config.subtitle")}</p>
          </div>
          <div className="relative w-full sm:w-72">
            <Search className="absolute left-3 top-1/2 h-4 w-4 -translate-y-1/2 text-muted-foreground" />
            <Input
              value={search}
              onChange={(e) => setSearch(e.target.value)}
              placeholder={t("config.searchPlaceholder")}
              className="h-9 pl-9"
              aria-label={t("config.searchPlaceholder")}
            />
            {search && (
              <button
                type="button"
                onClick={() => setSearch("")}
                aria-label={t("common.close")}
                className="absolute right-2 top-1/2 -translate-y-1/2 text-muted-foreground hover:text-foreground"
              >
                <X className="h-4 w-4" />
              </button>
            )}
          </div>
        </div>
      </div>

      <QueryErrorResetBoundary>
        {({ reset }) =>
          query ? (
            matches.length > 0 ? (
              <div className="space-y-6 pb-8">
                {matches.map((e) => (
                  <FadeIn key={e.id}>
                    <SettingSection reset={reset}>{e.render()}</SettingSection>
                  </FadeIn>
                ))}
              </div>
            ) : (
              <div className="rounded-md border border-dashed p-10 text-center text-sm text-muted-foreground">
                {t("config.searchNoResults", { query: search.trim() })}
              </div>
            )
          ) : (
            <Tabs value={activeTab} onValueChange={(v) => setActiveTab(v as SettingsTabId)}>
              {/* Same segmented tab picker used by the Rules Registry /
                  Monitored Tables / Table Spaces tab shells (see
                  MonitoredTableTabsShell / ProductTabsShell): the shadcn
                  TabsList pill track (bg-muted, h-auto p-1) with the default
                  raised active-tab styling and gap-1.5 icon triggers. */}
              <TabsList className="inline-flex h-auto items-center p-1">
                {tabs.map((tab) => {
                  const Icon = tab.icon;
                  return (
                    <Fragment key={tab.id}>
                    <TabsTrigger
                      value={tab.id}
                      className={cn(
                        "gap-1.5",
                        // Danger Zone reads as destructive: label + icon stay red in
                        // every state (inactive/active, light/dark). tailwind-merge
                        // lets these override the trigger's default text tokens.
                        tab.id === "danger" &&
                          "text-destructive dark:text-red-400 data-[state=active]:text-destructive dark:data-[state=active]:text-red-400",
                      )}
                    >
                      <Icon
                        className={cn(
                          "h-4 w-4 shrink-0",
                          tab.id === "ai" && AI_ICON_COLOR,
                        )}
                      />
                      {tab.id === "ai" ? (
                        <span className={AI_TEXT_GRADIENT}>{tab.label}</span>
                      ) : (
                        tab.label
                      )}
                    </TabsTrigger>
                    {/* Dividers after General and before Danger Zone. Same as the monitored-table tab bar: bg-border matches the bg-muted track. */}
                    {(tab.id === "general" || tab.id === "theme") && (
                      <div aria-hidden="true" className="mx-1 self-stretch w-px my-1.5 bg-muted-foreground/40" />
                    )}
                    </Fragment>
                  );
                })}
              </TabsList>
              {tabs.map((tab) => (
                <TabsContent key={tab.id} value={tab.id} className="mt-4 space-y-6 pb-8">
                  {entries
                    .filter((e) => e.tab === tab.id)
                    // Cards within each tab are ordered alphabetically by title, except Theme,
                    // where Branding always comes before the theme card.
                    .sort((a, b) => (tab.id === "theme" ? 0 : a.title.localeCompare(b.title)))
                    .map((e) => (
                      <FadeIn key={e.id}>
                        <SettingSection reset={reset}>{e.render()}</SettingSection>
                      </FadeIn>
                    ))}
                </TabsContent>
              ))}
            </Tabs>
          )
        }
      </QueryErrorResetBoundary>
      </div>
    </FadeIn>
  );
}
