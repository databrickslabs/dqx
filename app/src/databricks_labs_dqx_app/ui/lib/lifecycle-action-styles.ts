import { cn } from "@/lib/utils";

/**
 * Shared look for the lifecycle action buttons (View changes, Revert / Revoke,
 * Approve, Reject) used in detail headers and action bars. Use on an
 * `variant="outline"` Button via `lifecycleActionClass(tone)`.
 *
 * The outline variant's `dark:border-input` keeps the dark-mode border subtle,
 * so each tone's border colour only tints the light theme.
 */
const LIFECYCLE_ACTION_BASE_CLASS = "gap-1.5 h-7 text-xs";

const LIFECYCLE_ACTION_TONE_CLASS = {
  view: "text-purple-700 border-purple-300 hover:bg-purple-50 dark:text-purple-300 dark:hover:bg-purple-950",
  revert: "text-amber-700 border-amber-400 hover:bg-amber-100 dark:text-amber-300 dark:hover:bg-amber-900",
  approve: "text-emerald-700 border-emerald-400 hover:bg-emerald-50 dark:text-emerald-300 dark:hover:bg-emerald-950",
  reject: "text-red-700 border-red-400 hover:bg-red-50 dark:text-red-300 dark:hover:bg-red-950",
} as const;

export type LifecycleActionTone = keyof typeof LIFECYCLE_ACTION_TONE_CLASS;

export function lifecycleActionClass(tone: LifecycleActionTone): string {
  return cn(LIFECYCLE_ACTION_BASE_CLASS, LIFECYCLE_ACTION_TONE_CLASS[tone]);
}
