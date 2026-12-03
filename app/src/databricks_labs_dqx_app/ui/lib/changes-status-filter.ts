/**
 * The status pills above a comparison's rules. A pill click narrows the list to
 * that status alone; clicking the active pill again returns to the default
 * view (every status but unchanged, which starts off); clicking another pill
 * switches to it.
 */
export type FilterStatus = "added" | "modified" | "removed" | "unchanged";

/** The status the list is narrowed to, or null for the default view. */
export type StatusFocus = FilterStatus | null;

export function toggleStatusFocus(current: StatusFocus, clicked: FilterStatus): StatusFocus {
  return current === clicked ? null : clicked;
}

export function isStatusShown(focus: StatusFocus, status: FilterStatus): boolean {
  return focus === null ? status !== "unchanged" : focus === status;
}
