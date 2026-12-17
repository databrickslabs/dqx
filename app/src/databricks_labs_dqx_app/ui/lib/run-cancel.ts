/**
 * Pure helper deciding whether the current user is allowed to cancel a run
 * in the UI. Mirrors the backend guards on ``POST /api/v1/dryrun/runs/{id}/cancel``
 * and ``POST /api/v1/profiler/runs/{id}/cancel``:
 *
 * - Only ``RUNNING`` runs can be canceled.
 * - The caller must hold ``run_rules`` (``ADMIN`` or ``RULE_AUTHOR``).
 * - ``ADMIN`` may cancel any run (including scheduled runs or other users' runs);
 *   non-admin callers may only cancel runs they requested.
 */
export interface CanCancelRunInput {
  status: string | null | undefined;
  requestingUser: string | null | undefined;
  currentUserEmail: string;
  canRunRules: boolean;
  isAdmin: boolean;
}

export function canCancelRun({
  status,
  requestingUser,
  currentUserEmail,
  canRunRules,
  isAdmin,
}: CanCancelRunInput): boolean {
  if ((status ?? "").toUpperCase() !== "RUNNING") return false;
  if (!canRunRules) return false;
  if (isAdmin) return true;
  return Boolean(requestingUser) && Boolean(currentUserEmail) && requestingUser === currentUserEmail;
}
