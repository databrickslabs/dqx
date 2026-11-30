#!/usr/bin/env bash
#
# Nudge a pull request towards the contribution process in CONTRIBUTING.md.
#
# Reads the issues the description closes (e.g. "Resolves #123") and checks that there is one,
# that it is open and assigned to the PR author, and that the title starts with a component
# prefix (e.g. "[CORE]: ..."). Problems go in one comment that is updated on each run and
# deleted once fixed; issue problems also add the "needs-issue" label. It never closes a PR,
# and problems don't fail the job. Run by .github/workflows/pr-contribution-check.yml.
#
# Usage:   .github/scripts/check-pr-contribution.sh <PR_NUMBER>
# Env:     GH_TOKEN (gh CLI token), REPO (default databrickslabs/dqx), DRY_RUN=1 to only print actions
#
set -euo pipefail

PR_NUMBER="${1:?Usage: $0 <PR_NUMBER>}"
REPO="${REPO:-databrickslabs/dqx}"
DRY_RUN="${DRY_RUN:-0}"

COMPONENTS="CORE STUDIO MCP DOCS CI"
LABEL="needs-issue"
MARKER="<!-- dqx-contribution-check -->"

run() {
  if [ "$DRY_RUN" = "1" ]; then echo "DRY RUN: $*"; else "$@" >/dev/null; fi
}

pr=$(gh api "repos/${REPO}/pulls/${PR_NUMBER}")
skip=$(jq -r '
  if .state != "open" then "not open"
  elif .user.type == "Bot" then "author is a bot"
  elif .base.ref != .base.repo.default_branch then "does not target \(.base.repo.default_branch)"
  elif (.head.ref | startswith("fork-test/")) then "fork-test branch"
  else empty end' <<<"$pr")
if [ -n "$skip" ]; then
  echo "PR #${PR_NUMBER}: skipped (${skip})"
  exit 0
fi
author=$(jq -r '.user.login' <<<"$pr")
title=$(jq -r '.title' <<<"$pr")

# Issue numbers after a closing keyword, as GitHub links them: "Resolves #12" or "fixes: <issue URL>".
issue_numbers=$(jq -r '.body // ""' <<<"$pr" \
  | grep -oiE "(close[sd]?|fix(e[sd])?|resolve[sd]?):?[[:space:]]+(#|https://github\.com/${REPO}/issues/)[0-9]+" \
  | grep -oE '[0-9]+$' | sort -un || true)

issue_problems=""
issue_count=0
for number in $issue_numbers; do
  # Skip numbers that aren't issues (e.g. a PR number or a typo).
  issue=$(gh api "repos/${REPO}/issues/${number}" 2>/dev/null) || continue
  if jq -e '.pull_request' <<<"$issue" >/dev/null; then continue; fi
  issue_count=$((issue_count + 1))
  problem=$(jq -r --arg author "$author" '
    [.assignees[].login] as $assignees
    | if .state != "open" then "- #\(.number) is closed. Please link an open issue."
      elif ($assignees | length) == 0 then "- #\(.number) is not assigned yet. Please comment on the issue to ask a maintainer to assign it to you."
      elif ($assignees | index($author)) == null then "- #\(.number) is already assigned to \($assignees | map("`\(.)`") | join(", ")). Please coordinate on the issue before continuing."
      else empty end' <<<"$issue")
  issue_problems=$(printf '%s\n%s' "$issue_problems" "$problem")
done
if [ "$issue_count" -eq 0 ]; then
  issue_problems="- This pull request does not link an issue. Please find or [open](https://github.com/${REPO}/issues/new/choose) an issue, ask to be assigned to it, and add \`Resolves #<issue>\` to the description."
fi
issue_problems=$(sed '/^$/d' <<<"$issue_problems")

# Soft problems: reported in the comment, but don't add the label.
soft_problems=""
if [ "$issue_count" -gt 1 ]; then
  soft_problems="- This pull request closes ${issue_count} issues. Please close one issue per pull request, and mention related issues without a closing keyword (e.g. \`Related to #<issue>\`)."
fi
prefix_regex="^\[($(tr ' ' '|' <<<"$COMPONENTS"))\]: "
if ! [[ "$title" =~ $prefix_regex ]]; then
  soft_problems=$(printf '%s\n%s' "$soft_problems" \
    "- Please start the title with the component it changes, e.g. \`[CORE]: Add new check function\` (one of: $(sed 's/[A-Z][A-Z]*/`[&]`/g; s/ /, /g' <<<"$COMPONENTS")).")
fi
problems=$(printf '%s\n%s' "$issue_problems" "$soft_problems" | sed '/^$/d')

comment_id=$(gh api "repos/${REPO}/issues/${PR_NUMBER}/comments" --paginate \
  --jq ".[] | select(.user.type == \"Bot\" and (.body | startswith(\"${MARKER}\"))) | .id" | sed -n 1p)

if [ -n "$problems" ]; then
  echo "PR #${PR_NUMBER}: found problems:"
  echo "$problems"
  body=$(printf '%s\nThanks for your contribution! Before review, please check the following (see [CONTRIBUTING.md](https://github.com/%s/blob/main/CONTRIBUTING.md)):\n\n%s\n\nThis comment updates when you edit the pull request or the linked issue is assigned.' \
    "$MARKER" "$REPO" "$problems")
  if [ -n "$comment_id" ]; then
    run gh api -X PATCH "repos/${REPO}/issues/comments/${comment_id}" -f body="$body"
  else
    run gh api -X POST "repos/${REPO}/issues/${PR_NUMBER}/comments" -f body="$body"
  fi
else
  echo "PR #${PR_NUMBER}: no problems found"
  if [ -n "$comment_id" ]; then run gh api -X DELETE "repos/${REPO}/issues/comments/${comment_id}"; fi
fi

# Label errors (e.g. the label doesn't exist yet) only warn, so they never fail the PR's checks.
has_label=$(jq -r --arg label "$LABEL" '[.labels[].name] | index($label) != null' <<<"$pr")
if [ -n "$issue_problems" ] && [ "$has_label" = "false" ]; then
  run gh api -X POST "repos/${REPO}/issues/${PR_NUMBER}/labels" -f "labels[]=${LABEL}" \
    || echo "::warning::Could not add the '${LABEL}' label"
elif [ -z "$issue_problems" ] && [ "$has_label" = "true" ]; then
  run gh api -X DELETE "repos/${REPO}/issues/${PR_NUMBER}/labels/${LABEL}" \
    || echo "::warning::Could not remove the '${LABEL}' label"
fi
