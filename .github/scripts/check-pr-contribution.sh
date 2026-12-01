#!/usr/bin/env bash
#
# Nudge a pull request towards the contribution process in CONTRIBUTING.md.
#
# Reads the issues GitHub links to the PR (a closing keyword such as "Resolves #123", or the
# Development sidebar) and checks that there is one, that it is open and assigned to the PR author,
# and that the title starts with a component prefix (e.g. "[CORE]: ..."). Problems go in one comment
# that is updated on each run and deleted once fixed; issue problems also add the "needs-issue"
# label. The component label matching the prefix is added too (never removed). It never closes a
# PR, and problems don't fail the job. Run by .github/workflows/pr-contribution-check.yml.
#
# Usage:   .github/scripts/check-pr-contribution.sh <PR_NUMBER>
# Env:     GH_TOKEN (gh CLI token), REPO (default databrickslabs/dqx), DRY_RUN=1 to only print actions
#
set -euo pipefail

PR_NUMBER="${1:?Usage: $0 <PR_NUMBER>}"
REPO="${REPO:-databrickslabs/dqx}"
DRY_RUN="${DRY_RUN:-0}"

COMPONENTS="CORE STUDIO MCP DOCS CI"
component_label() {
  case "$1" in
    CORE) echo "DQX Core" ;;
    STUDIO) echo "DQX Studio" ;;
    MCP) echo "MCP" ;;
    DOCS) echo "documentation" ;;
    CI) echo "github_actions" ;;
  esac
}
LABEL="needs-issue"
MARKER="<!-- dqx-contribution-check -->"

run() {
  if [ "$DRY_RUN" = "1" ]; then echo "DRY RUN: $*"; else "$@" >/dev/null; fi
}

pr=$(gh api graphql -F owner="${REPO%%/*}" -F name="${REPO#*/}" -F number="$PR_NUMBER" -f query='
  query($owner: String!, $name: String!, $number: Int!) {
    repository(owner: $owner, name: $name) {
      defaultBranchRef { name }
      pullRequest(number: $number) {
        state title baseRefName headRefName
        author { login __typename }
        labels(first: 50) { nodes { name } }
        closingIssuesReferences(first: 25) {
          nodes { number state repository { nameWithOwner } assignees(first: 10) { nodes { login } } }
        }
      }
    }
  }' --jq '.data.repository | .pullRequest + {defaultBranch: .defaultBranchRef.name}')

skip=$(jq -r '
  if .state != "OPEN" then "not open"
  elif .author == null or .author.__typename == "Bot" then "author is a bot or deleted"
  elif .baseRefName != .defaultBranch then "does not target \(.defaultBranch)"
  elif (.headRefName | startswith("fork-test/")) then "fork-test branch"
  else empty end' <<<"$pr")
if [ -n "$skip" ]; then
  echo "PR #${PR_NUMBER}: skipped (${skip})"
  exit 0
fi
title=$(jq -r '.title' <<<"$pr")
has_label() { jq -e --arg label "$1" '[.labels.nodes[].name] | index($label) != null' <<<"$pr" >/dev/null; }

# One bullet per problem with the linked issues (only issues in this repository count).
issue_count=$(jq --arg repo "$REPO" '[.closingIssuesReferences.nodes[] | select(.repository.nameWithOwner == $repo)] | length' <<<"$pr")
issue_problems=$(jq -r --arg repo "$REPO" '
  .author.login as $author
  | .closingIssuesReferences.nodes[] | select(.repository.nameWithOwner == $repo)
  | [.assignees.nodes[].login] as $assignees
  | if .state != "OPEN" then "- #\(.number) is closed. Please link an open issue."
    elif ($assignees | length) == 0 then "- #\(.number) is not assigned yet. Please comment on the issue to ask a maintainer to assign it to you."
    elif ($assignees | index($author)) == null then "- #\(.number) is already assigned to \($assignees | map("`\(.)`") | join(", ")). Please coordinate on the issue before continuing."
    else empty end' <<<"$pr")
if [ "$issue_count" -eq 0 ]; then
  issue_problems="- This pull request does not link an issue. Please find or [open](https://github.com/${REPO}/issues/new/choose) an issue, ask to be assigned to it, and add \`Resolves #<issue>\` to the description."
fi

# Soft problems: reported in the comment, but don't add the label.
soft_problems=""
if [ "$issue_count" -gt 1 ]; then
  soft_problems="- This pull request closes ${issue_count} issues. Please close one issue per pull request, and mention related issues without a closing keyword (e.g. \`Related to #<issue>\`)."
fi
component=""
prefix_regex="^\[($(tr ' ' '|' <<<"$COMPONENTS"))\]: "
if [[ "$title" =~ $prefix_regex ]]; then
  component="${BASH_REMATCH[1]}"
else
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

# Label errors (e.g. a label that doesn't exist yet) only warn, so they never fail the PR's checks.
if [ -n "$issue_problems" ] && ! has_label "$LABEL"; then
  run gh api -X POST "repos/${REPO}/issues/${PR_NUMBER}/labels" -f "labels[]=${LABEL}" \
    || echo "::warning::Could not add the '${LABEL}' label"
elif [ -z "$issue_problems" ] && has_label "$LABEL"; then
  run gh api -X DELETE "repos/${REPO}/issues/${PR_NUMBER}/labels/${LABEL}" \
    || echo "::warning::Could not remove the '${LABEL}' label"
fi
# Component label from the title prefix. Add-only, so labels set by maintainers stay.
if [ -n "$component" ]; then
  component_name=$(component_label "$component")
  if ! has_label "$component_name"; then
    run gh api -X POST "repos/${REPO}/issues/${PR_NUMBER}/labels" -f "labels[]=${component_name}" \
      || echo "::warning::Could not add the '${component_name}' label"
  fi
fi
