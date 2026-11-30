#!/usr/bin/env bash
#
# Nudge pull requests towards the contribution process in CONTRIBUTING.md.
#
# Checks that a pull request links one open issue assigned to its author and that its title
# starts with a component prefix (e.g. "[CORE]: ..."). Problems are reported in a single
# comment that is updated on every run and deleted once everything is fixed. Issue problems
# also add the "needs-issue" label. The script never closes a pull request, and problems
# don't fail the job.
#
# Skipped (and any earlier comment and label removed) for bots, maintainers, fork-test/*
# branches and pull requests that don't target the default branch (GitHub only links issues
# for those). Run by .github/workflows/pr-contribution-check.yml.
#
# Usage:
#   .github/scripts/check-pr-contribution.sh <PR_NUMBER>
#   .github/scripts/check-pr-contribution.sh --issue <ISSUE_NUMBER>   # re-check the open PRs that close the issue
#
# Environment:
#   GH_TOKEN  token used by the gh CLI
#   REPO      owner/name of the repository (default: databrickslabs/dqx)
#   DRY_RUN   set to 1 to print the actions instead of writing to GitHub
#
set -euo pipefail

export REPO="${REPO:-databrickslabs/dqx}"
export DRY_RUN="${DRY_RUN:-0}"

COMPONENTS="CORE APP MCP DOCS CI"
LABEL="needs-issue"
MARKER="<!-- dqx-contribution-check -->"
CONTRIBUTING_URL="https://github.com/${REPO}/blob/main/CONTRIBUTING.md"
OWNER="${REPO%%/*}"
NAME="${REPO#*/}"

PR_QUERY='
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    defaultBranchRef { name }
    pullRequest(number: $number) {
      title
      body
      state
      baseRefName
      headRefName
      authorAssociation
      author { login __typename }
      labels(first: 50) { nodes { name } }
      closingIssuesReferences(first: 10) {
        nodes { number state repository { nameWithOwner } assignees(first: 10) { nodes { login } } }
      }
    }
  }
}'

ISSUE_QUERY='
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    issue(number: $number) { number state repository { nameWithOwner } assignees(first: 10) { nodes { login } } }
  }
}'

CLOSING_PRS_QUERY='
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    issue(number: $number) {
      closedByPullRequestsReferences(first: 25, includeClosedPrs: false) {
        nodes { number repository { nameWithOwner } }
      }
    }
  }
}'

# Runs a GitHub write. Failures (e.g. a comment already deleted by a concurrent run, or a label
# that doesn't exist yet) only warn, so they never fail the pull request's checks.
write() {
  if [ "$DRY_RUN" = "1" ]; then
    echo "DRY RUN: $*"
    return 0
  fi
  local out
  if ! out=$("$@" 2>&1 >/dev/null); then
    echo "::warning::GitHub API call failed (${*:3:2}): ${out}"
    return 1
  fi
}

# Brings the marker comment and the label in line with the problems found (none = remove both).
sync_feedback() {
  local pr_number="$1" problems="$2" issue_problems="$3" has_label="$4"
  local comment_ids existing_comment_id body id

  comment_ids=$(gh api "repos/${REPO}/issues/${pr_number}/comments" --paginate \
    --jq ".[] | select(.user.type == \"Bot\" and (.body | startswith(\"${MARKER}\"))) | .id")
  existing_comment_id=$(sed -n 1p <<<"$comment_ids")
  # Remove duplicates left by runs that raced each other.
  for id in $(sed 1d <<<"$comment_ids"); do
    write gh api -X DELETE "repos/${REPO}/issues/comments/${id}" || true
  done

  if [ -n "$problems" ]; then
    body=$(printf '%s\nThanks for your contribution! Before review, please check the following (see [CONTRIBUTING.md](%s)):\n\n%s\n\nThis comment updates when you edit the pull request, or when the linked issue is assigned, closed or reopened.' \
      "$MARKER" "$CONTRIBUTING_URL" "$problems")
    if [ -n "$existing_comment_id" ]; then
      # If a concurrent run deleted the comment, post a new one.
      write gh api -X PATCH "repos/${REPO}/issues/comments/${existing_comment_id}" -f body="$body" \
        || write gh api -X POST "repos/${REPO}/issues/${pr_number}/comments" -f body="$body" || true
    else
      write gh api -X POST "repos/${REPO}/issues/${pr_number}/comments" -f body="$body" || true
    fi
  elif [ -n "$existing_comment_id" ]; then
    write gh api -X DELETE "repos/${REPO}/issues/comments/${existing_comment_id}" || true
  fi

  if [ -n "$issue_problems" ] && [ "$has_label" = "false" ]; then
    write gh api -X POST "repos/${REPO}/issues/${pr_number}/labels" -f "labels[]=${LABEL}" || true
  elif [ -z "$issue_problems" ] && [ "$has_label" = "true" ]; then
    write gh api -X DELETE "repos/${REPO}/issues/${pr_number}/labels/${LABEL}" || true
  fi
}

# GitHub fills in closingIssuesReferences shortly after a PR is opened, so the first run can see
# none. Fall back to closing keywords in the description (same-repository issues only).
issues_from_body() {
  local body="$1" numbers number
  numbers=$(grep -oiE "(close[sd]?|fix(e[sd])?|resolve[sd]?):?[[:space:]]+(#|https://github\.com/${REPO}/issues/)[0-9]+" <<<"$body" \
    | grep -oE '[0-9]+$' | sort -un || true)
  for number in $numbers; do
    gh api graphql -f query="$ISSUE_QUERY" -F owner="$OWNER" -F name="$NAME" -F number="$number" \
      --jq '.data.repository.issue // empty' 2>/dev/null || true
  done | jq -sc '.'
}

check_pr() {
  local pr_number="$1"
  local pr_json skip_reason author permission has_label

  pr_json=$(gh api graphql -f query="$PR_QUERY" -F owner="$OWNER" -F name="$NAME" -F number="$pr_number" \
    --jq '.data.repository | .pullRequest + {defaultBranch: .defaultBranchRef.name}')
  has_label=$(jq -r --arg label "$LABEL" '[.labels.nodes[].name] | index($label) != null' <<<"$pr_json")

  skip_reason=$(jq -r '
    if .state != "OPEN" then "pull request is not open"
    elif .author == null then "author account no longer exists"
    elif .author.__typename == "Bot" then "author is a bot"
    elif .baseRefName != .defaultBranch then "does not target \(.defaultBranch), so GitHub does not link issues"
    elif (.headRefName | startswith("fork-test/")) then "fork-test branch"
    elif (.authorAssociation | IN("OWNER", "MEMBER", "COLLABORATOR")) then "author is a maintainer (\(.authorAssociation))"
    else empty end' <<<"$pr_json")

  if [ -z "$skip_reason" ]; then
    # authorAssociation can show private org members as CONTRIBUTOR, so also check write access.
    # The REST "permission" field reports the maintain role as "write".
    author=$(jq -r '.author.login' <<<"$pr_json")
    if ! permission=$(gh api "repos/${REPO}/collaborators/${author}/permission" --jq '.permission' 2>&1); then
      echo "::warning::Could not read the repository permission of ${author}, using the author association only: ${permission}"
      permission="unknown"
    fi
    case "$permission" in
      admin | write) skip_reason="author is a maintainer (${permission} access)" ;;
    esac
  fi

  if [ -n "$skip_reason" ]; then
    echo "PR #${pr_number}: skipped (${skip_reason})"
    if [ "$(jq -r '.state' <<<"$pr_json")" = "OPEN" ]; then
      sync_feedback "$pr_number" "" "" "$has_label"  # remove feedback from before the PR was skipped
    fi
    return 0
  fi

  if [ "$(jq '.closingIssuesReferences.nodes | length' <<<"$pr_json")" -eq 0 ]; then
    local body_issues
    body_issues=$(issues_from_body "$(jq -r '.body // ""' <<<"$pr_json")")
    if [ "$body_issues" != "[]" ]; then
      echo "PR #${pr_number}: GitHub has not linked the issues yet, using the closing keywords in the description"
      pr_json=$(jq -c --argjson issues "$body_issues" '.closingIssuesReferences.nodes = $issues' <<<"$pr_json")
    fi
  fi

  # One markdown bullet per issue problem. Issues in other repositories are shown as owner/repo#N.
  local issue_problems
  issue_problems=$(jq -r --arg repo "$REPO" '
    .author.login as $author
    | .closingIssuesReferences.nodes as $issues
    | if ($issues | length) == 0 then
        "- This pull request does not link an issue. Please find or [open](https://github.com/\($repo)/issues/new/choose) an issue, ask to be assigned to it, and add `Resolves #<issue>` to the description."
      else
        $issues[]
        | (if .repository.nameWithOwner == $repo then "#\(.number)" else "\(.repository.nameWithOwner)#\(.number)" end) as $ref
        | [.assignees.nodes[].login] as $assignees
        | if .state != "OPEN" then
            "- \($ref) is closed. Please link an open issue."
          elif ($assignees | length) == 0 then
            "- \($ref) is not assigned yet. Please comment on the issue to ask a maintainer to assign it to you."
          elif ($assignees | index($author)) == null then
            "- \($ref) is already assigned to \($assignees | map("`\(.)`") | join(", ")). Please coordinate on the issue before continuing."
          else empty end
      end' <<<"$pr_json")

  # Soft problems: reported in the comment, but don't add the label.
  local soft_problems="" issue_count title prefix_regex examples problems
  issue_count=$(jq '.closingIssuesReferences.nodes | length' <<<"$pr_json")
  if [ "$issue_count" -gt 1 ]; then
    soft_problems="- This pull request closes ${issue_count} issues. Please close one issue per pull request, and mention related issues without a closing keyword (e.g. \`Related to #<issue>\`)."
  fi
  title=$(jq -r '.title' <<<"$pr_json")
  prefix_regex="^\[($(tr ' ' '|' <<<"$COMPONENTS"))\]: "
  if ! [[ "$title" =~ $prefix_regex ]]; then
    examples=$(for c in $COMPONENTS; do printf '`[%s]:` ' "$c"; done)
    soft_problems=$(printf '%s\n%s' "$soft_problems" \
      "- Please start the title with the component it changes, e.g. \`[CORE]: Add new check function\`. Components: ${examples% }.")
  fi

  problems=$(printf '%s\n%s' "$issue_problems" "$soft_problems" | sed '/^$/d')
  if [ -n "$problems" ]; then
    echo "PR #${pr_number}: found problems:"
    echo "$problems"
  else
    echo "PR #${pr_number}: no problems found"
  fi
  sync_feedback "$pr_number" "$problems" "$issue_problems" "$has_label"
}

if [ "${1:-}" = "--issue" ]; then
  issue_number="${2:?Usage: $0 --issue <ISSUE_NUMBER>}"
  pr_numbers=$(gh api graphql -f query="$CLOSING_PRS_QUERY" -F owner="$OWNER" -F name="$NAME" -F number="$issue_number" \
    --jq ".data.repository.issue.closedByPullRequestsReferences.nodes[] | select(.repository.nameWithOwner == \"${REPO}\") | .number")
  if [ -z "$pr_numbers" ]; then
    echo "Issue #${issue_number}: no open pull requests close it"
  fi
  # Check each PR in its own process, so one failure doesn't stop the others.
  failed=""
  for pr in $pr_numbers; do
    bash "$0" "$pr" || failed="${failed} #${pr}"
  done
  if [ -n "$failed" ]; then
    echo "::error::Could not check pull request(s)${failed}"
    exit 1
  fi
else
  check_pr "${1:?Usage: $0 <PR_NUMBER> | --issue <ISSUE_NUMBER>}"
fi
