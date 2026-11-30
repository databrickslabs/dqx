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
# Skipped for bots, authors with write access to the repository (maintainers), fork-test/*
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

REPO="${REPO:-databrickslabs/dqx}"
DRY_RUN="${DRY_RUN:-0}"

COMPONENTS="CORE STUDIO MCP DOCS CI"
LABEL="needs-issue"
MARKER="<!-- dqx-contribution-check -->"
CONTRIBUTING_URL="https://github.com/${REPO}/blob/main/CONTRIBUTING.md"

PR_QUERY='
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    defaultBranchRef { name }
    pullRequest(number: $number) {
      title
      state
      baseRefName
      headRefName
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
    issue(number: $number) {
      closedByPullRequestsReferences(first: 25, includeClosedPrs: false) {
        nodes { number repository { nameWithOwner } }
      }
    }
  }
}'

run() {
  if [ "$DRY_RUN" = "1" ]; then
    echo "DRY RUN: $*"
  else
    "$@" >/dev/null
  fi
}

check_pr() {
  local pr_number="$1"
  local response pr_json skip_reason author permission

  response=$(gh api graphql -f query="$PR_QUERY" -F owner="${REPO%%/*}" -F name="${REPO#*/}" -F number="$pr_number" \
    --jq '.data.repository')
  pr_json=$(jq -c '.pullRequest + {defaultBranch: .defaultBranchRef.name}' <<<"$response")

  skip_reason=$(jq -r '
    if .state != "OPEN" then "pull request is not open"
    elif .author == null then "author account no longer exists"
    elif .author.__typename == "Bot" then "author is a bot"
    elif .baseRefName != .defaultBranch then "does not target \(.defaultBranch), so GitHub does not link issues"
    elif (.headRefName | startswith("fork-test/")) then "fork-test branch"
    else empty end' <<<"$pr_json")

  if [ -z "$skip_reason" ]; then
    # Repository permission, not authorAssociation: the Actions token sees private org members as CONTRIBUTOR.
    author=$(jq -r '.author.login' <<<"$pr_json")
    permission=$(gh api "repos/${REPO}/collaborators/${author}/permission" --jq '.permission' 2>/dev/null || echo "none")
    case "$permission" in
      admin | maintain | write) skip_reason="author is a maintainer (${permission} access)" ;;
    esac
  fi

  if [ -n "$skip_reason" ]; then
    echo "PR #${pr_number}: skipped (${skip_reason})"
    return 0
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
  local soft_problems="" issue_count title prefix_regex examples
  issue_count=$(jq -r '.closingIssuesReferences.nodes | length' <<<"$pr_json")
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

  local problems has_label comment_ids existing_comment_id body
  problems=$(printf '%s\n%s' "$issue_problems" "$soft_problems" | sed '/^$/d')
  has_label=$(jq -r --arg label "$LABEL" '[.labels.nodes[].name] | index($label) != null' <<<"$pr_json")

  comment_ids=$(gh api "repos/${REPO}/issues/${pr_number}/comments" --paginate \
    --jq ".[] | select(.user.type == \"Bot\" and (.body | startswith(\"${MARKER}\"))) | .id")
  existing_comment_id=$(sed -n 1p <<<"$comment_ids")
  # Remove duplicates left by runs that raced each other.
  for id in $(sed 1d <<<"$comment_ids"); do
    run gh api -X DELETE "repos/${REPO}/issues/comments/${id}"
  done

  if [ -n "$problems" ]; then
    body=$(printf '%s\nThanks for your contribution! Before review, please check the following (see [CONTRIBUTING.md](%s)):\n\n%s\n\nThis comment updates when you edit the pull request, push new commits, or the linked issue is assigned.' \
      "$MARKER" "$CONTRIBUTING_URL" "$problems")
    echo "PR #${pr_number}: found problems:"
    echo "$problems"
    if [ -n "$existing_comment_id" ]; then
      run gh api -X PATCH "repos/${REPO}/issues/comments/${existing_comment_id}" -f body="$body"
    else
      run gh api -X POST "repos/${REPO}/issues/${pr_number}/comments" -f body="$body"
    fi
  else
    echo "PR #${pr_number}: no problems found"
    if [ -n "$existing_comment_id" ]; then
      run gh api -X DELETE "repos/${REPO}/issues/comments/${existing_comment_id}"
    fi
  fi

  # Label errors (e.g. the label doesn't exist yet) only warn, so they never fail the pull request's checks.
  if [ -n "$issue_problems" ] && [ "$has_label" = "false" ]; then
    run gh api -X POST "repos/${REPO}/issues/${pr_number}/labels" -f "labels[]=${LABEL}" \
      || echo "::warning::Could not add the '${LABEL}' label to PR #${pr_number}"
  elif [ -z "$issue_problems" ] && [ "$has_label" = "true" ]; then
    run gh api -X DELETE "repos/${REPO}/issues/${pr_number}/labels/${LABEL}" \
      || echo "::warning::Could not remove the '${LABEL}' label from PR #${pr_number}"
  fi
}

if [ "${1:-}" = "--issue" ]; then
  issue_number="${2:?Usage: $0 --issue <ISSUE_NUMBER>}"
  pr_numbers=$(gh api graphql -f query="$ISSUE_QUERY" -F owner="${REPO%%/*}" -F name="${REPO#*/}" -F number="$issue_number" \
    --jq ".data.repository.issue.closedByPullRequestsReferences.nodes[] | select(.repository.nameWithOwner == \"${REPO}\") | .number")
  if [ -z "$pr_numbers" ]; then
    echo "Issue #${issue_number}: no open pull requests close it"
  fi
  for pr in $pr_numbers; do
    check_pr "$pr"
  done
else
  check_pr "${1:?Usage: $0 <PR_NUMBER> | --issue <ISSUE_NUMBER>}"
fi
