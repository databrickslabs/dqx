#!/usr/bin/env bash
#
# Nudge pull requests towards the contribution process in CONTRIBUTING.md.
#
# Checks that a pull request links an open issue assigned to its author and that its title
# starts with a component prefix (e.g. "[CORE]: ..."). Problems are reported in a single
# comment that is updated on every run and deleted once everything is fixed. Issue problems
# also add the "needs-issue" label. The script never closes a pull request, and problems
# don't fail the job.
#
# Skipped for bots, maintainers (OWNER / MEMBER / COLLABORATOR), release pull requests and
# fork-test/* branches. Run by .github/workflows/pr-contribution-check.yml.
#
# Usage:
#   .github/scripts/check-pr-contribution.sh <PR_NUMBER>
#
# Environment:
#   GH_TOKEN  token used by the gh CLI
#   REPO      owner/name of the repository (default: databrickslabs/dqx)
#   DRY_RUN   set to 1 to print the actions instead of writing to GitHub
#
set -euo pipefail

PR_NUMBER="${1:?Usage: $0 <PR_NUMBER>}"
REPO="${REPO:-databrickslabs/dqx}"
DRY_RUN="${DRY_RUN:-0}"

COMPONENTS="CORE STUDIO MCP DOCS CI"
LABEL="needs-issue"
MARKER="<!-- dqx-contribution-check -->"
CONTRIBUTING_URL="https://github.com/${REPO}/blob/main/CONTRIBUTING.md"

QUERY='
query($owner: String!, $name: String!, $number: Int!) {
  repository(owner: $owner, name: $name) {
    pullRequest(number: $number) {
      title
      state
      headRefName
      authorAssociation
      author { login __typename }
      labels(first: 50) { nodes { name } }
      closingIssuesReferences(first: 10) {
        nodes { number state assignees(first: 10) { nodes { login } } }
      }
    }
  }
}'

pr_json=$(gh api graphql -f query="$QUERY" -F owner="${REPO%%/*}" -F name="${REPO#*/}" -F number="$PR_NUMBER" \
  --jq '.data.repository.pullRequest')

# Prints a skip reason, or nothing if the pull request should be checked.
skip_reason=$(jq -r '
  if .state != "OPEN" then "pull request is not open"
  elif .author.__typename == "Bot" then "author is a bot"
  elif (.authorAssociation | IN("OWNER", "MEMBER", "COLLABORATOR")) then "author is a maintainer (\(.authorAssociation))"
  elif (.headRefName | startswith("fork-test/")) then "fork-test branch"
  elif (.title | test("^(new )?release\\b"; "i")) then "release pull request"
  else empty end' <<<"$pr_json")

if [ -n "$skip_reason" ]; then
  echo "PR #${PR_NUMBER}: skipped (${skip_reason})"
  exit 0
fi

# One line per issue problem, as markdown bullets.
issue_problems=$(jq -r --arg repo "$REPO" '
  .author.login as $author
  | .closingIssuesReferences.nodes as $issues
  | if ($issues | length) == 0 then
      "- This pull request does not link an issue. Please find or [open](https://github.com/\($repo)/issues/new/choose) an issue, ask to be assigned to it, and add `Resolves #<issue>` to the description."
    else
      $issues[]
      | [.assignees.nodes[].login] as $assignees
      | if .state != "OPEN" then
          "- #\(.number) is closed. Please link an open issue."
        elif ($assignees | length) == 0 then
          "- #\(.number) is not assigned yet. Please comment on the issue to ask a maintainer to assign it to you."
        elif ($assignees | index($author)) == null then
          "- #\(.number) is already assigned to \($assignees | map("`\(.)`") | join(", ")). Please coordinate on the issue before continuing."
        else empty end
    end' <<<"$pr_json")

title_problem=""
title=$(jq -r '.title' <<<"$pr_json")
prefix_regex="^\[($(tr ' ' '|' <<<"$COMPONENTS"))\]:? "
if ! [[ "$title" =~ $prefix_regex ]]; then
  examples=$(for c in $COMPONENTS; do printf '`[%s]:` ' "$c"; done)
  title_problem="- Please start the title with the component it changes, e.g. \`[CORE]: Add new check function\`. Components: ${examples% }."
fi

problems=$(printf '%s\n%s' "$issue_problems" "$title_problem" | sed '/^$/d')
has_label=$(jq -r --arg label "$LABEL" '[.labels.nodes[].name] | index($label) != null' <<<"$pr_json")

run() {
  if [ "$DRY_RUN" = "1" ]; then
    echo "DRY RUN: $*"
  else
    "$@" >/dev/null
  fi
}

# sed (not head) reads all pages, so gh never gets SIGPIPE under pipefail.
existing_comment_id=$(gh api "repos/${REPO}/issues/${PR_NUMBER}/comments" --paginate \
  --jq ".[] | select(.user.type == \"Bot\" and (.body | startswith(\"${MARKER}\"))) | .id" | sed -n 1p)

if [ -n "$problems" ]; then
  body=$(printf '%s\nThanks for your contribution! Before review, please check the following (see [CONTRIBUTING.md](%s)):\n\n%s\n\nThis comment updates when you edit the pull request or push new commits.' \
    "$MARKER" "$CONTRIBUTING_URL" "$problems")
  echo "PR #${PR_NUMBER}: found problems:"
  echo "$problems"
  if [ -n "$existing_comment_id" ]; then
    run gh api -X PATCH "repos/${REPO}/issues/comments/${existing_comment_id}" -f body="$body"
  else
    run gh api -X POST "repos/${REPO}/issues/${PR_NUMBER}/comments" -f body="$body"
  fi
else
  echo "PR #${PR_NUMBER}: no problems found"
  if [ -n "$existing_comment_id" ]; then
    run gh api -X DELETE "repos/${REPO}/issues/comments/${existing_comment_id}"
  fi
fi

# Label errors (e.g. the label doesn't exist yet) only warn, so they never fail the pull request's checks.
if [ -n "$issue_problems" ] && [ "$has_label" = "false" ]; then
  run gh api -X POST "repos/${REPO}/issues/${PR_NUMBER}/labels" -f "labels[]=${LABEL}" \
    || echo "::warning::Could not add the '${LABEL}' label to PR #${PR_NUMBER}"
elif [ -z "$issue_problems" ] && [ "$has_label" = "true" ]; then
  run gh api -X DELETE "repos/${REPO}/issues/${PR_NUMBER}/labels/${LABEL}" \
    || echo "::warning::Could not remove the '${LABEL}' label from PR #${PR_NUMBER}"
fi
