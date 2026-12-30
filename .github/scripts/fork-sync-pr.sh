#!/usr/bin/env bash
#
# Sync a fork PR to a branch in databrickslabs/dqx and open a test PR.
# Acceptance, anomaly, and performance workflows are skipped for PRs from forks.
# This script pushes the fork's code to a branch in the main repo so those
# tests can run on the new PR.
#
# The mirror branch runs the PR's own code and workflow files with the repository's CI secrets, so the script
# mirrors only the exact commit a maintainer reviewed, never whatever the fork's branch points to at sync time.
#
# Usage:
#   .github/scripts/fork-sync-pr.sh <PR_NUMBER> <APPROVED_SHA>
#
#   APPROVED_SHA is the full 40-character commit SHA of the PR head that was reviewed. The script stops, without
#   pushing, if the PR head is a different commit, and shows what changed since the reviewed commit.
#
# Prerequisites:
#   - gh CLI installed and authenticated (gh auth login)
#   - Run from a clone of databrickslabs/dqx (or your fork with upstream configured)
#
# First run: Creates fork-test/pr-<N> branch and opens a test PR.
# Subsequent runs: Syncs the approved commit to the same branch (force push).
#
set -e

UPSTREAM_REPO="databrickslabs/dqx"
BASE_BRANCH="main"

if [ -z "$1" ] || [ -z "$2" ]; then
  echo "Usage: $0 <PR_NUMBER> <APPROVED_SHA>"
  echo ""
  echo "Example: $0 123 0123456789abcdef0123456789abcdef01234567"
  echo ""
  echo "Syncs the reviewed commit of fork PR #123 to branch fork-test/pr-123 in $UPSTREAM_REPO,"
  echo "creating a test PR so acceptance/anomaly/perf tests can run."
  echo "APPROVED_SHA is the full 40-character SHA of the PR head you reviewed."
  exit 1
fi

PR_NUMBER="$1"
APPROVED_SHA=$(printf '%s' "$2" | tr 'A-F' 'a-f')
SYNC_BRANCH="fork-test/pr-${PR_NUMBER}"

if ! [[ "$PR_NUMBER" =~ ^[0-9]+$ ]]; then
  echo "Error: PR number must be numeric, got '$1'."
  exit 1
fi

# A full SHA, not a prefix or a ref: an abbreviation can match more than one commit, and a ref moves.
if ! [[ "$APPROVED_SHA" =~ ^[0-9a-f]{40}$ ]]; then
  echo "Error: APPROVED_SHA must be a full 40-character commit SHA, got '$2'."
  exit 1
fi

# Verify we're in a git repo
if ! git rev-parse --git-dir >/dev/null 2>&1; then
  echo "Error: Not in a git repository. Run from a clone of $UPSTREAM_REPO or your fork."
  exit 1
fi

# Capture the initial branch so we can restore it on exit (success or failure).
# `--show-current` is empty in detached-HEAD state; fall back to the commit SHA in that case.
ORIGINAL_REF=$(git branch --show-current)
if [ -z "$ORIGINAL_REF" ]; then
  ORIGINAL_REF=$(git rev-parse HEAD)
fi
trap 'git checkout --quiet "$ORIGINAL_REF" 2>/dev/null || true' EXIT

# Verify gh is installed
if ! command -v gh >/dev/null 2>&1; then
  echo "Error: gh CLI is required. Install from https://cli.github.com/"
  exit 1
fi

# Ensure upstream remote points to main repo
if ! git remote get-url upstream >/dev/null 2>&1; then
  echo "Adding upstream remote: $UPSTREAM_REPO"
  git remote add upstream "https://github.com/${UPSTREAM_REPO}.git"
fi

UPSTREAM_URL=$(git remote get-url upstream)
if [[ "$UPSTREAM_URL" != *"${UPSTREAM_REPO}"* ]]; then
  echo "Error: upstream remote does not point to $UPSTREAM_REPO"
  echo "  current: $UPSTREAM_URL"
  exit 1
fi

# Fetch the PR head (the PR lives in the upstream repo) and compare it with the commit that was reviewed.
# The comparison uses the commit that was actually fetched, not a separate API lookup, so a push to the fork
# between the two cannot slip through.
echo "Fetching PR #${PR_NUMBER} from fork..."
git fetch --quiet upstream "pull/${PR_NUMBER}/head"
CURRENT_SHA=$(git rev-parse FETCH_HEAD)

if [ "$CURRENT_SHA" != "$APPROVED_SHA" ]; then
  echo "Error: PR #${PR_NUMBER} head is ${CURRENT_SHA}, not the approved ${APPROVED_SHA}."
  echo "Nothing was pushed. Review the new commits, then rerun with the new SHA."
  if git cat-file -e "${APPROVED_SHA}^{commit}" 2>/dev/null; then
    echo ""
    echo "Changes since the approved commit:"
    git --no-pager diff --stat "${APPROVED_SHA}" "${CURRENT_SHA}" || true
  else
    echo "The approved commit is no longer reachable from the PR (the branch was force-pushed or rewritten)."
  fi
  exit 1
fi

# Push exactly the approved commit to upstream (force to overwrite the previous sync). Pushing the SHA directly
# also leaves the local working tree and current branch untouched.
echo "Pushing ${APPROVED_SHA} to upstream/${SYNC_BRANCH}..."
git push --force upstream "${APPROVED_SHA}:refs/heads/${SYNC_BRANCH}"

# Create test PR if it does not exist
EXISTING=$(gh pr list --repo "$UPSTREAM_REPO" --head "$SYNC_BRANCH" --state open --json number -q '.[0].number' 2>/dev/null || true)
if [ -z "$EXISTING" ]; then
  PR_URL=$(gh pr view "$PR_NUMBER" --repo "$UPSTREAM_REPO" --json url -q '.url')
  PR_TITLE=$(gh pr view "$PR_NUMBER" --repo "$UPSTREAM_REPO" --json title -q '.title')
  TEST_PR_TITLE="Fork test: PR #${PR_NUMBER} - ${PR_TITLE}"
  echo "Creating test PR..."
  gh pr create --repo "$UPSTREAM_REPO" \
    --base "$BASE_BRANCH" \
    --head "$SYNC_BRANCH" \
    --title "$TEST_PR_TITLE" \
    --label "do-not-merge" \
    --label "fork-test" \
    --body "Automated sync from fork PR for CI testing.

Original PR: ${PR_URL}

All tests, including unit and integration tests run on this PR (they are skipped for fork PRs)."
  echo "Test PR created."
else
  echo "Test PR already exists: #${EXISTING}"
  echo "Branch ${SYNC_BRANCH} has been updated to the approved commit ${APPROVED_SHA} of fork PR #${PR_NUMBER}."
fi
