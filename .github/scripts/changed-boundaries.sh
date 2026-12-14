#!/usr/bin/env bash
# Prints the CI boundaries affected by a change as a JSON array, e.g. ["studio","skills_and_demos"].
#
# Usage: changed-boundaries.sh [BASE]   paths changed in BASE...HEAD (default: origin/main);
#                                       a rename counts its old and new path
#        changed-boundaries.sh -        paths read from stdin, one per line
#        changed-boundaries.sh --all    every boundary
#
# With GITHUB_OUTPUT set, also writes "boundaries=<json>", "<boundary>=true|false" and
# "anomaly_extended=true|false" to it.
set -euo pipefail

BOUNDARIES="core studio anomaly mcp skills_and_demos"

# First match wins. "all" marks files shared by every boundary; paths matching nothing
# (LICENSE, CHANGELOG.md, AGENTS.md, ...) affect no boundary.
boundary_of() {
  case "$1" in
    pyproject.toml | uv.lock | Makefile | .build-constraints.txt | .github/* | tests/conftest.py) echo all ;;
    app/* | make.ps1) echo studio ;;
    mcp-server/* | tests/integration_mcp/*) echo mcp ;;
    # Studio loads the anomaly check functions into its check catalog, so their source runs its tests too.
    src/databricks/labs/dqx/anomaly/*) echo anomaly studio ;;
    tests/integration_anomaly/*) echo anomaly ;;
    src/* | tests/* | labs.yml | README.md | .codegen.json | .coveragerc | .python-version | docs/dqx/sync_versions.py) echo core ;;
    demos/* | skills/* | .claude-plugin/*) echo skills_and_demos ;;
  esac
}

# AnomalyDetection-Extended (the anomaly edge cases) runs only for changes that can alter anomaly behaviour:
# the anomaly package and its tests, the shared modules it builds on, its dependencies and its own CI. It
# is not a boundary, so a core change does not turn it on: AnomalyDetection-Core runs for those, and
# nightly runs both suites in full.
touches_anomaly_extended() {
  case "$1" in
    src/databricks/labs/dqx/anomaly/* | src/databricks/labs/dqx/config.py | src/databricks/labs/dqx/errors.py | \
      src/databricks/labs/dqx/utils.py | tests/integration_anomaly/* | tests/anomaly_*.py | tests/conftest.py | \
      tests/constants.py | tests/session_ledger.py | pyproject.toml | uv.lock | .github/workflows/anomaly.yml | \
      .github/workflows/anomaly-suite.yml | .github/workflows/changes.yml | .github/scripts/changed-boundaries.sh)
      return 0 ;;
  esac
  return 1
}

base="${1:-origin/main}"
case "$base" in
  --all) paths="" affected="all" anomaly_extended=true ;;
  -) paths="$(cat)" affected="" anomaly_extended=false ;;
  *) paths="$(git diff --name-only --no-renames "$base...HEAD")" affected="" anomaly_extended=false ;;
esac

while IFS= read -r path; do
  if [ -n "$path" ]; then
    affected="$affected $(boundary_of "$path")"
    if touches_anomaly_extended "$path"; then
      anomaly_extended=true
    fi
  fi
done <<< "$paths"

# The other boundaries all build on the core library, so a core change runs everything.
case " $affected " in
  *" all "* | *" core "*) affected="$BOUNDARIES" ;;
esac

json=""
for boundary in $BOUNDARIES; do
  hit=false
  case " $affected " in
    *" $boundary "*) hit=true json="$json${json:+,}\"$boundary\"" ;;
  esac
  if [ -n "${GITHUB_OUTPUT:-}" ]; then
    echo "$boundary=$hit" >> "$GITHUB_OUTPUT"
  fi
done

if [ -n "${GITHUB_OUTPUT:-}" ]; then
  echo "boundaries=[$json]" >> "$GITHUB_OUTPUT"
  echo "anomaly_extended=$anomaly_extended" >> "$GITHUB_OUTPUT"
fi
echo "[$json]"
