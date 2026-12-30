# Set ``make help`` as the default so a bare ``make`` is safe and shows
# usage instead of running the destructive ``all`` pipeline (which deletes
# .venv and re-runs the full test suite). Override with explicit targets.
.DEFAULT_GOAL := help

# Prevent uv from modifying the lock file. UV_FROZEN skips resolution entirely,
# which is required because the lock file uses public PyPI URLs while the actual
# index may be an internal proxy. Use `make lock-dependencies` to update the lock file.
export UV_FROZEN := 1
# Ensure that hatchling is pinned when builds are needed.
export UV_BUILD_CONSTRAINT := .build-constraints.txt

UV_RUN := uv run --exact --all-extras
# xdist worker count. Recursively expanded so a target can override it (see ``test``).
# Workspace-backed suites (integration/e2e) keep the fixed high count: they are bound by
# control-plane latency rather than CPU, so oversubscribing the runner is what keeps them fast.
TEST_WORKERS ?= 10
UV_TEST = $(UV_RUN) pytest -n $(TEST_WORKERS) --timeout 60 --durations 20

# ``make help`` parses ``##`` annotations next to each target and ``##@``
# section headers so the listing stays in sync with the Makefile
# automatically. Adding a new target without a ``## …`` description
# silently omits it from the help output — that's intentional, it's a
# nudge to write one before contributing the target.
help: ## Show this help with one-line descriptions for each target
	@awk 'BEGIN {FS = ":[^#]*## "} /^##@/ { printf "\n\033[1m%s\033[0m\n", substr($$0, 5); next } /^[a-zA-Z_][a-zA-Z0-9_-]*:[^#]*## / { printf "  \033[36m%-26s\033[0m %s\n", $$1, $$2 }' $(MAKEFILE_LIST)

##@ Default pipeline

all: clean lint fmt test coverage ## Run clean → lint → fmt → test → coverage

##@ Cleanup

clean: docs-clean ## Remove .venv, caches, coverage data, and docs build artifacts
	rm -fr .venv clean htmlcov .mypy_cache .pytest_cache .ruff_cache .coverage coverage.xml ./mlruns
	find . -name '__pycache__' -print0 | xargs -0 rm -fr

##@ Setup

dev: ## Install Python deps via uv sync (creates .venv with all extras)
	uv sync --all-extras

##@ Format & lint

lint: ## Check Python without modifying (black --check, ruff, mypy, pylint)
	$(UV_RUN) black --check .
	$(UV_RUN) ruff check .
	$(UV_RUN) mypy .
	$(UV_RUN) pylint --output-format=colorized -j 0 src tests

fmt: ## Format and auto-fix Python (black, ruff --fix, mypy, pylint, version sync of docs URLs + DQX pins)
	$(UV_RUN) black .
	$(UV_RUN) ruff check . --fix
	$(UV_RUN) mypy .
	$(UV_RUN) pylint --output-format=colorized -j 0 src tests
	$(UV_RUN) python docs/dqx/sync_versions.py

##@ Tests (DQX library)

# One worker per core. The unit suite is CPU-bound, so a fixed ``-n 10`` oversubscribes the
# CI runners and only widens the surface xdist has to tear down at session end. Override with
# ``make test TEST_WORKERS=10`` to restore the old count.
test: TEST_WORKERS := auto
test: ## Run unit tests (writes coverage-unit.xml)
	$(UV_TEST) --cov --cov-report=xml:coverage-unit.xml tests/unit/

checks-schema: ## Regenerate schemas/checks.schema.json from the check functions
	$(UV_RUN) python -m databricks.labs.dqx.checks_schema schemas/checks.schema.json

integration: ## Run integration tests (long timeout, requires Databricks workspace auth)
	$(UV_TEST) --timeout 1200 --cov --cov-report=xml tests/integration/

e2e: ## Run end-to-end tests (long timeout, requires Databricks workspace auth)
	$(UV_TEST) --timeout 1200 --cov --cov-report=xml tests/e2e/

perf: ## Run performance benchmarks (long timeout)
	$(UV_TEST) --timeout 600 --cov --cov-report=xml tests/perf/

anomaly: ## Run anomaly integration tests (no test retries; override TEST_WORKERS as needed)
	$(UV_TEST) tests/integration_anomaly/ -v --timeout 1200

anomaly-core: ## Run AnomalyDetection-Core, the anomaly tests every library pull request runs
	DQX_ANOMALY_SUITE=core $(UV_TEST) tests/integration_anomaly/ -v --timeout 1200

anomaly-extended: ## Run AnomalyDetection-Extended, the anomaly edge cases (set DQX_ANOMALY_SHARD=k/n for a shard)
	DQX_ANOMALY_SUITE=extended $(UV_TEST) tests/integration_anomaly/ -v --timeout 1200

# The integration test's deploy (ci_deploy.sh -> bundle deploy) builds the runner wheel with
# `uv build ./runner` from inside mcp-server/, so the global *relative* UV_BUILD_CONSTRAINT
# (.build-constraints.txt) would resolve against the wrong directory and fail with
# "File not found: .build-constraints.txt". Pin it to the absolute repo-root path (same fix as
# mcp-deploy). CI doesn't hit this — it runs via the acceptance harness, not make.
mcp-integration: export UV_BUILD_CONSTRAINT := $(CURDIR)/.build-constraints.txt
# Timeout raised from 1800s: a passing run measured 1773s, i.e. 98.5% of the old budget, so any
# workspace slowness turned a green suite red. The test deploys an app, a runner job and volumes, then
# drives ~33 job-backed tool calls, so its duration tracks control-plane latency rather than anything
# under this repo's control.
mcp-integration: ## Run MCP server integration tests (deploys an isolated app; requires workspace auth + Databricks CLI)
	$(UV_RUN) pytest tests/integration_mcp/ -v --timeout 2700 --durations 10

test-skills: ## Validate the agent skills manifest (skills/.claude-plugin/plugin.json)
	$(UV_RUN) pytest tests/unit/test_skills_manifest.py

# The local tests behind each CI boundary of .github/scripts/changed-boundaries.sh.
BOUNDARY_TESTS_core := test
BOUNDARY_TESTS_studio := app-test app-test-ui
BOUNDARY_TESTS_anomaly := anomaly
BOUNDARY_TESTS_mcp := mcp-test
BOUNDARY_TESTS_skills_and_demos := test-skills

test-boundary: ## Run one CI boundary's tests (BOUNDARY=core|studio|anomaly|mcp|skills_and_demos; anomaly needs workspace auth)
	@test -n "$(BOUNDARY_TESTS_$(BOUNDARY))" || (echo "Usage: make test-boundary BOUNDARY=core|studio|anomaly|mcp|skills_and_demos"; exit 1)
	$(MAKE) $(BOUNDARY_TESTS_$(BOUNDARY))

coverage: ## Run all tests (excl. e2e/perf) and open HTML coverage report
	$(UV_TEST) --ignore=tests/e2e --ignore=tests/perf --cov --cov-report=html tests/
	open htmlcov/index.html

combine-coverage: ## Merge existing and process coverage into XML
	$(UV_RUN) python -m tests.coverage_support

check-session-ledger: ## Fail when a CI test session left collected tests unfinished (LEDGER_FLAGS=--warn-only to report only)
	$(UV_RUN) python -m tests.session_ledger "$(DQX_TEST_LEDGER_DIR)" $(LEDGER_FLAGS)

##@ Documentation

docs-install: ## Install docs site dependencies (yarn --frozen-lockfile)
	yarn --cwd docs/dqx install --frozen-lockfile

docs-build: ## Build the documentation site (pydoc-markdown + docusaurus build)
	$(UV_RUN) --group docs pydoc-markdown
	$(UV_RUN) python docs/dqx/check_generated_api.py
	yarn --cwd docs/dqx test
	yarn --cwd docs/dqx build

docs-serve-dev: ## Run docusaurus dev server with hot reload
	$(UV_RUN) --group docs pydoc-markdown
	yarn --cwd docs/dqx start

docs-serve: docs-build ## Build and serve the docs site (production preview)
	$(UV_RUN) --group docs pydoc-markdown
	yarn --cwd docs/dqx serve

docs-clean: ## Remove docs build, .docusaurus, and generated API reference
	rm -rf docs/dqx/build docs/dqx/.docusaurus docs/dqx/.cache
	find docs/dqx/docs/reference/api -mindepth 1 -not -name 'index.mdx' -exec rm -rf {} +

##@ App development (DQX Studio)

app-install: ## Install app frontend dependencies (yarn --frozen-lockfile)
	yarn --cwd app install --frozen-lockfile

app-build: ## Build app: openapi → orval → vite (CI parity)
	cd app && $(UV_RUN) python scripts/build_app.py

app-build-marketplace: app-build ## Build the Databricks Marketplace source folder
	cd app && $(UV_RUN) python scripts/build_marketplace.py

app-check-marketplace: ## Validate Marketplace generation and signed-release tooling
	@$(MAKE) app-build
	cd app && $(UV_RUN) --group test pytest tests/test_build_marketplace.py tests/test_release_marketplace.py -v
	@tracked="$$(git ls-files 'app/marketplace/**')"; \
	deleted="$$(git diff --name-only --diff-filter=D -- 'app/marketplace/**')"; \
	test -z "$$tracked" || test "$$tracked" = "$$deleted" || \
	  (echo "Generated Marketplace artifacts must not be tracked on main."; exit 1)

app-release-marketplace: ## Create and verify a local signed Marketplace release branch and tag (TAG=studio-vX.Y.Z)
	@test -n "$(TAG)" || (echo "Usage: make app-release-marketplace TAG=studio-vX.Y.Z"; exit 1)
	app/scripts/release_marketplace.sh $(TAG)

app-integration: ## Run opt-in Studio setup integration tests (requires PROFILE=<databricks-profile>)
	@test -n "$(PROFILE)" || (echo "Usage: make app-integration PROFILE=<databricks-profile>"; exit 1)
	cd app && DATABRICKS_CONFIG_PROFILE=$(PROFILE) uv run --exact --group test --with "databricks-labs-pytester~=0.7.4" pytest tests/integration/ --ignore=tests/integration/backend --studio-integration -v

app-integration-env: ## Prepare app/.venv for the backend integration suite run by the acceptance action
	cd app && uv sync --group test
	cd app && uv pip install "databricks-labs-pytester~=0.7.4" "pytest-xdist~=3.5.0"

# Browser tests against a running Studio deployment — a manual pre-release step
# (see app/DEVELOPMENT.md). The target must be a real DQX Studio instance;
# there is no mocked backend. A fresh deployment is fine: the setup project runs
# first and completes the setup wizard, and every other project depends on it.
# The app URL is looked up from PROFILE + APP (default dqx-studio); BASE_URL
# overrides it, e.g. BASE_URL=http://localhost:9001 for app-start-dev.
# SUITE=setup runs only setup; SUITE=smoke runs setup and the read-only checks;
# the default also runs the journeys, which create and delete real objects.
# Extra Playwright flags go through ARGS, e.g. ARGS="--headed".
app-e2e: ## Run Playwright e2e tests against a deployed app (PROFILE=<p> [APP=<name>] [SUITE=setup|smoke] [ARGS=...])
	@test -n "$(PROFILE)$(BASE_URL)" || (echo "Usage: make app-e2e PROFILE=<databricks-profile> [APP=<app-name>] [SUITE=setup|smoke]"; exit 1)
	cd app && node_modules/.bin/playwright install chromium
	cd app && DQX_E2E_PROFILE=$(PROFILE) DQX_E2E_APP=$(APP) DQX_E2E_BASE_URL=$(BASE_URL) \
	  node_modules/.bin/playwright test -c e2e/playwright.config.ts $(if $(SUITE),--project=$(SUITE)) $(ARGS)

# Start the local dev loop (foreground). ``scripts/dev.py`` spawns
# uvicorn (FastAPI, port 9002) and vite (port 9001) and wires vite's
# built-in proxy so the documented http://localhost:9001 URL works
# end-to-end. Ctrl+C cleanly terminates both children.
#
# We depend on ``app-build`` to ensure ``_metadata.py``, the typed
# UI client (``api.ts``), and the UI bundle exist before the dev
# servers come up — otherwise vite would fail to import them.
app-start-dev: app-build ## Start uvicorn + vite locally on http://localhost:9001 (foreground)
	cd app && $(UV_RUN) python $(CURDIR)/app/scripts/dev.py

# Stop any dev servers started in another shell. The pkill scopes are
# narrow enough that they only match THIS project's processes.
app-stop-dev: ## Stop dev servers started by app-start-dev (any shell)
	-pkill -9 -f "$(CURDIR)/app/scripts/dev.py"
	-pkill -f "$(CURDIR)/app/node_modules/.bin/vite"
	-pkill -f "uvicorn databricks_labs_dqx_app.backend.app:app"

# Regenerate ``src/databricks_labs_dqx_app/ui/lib/api.ts`` from the
# current FastAPI app's OpenAPI schema. Run this after editing pydantic
# models or adding new routes so the typed React Query client picks up
# the changes without a full ``make app-build``. ``uvicorn --reload``
# inside ``app-start-dev`` already handles backend hot reload; this
# target closes the loop for the UI's typed-client layer.
app-regen-api: ## Regenerate UI typed client (api.ts) from current OpenAPI schema
	cd app && $(UV_RUN) python -c "import json; \
from databricks_labs_dqx_app.backend.app import app; \
open('.build/openapi.json', 'w').write(json.dumps(app.openapi(), indent=2))"
	cd app && ./node_modules/.bin/orval

# Type-check both languages of the app — TypeScript front-end and
# Python backend — by invoking ``tsc -b`` and ``basedpyright`` directly,
# so a future Vite / basedpyright upgrade doesn't require coordinating
# with any wrapper tool. The TypeScript pass uses incremental mode
# (``-b``) so subsequent runs only re-check changed files; the Python
# pass runs basedpyright at ``error`` level only (per the existing
# pyproject configuration excluding tests, see [tool.basedpyright]).
app-check: ## Type-check app: tsc -b (TypeScript) + basedpyright (Python) + bun UI unit tests
	@echo "🔍 Checking TypeScript..."
	cd app && bun run tsc -b --incremental
	cd app && bun run tsc -p e2e
	@echo "🔍 Checking Python..."
	# basedpyright lives in the app ``dev`` dependency group — do not use
	# root ``UV_RUN`` (``--all-extras``) here; the app has no extras and that
	# sync would strip the dev tools from app/.venv.
	cd app && uv run --exact --group dev basedpyright --level error
	@$(MAKE) app-test-ui

# Front-end unit tests (bun's built-in test runner — runs *.test.ts natively,
# no extra config). Kept fast + dependency-free so it can run inside app-check.
app-test-ui: ## Run app UI unit tests (bun test)
	@echo "🧪 Testing UI (bun test)..."
	cd app && bun test src/databricks_labs_dqx_app/ui

# Run the app's backend unit-test suite (pytest, no Databricks dependencies).
# Usage:  make app-test            # run everything
#         make app-test K=expr     # forward -k filter to pytest
#         make app-test COV=1      # also produce coverage XML report
#
# The sync line cd's once and groups the fallback in a subshell. Without
# the parentheses, ``A && B || cd app && C`` parses left-to-right as
# ``((A && B) || cd app) && C`` (POSIX: && and || share precedence, left-
# associative), so a failure in B re-runs ``cd app`` from inside ``dqx/app``,
# fails, and aborts. The parens isolate the OR fallback to just the sync
# step. ``--extra all`` is best-effort: it currently doesn't exist on this
# pyproject, so the fallback always wins; the structure is preserved so
# adding an ``all`` extra later "just works".
app-test: ## Run app backend pytest suite (K=<expr> filter, COV=1 for coverage)
	cd app && (uv sync --group test --extra all 2>/dev/null || uv sync --group test)
	cd app && $(UV_RUN) --group test pytest tests/ --ignore=tests/ai_eval --ignore=tests/integration \
	  $(if $(K),-k "$(K)") \
	  $(if $(COV),--cov=src/databricks_labs_dqx_app --cov-report=term-missing --cov-report=xml:coverage-app.xml)

# Measures the QUALITY of the Studio's AI output against real serving endpoints:
# scores the rule suggester's suggestions against a labelled golden set and reports
# precision / recall / precision@k.
#
# Deliberately not called an integration suite. It touches no Unity Catalog, no
# Spark, no Lakebase and no deployed app — every data source is still a double, and
# what it needs is serving endpoints, not a workspace. What it produces is a
# measurement against a statistical baseline rather than a wiring check, which is a
# different kind of test and deserves a different name. ``tests/integration`` stays
# free for a genuine Studio integration suite.
#
# Excluded from ``app-test`` (see the --ignore above; the app's pytest config sets
# testpaths=["tests"]) because it costs tokens, and gated again on DQX_EVAL_LIVE=1.
#
# The deterministic half of the same eval (tests/test_rule_suggester_eval.py) runs in
# ``app-test`` and in CI, and is where the pass/fail logic lives. This target gates on
# recall against a per-endpoint baseline and reports precision, which is too noisy to
# gate on.
#
# Override the endpoints with DQX_EVAL_EMBEDDING_ENDPOINT / DQX_EVAL_JUDGE_ENDPOINT;
# they default to the ones a fresh Studio deploy uses. Report path: DQX_EVAL_REPORT.
app-ai-eval: ## Measure Studio AI suggestion quality against live endpoints (costs tokens)
	cd app && (uv sync --group test --extra all 2>/dev/null || uv sync --group test)
	cd app && DQX_EVAL_LIVE=1 $(UV_RUN) --group test pytest tests/ai_eval/ -v -s --durations 10

# Run the MCP server's unit-test suite (pytest, no Databricks/Spark dependencies).
# Usage:  make mcp-test           # run everything
#         make mcp-test K=expr    # forward -k filter to pytest
#
# pytest is not declared in mcp-server's pyproject/uv.lock — the suite only
# needs anyio, which ships transitively. With UV_FROZEN=1 we can't add pytest
# to the lock from here, so inject it ephemerally with ``uv run --with pytest``
# over the synced runtime env (anyio's pytest plugin handles the async tests).
mcp-test: ## Run MCP server pytest suite (K=<expr> filter)
	cd mcp-server && uv run --with pytest pytest tests/ \
	  $(if $(K),-k "$(K)")

# Static type-check the MCP server (parity with app-check). basedpyright is not in mcp-server's
# pyproject/uv.lock (like pytest), so inject it ephemerally with ``uv run --with basedpyright`` over
# the synced runtime env. Scoped to ``server`` (the app package): the runner sub-project's
# pyspark/dqx deps aren't in this env — it type-checks separately as its own wheel. ``standard`` mode
# + ``--level error`` config lives in mcp-server/pyproject.toml [tool.basedpyright].
mcp-check: ## Type-check the MCP server with basedpyright (standard mode, errors only)
	cd mcp-server && uv run --with basedpyright basedpyright --level error server

# The lean server environment has no Spark/DQX imports. Use the root test environment
# for the runner tests; they inject mocks and never start Spark or call a workspace. The tests
# skip when runner imports are unavailable, so import them first: a broken dependency fails here.
mcp-runner-test: ## Test runner reference handling and cleanup without a live Spark session
	PYTHONPATH=mcp-server/runner/src $(UV_RUN) python -c "import dqx_mcp_runner.runner, databricks.labs.dqx.engine, pyspark.sql"
	$(UV_RUN) pytest -c mcp-server/pyproject.toml mcp-server/tests/test_runner_reference_views.py -q

# One-command MCP server deploy (parity with app-deploy). Ensures the runner-wheel volume
# exists, deploys the bundle (app + runner job + setup job), runs the one-time setup job (UC
# grants + temp-schema ownership), then deploys & starts the app via ``bundle run``. The catalog
# is passed as CATALOG below and injected into the app as the DQX_CATALOG config value (no secret).
#
# Usage: make mcp-deploy PROFILE=my-profile CATALOG=main
# CATALOG is REQUIRED: workspace.artifact_path is the UC volume /Volumes/<CATALOG>/dqx_mcp_tmp/dqx_artifacts
# that hosts the runner wheels; it is resolved at deploy time and must pre-exist. It is also the
# catalog the app + runner use for temp views and per-user output schemas.
# TARGET defaults to the bundle's default target (dev); override with TARGET=<t>.
# The bundle artifact build runs `uv build ./runner` from inside mcp-server/, so the global
# relative UV_BUILD_CONSTRAINT (.build-constraints.txt) would resolve against the wrong
# directory. Pin it to the absolute repo-root path so the wheel build finds it.
# The catalog is not bundle-managed, so catalog-level grants cannot be declared natively. Apply
# them once per catalog with this target (idempotent). USERS_GROUP defaults to 'account users'.
mcp-grant-prereqs: ## Apply the one-time catalog grants the bundle cannot. Requires PROFILE + CATALOG
	@test -n "$(PROFILE)" || (echo "Usage: make mcp-grant-prereqs PROFILE=<databricks-profile> CATALOG=<catalog> [RUNNER_SP=<app-id>] [APP_SP=<app-id>] [USERS_GROUP=<group>]"; exit 1)
	@test -n "$(CATALOG)" || (echo "Usage: make mcp-grant-prereqs PROFILE=<databricks-profile> CATALOG=<catalog> [RUNNER_SP=<app-id>] [APP_SP=<app-id>] [USERS_GROUP=<group>]"; exit 1)
	cd mcp-server && DATABRICKS_PROFILE=$(PROFILE) DQX_MCP_CATALOG=$(CATALOG) \
	  DQX_MCP_USERS_GROUP="$(USERS_GROUP)" DQX_MCP_RUNNER_SP="$(RUNNER_SP)" DQX_MCP_APP_SP="$(APP_SP)" \
	  ./scripts/grant_catalog_prereqs.sh

# ONE command for the whole install. Everything the bundle owns (schema, both volumes, runner job,
# app) is created with native UC grants by `bundle deploy`. The only grants it cannot declare are on
# the *catalog*, which it does not own — so this target applies them itself, in the order that makes
# a single pass sufficient:
#
#   1. bundle deploy      — creates the app, so its service principal now exists
#   2. grant prereqs      — USE CATALOG for users + runner SP + the app SP (resolved from the app)
#   3. bundle run         — starts the app, which publishes the runner wheel to the volume
#
# Granting BEFORE the app starts is what avoids a "grant, then restart" second pass: the app's first
# startup already has the access it needs to publish the wheel. This mirrors scripts/ci_deploy.sh.
# RUNNER_SP is the single source of truth for the runner service principal: it is BOTH granted on
# the catalog and passed to the bundle as runner_service_principal_id. Passing it twice used to be
# required, and passing it only via BUNDLE_VARS deployed a working bundle whose runner SP had no
# catalog grants — surfacing much later as a CREATE_SCHEMA denial on the first save_checks. The
# `findstring` guard keeps an explicit --var in BUNDLE_VARS working: the CLI rejects a variable
# assigned twice ("variable has already been assigned value"), so it must not be added again.
mcp_runner_var = $(if $(RUNNER_SP),$(if $(findstring runner_service_principal_id,$(BUNDLE_VARS)),,--var runner_service_principal_id=$(RUNNER_SP)))
# USERS_GROUP has the same split-source problem: it feeds the catalog grants below, while the
# schema-level USE_SCHEMA/CREATE_TABLE grant comes from the bundle's users_group var. Feeding only
# one of them grants a non-default group USE CATALOG but leaves its schema access on the default, so
# a member can enter the catalog but cannot create the temp views every data tool needs. Same
# findstring guard: an explicit --var in BUNDLE_VARS must not be duplicated.
mcp_users_var = $(if $(USERS_GROUP),$(if $(findstring users_group,$(BUNDLE_VARS)),,--var users_group=$(USERS_GROUP)))
# The tmp schema for the verify hint below. Only echoed, never passed to the CLI: an override
# arrives inside BUNDLE_VARS, so parse it out rather than printing the bundle default and sending
# the user to a path that does not exist.
mcp_tmp_schema = $(if $(findstring tmp_schema_name=,$(BUNDLE_VARS)),$(firstword $(subst tmp_schema_name=,,$(filter tmp_schema_name=%,$(BUNDLE_VARS)))),dqx_mcp_tmp)
mcp_bundle_flags = -p $(PROFILE) $(if $(TARGET),-t $(TARGET)) --var catalog_name=$(CATALOG) $(mcp_runner_var) $(mcp_users_var) $(BUNDLE_VARS)

mcp-deploy: export UV_BUILD_CONSTRAINT := $(CURDIR)/.build-constraints.txt
mcp-deploy: ## Deploy the MCP server end to end: bundle, catalog grants, then start the app
	@test -n "$(PROFILE)" || (echo "Usage: make mcp-deploy PROFILE=<databricks-profile> CATALOG=<catalog> RUNNER_SP=<runner-sp-application-id> [TARGET=<bundle-target>] [BUNDLE_VARS=...]"; exit 1)
	@test -n "$(CATALOG)" || (echo "Usage: make mcp-deploy PROFILE=<databricks-profile> CATALOG=<catalog> RUNNER_SP=<runner-sp-application-id> [TARGET=<bundle-target>] [BUNDLE_VARS=...]"; exit 1)
	@test -n "$(RUNNER_SP)$(findstring runner_service_principal_id,$(BUNDLE_VARS))" || (echo "RUNNER_SP is required: the runner job needs a dedicated service principal to run as, and it must be granted USE CATALOG + CREATE_SCHEMA on $(CATALOG). See the 'Create the runner service principal' section of the MCP install docs."; exit 1)
	@test -n "$(RUNNER_SP)" || echo "WARNING: the runner SP was supplied via BUNDLE_VARS, not RUNNER_SP, so it will NOT be granted USE CATALOG + CREATE_SCHEMA on $(CATALOG). Pass RUNNER_SP=<application-id> instead, or run 'make mcp-grant-prereqs' afterwards, otherwise save_checks fails with a CREATE_SCHEMA denial."
	cd mcp-server && databricks bundle deploy $(mcp_bundle_flags)
	cd mcp-server && DATABRICKS_PROFILE=$(PROFILE) DQX_MCP_CATALOG=$(CATALOG) \
	  DQX_MCP_USERS_GROUP="$(USERS_GROUP)" DQX_MCP_RUNNER_SP="$(RUNNER_SP)" \
	  DQX_MCP_APP_NAME="$(if $(NAME_PREFIX),$(NAME_PREFIX),mcp-dqx)" \
	  ./scripts/grant_catalog_prereqs.sh
	cd mcp-server && databricks bundle run mcp-dqx $(mcp_bundle_flags)
	@echo ""
	@echo "Deployed. The app publishes the runner wheel at startup; verify with:"
	@echo "  databricks fs ls dbfs:/Volumes/$(CATALOG)/$(mcp_tmp_schema)/dqx_artifacts -p $(PROFILE)"

# One command: the schema and both volumes are bundle resources now, so destroy removes them too
# (it previously left the schema behind and needed a separate `volumes delete`). Per-user
# dqx_mcp_<user> output schemas are NOT bundle-managed and survive.
# runner_service_principal_id isn't needed to destroy, so its placeholder default is fine.
mcp-destroy: ## Tear down the MCP server (app, job, schema, volumes). Requires PROFILE + CATALOG
	@test -n "$(PROFILE)" || (echo "Usage: make mcp-destroy PROFILE=<databricks-profile> CATALOG=<catalog> [TARGET=<bundle-target>]"; exit 1)
	@test -n "$(CATALOG)" || (echo "Usage: make mcp-destroy PROFILE=<databricks-profile> CATALOG=<catalog> [TARGET=<bundle-target>]"; exit 1)
	cd mcp-server && databricks bundle destroy -p $(PROFILE) $(if $(TARGET),-t $(TARGET)) --auto-approve --var catalog_name=$(CATALOG) $(BUNDLE_VARS)
	@echo ""
	@echo "Destroyed the MCP app, the runner job, AND the bundle-managed $(CATALOG).$(mcp_tmp_schema) schema"
	@echo "with its mcp_results + dqx_artifacts volumes — these are bundle resources now, so destroy"
	@echo "removes them (it previously left the schema in place). Any $(CATALOG).dqx_mcp_<user> output"
	@echo "schemas are not bundle-managed and survive; drop them manually for a full wipe."

##@ App deploy (require PROFILE=<databricks-profile>; most also need TARGET=<bundle-target>)

# Minimum Databricks CLI version required to deploy. v1.17.0 is the newest release
# Studio's bundle is tested on, and it includes the direct-engine Lakebase fixes the
# bundle relies on (v1.15.0 stopped silently ignoring edits to duration fields such
# as the Lakebase project's default endpoint suspend_timeout_duration). The one-time legacy-role
# unbind overlay also needs the postgres_roles resource type (v1.4.0+). Older CLIs
# fail deep inside the deploy, so fail fast here with an actionable message.
DATABRICKS_MIN_VERSION := 1.17.0

# Preflight: assert the CLI exists and is new enough. Used as a prerequisite
# of app-deploy / app-bind so the version gate runs before any build or
# network call. The sort -V trick: the smallest of {MIN, installed} equals
# MIN exactly when installed >= MIN (handles 1.10 > 1.4 unlike a string sort).
app-check-cli: ## Verify the Databricks CLI meets the minimum version for deploy
	@command -v databricks >/dev/null 2>&1 || \
	  { echo "ERROR: 'databricks' CLI not found on PATH. Install: https://docs.databricks.com/dev-tools/cli/install.html"; exit 1; }
	@ver=$$(databricks --version 2>/dev/null | grep -oE '[0-9]+\.[0-9]+\.[0-9]+' | head -1); \
	  if [ -z "$$ver" ]; then \
	    echo "ERROR: could not parse a version from 'databricks --version'."; exit 1; \
	  fi; \
	  if [ "$$(printf '%s\n%s\n' "$(DATABRICKS_MIN_VERSION)" "$$ver" | sort -V | head -1)" != "$(DATABRICKS_MIN_VERSION)" ]; then \
	    echo "ERROR: Databricks CLI v$$ver is too old; v$(DATABRICKS_MIN_VERSION)+ is required to deploy DQX Studio."; \
	    echo "       Older CLIs silently ignore edits to Lakebase duration settings, such as the"; \
	    echo "       project's default endpoint suspend timeout (suspend_timeout_duration)."; \
	    echo "       Upgrade:  brew upgrade databricks   (or https://docs.databricks.com/dev-tools/cli/install.html)"; \
	    exit 1; \
	  fi; \
	  echo "✓ Databricks CLI v$$ver (>= $(DATABRICKS_MIN_VERSION))"

# Full deploy: build, bundle deploy, and start the app. ``bundle deploy``
# creates the SQL warehouse, schemas, volume, Lakebase project + endpoint (bound
# to the app), and applies all Unity Catalog grants natively — there
# is no post-deploy grant script and no one-time bind step.
#
# ONE-TIME prerequisite per catalog (the bundle does not manage the pre-existing
# catalog, so it cannot grant catalog-level access): grant USE CATALOG on the
# chosen catalog to the app SP (plus CREATE SCHEMA), the task-runner SP, and the
# configured UC audience principal (the studio_user_group, or ``account users`` in
# broad mode). See app/DEPLOYMENT.md.
#
# Usage: make app-deploy PROFILE=my-profile TARGET=dev
#        make app-deploy PROFILE=my-profile TARGET=dev \
#                        BUNDLE_VARS='--var=catalog_name=foo'
#        make app-deploy PROFILE=my-profile TARGET=dev \
#                        STUDIO_PREFIX=dqx_studio_acme STUDIO_USER_GROUP=data-team
#        make app-deploy PROFILE=my-profile TARGET=dev STUDIO_USER_GROUP=users  # broad mode
#
# BUNDLE_VARS forwards arbitrary ``--var key=value`` arguments to ``bundle
# deploy`` and ``bundle run``. STUDIO_PREFIX sets the ``prefix`` variable (storage
# names) and STUDIO_USER_GROUP sets ``studio_user_group``; an explicit --var in
# BUNDLE_VARS always wins.
#
# FORCE=1 appends ``--force`` to ``bundle deploy``. Use it when the deploy
# aborts because a resource was modified in the workspace UI since the last
# deploy (e.g. "job ... has been modified remotely") — ``--force``overwrites
# the remote copy with the bundle's local definition. This DROPS any in-UI
# edits, so only set it once you've confirmed the local version is the one
# you want to ship.
app-deploy: app-check-cli $(if $(filter release,$(TARGET)),,app-build) ## Deploy and start app; release target uses prebuilt tag (FORCE=1 to overwrite remote edits)
	@test -n "$(PROFILE)" || (echo "Usage: make app-deploy PROFILE=<databricks-profile> TARGET=<bundle-target>"; exit 1)
	@test -n "$(TARGET)" || (echo "Usage: make app-deploy PROFILE=<databricks-profile> TARGET=<bundle-target>"; exit 1)
	@# One-time move off the bundle-managed Lakebase role (Studio <= 0.1.2). With the
	@# overlay declaring the old role, bundle summary shows an id for app_sp only when
	@# it is still in bundle state; then unbind it, which forgets the role without
	@# dropping it. Other installs skip the unbind. See app/scripts/legacy_lakebase_role.yml.
	@# The trap removes the overlay on any exit, so the deploy below never includes it.
	@# The grep matches the id shape a 0.1.2 deploy stores in state
	@# (projects/<project>/branches/<branch>/roles/sp-<uuid>); only app_sp has a roles id.
	cd app && trap 'rm -f target.legacy-lakebase-role.yml' EXIT INT TERM HUP && \
	  cp scripts/legacy_lakebase_role.yml target.legacy-lakebase-role.yml && \
	  summary="$$(databricks bundle summary -p "$(PROFILE)" -t "$(TARGET)" --force-pull -o json $(STUDIO_BUNDLE_VARS))" && \
	  if printf '%s\n' "$$summary" | grep -Eq '"id": *"projects/[^"]*/roles/'; then \
	    echo "Unbinding the Studio 0.1.2 Lakebase role from bundle state (the role itself is kept)"; \
	    databricks bundle deployment unbind app_sp -p "$(PROFILE)" -t "$(TARGET)" $(STUDIO_BUNDLE_VARS); \
	  fi
	cd app && databricks bundle deploy -p "$(PROFILE)" -t "$(TARGET)" $(if $(FORCE),--force) $(STUDIO_BUNDLE_VARS)
	cd app && databricks bundle run $(APP_NAME) -p "$(PROFILE)" -t "$(TARGET)" $(STUDIO_BUNDLE_VARS)

APP_NAME ?= dqx-studio

# Studio storage prefix / audience. STUDIO_USER_GROUP=users selects broad mode:
# workspace ACLs use `users`, UC grants use `account users`. An explicit
# studio_user_group in BUNDLE_VARS also suppresses the broad UC principal.
studio_prefix_var = $(if $(STUDIO_PREFIX),$(if $(findstring prefix=,$(BUNDLE_VARS)),,--var prefix=$(STUDIO_PREFIX)))
studio_group_var = $(if $(STUDIO_USER_GROUP),$(if $(findstring studio_user_group,$(BUNDLE_VARS)),,--var studio_user_group=$(STUDIO_USER_GROUP)))
studio_uc_var = $(if $(filter users,$(STUDIO_USER_GROUP)),$(if $(findstring studio_uc_principal,$(BUNDLE_VARS))$(findstring studio_user_group,$(BUNDLE_VARS)),,--var "studio_uc_principal=account users"))
STUDIO_BUNDLE_VARS = $(studio_prefix_var) $(studio_group_var) $(studio_uc_var) $(BUNDLE_VARS)

# The broad-mode keyword is exactly lowercase `users`; any other casing would be
# deployed as a (non-existent) dedicated group, so reject it before deploying.
studio_group_lower = $(subst U,u,$(subst S,s,$(subst E,e,$(subst R,r,$(STUDIO_USER_GROUP)))))
ifneq ($(filter app-deploy,$(MAKECMDGOALS)),)
ifneq ($(and $(filter users,$(studio_group_lower)),$(filter-out users,$(STUDIO_USER_GROUP))),)
$(error Broad mode requires lowercase STUDIO_USER_GROUP=users)
endif
endif

##@ Build & lockfiles

build: ## Build sdist + wheel (with --require-hashes against build-constraints)
	uv build --require-hashes --build-constraints=.build-constraints.txt

# Regenerate app lockfiles (uv.lock, .build-constraints.txt) and
# scrub private-proxy URLs so the committed files resolve against whatever
# registry the install environment is configured for (JFrog in CI, public in fork PRs).
lock-app-dependencies: export UV_FROZEN := 0
lock-app-dependencies: ## Regenerate app/uv.lock, app/yarn.lock, app/.build-constraints.txt
	rm -f app/bun.lock app/package-lock.json
	yarn --cwd app install
	perl -ni -e 'print unless /^  resolved /' app/yarn.lock
	cd app && uv lock --exclude-newer "7 days"
	# Normalize the lock so contributors inside Databricks (private proxy) and outside (public PyPI)
	# produce an identical file. A proxy mirrors PyPI with identical paths, so rewrite the registry
	# index and every per-package "/packages/..." download URL to the public hosts. Also drop the
	# "size" field: the private proxy never reports it, so it is the only form both can reproduce.
	perl -pi -e 's|registry = "https://[^"]*"|registry = "https://pypi.org/simple"|g; s|url = "https://[^/"]+/packages/|url = "https://files.pythonhosted.org/packages/|g; s|, size = \d+||g' app/uv.lock
	# UV_FROZEN=1 for the helper below: this target sets UV_FROZEN=0 to re-lock app/uv.lock, but the
	# `uv run` here executes from the repo root and would otherwise re-lock (and proxy-taint) the root
	# uv.lock as a side effect. Frozen keeps it read-only against the existing root env.
	UV_FROZEN=1 $(UV_RUN) --group yq tomlq -r '.["build-system"].requires[]' app/pyproject.toml | \
	  uv pip compile --generate-hashes --universal --no-header - > app/build-constraints-new.txt
	mv app/build-constraints-new.txt app/.build-constraints.txt

# Regenerate the MCP server lockfile and scrub private-proxy URLs so the
# committed file resolves against whatever registry the install environment
# is configured for (JFrog in CI, public in fork PRs). Same normalization as
# lock-dependencies: rewrite the registry index AND every per-package
# "/packages/..." download URL to the public hosts, and drop the "size" field
# (a private proxy never reports it) — a proxy mirrors PyPI with identical
# paths, so the sha256-pinned entries stay verifiable everywhere.
lock-mcp-dependencies: export UV_FROZEN := 0
lock-mcp-dependencies: ## Regenerate mcp-server/uv.lock
	cd mcp-server && uv lock --exclude-newer "7 days"
	perl -pi -e 's|registry = "https://[^"]*"|registry = "https://pypi.org/simple"|g; s|url = "https://[^/"]+/packages/|url = "https://files.pythonhosted.org/packages/|g; s|, size = \d+||g' mcp-server/uv.lock

lock-dependencies: export UV_FROZEN := 0
lock-dependencies: ## Regenerate top-level uv.lock and .build-constraints.txt
	uv lock --exclude-newer "7 days"
	# NO_COLOR is not cosmetic here: uv colours the "# via <pkg>" annotations, and those escape
	# sequences land in the committed file, which has already needed cleaning up once on this branch.
	$(UV_RUN) --group yq tomlq -r '.["build-system"].requires[]' pyproject.toml | \
	  NO_COLOR=1 uv pip compile --generate-hashes --universal --no-header - > build-constraints-new.txt
	mv build-constraints-new.txt .build-constraints.txt
	# Normalize the lock so contributors inside Databricks (private proxy) and outside (public PyPI)
	# produce an identical file. A proxy mirrors PyPI with identical paths, so rewrite the registry
	# index and every per-package "/packages/..." download URL to the public hosts. Also drop the
	# "size" field: the private proxy never reports it, so it is the only form both can reproduce.
	perl -pi -e 's|registry = "https://[^"]*"|registry = "https://pypi.org/simple"|g; s|url = "https://[^/"]+/packages/|url = "https://files.pythonhosted.org/packages/|g; s|, size = \d+||g' uv.lock

##@ Misc

# Sync fork PR to branch in main repo for CI testing (acceptance/anomaly/perf run on non-fork PRs).
# Only the reviewed commit is mirrored: the mirror branch runs the PR's code with CI secrets.
# Usage: make fork-sync PR=123 SHA=<full 40-character SHA of the reviewed PR head>
fork-sync: ## Mirror a reviewed fork PR commit to a branch in the main repo for full CI (PR=<number> SHA=<sha>)
	@test -n "$(PR)" -a -n "$(SHA)" || (echo "Usage: make fork-sync PR=<number> SHA=<full reviewed commit SHA>"; exit 1)
	./.github/scripts/fork-sync-pr.sh $(PR) $(SHA)

.DEFAULT: all
.PHONY: help all clean dev lint fmt test checks-schema integration e2e perf anomaly anomaly-core anomaly-extended test-skills test-boundary coverage combine-coverage check-session-ledger docs-build docs-serve-dev docs-install docs-serve docs-clean app-install app-build app-build-marketplace app-check-marketplace app-release-marketplace app-integration app-integration-env app-e2e app-start-dev app-stop-dev app-regen-api app-check app-test app-test-ui app-check-cli app-deploy fork-sync build lock-dependencies lock-app-dependencies
