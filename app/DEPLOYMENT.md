# Deployment (Declarative Automation Bundles and Marketplace)

Production deployment uses [Declarative Automation Bundles](https://docs.databricks.com/aws/en/dev-tools/bundles/) (DABs, formerly known as Databricks Asset Bundles) via the Databricks CLI (`databricks bundle deploy`), or the Databricks Marketplace listing. For local development, see [DEVELOPMENT.md](DEVELOPMENT.md).

> **Breaking change: fresh installs only, no upgrade path.** This release changes Studio's storage layout and permission model for both DAB and Marketplace. Existing installations cannot be upgraded or migrated. Before installing, remove the previous app, its task-runner job, its SQL warehouse (DAB-managed), its Unity Catalog schemas and wheels volume, and its Lakebase project. See [Removing a previous installation](#removing-a-previous-installation).

## Choose an installation path

**DAB deployment** of a tagged Studio release uses the prebuilt `app/marketplace/` artifact with the `release` target; local build tools are not required. Use `make app-deploy PROFILE=<profile> TARGET=release` on macOS/Linux or the experimental `make.ps1 -Release` helper on Windows. Developers building from source use the same helpers with a source target. The bundle owns the deployment configuration (catalog, prefix, audience); the setup page shows it read-only.

**Marketplace installation** binds only two resources: a SQL warehouse (the app service principal is granted `CAN_MANAGE`) and a Lakebase Postgres endpoint. There is no Unity Catalog volume binding. After installation, a workspace administrator opens Studio and submits a **setup form** with the catalog, a storage prefix, and the audience group. A workspace service principal for the task-runner job is still required; it is assigned as the job's `run_as` identity in the Jobs UI.

Both paths finish in the same readiness workflow (setup page). Studio APIs stay gated until every step passes.

## Minimal setup

### Marketplace

1. **Install** the listing and bind the SQL warehouse and the Lakebase endpoint. Have an existing catalog and a dedicated audience group (for example `dqx-studio-users`) ready; the audience must be an existing workspace group. The built-in `users`, `account users`, and `admins` groups are rejected. Also create the task-runner service principal and grant the installing identity the Service Principal: User role on it.
2. **Share the app** with the audience group and the administrator group: **Compute > Apps > `<app-name>` > Permissions**, assign `Can Use`. Studio cannot always read or change its own app sharing, so this is a manual step (see [App sharing](#app-sharing)).
3. **Open Studio as a workspace administrator** (a member of `admins` or of the group named by `DQX_ADMIN_GROUP`).
4. In the setup form, enter the **catalog**, the **storage prefix** (default `dqx_studio`), and the **audience group**, then submit.
5. **Run the printed `GRANT` statements** if setup reports missing access. The app service principal needs `USE CATALOG` and `CREATE SCHEMA` on the catalog, and the audience (and a custom admin group) needs `USE CATALOG`. Setup attempts the audience grants first; the app service principal and runner grants need an administrator with grant authority. Choose **Verify again** after each change. Assign the task-runner service principal as the job's `run_as` identity when prompted. Studio sees grants made directly to a principal or to the built-in `users` / `account users` groups: if you granted access through another parent group, or set it up by hand (for example the warehouse or app sharing), choose **Continue anyway** on that step. Studio records the override and stops blocking on it until the catalog, prefix, audience, warehouse or AI model changes. AI features call Unity Gateway model services in `system.ai` (for example `system.ai.claude-sonnet-4-5`) as the signed-in user, so Studio users need `EXECUTE` on the model service plus `USE CATALOG` on `system` and `USE SCHEMA` on `system.ai`. Databricks grants these to all account users by default; if they have been revoked, setup lists the `GRANT` statements a metastore admin must run and, when an administrator verifies setup, turns AI features off with a warning. Run the statements and choose **Verify again**, choose **Keep AI features on**, or turn AI back on in **Settings**.
6. **Assign roles**: in Studio open **Admin Settings > Entitlements** and map the audience groups to the Author, Approver, and Viewer roles. Onboarding afterwards is group membership.

### DAB

```bash
make app-deploy PROFILE=<profile> TARGET=<target> \
  STUDIO_PREFIX=<prefix> STUDIO_USER_GROUP=<group|users>
```

Both variables are optional. `STUDIO_PREFIX` sets the bundle variable `prefix` (default `dqx_studio`) and `STUDIO_USER_GROUP` sets `studio_user_group` (default `dqx-studio-users`, which must already exist). An explicit `--var prefix=...` or `--var studio_user_group=...` in `BUNDLE_VARS` always wins. The experimental PowerShell helper has no equivalent arguments; pass `-BundleVars @('prefix=<prefix>', 'studio_user_group=<group>')` (broad mode on Windows also needs `'studio_uc_principal=account users'`). After the deploy, grant the catalog prerequisites that setup prints (see [The USE CATALOG prerequisite](#the-use-catalog-prerequisite)) and assign roles in Studio.

## Storage layout

An installation selects an existing catalog and a validated prefix. The prefix must start with a lower-case letter and contain only lower-case letters, digits, and underscores (at most 64 characters). Studio derives:

```text
<catalog>
  <prefix>                  main Studio schema
    wheels                  managed UC volume (task-runner wheel)
  <prefix>_tmp              OBO temporary views
  <prefix>_genie            approved Genie views and metadata dimensions
  <prefix>_demo             demo content
```

The wheels volume always lives in the main schema. The Lakebase Postgres schema (`DQX_LAKEBASE_SCHEMA`) does **not** follow the prefix. Setup rejects derived names that are invalid or duplicated, refuses to adopt an existing schema that the app service principal does not own or manage (`storage_collision`: pick another prefix or drop/rename the schema), and rejects changes to the catalog or prefix once storage exists. For Marketplace, setup creates the schemas and the volume; for DAB, the bundle creates them.

## Audience, broad mode, and administrators

**Audience mapping.**

| Audience input | Workspace ACL principal | Unity Catalog principal |
|---|---|---|
| `users` (DAB broad mode only) | `users` | `account users` |
| A dedicated group | the group | the same group |

**Broad mode** (`STUDIO_USER_GROUP=users` on DAB) shares the app, warehouse, and Genie space with the workspace `users` group and grants Unity Catalog access to `account users`, which is **account-wide**. It is identified as such in configuration and is never implemented by nesting built-in groups. The Marketplace setup form never accepts it. An explicit `studio_user_group` in `BUNDLE_VARS` suppresses the automatic `account users` UC principal.

**Administrator access.** Members of the group named by `DQX_ADMIN_GROUP` **or** the workspace `admins` group may run setup (form submission and reconcile); authorization is a fresh OBO SCIM lookup of the caller, never forwarded headers or in-app role mappings. Unity Catalog cannot grant to the workspace-local `admins` group, so UC grants for administrators are made **only** to a custom `DQX_ADMIN_GROUP` account group, which receives the same warehouse, temporary, Genie, and demo access as the audience plus app `CAN_USE`. When `DQX_ADMIN_GROUP` is `admins` (the default), no administrator UC grants are made and administrators must also be members of the audience group to use OBO features. Audience membership never implies the in-app `ADMIN` role, and the `ADMIN` role supplies no Unity Catalog access.

## Permission matrix

| Resource | App SP | Runner SP | Audience | Admin group |
| --- | --- | --- | --- | --- |
| Catalog | `USE CATALOG`, `CREATE SCHEMA` | `USE CATALOG` | `USE CATALOG` | `USE CATALOG` |
| Main schema | Owner (Marketplace); explicit list incl. `MANAGE` (DAB) | `USE SCHEMA`, `SELECT`, `MODIFY` | None | None |
| Wheels volume | Owner / `ALL_PRIVILEGES` | `READ VOLUME` | None | None |
| `_tmp` schema | Owner / explicit list incl. `MANAGE` | `USE SCHEMA`, `SELECT` (any view in `_tmp`) | `USE SCHEMA`, `CREATE TABLE` | Same as audience |
| `_genie` schema | Owner / explicit list incl. `MANAGE` | None | `USE SCHEMA`; `SELECT` on allowlist only | Same as audience |
| `_demo` schema | Owner (Marketplace); explicit list incl. `MANAGE` (DAB) | None | `USE SCHEMA`, `SELECT` | Same as audience |
| SQL warehouse | `CAN_MANAGE` | Not needed | `CAN_USE` | `CAN_USE` |
| App | Runtime identity | None | `CAN_USE` | `CAN_USE` |
| Task-runner job | `CAN_MANAGE` | Configured `run_as` | `CAN_VIEW` | `CAN_VIEW` |
| Genie space (if configured) | Manage | None | `CAN_RUN` | `CAN_RUN` |
| Lakebase app schema | Owner, migrations, CRUD | None | None | None |
| User source data | Authorized scheduled workloads only | Run-specific verified access | Caller's own OBO access | Caller's own OBO access |

DAB schemas are owned by the deploying identity (the bundle has no declarative owner override), so the app service principal gets an explicit privilege list (`USE_SCHEMA`, `CREATE_TABLE`, `CREATE_FUNCTION`, `CREATE_VOLUME`, `SELECT`, `MODIFY`, `EXECUTE`, `READ_VOLUME`, `WRITE_VOLUME`, `APPLY_TAG`, `MANAGE`) on the Studio schemas instead; it omits `ALL_PRIVILEGES` because the bundle engine drops `MANAGE` when combined with it. The Genie allowlist is exactly five approved views (`mv_dq_scores`, `v_dq_check_results`, `v_dq_check_results_asof`, `v_dq_check_attribution`, `v_dq_failing_rows`) plus the `dim_dq_rules` and `dim_dq_monitored_tables` dimensions. Studio never grants whole-schema Genie `SELECT`, quarantine tables, or `dq_user_table_entitlements`. In-app roles (Author, Approver, Viewer) are separate from these infrastructure permissions.

## How setup applies and verifies access

Setup applies the grants and ACL updates it has authority for, then **re-reads** the resulting state; only the re-read decides the outcome. Missing grants and grants that cannot be inspected are distinct `action_required` results and **both block readiness**. ACL updates are additive: Studio never replaces a warehouse, Genie space, or app ACL, and preserves unrelated principals on shared resources. Ordered steps: identity, Lakebase, configuration, Unity Catalog (catalog access), storage, warehouse, task runner, wheels, migrations, activation, access, app sharing. The access step runs after activation because the Genie objects must exist first. Reconciles are serialized, idempotent, and re-check every step even when ready; failures never delete persistent storage.

Setup first tries effective UC grant inspection with app credentials. If unavailable, the setup administrator's request-scoped OBO SQL executor inspects `SHOW GRANTS` on the target and parent containers using the supported `sql` OAuth scope. The administrator needs ownership, `READ METADATA`, `MANAGE`, or metastore administration to inspect grants, plus warehouse `CAN_USE` and parent `USE CATALOG` / `USE SCHEMA`. If unattended startup cannot inspect catalog-level access (the audience's and runner's `USE CATALOG` on the selected catalog) as the app SP, it reuses the last successful full verification of the same requirements, so after the first admin **Verify again** restarts stay available. Studio schema and wheels volume grants are always re-inspected; a changed audience, catalog, or runner identity, or any grant observed missing, requires an administrator to verify again.

**Audience and administrators.** For the configured audience principals (and a custom admin group), setup grants and verifies catalog `USE CATALOG`; `USE SCHEMA` and `CREATE TABLE` on the temporary schema; `USE SCHEMA` on the Genie schema and `SELECT` on each allowlisted object; `USE SCHEMA` and `SELECT` on the demo schema; warehouse `CAN_USE`; Genie space `CAN_RUN` when one is configured (otherwise reported as not applicable). If the app service principal lacks grant authority on the catalog, the printed `GRANT` statements must be run by an administrator.

**Task-runner service principal.** Setup resolves the job's actual `run_as` and checks the following on **every cold startup**; it applies the schema and volume grants itself (never `ALL PRIVILEGES`, catalog privileges, or anything on the Genie or demo schemas) and verifies the result:

| Resource | Required runner access |
|---|---|
| Catalog | `USE CATALOG` (administrator grant) |
| Main and temporary schemas | `USE SCHEMA` on both; schema-level `SELECT` on the temporary schema |
| Wheels volume | `READ VOLUME` |
| Main schema | Schema-level `SELECT` and `MODIFY`, covering current and future tables |

Checks include inherited permissions and ownership; table-specific output grants alone do not satisfy the main-schema requirement, and schema ownership alone does not establish `SELECT` or `MODIFY` on its tables. Because the grant covers every table in the main schema, keep unrelated data out of the Studio schema. Verification is never cached across startups and setup never changes `run_as`.

**Task-runner job visibility.** The Studio audience group (and a custom administrator group, if set) gets `CAN_VIEW` on the task-runner job (named `dqx-studio-task-runner`), so Studio users can open its runs and see why a run failed. Workspace users outside the audience are not granted access; in broad audience mode (`users`) every workspace user is. Viewers cannot run, edit, or manage the job. Setup adds it on every startup with an additive permission update, for both bundle and Marketplace installs; existing grants are kept. The job is tagged `app=dqx-studio` only. Setup removes `dqx_studio_managed=true` and `dqx_component=task_runner` from the job: Studio 0.1.2 and earlier adopt the first job they can see that carries both, so a job tagged that way could be taken over by an older install in the same workspace. If the app service principal can't update the job's permissions, setup logs a warning and carries on. A viewer can also see each run's parameters, including the requesting user, the rule configuration JSON, and the view name. Do not put secrets in rule configuration. Source-data access remains run-specific. The task runner does not connect to Lakebase, so it has no Lakebase role or grants for setup to verify. Successful metadata-dimension refreshes retry the two explicit metadata-table `SELECT` grants.

## App sharing

The audience and administrator groups need `CAN_USE` on the Databricks App itself. The last setup step (`app_sharing`) reads the app ACL as the app service principal, then as the setup administrator. If it is readable and a group lacks `CAN_USE`, readiness is blocked. If no identity can read it, this is the **one exception**: the step reports a **warning** naming the groups to share with, and readiness is not blocked. Setup never writes the app ACL for Marketplace installs; share the app manually in **Compute > Apps > `<app-name>` > Permissions**. DAB applies the app ACL from `studio_user_group` and `admin_group` natively.

## Per-user boundaries

Some access cannot be proven for a group and is checked for the active user on the relevant workflow instead: the user's **Databricks SQL access entitlement**, their **OAuth consent** for the declared user scopes (sign in again after a scope change), and **source-data privileges** on the tables they profile or validate. Setup never grants source data. App-SP per-view cleanup `MANAGE` failures block run submission, and scheduled source-access checks verify the app scheduler and the runner.

## Removing a previous installation

There is no in-place upgrade. Remove, in this order: the previous app, the task-runner job, the DAB-managed SQL warehouse (or detach the Marketplace binding), the Unity Catalog schemas and wheels volume of the old layout, and the Lakebase project (or its Studio Postgres schema). Previously granted broad audience access (`users` / `account users` ACLs and UC grants) is not revoked automatically; review it before reinstalling. See [Uninstall](https://databrickslabs.github.io/dqx/docs/installation#uninstall-dqx-studio) in the installation guide for the commands.

## Configuration notes

`DQX_USER_GROUPS` accepts a JSON list of audience groups, for example `["dqx-studio-users"]`, or simple unquoted comma-separated names. DAB wires it from `studio_user_group`; a Marketplace installation stores the single group from the setup form in Lakebase and resolves it from there on restart. Built-in `account users` and `admins` are rejected everywhere, and `users` is accepted only by DAB (broad mode, on its own). An empty list is invalid when the deployment supplies storage (`DQX_CATALOG` set), because the audience is required.

Lakebase is mandatory. Delta-backed application (OLTP) state was removed and cannot be migrated. Marketplace currently supports replacing the SQL warehouse; a rebind re-runs the warehouse checks and reconciles the Genie space's compute with the new warehouse. Swapping the Lakebase endpoint and smoke-validating the task runner are planned follow-up capabilities. Changing catalog or prefix after storage exists is rejected.

Marketplace releases use published, pinned DQX Core packages from public PyPI. Main tracks the canonical application source and Marketplace templates but excludes the generated `app/marketplace/` artifact. `app/scripts/release_marketplace.sh studio-vX.Y.Z` validates the requested version against the application at `HEAD`, creates `dqx-studio/marketplace/vX.Y.Z`, builds and force-stages the complete self-contained source, signs and verifies its local commit, then creates and verifies the annotated signed Studio version tag on that generated commit. This ordering is required because Marketplace checks out the tag and deploys the configured `app/marketplace/` source path. The build **copies** the committed, self-contained lock at `app/marketplace_templates/uv.lock` (a tracked template) rather than re-resolving: it runs no `uv lock` and downloads no wheels, so the artifact can't drift with the package index or a `uv` version, and needs no network. Tests keep that template in step: what the app's own dependencies reach must match `app/uv.lock` (`test_marketplace_template_lock_matches_the_app_dependencies`), and the template must hold exactly its own runtime closure. DQX's own dependencies are left out of the comparison with `app/uv.lock`, which resolves DQX from this checkout. Nothing compares them against PyPI: the build only checks that the lock resolves `dqx_version` itself, so they're as current as the last refresh. A DQX Core dependency change on main therefore reaches the template only when Studio moves to a DQX release that includes it. The DQX version Studio deploys is `dqx_version` in `app/databricks.yml`, for DAB and Marketplace alike; `make fmt` does not change it. Bump it in a Studio release together with the template lock: the build refuses a lock that resolves a different DQX version, because the app installs the lock while the task runner installs the pin. DAB source builds ship the same pinned `pyproject.toml` and lock (`.build/`), and both DAB and Marketplace start with `uv run --frozen`, so they install exactly the committed lock and never re-resolve at container start. To refresh it after a dependency or DQX-version change, regenerate it with public-PyPI (or proxy) access: run `uv lock` on the release `pyproject.toml` (`release_pyproject` in `scripts/build_app.py`), rewrite the index URLs to `https://pypi.org/simple` and the file URLs to `https://files.pythonhosted.org`, then commit the result. If the proxy can't resolve it (some hide older releases or hold back new uploads), build the lock by hand: copy the runtime entries from `app/uv.lock`, and take the DQX entry's file URLs and sha256 hashes from PyPI's JSON API (`https://pypi.org/pypi/databricks-labs-dqx/<version>/json`). Don't use the GitHub release files for this: nothing guarantees they're the files on PyPI, or that the release is on PyPI at all. Either way, run `make app-check-marketplace` and deploy the artifact once before releasing. The script never pushes; inspect the branch, then explicitly push both refs with `git push origin dqx-studio/marketplace/vX.Y.Z` and `git push origin studio-vX.Y.Z`. The DAB `release` target consumes this same prebuilt artifact; source-build targets continue to use `.build/`.

## Resource ownership tags

DQX Studio marks resources it owns with the ungoverned ownership tag
`app=dqx-studio`. The deployment path determines whether a resource is
Studio-owned: Marketplace-bound resources may be shared with other workloads
and are deliberately untouched.

| Resource | DAB | Marketplace | Tag behavior |
|---|---|---|---|
| Task-runner job | Created | Created/reconciled | `app=dqx-studio` |
| SQL warehouse | Created and dedicated | Existing binding | Tagged only for DAB |
| Lakebase project | Created and dedicated | Existing binding | Tagged only for DAB |
| Main UC schema and wheels volume | Created by bundle | Created by setup | Tagged only for DAB |
| Temporary and Genie schemas | Created by bundle | Created by setup | Tagged in both paths |
| Persistent Studio UC tables/views | Created by startup/migrations | Created by startup/migrations | Tagged in both paths |
| Demo schema/tables | Created by bundle/demo workflow | Schema created by setup; tables when demo is deployed | Schema tagged only for DAB |
| App, Genie Agent | Created | App/Genie created | Not implemented: no native DAB tag support in CLI 1.17.0 |
| Service principals, roles, grants, ACLs, bindings | Mixed | Mixed | Not tagged |

Temporary and Genie schemas, persistent Studio Unity Catalog tables and views,
and Studio-created demo resources are reconciled by the applicable deployment,
startup, setup, and demo paths. The task-runner job is tagged in both DAB and
Marketplace paths.

App and Genie Agent tagging is not implemented: Databricks CLI
1.17.0 provides no native DAB tag field for those resource types. The separate
Beta workspace entity-tag API may support them, but DQX Studio intentionally
does not call it. Service principals, roles, grants, ACLs, and bindings are
also not tagged.

The Lakebase-internal Postgres schema and its tables do not receive Unity
Catalog tags.

## Prerequisites

Before you start, confirm you have **all** of the items below. The single most common deployment failure is missing one permission — and the error you see is almost always downstream of the missing grant, not on the grant itself.

### Tooling

- **Databricks CLI** v1.17.0+ installed and authenticated against your workspace (`databricks auth login -p <profile>`); we recommend the latest release. `make app-deploy` enforces the minimum via a preflight `app-check-cli` step (`databricks --version`) and aborts before building if the CLI is older. v1.17.0 is the newest release the bundle is tested on and includes the direct-engine Lakebase fixes it relies on: before v1.15.0, edits to duration fields such as the Lakebase project's `suspend_timeout_duration` were silently ignored.
- **Git** to check out a Studio release tag. The prebuilt DAB release target needs no local `make`, uv, Node.js, yarn, or bun.

Building from source requires **`make`** on macOS/Linux or the experimental PowerShell helper on Windows, plus **uv**, **Node.js 22.18+**, **yarn**, and **bun**. See [DEVELOPMENT.md → Prerequisites](DEVELOPMENT.md#prerequisites).

### Required permissions

The deploying user (you) needs the permissions below. Both `databricks bundle deploy -t release` and `make app-deploy` use them; deployment will halt the first time it hits a missing one. We've listed which step in the flow each permission unblocks so you can debug surgically if a grant gets missed.

| # | Permission | Granted on | Used by | What fails without it |
|---|---|---|---|---|
| 1 | **Workspace access** entitlement | You, in the workspace | All CLI calls | `databricks` CLI can't reach the workspace |
| 2 | **Databricks SQL access** entitlement | You, in the workspace | `bundle deploy` calling the create-warehouse API (the bundle always manages its own warehouse) | `Error: not authorized to create SQL Endpoint` |
| 3 | **Allow cluster create** entitlement | You, in the workspace | `bundle deploy` for the warehouse and job compute | Warehouse / job creation rejected |
| 4 | **Databricks Apps: Can Manage** workspace permission | You, in the workspace | `bundle deploy` of the App resource | App creation rejected |
| 5 | **Databricks Database (Lakebase): Manager** entitlement | You, in the workspace | `bundle deploy` of the `postgres_projects` resource and the Lakebase app binding | `Error: User does not have permission to create database instances` |
| 6 | **USE CATALOG** + **CREATE SCHEMA** on `<catalog_name>` | Your user or an admin group you're in | `bundle deploy` of the `schemas` and `volumes` resources | `Error: User does not have CREATE_SCHEMA on catalog '<catalog>'` |
| 7 | **MANAGE** on `<catalog_name>` (or be the catalog owner) | Your user or an admin group you're in | The one-time `GRANT USE CATALOG` to the intended **audience** (and a custom admin group), the **app SP**, and the **task-runner SP** (see [The USE CATALOG prerequisite](#the-use-catalog-prerequisite)) | `Error: User does not have privilege MANAGE on catalog '<catalog>'` |
| 8 | **Service Principal: User** role on the task-runner SP | Your user, on the SP you'll use as `dqx_service_principal_application_id` | `bundle deploy` of the `jobs.dqx_task_runner` resource (sets `run_as.service_principal_name`) | `Error: User is not authorized to use this service principal` |

**Two convenience patterns** that reduce the per-user grants in rows 6 and 7:

- **Use a scoped UC-admin group:** ask an admin for membership in a group with the required catalog usage, schema creation, and `MANAGE` privileges. `ALL PRIVILEGES` does not include `MANAGE`.
- **Keep permission domains separate:** workspace administration does not automatically confer Unity Catalog ownership or Lakebase role/grant authority.

### Workspace features that must be enabled

These are configured at the workspace or account level — not by you, not by the bundle. Confirm with your admin before the first deploy:

- **Databricks Apps** is enabled on the workspace
- **User token passthrough** (a.k.a. user authorization / OBO) is enabled for Databricks Apps — see [Step 2](#step-2-enable-user-token-passthrough). Without this the app can't make OBO calls and Unity Catalog browsing fails.
- **Serverless compute** is enabled on the workspace — the task-runner job runs exclusively on serverless
- **Lakebase Postgres** is enabled on the workspace. Lakebase is mandatory for DQX Studio's transactional state. In the DAB path it is declared as a Postgres *project* bundle resource (`resources.postgres_projects.dqx_studio`) with `lifecycle.prevent_destroy: true` so a `bundle destroy` cannot drop it and wipe OLTP state. The app is bound to the database as the app resource `dqx-lakebase` (`CAN_CONNECT_AND_CREATE`), so Databricks Apps creates and keeps the app's Postgres role. The bundle does not declare that role — see [Stateful storage and destroy protection](#step-3-stateful-storage-and-destroy-protection). The app connects to the always-present `databricks_postgres` admin database via the project endpoint (`DQX_LAKEBASE_ENDPOINT`) and creates its own `dqx_studio` Postgres schema inside it on first connection — no separate logical-DB provisioning step.

### The catalog must already exist

The bundle **does not create the catalog itself** — that's deliberate. Catalogs are typically owned by a governance team and creating them requires `CREATE CATALOG` on the metastore. Pick an existing catalog you (or an admin group you're in) have rights on, and set `catalog_name` in [Step 4](#step-4-configure-databricksyml). The bundle creates the main, temporary, Genie, and demo schemas and the wheels volume *inside* that catalog — no `CREATE CATALOG` permission required at the metastore level.

### AI model access (Unity Gateway)

AI features (rule generation, rule suggestions, test data, natural-language table queries) call Databricks-provided **Unity Gateway model services** in `system.ai` — by default `system.ai.claude-sonnet-4-5` for chat and `system.ai.gte-large-en` for embeddings — through the `/ai-gateway/mlflow/v1` routes. They replace the legacy `databricks-*` pay-per-token serving endpoints, which retire on March 30, 2027 (and stop working sooner if a workspace admin turns on **Enforce Unity Gateway**).

Studio's AI features are **AI Gateway only**. Legacy Model Serving endpoints — pay-per-token, custom, provisioned throughput and external-model endpoints — are not supported. A saved `databricks-*` name is mapped to its `system.ai` model service (`databricks-claude-sonnet-4-5` → `system.ai.claude-sonnet-4-5`); any other name must be a Unity Gateway model service (`catalog.schema.name`).

The app requests two user API scopes for this, which users see on the consent screen:

- `ai-gateway` — query Unity Gateway model services on the user's behalf
- `ai-functions` — invoke Databricks AI Functions on the user's behalf

Calls run as the signed-in user, except embedding newly published rules, which runs as the app service principal. So the Studio audience group (and a custom admin group) needs, and the app service principal needs on the embedding model:

- `EXECUTE` on each configured model service
- `USE CATALOG` on `system` and `USE SCHEMA` on `system.ai`

Databricks grants all of these to `account users` by default, so most workspaces need no action. If a metastore admin has restricted `system.ai`, a **metastore admin** (or anyone with `MANAGE` on the model services) must grant them — Studio can't. Setup's AI step checks the grants where it can read them and prints the exact `GRANT` statements to run. Only owners and `MANAGE` holders can read grants on `system.ai`, so when they can't be read, Studio treats the app service principal being able to see the model as confirmation of access. Example statements:

```sql
GRANT USE_CATALOG ON CATALOG `system` TO `dqx-studio-users`;
GRANT USE_SCHEMA ON SCHEMA `system`.`ai` TO `dqx-studio-users`;
GRANT EXECUTE ON MODEL SERVICE `system`.`ai`.`claude-sonnet-4-5` TO `dqx-studio-users`;
```

Existing deployments need no settings change. Pick a different model under **Settings → AI**.

**Upgrading an existing deployment:** a user's app token carries the scopes the app had when they signed in. After the first deploy that adds `ai-gateway`, users who were already signed in see "Studio isn't allowed to call AI models for you yet" until they sign in to the app again (a new browser session, or clearing the app's cookies, is enough).

## Step 1: Create a Service Principal

The bundle requires a service principal to run the task-runner job. This is separate from the app's auto-created SP — Jobs require a workspace-level SP as the `run_as` identity because the app-scoped SP cannot be used outside the Apps framework.

**Create a new SP:**
1. Go to **Settings → Identity and Access → Service Principals**
2. Click **Add service principal → Create new**
3. Give it a name (e.g., `dqx-task-runner-sp`)
4. Note the **Application ID** — you'll use it in [Step 4](#step-4-configure-databricksyml) as `dqx_service_principal_application_id`
5. **Grant yourself (or the identity you'll deploy the bundle with) the `User` role on this new SP.** Open the SP you just created, go to the **Permissions** tab, click **Add permissions**, search for your user (or deploy-time principal), and assign the role **`User`** (equivalent to `servicePrincipal.user` in the SCIM API).

   This lets your deploying identity configure jobs with `run_as: service_principal_name` pointing at this SP. Without it, `databricks bundle deploy` will fail with a permission error when it tries to set up the task-runner job.

**Find an existing SP's Application ID:**
```bash
databricks service-principals list -p <your-profile>
```

## Step 2: Enable User Token Passthrough

The app uses On-Behalf-Of (OBO) tokens to access Unity Catalog resources with the end user's identity. This requires the **Databricks Apps user token passthrough** feature to be enabled on your workspace.

Contact your workspace admin or enable it via the workspace settings if not already active.

## Step 3: Stateful storage and destroy protection

DQX Studio's stateful resources — the main, temporary, Genie, and demo schemas, the wheels volume, and the Lakebase Postgres project — are all declared with `lifecycle.prevent_destroy: true` (Databricks CLI 0.268+), which **blocks `databricks bundle destroy` from dropping the resource** and wiping the data. All are declared at the base level in `app/databricks.yml`:

```bash
grep -A1 'lifecycle:' app/databricks.yml | head
```

You'll see `prevent_destroy: true` on `schemas.main_schema`, `schemas.tmp_schema`, `volumes.wheels`, and `postgres_projects.dqx_studio`.

> **The app's `dqx_studio` Postgres schema** (inside the `databricks_postgres` admin database on the Lakebase project) is created by the app at first start. It's stateful but lives below the resource layer DABs models, so `prevent_destroy` doesn't apply to it directly. The project-level guard above is what protects it: as long as `postgres_projects.dqx_studio` survives, the schema and its tables survive.

What this means in practice:

- **Deploy** — `make app-deploy` builds, deploys the resources in dependency order, applies bundle-declared grants natively, then starts the app. Catalog usage remains an administrator prerequisite.
- **Schema drift** — if you change `catalog_name`, `schema_name`, or the Lakebase project id in a way that would force the bundle to delete and recreate the resource, `prevent_destroy` blocks the destroy step and the deploy fails fast (good — the alternative is silent data loss). Treat those names as immutable.
- **Intentional teardown** — to drop a protected resource, remove `lifecycle.prevent_destroy: true` from `databricks.yml`, run `databricks bundle deployment unbind <key> -t <target>` to detach it from bundle state, then destroy it manually.

### The USE CATALOG prerequisite

`bundle deploy` applies the declared schema- and volume-level grants natively (via `grants:` on the resources). The bundle does not manage the pre-existing, user-selected catalog, so an administrator with grant authority on it runs the catalog grants once. Get the app SP's client ID with `databricks apps get dqx-studio` after deployment. Setup verifies catalog access on every start for both paths, and the app SP needs both `USE CATALOG` and `CREATE SCHEMA` (DAB's wheels-volume binding also auto-grants `USE CATALOG`, but Marketplace has no such binding, so grant both explicitly):

```sql
GRANT USE_CATALOG, CREATE_SCHEMA ON CATALOG <catalog> TO `<app-sp-client-id>`;
GRANT USE_CATALOG ON CATALOG <catalog> TO `<task-runner-sp-application-id>`;
GRANT USE_CATALOG ON CATALOG <catalog> TO `<uc-audience-principal>`;
-- Only with a custom DQX_ADMIN_GROUP account group (never for `admins`):
GRANT USE_CATALOG ON CATALOG <catalog> TO `<admin-group>`;
```

`<uc-audience-principal>` is `studio_user_group`, or `account users` in broad mode (`studio_uc_principal`). Setup attempts the audience grants itself when the app SP has grant authority, then verifies them; anything it cannot apply is printed as a `GRANT` statement and blocks readiness until done.

## Step 4: Configure `databricks.yml`

Add or update a deploy target. Only two variables are **required**:

- `catalog_name` — the existing Unity Catalog catalog to create schemas/volume in
- `dqx_service_principal_application_id` — the task-runner SP from [Step 1](#step-1-create-a-service-principal)

The bundle manages its own SQL warehouse and Lakebase project. Its `studio_user_group` defaults to `dqx-studio-users`, which **must already exist**; override it with your approved scoped group if needed (or `users` for [broad mode](#audience-broad-mode-and-administrators)). It is wired into `DQX_USER_GROUPS` as a JSON audience list and used for the bundle's warehouse, app, and schema audience grants; `studio_uc_principal` is the Unity Catalog grantee (the same group, or `account users` in broad mode). Storage names derive from `prefix`. The repo ships a canonical source target, **`dev`** (marked `default: true`). A minimal target looks like this:

```yaml
targets:
  dev:
    default: true
    workspace:
      profile: <your-profile>
    variables:
      catalog_name: <your-catalog>
      dqx_service_principal_application_id: <your-sp-application-id>
      studio_user_group: dqx-studio-users
    presets:
      trigger_pause_status: PAUSED
```

### SQL warehouse

The bundle **always** creates and manages a dedicated serverless warehouse (`resources.sql_warehouses.dqx_sql_warehouse`) — there is no "bring your own warehouse" mode. Its `permissions:` block grants `CAN_MANAGE` to the app SP and `CAN_USE` to `studio_user_group` and `admin_group` for end-user OBO queries; the app's `sql_warehouse` resource binding also requests `CAN_MANAGE`, matching Marketplace. Tune it per target with `sql_warehouse_name` and `sql_warehouse_size`; `bundle destroy` deletes it. Marketplace binds an existing warehouse with `CAN_MANAGE` for the app SP, and setup adds the audience and administrator `CAN_USE` ACLs additively.

### Lakebase

Lakebase is a bundle-managed Postgres **project** (`resources.postgres_projects.dqx_studio`). The app is bound to its database as the app resource `dqx-lakebase` (`CAN_CONNECT_AND_CREATE`), so Databricks Apps creates and keeps the app SP's Postgres role, which can create the app's own schema. The bundle does not declare that role. The project auto-creates its default branch (`lakebase_branch`, default `dqx`) and a `primary` read/write endpoint; the app connects via that endpoint path (`DQX_LAKEBASE_ENDPOINT`). The endpoint scales to zero after `lakebase_suspend_timeout` of inactivity — the app's connection pool pre-pings on checkout and transparently reconnects (waking the endpoint) on the next request.

> **The default warehouse and Lakebase sizes are deliberately small.** The bundle ships a `Small` SQL warehouse and a 0.5–1 CU autoscaling, scale-to-zero Lakebase project — sized for a typical rules catalog (low-thousands of rows) and light concurrent use, and chosen to keep idle cost near zero. They are a sensible **starting point, not a tuned production configuration.** Watch the app logs and the warehouse / Lakebase metrics under real load and raise `sql_warehouse_size`, `lakebase_max_cu`, or `DQX_LAKEBASE_POOL_MAX_SIZE` if you see query queueing or connection-pool exhaustion (see [Troubleshooting](#troubleshooting)).

### Variable reference

All target-level variables, their defaults, and what they control:

| Variable | Default | Required? | Purpose |
|---|---|---|---|
| `catalog_name` | `dqx` | **Yes** | Unity Catalog catalog where schemas and the wheels volume are created. **Must already exist** — the bundle does not create the catalog itself. |
| `dqx_service_principal_application_id` | `00000000-…` | **Yes** | Application ID of the service principal that runs the task-runner job. Created in [Step 1](#step-1-create-a-service-principal). The placeholder default fails validation. |
| `studio_user_group` | `dqx-studio-users` | Must exist | Audience group for warehouse, app, and schema access; supplied to `DQX_USER_GROUPS` as a JSON list. Accepts `users` for DAB broad mode (workspace ACL `users`, UC `account users`); `account users` and `admins` are rejected. Set via `make app-deploy STUDIO_USER_GROUP=...`. |
| `admin_group` | `admins` (bundle and local Python) | Yes for prod | Workspace group whose members get the in-app `ADMIN` role unconditionally (bootstrap admin path), may run setup, and receives app/warehouse `CAN_USE` and (when it is a custom account group, not `admins`) the admin UC grants. Workspace `admins` members may always run setup. Override per target with a dedicated account group (e.g. `dqx-admins-prod`) so administrators also receive Unity Catalog access; with `admins`, administrators must also belong to the audience group to use OBO features. In every path, `AppConfig` defaults to the workspace `admins` group; `DQX_ADMIN_GROUP` overrides that default for local testing or deployment. Additional roles are assigned at runtime via the in-app Role Management UI. |
| `app_name` | `dqx-studio` | No | Deployed Databricks App name. Override per target (e.g. `dqx-studio-dev`, `dqx-studio-prod`) when deploying multiple targets to the same workspace, or for personal sandboxes. |
| `sql_warehouse_name` | `dqx-studio-sql-warehouse` | No | Name of the bundle-managed SQL warehouse. Override per target to avoid duplicates in shared workspaces. |
| `sql_warehouse_size` | `Small` | No | Cluster size of the bundle-managed warehouse (e.g. `2X-Small`, `Small`, `Medium`). |
| `schema_name` | `${var.prefix}` | No | Main schema — holds run history, profiling, metrics, and quarantine tables. Derived from `prefix`; declared as `resources.schemas.main_schema` in the bundle with `lifecycle.prevent_destroy: true`. |
| `tmp_schema_name` | `${var.prefix}_tmp` | No | Per-user temp-view schema. Derived from `prefix`; declared as `resources.schemas.tmp_schema` with `lifecycle.prevent_destroy: true`. |
| `genie_schema_name` | `${var.prefix}_genie` | No | Genie-facing derived views and dimensions. Derived from `prefix`; declared as `resources.schemas.genie_schema` with `lifecycle.prevent_destroy: true`. |
| `demo_schema_name` | `${var.prefix}_demo` | No | Demo source-table schema (`resources.schemas.demo_schema`). Derived from `prefix`. |
| `prefix` | `dqx_studio` | No | Storage prefix: main schema `<prefix>`, plus `<prefix>_tmp`, `<prefix>_genie`, `<prefix>_demo`; passed to the app as `DQX_PREFIX`. Lower-case letter first, then lower-case letters, digits, and underscores (max 64). Set via `make app-deploy STUDIO_PREFIX=...`. The wheels volume is always `<main schema>.wheels` (`resources.volumes.wheels`, `lifecycle.prevent_destroy: true`). The Lakebase schema does not follow the prefix. |
| `studio_uc_principal` | `${var.studio_user_group}` | No | UC grantee for the audience on the catalog-adjacent schemas. `make app-deploy STUDIO_USER_GROUP=users` sets it to `account users` (account-wide broad mode) unless `studio_uc_principal` or `studio_user_group` is passed explicitly in `BUNDLE_VARS`. |
| `lakebase_project_id` | `dqx-studio-db` | No | Lakebase Postgres project id for OLTP state. Declared as `resources.postgres_projects.dqx_studio` with `lifecycle.prevent_destroy: true`. Autoscaling + scale-to-zero per [Lakebase Autoscaling](https://docs.databricks.com/aws/en/oltp/upgrade-to-autoscaling). |
| `lakebase_branch` | `dqx` | No | Project branch the app uses; auto-created with a `primary` endpoint on first deploy. |
| `lakebase_database_id` | `databricks-postgres` | No | Resource ID of the database on that branch the app is bound to (`dqx-lakebase` app resource). The admin database `databricks_postgres` has this ID. Must name the same database as `lakebase_database_name`; the app refuses to start with `lakebase_database_mismatch` otherwise. |
| `lakebase_endpoint` | `projects/<project>/branches/<branch>/endpoints/primary` | No | Required endpoint resource path (`DQX_LAKEBASE_ENDPOINT`) driving host resolution + OAuth. Derived from project + branch. |
| `lakebase_database_name` | `databricks_postgres` | No | Logical Postgres database inside the Lakebase instance the app connects to. Defaults to `databricks_postgres` (always present, no provisioning step). Override only if you've manually created a different logical DB you want to use, and set `lakebase_database_id` to that database's ID too. |
| `legacy_lakebase_role_unbound` | none | Yes (raw CLI) | Confirms the target's bundle state no longer holds Studio 0.1.2's Lakebase role. `make app-deploy` and `make.ps1` set it. See [Deploy with the Databricks CLI directly](#deploy-with-the-databricks-cli-directly). |
| `lakebase_schema_name` | `dqx_studio` | No | Postgres schema inside that database where OLTP tables live (`DQX_LAKEBASE_SCHEMA`). Created by the app on first start. Isolate per target (e.g. `dqx_studio_v2`) when two apps share a Lakebase project — otherwise migrations fail with `must be owner of table …` against tables owned by another app SP. |
| `lakebase_min_cu` / `lakebase_max_cu` | `0.5` / `1` | No | Autoscaling compute-unit range for the project endpoint. Raise the max if Lakebase queries queue in the app logs. |
| `lakebase_suspend_timeout` | `300s` | No | Idle window before the endpoint scales to zero (60s–604800s). The app pre-pings and reconnects transparently on the next request after suspension. |

> **Note on duplicate names in Databricks:** SQL warehouses, jobs, and apps within the same workspace are tracked by ID, not by name, so technically duplicates are allowed. Operators browse the Jobs / Apps / Warehouses / Databases UI by name, so distinct names per target are strongly recommended when you deploy more than one target to the same workspace.

## Deploy a tagged Studio release without building locally

Use a Studio release tag that contains both `app/marketplace/` and the `release` bundle target. Tags published before this target was added require a source build. For direct CLI deployment:

```bash
git clone --branch studio-vX.Y.Z https://github.com/databrickslabs/dqx.git
cd dqx/app
databricks bundle deploy -p <your-profile> -t release --var catalog_name=<your-catalog> --var dqx_service_principal_application_id=<your-sp-application-id> --var legacy_lakebase_role_unbound=true
```

Upgrading an install from Studio 0.1.2 or earlier? Do the [one-time Lakebase role unbind](#deploy-with-the-databricks-cli-directly) before this deploy.

The release target uses the compiled app source and task-runner wheel in `marketplace/`. The bundle still provisions and grants its own workspace resources. Grant the catalog prerequisites on the pre-existing catalog after deploy, then start the app:

```bash
databricks bundle run dqx-studio -p <your-profile> -t release --var catalog_name=<your-catalog> --var dqx_service_principal_application_id=<your-sp-application-id> --var legacy_lakebase_role_unbound=true
```

See [The `USE CATALOG` prerequisite](#the-use-catalog-prerequisite) for the grant statements.

Once the catalog grants are in place, the helper commands deploy and start the tagged release without running `app-build`. Run one from the repository root (`cd ..` if you followed the CLI example above). On macOS or Linux:

```bash
make app-deploy PROFILE=<your-profile> TARGET=release BUNDLE_VARS='--var catalog_name=<your-catalog> --var dqx_service_principal_application_id=<your-sp-application-id>'
```

On Windows, use the experimental PowerShell helper:

```powershell
.\make.ps1 app-deploy -Profile <your-profile> -Release -BundleVars @('catalog_name=<your-catalog>', 'dqx_service_principal_application_id=<your-sp-application-id>')
```

Apply the catalog grants above before using Studio. The PowerShell helper also accepts `-Target release` instead of `-Release`.

## Step 5: One-Command Source Deploy

Build, deploy, and start the app in a single command:

```bash
make app-deploy PROFILE=<your-profile> TARGET=<your-target>
```

On Windows, run the experimental PowerShell helper from the repository root:

```powershell
.\make.ps1 app-deploy -Profile <your-profile> -Target <your-target>
```

The script requires `uv`, Node.js 22.18+, yarn classic v1, and Databricks CLI v1.17.0+ on `PATH`. It builds the app, deploys the bundle, and starts it. Pass `-Force` to overwrite remote bundle edits, `-AppName` to set the bundle's `app_name` variable (the deployed app name), or `-BundleVars 'catalog_name=foo','other_name=value'` to forward bundle variables. The `bundle run` resource key remains `dqx-studio`.

`make app-deploy` runs the following steps automatically:
1. `make app-build` — builds the frontend and wheels.
2. `databricks bundle deploy` — provisions or updates the schemas, wheels volume, Lakebase project (+ endpoint, bound to the app), the SQL warehouse, the task-runner job, and the Databricks App in dependency order, and applies **bundle-declared grants** via the `grants:` / `permissions:` blocks in `databricks.yml`. Stateful resources carry `lifecycle.prevent_destroy: true` so a future destroy can't drop them — see [Step 3](#step-3-stateful-storage-and-destroy-protection).
3. `databricks bundle run` — starts the app.

Remember the manual prerequisites: the [catalog grants](#the-use-catalog-prerequisite) for the app SP (`USE CATALOG`, `CREATE SCHEMA`), task-runner SP, and audience. Cold-start UC checks must pass before Studio is ready. The task runner needs no Lakebase role or grants.

`make app-deploy` also checks whether the target's bundle state still holds Studio 0.1.2's Lakebase role (`postgres_roles.app_sp`). If it does, it unbinds it before the deploy, so the bundle forgets the role without dropping it. Other installs skip that step. It also sets the required `legacy_lakebase_role_unbound` variable for you. See [Deploy with the Databricks CLI directly](#deploy-with-the-databricks-cli-directly).

> **First start**: The app runs Delta analytical and Lakebase application migrations on startup, and publishes the task-runner wheel to the UC volume. Wait for the setup checks to report that wheel publishing is ready before triggering runs. Also wait for `"Lakebase OLTP routing enabled"` before opening the UI. If Lakebase initialization fails, the app refuses to start and the Apps platform restarts the container. It never falls back to Delta-backed application state.

### Step-by-step alternative

If you prefer to run each step individually, first read [Deploy with the Databricks CLI directly](#deploy-with-the-databricks-cli-directly): it covers the required `legacy_lakebase_role_unbound` variable and the one-time unbind for installs upgrading from 0.1.2 or earlier.

```bash
# Build
make app-build

# Deploy the bundle (creates / updates schemas, volume, Lakebase project +
# endpoint, the SQL warehouse, task-runner job, and app, and applies
# bundle-declared grants natively)
cd app && databricks bundle deploy -p <your-profile> -t <your-target> --var legacy_lakebase_role_unbound=true

# Start the app
cd app && databricks bundle run dqx-studio -p <your-profile> -t <your-target> --var legacy_lakebase_role_unbound=true
```

### Grants reference

`bundle deploy` applies its declared schema and volume grants natively; setup applies the audience, administrator, and runner grants it has authority for and then verifies them. The statements below are the manual equivalents for recovery when the app SP lacks grant authority, or for Marketplace installs where setup prints them. They follow the [permission matrix](#permission-matrix). `<app-sp-id>` is the app's auto-created SP (`databricks apps get dqx-studio` → `service_principal_client_id`); `<job-sp-id>` is the task-runner SP from [Step 1](#step-1-create-a-service-principal). `<prefix>` is your storage prefix and `<uc-audience>` is the audience group (`account users` in DAB broad mode); repeat the audience statements for a custom admin account group.

```sql
-- App SP, DAB only (Marketplace: the app SP owns the schemas it creates).
-- ALL PRIVILEGES does not include MANAGE, so grant both.
GRANT ALL PRIVILEGES, MANAGE ON SCHEMA <catalog>.<prefix>        TO `<app-sp-id>`;
GRANT ALL PRIVILEGES, MANAGE ON SCHEMA <catalog>.<prefix>_tmp    TO `<app-sp-id>`;
GRANT ALL PRIVILEGES, MANAGE ON SCHEMA <catalog>.<prefix>_genie  TO `<app-sp-id>`;
GRANT ALL PRIVILEGES, MANAGE ON SCHEMA <catalog>.<prefix>_demo   TO `<app-sp-id>`;
GRANT ALL PRIVILEGES ON VOLUME <catalog>.<prefix>.wheels         TO `<app-sp-id>`;

-- Runner (least privilege): schema-wide storage access.
-- Use a dedicated Studio schema: SELECT/MODIFY cover its current and future tables.
GRANT USE_SCHEMA, SELECT, MODIFY ON SCHEMA <catalog>.<prefix> TO `<job-sp-id>`;
-- Schema-level SELECT on _tmp lets the runner read any OBO temp view there.
GRANT USE_SCHEMA, SELECT ON SCHEMA <catalog>.<prefix>_tmp     TO `<job-sp-id>`;
GRANT READ_VOLUME ON VOLUME <catalog>.<prefix>.wheels         TO `<job-sp-id>`;

-- Audience: end users create dry-run / preview temp views (via their OBO token)
-- in the tmp schema, so they need USE SCHEMA + CREATE TABLE there.
GRANT USE_SCHEMA, CREATE_TABLE ON SCHEMA <catalog>.<prefix>_tmp TO `<uc-audience>`;
-- Genie SELECT is restricted to these five views and two metadata tables.
-- Never grant schema-wide SELECT or access to dq_user_table_entitlements.
GRANT USE_SCHEMA ON SCHEMA <catalog>.<prefix>_genie TO `<uc-audience>`;
GRANT SELECT ON TABLE <catalog>.<prefix>_genie.mv_dq_scores             TO `<uc-audience>`;
GRANT SELECT ON TABLE <catalog>.<prefix>_genie.v_dq_check_results       TO `<uc-audience>`;
GRANT SELECT ON TABLE <catalog>.<prefix>_genie.v_dq_check_results_asof  TO `<uc-audience>`;
GRANT SELECT ON TABLE <catalog>.<prefix>_genie.v_dq_check_attribution   TO `<uc-audience>`;
GRANT SELECT ON TABLE <catalog>.<prefix>_genie.v_dq_failing_rows        TO `<uc-audience>`;
GRANT SELECT ON TABLE <catalog>.<prefix>_genie.dim_dq_rules             TO `<uc-audience>`;
GRANT SELECT ON TABLE <catalog>.<prefix>_genie.dim_dq_monitored_tables  TO `<uc-audience>`;
-- Demo content is meant to be explored.
GRANT USE_SCHEMA, SELECT ON SCHEMA <catalog>.<prefix>_demo TO `<uc-audience>`;

-- Catalog access (see the USE CATALOG prerequisite).
GRANT USE_CATALOG, CREATE_SCHEMA ON CATALOG <catalog> TO `<app-sp-id>`;
GRANT USE_CATALOG ON CATALOG <catalog> TO `<job-sp-id>`;
GRANT USE_CATALOG ON CATALOG <catalog> TO `<uc-audience>`;
```

Warehouse ACLs (app SP `CAN_MANAGE`; audience and admin group `CAN_USE`) are applied natively by the bundle, and by setup for Marketplace. DAB's authoritative grants: the bundle declares only the audience and app/runner grants; the **administrator-group** UC grants are intentionally not declared (the admin group may be the built-in `admins`, which can never receive UC grants) and are re-applied and verified by the app after each deploy restart.

### Temporary views and schedules

User-initiated views are created under OBO. The task runner reads these views through schema-level `SELECT` on `<prefix>_tmp` (plus `USE SCHEMA`), so it can read any view in `_tmp`; there are no per-view runner grants. Each view grants `MANAGE` to the app SP for orphan cleanup. A failed `MANAGE` grant drops the view and blocks submission. Cleanup rights are **per view**, not schema-wide, and no `account users` grant is restored:

```sql
-- Apply to an existing OBO-owned view only if these narrow grants are missing.
GRANT MANAGE ON VIEW <catalog>.<tmp_schema>.<view_name> TO `<app-sp-id>`;
```

Schedule creation/update inspects access using OBO SQL `SHOW GRANTS`, not the grants REST API. Source catalog `USE CATALOG`, source schema `USE SCHEMA`, and table `SELECT` are verified for the app scheduler and actual job runner per schedule. If missing, an authorized caller must establish those grants; failed runner grants block the schedule rather than allowing a later run to fail. The schedule editor checks this when it opens: missing catalog or schema usage is listed by service principal name with the `GRANT` statements to run, and saving needs `MANAGE` (or ownership) on each table so Studio can grant `SELECT`. Tables in the built-in `samples` catalog are readable by everyone and need no grants. These source grants are separate from the fixed startup output checks.

### Genie audience access

Setup reconciles the Genie space (when one is configured) by **additively** granting `CAN_RUN` to the audience and a custom admin group, then re-reading the ACL; a missing or unreadable ACL blocks readiness. Genie consumers need Consumer access or Databricks SQL access entitlement, parent catalog/schema usage, and the five approved view plus two dimension-table grants above. Genie embeds the author's compute credentials; consumers do not need direct warehouse access for Genie alone. Studio's OBO previews and SQL workflows additionally need SQL access entitlement and warehouse `CAN_USE`. In-app roles or object permissions alone do not provide this external access. Never grant whole-schema Genie `SELECT` or audience access to `dq_user_table_entitlements`.

Both DAB and Marketplace use the `genie` user-authorization scope; sign in again to renew consent when the scope changes. Replacing the bound warehouse re-runs the warehouse checks and reconciles the Genie space's compute; verify the OBO audience's SQL access on the replacement warehouse.

To share the app in Marketplace (or recover an ACL), go to **Compute > Apps > `<app-name>` > Permissions** and assign `Can Use` to the audience and administrator groups; see [App sharing](#app-sharing). DAB applies this via `studio_user_group` and `admin_group`. Replace `<app-name>` with the configured app name (default `dqx-studio`).

Access the app at:
```
https://<your-workspace-url>/apps/<app-name>
```

## Lakebase backend

DQX Studio stores its **OLTP state** — rules catalog, app settings, RBAC, comments, schedule configs, and scheduler bookkeeping — in a Lakebase Postgres instance for sub-millisecond reads and to avoid SQL warehouse cold starts. **Append-mostly observability tables** (`dq_validation_runs`, `dq_profiling_results`, `dq_metrics`, `dq_quarantine_records`) live in Delta because they're written by the Spark task runner and queried by AI/BI dashboards.

| Backend | Tables | Why |
|---|---|---|
| Delta Lake | `dq_validation_runs`, `dq_profiling_results`, `dq_quarantine_records`, `dq_metrics`, `dq_run_configs` | High-volume append; Spark task runner reads and writes them; columnar reads. |
| Lakebase Postgres | `dq_app_settings`, `dq_role_mappings`, `dq_quality_rules`, `dq_quality_rules_history`, `dq_comments`, `dq_schedule_configs`, `dq_schedule_configs_history`, `dq_schedule_runs` | OLTP — sub-ms reads from FastAPI handlers, row-level upserts, primary keys. |

Lakebase is declared as a Postgres *project* bundle resource (`postgres_projects.dqx_studio`), bound to the app as `dqx-lakebase`, and provisioned by `databricks bundle deploy` with `lifecycle.prevent_destroy: true` — see [Step 3](#step-3-stateful-storage-and-destroy-protection). The app connects to the always-present `databricks_postgres` admin database via the project endpoint (`DQX_LAKEBASE_ENDPOINT`) and creates its own `dqx_studio` Postgres schema there on first start. Databricks Apps creates the app SP's Postgres role from that binding. The task runner does not connect to Lakebase.

### Lakebase token rotation

Lakebase OAuth tokens expire after one hour. The app's `PgExecutor` runs a background daemon thread that refreshes the password every `DQX_LAKEBASE_TOKEN_REFRESH_MINUTES` minutes (default 50). Existing connections age out via `psycopg_pool.ConnectionPool.max_lifetime` so a long-running app can stay up indefinitely without reconnecting.

## OAuth scopes and consent

DAB and Marketplace declare the supported user scopes, including `sql` for OBO queries and grant inspection and `genie` for Ask Genie. Check **Apps → `<app-name>` → User authorization** if a feature reports missing consent, then sign in again to approve updated scopes after deployment. OAuth consent does not grant UC privileges, warehouse access, or Genie space access; apply the scoped permissions described above. Runner setup and schedule grant inspection use SQL rather than requiring broader grants REST API scopes.

## Deploy with the Databricks CLI directly

`make app-deploy` and `make.ps1` do everything in this section for you. Read it if you run `databricks bundle deploy` yourself, by hand or from CI.

**Set `legacy_lakebase_role_unbound`.** Studio's bundle commands (`deploy`, `run`, `plan`, `validate`, `summary`) fail with `no value assigned to required variable legacy_lakebase_role_unbound` until it is set. Setting it confirms that the target's bundle state no longer holds Studio 0.1.2's Lakebase role. Fresh installs can set it straight away. Installs upgrading from 0.1.2 or earlier must do the [one-time unbind](#upgrading-from-studio-012-or-earlier-unbind-the-lakebase-role-once) first. Set it once in your target:

```yaml
targets:
  <your-target>:
    variables:
      legacy_lakebase_role_unbound: true
```

Or pass `--var legacy_lakebase_role_unbound=true` on each command.

### Upgrading from Studio 0.1.2 or earlier: unbind the Lakebase role once

Studio 0.1.2 created the app SP's Lakebase Postgres role as a bundle resource (`postgres_roles.app_sp`). Studio 0.1.3 binds Lakebase to the app instead, and Databricks Apps keeps the role. If the old role is still in bundle state, the next deploy deletes it without a confirmation prompt. Lakebase then hands Studio's `dqx_studio` schema and tables to the deployer, Databricks Apps creates a new role for the app that owns nothing, and Studio fails to start with `lakebase_migration_failed` (SQLSTATE 42501).

Before the first 0.1.3 deploy, make the bundle forget the role without dropping it. Run this from the new checkout, with the same profile, target and `--var` flags you deploy with. The unbind needs the old role's definition, so copy the overlay in first and delete the copy straight after:

```bash
cd dqx/app   # the checkout you are deploying
cp scripts/legacy_lakebase_role.yml target.legacy-lakebase-role.yml
databricks bundle deployment unbind app_sp -p <your-profile> -t <your-target> --var legacy_lakebase_role_unbound=true <your --var flags>
rm target.legacy-lakebase-role.yml
databricks bundle plan -p <your-profile> -t <your-target> --var legacy_lakebase_role_unbound=true <your --var flags>
```

The plan must not show `delete postgres_roles.app_sp`. Then set `legacy_lakebase_role_unbound: true` and deploy as usual. The role keeps its table ownership and grants, and later deploys leave it alone. The unbind is safe to repeat: it does nothing when the role isn't in state.

To check whether a target still holds the role, copy the overlay in as above and run `databricks bundle summary -p <your-profile> -t <your-target> --force-pull -o json --var legacy_lakebase_role_unbound=true <your --var flags>`, then delete the copy. The role is still in state only if `resources.postgres_roles.app_sp` has an `id`. This is the check `make app-deploy` runs.

If a deploy has already deleted the role, see [Troubleshooting](#troubleshooting): *Startup fails with `lakebase_migration_failed` (SQLSTATE 42501)*.

## Redeploying After Code Changes

```bash
make app-deploy PROFILE=<your-profile> TARGET=<your-target>
```

Or manually (see [Deploy with the Databricks CLI directly](#deploy-with-the-databricks-cli-directly) first if you're upgrading from 0.1.2 or earlier):
```bash
make app-build
cd app && databricks bundle deploy -p <your-profile> -t <your-target> --var legacy_lakebase_role_unbound=true
# The app restarts automatically after deployment
```

### Upgrading: starter dashboard removed

Earlier Studio bundles shipped a starter AI/BI dashboard. The first `bundle deploy` after upgrading **deletes** `[<target>] DQX Quality Overview` and revokes the deployer's `USE SCHEMA` / `SELECT` grant on the main schema (`<catalog>.<prefix>`), which existed only so that dashboard could query with embedded credentials. If you customised the dashboard, copy it first: open it in **AI/BI Dashboards** and use **Clone** (or export the `.lvdash.json`) before you redeploy. A cloned dashboard that embeds credentials needs its owner to hold `SELECT` on the Studio result tables.

## Monitor and Manage

Replace `<app-name>` with the deployed app name (the value of `app_name` for your target — default `dqx-studio`):

```bash
databricks apps get <app-name> -p <your-profile>    # status
databricks apps logs <app-name> -p <your-profile>   # logs
databricks apps stop <app-name> -p <your-profile>   # stop
```

## Troubleshooting

**"App with name X does not exist or is deleted":**
```bash
rm -rf .databricks                                          # clean local bundle state
databricks bundle deploy -p <your-profile> --force          # or force deploy
```

**Profiler or dry-run not starting:**
1. Check `DQX_JOB_ID` is set (visible in the app's environment config in the UI)
2. Confirm the job exists: `databricks jobs list -p <your-profile>`
3. Confirm the app SP has `CAN_MANAGE` on the job (set automatically by DABs), and the actual `run_as` runner passes the cold-start UC checks.
4. For OBO views, confirm the app-SP `MANAGE` was granted on the specific view and the runner holds `USE SCHEMA` + `SELECT` on the tmp schema; do not restore `account users` access.

**An oversized-config run fails while reading its staged configuration:**
The runner reads the row from `<catalog>.<schema>.dq_run_configs`. Confirm the Delta migrations have run (the table exists) and that the actual Jobs `run_as` principal has schema-level `SELECT` / `MODIFY` on the main schema.

**Job fails with "file not found" on wheel:**
The task-runner job installs the task-runner wheel from the UC volume; that wheel pins the published DQX, which the job then installs from PyPI. If the volume is empty the job fails. Start the app (it publishes the wheel at startup), then check the volume:
```bash
databricks fs ls dbfs:/Volumes/<catalog>/<schema>/wheels -p <your-profile>
# Expect: databricks_labs_dqx_task_runner-<studio-version>-py3-none-any.whl and .wheels_hash
```

**App says a Studio schema does not exist on first start (`storage_missing`):**
The schemas didn't deploy, or the bundle is pointing at a different catalog than the app. Confirm with `databricks bundle validate -p <profile> -t <target>` that `catalog_name` and `prefix` resolve to the expected values, then redeploy:
```bash
make app-deploy PROFILE=<your-profile> TARGET=<your-target>
```

**App logs `"Lakebase initialisation failed ... Refusing to start"` and the container restart-loops:**
The app deliberately refuses to start when Lakebase initialization fails — it never falls back to Delta-backed application state. Diagnose with the steps below; the Apps platform will pick up the next successful start automatically.

1. Confirm the Lakebase project + endpoint exist and are running (Compute → Database Instances in the workspace UI). If missing, re-run `databricks bundle deploy`; if the endpoint is still `STARTING`, wait and the next restart will succeed. (A suspended endpoint is fine — the app's pre-ping pool wakes it on connect.)
2. Confirm the app is bound to the Lakebase database (the `dqx-lakebase` app resource, `CAN_CONNECT_AND_CREATE`) and that the app SP's Postgres role exists on the project branch. Databricks Apps creates the role from the binding. Redeploy if either is missing.
3. If the failure is specifically a Postgres `permission denied for database databricks_postgres` (or `permission denied to create schema`), the app SP can connect but lacks `CREATE` on the system `databricks_postgres` database — that privilege comes from the `CAN_CONNECT_AND_CREATE` permission on the `dqx-lakebase` app resource. Confirm the binding is in place, or run a one-time `GRANT CREATE ON DATABASE databricks_postgres TO "<app-sp-client-id>"` against the project endpoint.
4. If the failure is `must be owner of table <name>` or `permission denied for table <name>`, some `dqx_studio` objects are owned by a Postgres role other than the app's service principal. Usually that's the human deployer, after local dev (`make app-start-dev`) or a manual session created tables against the same Lakebase project. On fresh installs the app SP can't use those tables at all: its role comes from the app binding and isn't a `DATABRICKS_SUPERUSER` member. Upgraded installs keep that membership, so they can read and write them, but only the owner can `ALTER` a table. Move the objects to an owner role the app SP belongs to, as described under *Startup fails with `lakebase_migration_failed` (SQLSTATE 42501)* below. Don't point local dev at a deployed Studio's Lakebase endpoint.
5. Confirm OAuth token issuance is healthy — Lakebase tokens currently expire after one hour; a misconfigured OAuth integration or revoked SP credential will surface here.
6. Recheck that the Lakebase endpoint and the caller's Postgres role are valid. DQX Studio requires Lakebase; there is no Delta-only mode or migration from the removed Delta-backed application state.
7. If the app reports `lakebase_database_mismatch`, the app's Lakebase binding (`lakebase_database_id`) is for a different database than the one it connects to (`lakebase_database_name`). The binding only grants `CONNECT` and `CREATE` on its own database, so set both variables to the same database and redeploy.

**Startup fails with `lakebase_migration_failed` (SQLSTATE 42501, `InsufficientPrivilege`) and the API returns 503 after a redeploy:**
A deploy deleted the app's Lakebase role. Studio 0.1.2 and earlier declared the role as a bundle resource (`postgres_roles.app_sp`), and two kinds of deploy delete it: a 0.1.2 redeploy that ships new app source, and a first 0.1.3 deploy with the Databricks CLI that skipped the [one-time unbind](#upgrading-from-studio-012-or-earlier-unbind-the-lakebase-role-once). Lakebase then hands the `dqx_studio` schema and tables to the deployer, and Databricks Apps creates a new role for the app SP that owns nothing.

First stop it recurring. Deploy 0.1.3 with `make app-deploy`, which unbinds the old role when it is still in state, or do the [one-time unbind](#upgrading-from-studio-012-or-earlier-unbind-the-lakebase-role-once) yourself. If a 0.1.3 deploy already deleted the role, it's gone from bundle state and the next deploys leave the new role alone.

Then restore the app's access. The SQL below uses the default Lakebase schema `dqx_studio`; substitute yours if you set `lakebase_schema_name`. The deployer can't hand the objects straight to the app SP (`ALTER ... OWNER TO` fails with `must be able to SET ROLE`), so move them to an owner role that the app SP belongs to. Back up first, or take a Lakebase branch snapshot. Connect as the role that now owns the objects (usually the deployer who created the Lakebase project, whose role has `CREATEROLE`) with `databricks psql --project <project-id> -- -d databricks_postgres`, then:

1. Check who owns the objects now:
   ```sql
   SELECT tableowner, count(*) FROM pg_tables WHERE schemaname = 'dqx_studio' GROUP BY 1;
   ```
2. Create the owner role, grant it to the app SP, and move the schema and its objects to it. `ALTER TABLE` also moves the sequences each table owns.
   ```sql
   CREATE ROLE dqx_studio_owner NOLOGIN;
   GRANT dqx_studio_owner TO CURRENT_USER WITH SET TRUE;
   GRANT dqx_studio_owner TO "<app-sp-client-id>";
   ALTER SCHEMA dqx_studio OWNER TO dqx_studio_owner;

   DO $$
   DECLARE obj record;
   BEGIN
     FOR obj IN
       SELECT c.relname FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace
       WHERE n.nspname = 'dqx_studio' AND c.relkind IN ('r', 'p', 'v', 'm')
     LOOP
       EXECUTE format('ALTER TABLE dqx_studio.%I OWNER TO dqx_studio_owner', obj.relname);
     END LOOP;
   END $$;
   ```

Optionally, drop the deployer's own access to the new role afterwards with `REVOKE dqx_studio_owner FROM CURRENT_USER;`.

Restart the app and confirm it reports ready. The app SP uses the objects through its `dqx_studio_owner` membership, and tables it creates later are its own.

**Optional: least privilege on upgraded installs.** Upgraded installs keep the old role's `DATABRICKS_SUPERUSER` membership and its `createdb`, `createrole`, and `bypassrls` attributes. Once Studio is healthy on the new build, a project owner can remove them:

```sql
REVOKE databricks_superuser FROM "<app-sp-client-id>";
ALTER ROLE "<app-sp-client-id>" NOCREATEDB NOCREATEROLE NOBYPASSRLS;
```

Restart the app and confirm it still reports ready. The app SP owns its `dqx_studio` schema and tables (or, after the 42501 recovery above, belongs to the `dqx_studio_owner` role that does), so it keeps full access to them. New installs never had these grants.

**First deploy fails with a Lakebase project, branch or database `not found (404)`:**
This can happen on a fresh target right after the bundle creates the Lakebase project (eventual consistency). Re-run the deploy; the second run succeeds.

**`databricks bundle deploy` fails with `"already exists"` on the first deploy of a target:**
A schema, volume, or Lakebase project of the same name was created out-of-band. Either rename it via the corresponding variable (`prefix`, `lakebase_project_id`) or `databricks bundle deployment bind <key> <existing-id> -t <target>` to adopt the existing resource, then redeploy.

**`databricks bundle destroy` fails with `"cannot destroy resource: prevent_destroy is set"`:**
This is the safety guard doing its job — see [Step 3](#step-3-stateful-storage-and-destroy-protection). To intentionally tear down a stateful resource, remove `lifecycle.prevent_destroy: true` from the relevant block in `databricks.yml`, run `databricks bundle deployment unbind <key> -t <target>` to detach it from bundle state, then destroy it manually (`databricks schemas delete` / `databricks volumes delete`, and delete the Lakebase project from the workspace UI).

**Lakebase queries time out / app logs show pool exhaustion:**
Raise `lakebase_max_cu` in `databricks.yml` and redeploy. You can also raise `DQX_LAKEBASE_POOL_MAX_SIZE` (default 10) on the app's environment if many concurrent requests are hitting the OLTP path.

## Run review status

DQX Studio lets reviewers attach a per-run **review status** (e.g. *Pending review*, *Acknowledged*, *Resolved*, *False positive*) to each validation run from the expanded row on the **Runs History** page. The same value is filterable from the toolbar so a business owner can ask "what's still pending?" in one click.

- **Configurable catalogue** — admins manage the list of allowed values (label, description, colour) under **Configuration → Run review statuses**. Exactly one entry must be marked **Default**; that value is what unreviewed runs surface virtually (no row is written until someone explicitly reviews). The backend enforces the single-default invariant on save.
- **Audit trail** — every change appends to `dq_run_review_status_history`, surfaced as an "Activity" timeline inside the review-status panel. The current value lives in `dq_run_review_status` (one row per reviewed run).
- **Storage** — both tables are OLTP-shaped (single-key lookups, frequent mutation), so they live in required Lakebase Postgres alongside comments and role mappings. No extra deployment configuration is needed.
- **Permissions** — any authenticated app user can set or change a review status, mirroring how comments work. Only admins can edit the catalogue itself.
