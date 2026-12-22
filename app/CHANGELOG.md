# DQX Studio changelog

## 0.1.4

Pins DQX Core 0.17.2 for the app and the task runner, on both DAB and Marketplace (unchanged from 0.1.3).

### Upgrade notes

- The default AI model is now Claude Sonnet 5.5 (`system.ai.claude-sonnet-5-5`), replacing the deprecated Claude Sonnet 4.5. Installs that never saved an AI model pick it up. A model saved in **Settings > AI** stays as it is, so change it there if it's still Sonnet 4.5 ([#1892](https://github.com/databrickslabs/dqx/pull/1892), [#1889](https://github.com/databrickslabs/dqx/issues/1889)).

### Features

- Studio is available in German and Polish. Pick either from the language picker ([#1727](https://github.com/databrickslabs/dqx/pull/1727)).
- Saving a schedule supports group-based, least-privilege access. `MANAGE` granted on the table's schema or catalog counts, and so does authority held through nested groups. If both Studio service principals can already read the table, the schedule saves without `MANAGE` and Studio issues no grants, so administrators can grant read access once to a group holding both. The "ask one of these people" list now includes schema and catalog `MANAGE` holders ([#1843](https://github.com/databrickslabs/dqx/pull/1843), [#1839](https://github.com/databrickslabs/dqx/issues/1839), [#1840](https://github.com/databrickslabs/dqx/issues/1840), [#1841](https://github.com/databrickslabs/dqx/issues/1841)).

- Running validation and profiling jobs can be canceled from Runs History, a collection's Runs tab and a monitored table's Profile tab. The button shows for administrators and for the user who started the run. Runs History can filter by Canceled and shows who canceled a run ([#1853](https://github.com/databrickslabs/dqx/pull/1853)).

### Fixes

- After a deploy or restart, Studio answers immediately with its "checking" screen instead of the proxy returning 502 for up to a minute. Startup checks now run in the background after the server starts accepting requests. A failed startup check is retried up to three times (after 10s and 30s) before the Verify again step appears ([#1822](https://github.com/databrickslabs/dqx/pull/1822)).
- Scheduler privileges that the app or task-runner service principal holds through a group, including nested groups, are no longer reported as missing when saving a schedule ([#1843](https://github.com/databrickslabs/dqx/pull/1843)).
- AI features that call a deprecated or retired model now say which model and point to **Settings > AI**, instead of failing with "Failed to generate AI rule proposal". When an administrator verifies setup, the AI step sends each configured model a test request and reports a deprecated model as missing ([#1892](https://github.com/databrickslabs/dqx/pull/1892)).

## 0.1.3

Pins DQX Core 0.17.2 (was 0.17.0) for the app and the task runner, on both DAB and Marketplace.

### Upgrade notes

- Bundle (DAB) deployments now need Databricks CLI v1.17.0 or later (was v1.4.0). `make app-deploy` and `make.ps1` check the version before building. Older CLIs silently ignore edits to Lakebase duration settings, such as the project's default endpoint suspend timeout (`suspend_timeout_duration`).
- Lakebase migration v6 adds collection versions and a single lifecycle history for rules, tables and collections. It copies the rule history into the new table, then drops `dq_rules_history` ([#1595](https://github.com/databrickslabs/dqx/pull/1595)).
- The next `bundle deploy` deletes the unused `[<target>] DQX Quality Overview` dashboard and revokes the deployer's schema grant that only the dashboard needed. Copy the dashboard first if you've customised it ([#1670](https://github.com/databrickslabs/dqx/pull/1670)).
- Batch import now requires a `severity` when the workspace has a severity vocabulary. This changes the API for Marketplace and direct callers ([#1662](https://github.com/databrickslabs/dqx/pull/1662)).
- A rule filter that's unsafe or can't be analysed now fails the run. Before, the filter was skipped silently ([#1611](https://github.com/databrickslabs/dqx/pull/1611)).
- DAB installs: the app SP's Postgres role is no longer a bundle resource. The app binds Lakebase instead, and Databricks Apps keeps the role. `make app-deploy` and `make.ps1` need nothing from you: when the target's bundle state still holds the old role, they unbind it before deploying, without dropping it. Marketplace installs are unaffected.
- **Breaking for direct-CLI upgrades from 0.1.2 or earlier (by hand or from CI):** first do the one-time unbind in [`DEPLOYMENT.md`](DEPLOYMENT.md#upgrading-from-studio-012-or-earlier-unbind-the-lakebase-role-once). A deploy that skips it deletes the role without a prompt and Studio loses access to its Lakebase tables (`lakebase_migration_failed`, SQLSTATE 42501); Troubleshooting has the recovery steps. Fresh installs need nothing extra.
- **Breaking if you override `lakebase_database_name`:** also set `lakebase_database_id` to that database's ID. The app binds the database by ID and now refuses to start (`lakebase_database_mismatch`) when the two point at different databases.
- Fresh DAB installs: the app's Lakebase role is no longer a `DATABRICKS_SUPERUSER` member, so it can't use Lakebase tables that another role (such as the deployer, from local dev) created in the `dqx_studio` schema. Upgraded installs keep the old role and its membership. The unused `post_deploy_lakebase_migrations` scripts are removed.

### Features

- Registry rules can leave non-column arguments unbound, as `{{placeholder}}` variable parameters. You supply the values per mapping group when you apply the rule to a table, including for SQL and low-code rules ([#1663](https://github.com/databrickslabs/dqx/pull/1663)).
- Admins can mark tags as mandatory and set a default value per tag. New rules and batch imports get the defaults, and submitting a rule requires every mandatory value. Drafts can still be saved without them ([#1717](https://github.com/databrickslabs/dqx/pull/1717), [#1716](https://github.com/databrickslabs/dqx/issues/1716)).
- YAML import offers to reuse similar existing rules and names any missing required parameters. An applied `row_filter` now replaces the rule's default filter instead of being ANDed with it ([#1662](https://github.com/databrickslabs/dqx/pull/1662)).
- View changes shows a git-style diff per item for rules, monitored tables and collections. The History tab shows approved versions, drafts and review steps, and any two of them can be compared ([#1595](https://github.com/databrickslabs/dqx/pull/1595)).
- Saved views on the Tables, Rules, Collections, Schedules and Global Results pages. Views can be personal or shared with the organisation, with starring and defaults. Global Results gets Owner, Collection and DQ score filters, and Outcomes is renamed Alerts ([#1682](https://github.com/databrickslabs/dqx/pull/1682), [#1681](https://github.com/databrickslabs/dqx/issues/1681), [#1683](https://github.com/databrickslabs/dqx/issues/1683)).
- The Rules page can filter and group by Status ([#1720](https://github.com/databrickslabs/dqx/pull/1720)).
- Checks with a filter are scored against the rows the filter selected, not every row in the table. Table-level checks count as one test each ([#1611](https://github.com/databrickslabs/dqx/pull/1611), [#1576](https://github.com/databrickslabs/dqx/issues/1576)).
- `is_greater_than` and `is_less_than` are listed under Numeric & Comparable and can be used on the Rule Test tab ([#1698](https://github.com/databrickslabs/dqx/pull/1698), [#1633](https://github.com/databrickslabs/dqx/issues/1633)).
- SQL and low-code rules that read another table now warn the author when the task runner can't read that table, and give the GRANT SQL to fix it ([#1666](https://github.com/databrickslabs/dqx/pull/1666)).
- The setup screens have a language picker and an optional "deploy the demo" step at the end. Resetting the database now keeps the setup state ([#1624](https://github.com/databrickslabs/dqx/pull/1624)).

### Fixes

- Redeploying with the bundle no longer recreates the app's Lakebase role. That recreation locked Studio out of its own tables (`lakebase_migration_failed`, SQLSTATE 42501) on every deploy that shipped new app source.
- An older Studio install in the same workspace can no longer adopt this install's task-runner job, which used to fail its setup with `task_runner_reconciliation_failed`. The runner job is now tagged only `app=dqx-studio`, and `CAN_VIEW` on it goes to the Studio audience instead of every workspace user ([#1769](https://github.com/databrickslabs/dqx/pull/1769)).
- Runs on tables with GEOMETRY or GEOGRAPHY columns no longer fail when sampling invalid rows ([#1621](https://github.com/databrickslabs/dqx/pull/1621), [#1619](https://github.com/databrickslabs/dqx/issues/1619)).
- Two rules that differ only in `filter` are no longer merged into one on submit or batch import ([#1611](https://github.com/databrickslabs/dqx/pull/1611)).
- Run row counts are BIGINT. Failed-record downloads page through the rows with the active filters applied. Unapproved schedules show "waiting for approval", and approvers can edit a pending rule and approve it in one step ([#1665](https://github.com/databrickslabs/dqx/pull/1665)).
- The Rule Test tab decides between row-level and dataset-level the same way the job does, so a rule that passes Test no longer fails in the job ([#1666](https://github.com/databrickslabs/dqx/pull/1666)).
- When a rule is applied to a table more than once, the column picker hides only a column set that's already applied ([#1666](https://github.com/databrickslabs/dqx/pull/1666)).
- Fixed a race between Save and Submit on collections, and the reset-database dialog no longer closes early ([#1666](https://github.com/databrickslabs/dqx/pull/1666)).
- Table Test results span the page, scroll both ways under a sticky header, and have a column picker ([#1692](https://github.com/databrickslabs/dqx/pull/1692)).
- In Edit view, the Actions column can be hidden and stays pinned last. The View changes and Revert icons now highlight on hover in dark mode ([#1729](https://github.com/databrickslabs/dqx/pull/1729)).
- Pass-threshold breach markers on multi-table trend charts are drawn on the breaching table's own point ([#1682](https://github.com/databrickslabs/dqx/pull/1682), [#1684](https://github.com/databrickslabs/dqx/issues/1684)).

### Packaging and deployment

- Upgraded orval to 8.48.0, which clears the npm audit advisories in the frontend build tooling ([#1742](https://github.com/databrickslabs/dqx/pull/1742)).
- Building Studio from source now needs Node.js 22.18 or newer (was 18). `app/package.json` declares this in `engines`, so `make app-install` fails early on an older Node.
- Added a Playwright suite that runs against a deployed Studio as a pre-release check. It covers setup, smoke, accessibility and customer journeys (`make app-e2e PROFILE=<profile>`) ([#1659](https://github.com/databrickslabs/dqx/pull/1659)).

## 0.1.2

### Fixes

- Approving a monitored table no longer deletes every other table's approved checks. Cleanup now only touches the table being submitted ([#1640](https://github.com/databrickslabs/dqx/pull/1640), fixes [#1639](https://github.com/databrickslabs/dqx/issues/1639)).

### Packaging and deployment

- Studio no longer follows DQX Core automatically. It pins a published DQX (0.17.0), and the app and the task runner use that same version on both DAB and Marketplace. Before this, the Marketplace lock stayed on 0.16.0 while the runner pin moved to 0.17.x ([#1647](https://github.com/databrickslabs/dqx/pull/1647)).
- The pin now changes only in a Studio release, together with the Marketplace lock. `make fmt` no longer bumps it.
- DAB builds now ship the same pinned `pyproject.toml` and lock as Marketplace. DQX is no longer bundled into the build from the local checkout.
- The app starts with `uv run --frozen`.
- The build fails if the lock's DQX version doesn't match `dqx_version`.
- Updated `litellm` to 1.96.2, which clears 17 Dependabot alerts on the Marketplace lock.
- Required `certifi>=2026.10.19`, which drops the distrusted eMudhra root certificate ([#1632](https://github.com/databrickslabs/dqx/issues/1632)).
