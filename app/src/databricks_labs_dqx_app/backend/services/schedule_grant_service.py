"""ScheduleGrantService — grant the schedulers SELECT on scheduled tables (Task 12).

Interactive "Run now" reads the user's table through an OBO-created view, so it
works. A **scheduled** run has no OBO token and reads the source table as a
service principal, so without an explicit grant the scheduled run fails with a
permission error. When a user sets up a schedule on a table (table page) or a
collection (all its tables) we therefore GRANT ``SELECT`` on each source table
— using the caller's OBO token — to the SP identities that scheduled runs read
as:

* the **app SP** — *essential*. For the table-page and collection-page
  schedules the scheduler creates the temp view as the app SP (see
  ``backend/app.py`` — the scheduler's ``ViewService`` is built with SP
  credentials on both legs), so the app SP needs ``SELECT`` on the *source*
  table. Its application id comes from ``DATABRICKS_CLIENT_ID`` (injected into a
  deployed App) and falls back to the SP's own ``current_user.me()``.
* the **task-runner SP** — *required*. Covers the scope-config ``/schedules``
  path where the run reads the raw table as the job's ``run_as`` identity. Its
  application id is not in the app environment; it is derived at runtime from
  ``jobs.get(job_id).settings.run_as.service_principal_name``. If that
  derivation fails or is absent the schedule is blocked.

A table both schedulers can already read needs no grant, so the caller only has
to be able to read it themselves instead of holding ``MANAGE``. The app SP's
access is probed; the task-runner SP's ``SELECT`` is inspected (direct, inherited
from the schema or catalog, through a group, or by ownership). An administrator
can therefore grant both schedulers read access once, for example to a group at
schema level, and readers schedule without ``MANAGE``. The caller's own read
access is required on that path: otherwise app-level edit rights would let a
user schedule runs whose results expose a table Unity Catalog doesn't let them
read. A caller with grant authority can always give themselves read access.

Grant authority is ownership of the table, its schema or its catalog, or
``MANAGE`` on any of them, held directly or through a group. Groups the caller
belongs to indirectly (nested groups) are checked with *is_account_group_member*,
because SCIM lists only direct memberships.

Caller authority inspection and grants use OBO SQL. Source-parent privileges
for both scheduler identities are inspected using the app's effective-grants
API, falling back to caller SQL, without impersonating the runner. Missing
USE CATALOG or USE SCHEMA is never granted on save: the preflight lists the
statements, and only an explicit request (:meth:`ScheduleGrantService.apply_missing_grants`)
runs them, as the signed-in user. The grant is issued as a SQL
``GRANT`` on the app's warehouse: the App's OBO token only carries read-only
Unity Catalog API scopes, so the grants REST API rejects it, while the ``sql``
scope lets the user run the statement under their own privileges. A user who cannot grant (no
``MANAGE`` privilege and not an owner — directly or via a group they belong to)
is hard-blocked, and we surface the users/groups that *do* hold ``MANAGE`` so
the UI can ask one of them to set the schedule up instead.
"""

import asyncio
import json
import logging
import os
import re
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from collections.abc import Callable
from typing import Literal

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, PermissionDenied
from databricks.sdk.service.catalog import CatalogType
from databricks.sdk.service.iam import ServicePrincipal
from databricks.sdk.service.sql import StatementResponse, StatementState

from databricks_labs_dqx_app.backend.rule_test_sql import find_table_refs
from databricks_labs_dqx_app.backend.setup.grant_application import run_grant_statements
from databricks_labs_dqx_app.backend.setup.models import GrantErrorCode
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor
from databricks_labs_dqx_app.backend.sql_utils import (
    escape_sql_string_strict,
    quote_fqn,
    quote_ident,
    validate_fqn,
    validate_identifier,
)

logger = logging.getLogger(__name__)

# Upper bound on concurrent read-probe statements per request, so a large
# collection can't flood the app warehouse.
_PROBE_CONCURRENCY = 8


class CannotManageError(Exception):
    """Raised when the OBO caller cannot grant on a table (no MANAGE / ownership).

    Carries the ``manage_holders`` list so the route can return it to the UI —
    the users/groups the caller should ask to set the schedule up instead.
    """

    def __init__(self, fqn: str, manage_holders: list[dict[str, str]]) -> None:
        self.fqn = fqn
        self.manage_holders = manage_holders
        super().__init__(f"You do not have permission to grant SELECT on '{fqn}'.")


class StatementFailedError(RuntimeError):
    """The warehouse ran the statement and rejected it (e.g. permission denied, table not found)."""


class WarehouseUnavailableError(RuntimeError):
    """The warehouse gave no definitive answer (cold start, timeout, cancelled, no status).

    Transient: callers should ask the user to retry rather than treat the
    statement's target as inaccessible.
    """


InspectionFailureReason = Literal["warehouse", "permissions", "configuration"]


class PrivilegeInspectionError(WarehouseUnavailableError):
    """Privileges or scheduler identities could not be verified, not a confirmed denial.

    *reason* says what went wrong, so the caller knows who can fix it: ``"warehouse"``
    when the SQL warehouse or the platform gave no usable answer (retry),
    ``"permissions"`` when the caller can't read the permissions (ask the table's owner),
    and ``"configuration"`` when Studio's own setup is incomplete, for example the
    scheduler service principals can't be resolved (ask a Studio administrator).
    """

    def __init__(self, message: str, *, reason: InspectionFailureReason = "permissions") -> None:
        super().__init__(message)
        self.reason: InspectionFailureReason = reason


def inspection_failure_reason(error: WarehouseUnavailableError) -> InspectionFailureReason:
    """Return why access couldn't be checked; a bare warehouse error is always ``"warehouse"``."""
    if isinstance(error, PrivilegeInspectionError):
        return error.reason
    return "warehouse"


WAREHOUSE_UNAVAILABLE_DETAIL = (
    "The SQL warehouse is starting up or unavailable, so table access could not be checked. Try again in a moment."
)

_INSPECTION_FAILURE_DETAILS: dict[InspectionFailureReason, str] = {
    "warehouse": WAREHOUSE_UNAVAILABLE_DETAIL,
    "permissions": (
        "Studio couldn't read the permissions on one or more of these tables, so it can't tell whether you can "
        "set up this schedule. Try again, or ask the table's owner to set it up."
    ),
    "configuration": (
        "Studio couldn't check schedule permissions because its setup is incomplete (for example, it can't find "
        "the task-runner job's service principal). Ask a Studio administrator to check the setup page."
    ),
}


def inspection_failure_detail(error: WarehouseUnavailableError) -> str:
    """Return the user-facing explanation for an inconclusive schedule access check."""
    return _INSPECTION_FAILURE_DETAILS[inspection_failure_reason(error)]


def manage_block_detail(blocked: list[tuple[str, list[dict[str, str]]]]) -> dict[str, object]:
    """Build the structured 403 detail for a schedule save blocked on MANAGE.

    Kept here (framework-free) so all three schedule-save routes surface an
    identical shape: a machine-readable ``code`` plus the blocked tables and,
    for each, the users/groups that hold MANAGE (whom to ask instead).
    """
    return {
        "code": "cannot_manage_schedule_tables",
        "message": (
            "You do not have permission to grant the scheduler read access to "
            "one or more tables. Ask an administrator to apply any listed parent grants, "
            "or a table owner or MANAGE holder to grant SELECT."
        ),
        "tables": [
            {
                "fqn": fqn,
                "manage_holders": holders,
                **(
                    {"remediation": [h["remediation"] for h in holders if "remediation" in h]}
                    if any("remediation" in h for h in holders)
                    else {}
                ),
            }
            for fqn, holders in blocked
        ],
    }


@dataclass
class TablePreflight:
    """Per-table result of the schedule preflight.

    *missing_grants* lists the catalog and schema usage grants the scheduler service
    principals still need; it is non-empty only when that is what blocks the schedule.
    *unverified_reason* says why access couldn't be checked (see
    :class:`PrivilegeInspectionError`).
    """

    fqn: str
    can_manage: bool
    manage_holders: list[dict[str, str]]
    access_unverified: bool = False
    missing_grants: list[dict[str, str]] = field(default_factory=list)
    unverified_reason: InspectionFailureReason | None = None


@dataclass(frozen=True)
class ScheduleGrantFailure:
    """A missing scheduler grant that could not be run, with a sanitized error code.

    Args:
        fqn: First requested table that needed the grant.
        statement: The GRANT statement, as the preflight showed it.
        error_code: *permission_denied*, *not_found*, *warehouse_unavailable* or *unknown*.
    """

    fqn: str
    statement: str
    error_code: GrantErrorCode


@dataclass(frozen=True)
class ScheduleGrantApplication:
    """Outcome of running the missing scheduler grants as the signed-in user.

    Args:
        preflight: A fresh preflight of the requested tables, taken after the grants ran.
        applied: Number of statements that ran successfully.
        total: Number of distinct statements attempted.
        failed: Statements that failed.
        recheck_failed: The check after the grants couldn't run, so *preflight* is
            the one taken before them.
    """

    preflight: list[TablePreflight]
    applied: int
    total: int
    failed: tuple[ScheduleGrantFailure, ...]
    recheck_failed: bool = False


def _is_safe_literal(name: str) -> bool:
    """True iff *name* passes the identifier allowlist, so it can't break out of a SQL string literal."""
    try:
        validate_identifier(name)
    except ValueError:
        return False
    return True


def _is_real_three_part_fqn(fqn: str) -> bool:
    """True iff *fqn* is a real three-part UC name (not a synthetic sql-check key).

    Synthetic cross-table SQL checks use the ``__sql_check__/<name>`` prefix and
    have no physical home table, so there is nothing to grant on — those are
    skipped by the gate/grant entirely.
    """
    if not fqn or fqn.startswith("__sql_check__/"):
        return False
    return len(fqn.split(".")) == 3


def reference_table_fqns(table_fqns: list[str], sql_query: str | None, source_fqn: str | None) -> list[str]:
    """Return the tables a rule reads besides its own source table, de-duplicated.

    *table_fqns* are the join targets the low-code builder named. *sql_query* is a raw SQL
    rule's text, whose FROM / JOIN tables are extracted here, so the client never decides
    what gets checked. Only valid three-part names are kept: the ``{{input_view}}`` marker
    and CTE names are never dotted, and a two-part name resolves against the warehouse's
    current catalog, which this check can't know. Matching is case-insensitive.
    """
    candidates = [*table_fqns, *(find_table_refs(sql_query) if sql_query else [])]
    source = (source_fqn or "").strip().casefold()
    out: list[str] = []
    seen: set[str] = set()
    for raw in candidates:
        fqn = raw.strip()
        key = fqn.casefold()
        if key in seen or key == source or not _is_real_three_part_fqn(fqn):
            continue
        try:
            validate_fqn(fqn)
        except ValueError:
            continue
        seen.add(key)
        out.append(fqn)
    return out


# The built-in sample catalog: readable by everyone, and it rejects every permission
# statement (SAMPLE_TABLE_PERMISSIONS), so scheduling one never needs a grant. Only the
# system catalog counts; an ordinary catalog that happens to be named "samples" doesn't.
_SAMPLES_CATALOG = "samples"

# Privileges that cover everything on a securable. OWN and OWNERSHIP are the names SHOW GRANTS
# reports for ownership (the SDK's Privilege enum has no such member), so they stay.
_ALL_OR_OWNERSHIP_PRIVILEGES = frozenset({"ALL_PRIVILEGES", "OWN", "OWNERSHIP"})
_READ_PRIVILEGES = frozenset({"SELECT"}) | _ALL_OR_OWNERSHIP_PRIVILEGES
# Privileges that let a principal re-grant on a securable and everything below it.
# ALL PRIVILEGES alone does not confer re-grant in Unity Catalog.
_GRANT_AUTHORITY_PRIVILEGES = frozenset({"MANAGE", "OWN", "OWNERSHIP"})
# Upper bound on groups checked for nested membership in one statement. Beyond it the
# remaining groups are not checked, which can only deny (the UI then names the holders).
_MAX_MEMBERSHIP_CHECKS = 100


# A service principal appears in UC grants as its application id: a bare UUID.
_UUID_RE = re.compile(r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}", re.IGNORECASE)


class ScheduleGrantService:
    """Check grantability and grant SELECT to the scheduler SPs, all via OBO."""

    def __init__(
        self,
        obo_ws: WorkspaceClient,
        sp_ws: WorkspaceClient,
        job_id: str,
        warehouse_id: str = "",
    ) -> None:
        self._obo = obo_ws
        self._sp_ws = sp_ws
        self._job_id = (job_id or "").strip()
        self._warehouse_id = (warehouse_id or "").strip()
        self.clear_caches()

    def clear_caches(self) -> None:
        """Forget everything this service has looked up, so the next check reads it all again.

        The service memoizes identities, read probes and grants for one request. Clear them
        after changing grants, so a check that follows sees the change.
        """
        self._scheduler_can_read_cache: dict[str, bool] = {}
        self._user_can_read_cache: dict[str, bool] = {}
        # Per-request memoization of the (otherwise per-table) identity lookups.
        # The service is constructed per request (see ``get_schedule_grant_service``),
        # so caching here scopes each identity round-trip to a single request —
        # ``current_user.me()`` / ``jobs.get`` fire once, not once per table.
        self._caller_identity_cache: tuple[str, set[str]] | None = None
        self._app_sp_id_cache: str | None = None
        self._app_sp_id_cached: bool = False
        self._task_runner_sp_id_cache: str | None = None
        self._task_runner_sp_id_cached: bool = False
        # First inconclusive warehouse answer this request. Later probes fail
        # fast with it instead of each waiting out their own deadline.
        self._warehouse_unavailable: WarehouseUnavailableError | None = None
        self._parent_blocks: dict[str, list[dict[str, str]]] = {}
        self._owner_inspection_failed: set[str] = set()
        self._scheduler_principals_cache: dict[str, set[str]] = {}
        self._service_principal_cache: dict[str, ServicePrincipal | None] = {}
        self._builtin_samples: bool | None = None
        # Instance-local only: the dependency factory creates a fresh service
        # per request. Unknown results stay errors, never confirmed denials.
        self._parent_usage_cache: dict[tuple[str, str, str], bool | PrivilegeInspectionError] = {}
        self._parent_owner_cache: dict[tuple[WorkspaceClient, str, str], str | None | PrivilegeInspectionError] = {}
        self._grant_authority_cache: dict[str, list[str]] = {}
        self._group_membership_cache: dict[str, bool] = {}
        self._principal_select_cache: dict[tuple[str, str], bool] = {}

    # ------------------------------------------------------------------
    # SP identity resolution
    # ------------------------------------------------------------------

    def app_sp_id(self) -> str:
        """Return the app service principal's application (client) id.

        Prefers ``DATABRICKS_CLIENT_ID`` (injected into a deployed Databricks
        App) and falls back to the SP's own SCIM ``me()`` for local dev.
        Memoized per request so the ``me()`` fallback is not re-issued per table.
        """
        if not self._app_sp_id_cached:
            self._app_sp_id_cache = self._resolve_app_sp_id()
            self._app_sp_id_cached = True
        return self._app_sp_id_cache or ""

    def _resolve_app_sp_id(self) -> str:
        env_id = (os.environ.get("DATABRICKS_CLIENT_ID") or "").strip()
        if env_id:
            return env_id
        try:
            me = self._sp_ws.current_user.me()
            return (me.user_name or me.id or "").strip()
        except Exception:  # pragma: no cover - defensive
            logger.warning("Could not resolve app SP identity via current_user.me()", exc_info=True)
            return ""

    def task_runner_sp_id(self) -> str | None:
        """Derive the task-runner SP's application id from the job's ``run_as``.

        Returns ``None`` when no job id is configured or the job's
        ``run_as`` cannot be read. Schedule gates must reject that case. Memoized
        per request so ``jobs.get`` fires once, not once per table.
        """
        if not self._task_runner_sp_id_cached:
            self._task_runner_sp_id_cache = self._resolve_task_runner_sp_id()
            self._task_runner_sp_id_cached = True
        return self._task_runner_sp_id_cache

    def _resolve_task_runner_sp_id(self) -> str | None:
        if not self._job_id:
            return None
        try:
            job = self._sp_ws.jobs.get(int(self._job_id))
        except Exception:
            logger.warning("Could not derive task-runner SP id from job id", exc_info=True)
            return None
        run_as = getattr(getattr(job, "settings", None), "run_as", None)
        spn = getattr(run_as, "service_principal_name", None)
        return spn.strip() if spn else None

    def prime_caller_identity(self) -> None:
        """Resolve and cache the OBO caller identity once (before concurrent gates).

        Fanning the per-table ``user_can_manage`` checks out across threads would
        otherwise let several of them race into :meth:`_caller_identity` before
        the cache is populated, re-issuing ``current_user.me()``. Priming it once,
        serially, guarantees exactly one identity round-trip per request.
        """
        self._caller_identity()

    def prime_scheduler_sp_identities(self) -> None:
        """Resolve and cache both scheduler SP identities once (before concurrent grants)."""
        self.app_sp_id()
        self.task_runner_sp_id()

    # ------------------------------------------------------------------
    # Caller identity + ownership
    # ------------------------------------------------------------------

    def _caller_identity(self) -> tuple[str, set[str]]:
        """Return the OBO caller's ``(user_name, principal_set)`` (lowercased).

        Memoized per request — see :meth:`prime_caller_identity`.
        """
        if self._caller_identity_cache is None:
            self._caller_identity_cache = self._resolve_caller_identity()
        return self._caller_identity_cache

    def _resolve_caller_identity(self) -> tuple[str, set[str]]:
        """Compute the OBO caller's ``(user_name, principal_set)`` (lowercased).

        The principal set includes the user name, any registered emails, and
        every group the user belongs to — by both display name and SCIM id — so
        an owner or grant that names any of those identities matches. Group
        membership is what lets group-inherited ``MANAGE`` / ownership count.
        ``user_name`` is returned separately so the effective-privileges lookup
        can filter to the caller specifically. Both are empty on failure.
        """
        principals: set[str] = set()
        try:
            me = self._obo.current_user.me()
        except Exception:
            raise PrivilegeInspectionError(
                "Could not resolve the caller identity for grant inspection.", reason="configuration"
            ) from None
        user_name = (me.user_name or "").strip().lower()
        if user_name:
            principals.add(user_name)
        for email in me.emails or []:
            if email.value:
                principals.add(email.value.strip().lower())
        for group in me.groups or []:
            if group.display:
                principals.add(group.display.strip().lower())
            if group.value:
                principals.add(group.value.strip().lower())
        return user_name, principals

    def _owners(self, fqn: str) -> list[str]:
        """Return the owners of the table and its parent schema/catalog (lowercased).

        An owner of any containing securable can grant on the table, so we walk
        up the hierarchy. Each read is best-effort — a missing read simply
        contributes no owner rather than failing the whole check.
        """
        catalog, schema, _table = fqn.split(".", 2)
        owners: list[str] = []

        def _add(owner: str | None) -> None:
            if owner:
                owners.append(owner.strip().lower())

        try:
            _add(self._obo.tables.get(fqn).owner)
        except Exception:
            self._owner_inspection_failed.add(fqn)
            logger.debug("Could not read table owner for manage check", exc_info=True)
        try:
            _add(self._parent_owner_name(self._obo, "SCHEMA", f"{catalog}.{schema}"))
        except Exception:
            self._owner_inspection_failed.add(fqn)
            logger.debug("Could not read schema owner for manage check", exc_info=True)
        try:
            _add(self._parent_owner_name(self._obo, "CATALOG", catalog))
        except Exception:
            self._owner_inspection_failed.add(fqn)
            logger.debug("Could not read catalog owner for manage check", exc_info=True)
        return owners

    # ------------------------------------------------------------------
    # Effective privileges
    # ------------------------------------------------------------------

    def _show_grants(self, kind: str, name: str, principal: str | None = None) -> list[dict[str, str]]:
        """Inspect grants with the supported OBO sql scope, reading every chunk.

        Once the warehouse has failed to answer in this request, later inspections fail
        straight away instead of each waiting out the warehouse deadline again.
        """
        if not self._warehouse_id:
            raise PrivilegeInspectionError(
                "A SQL warehouse is required to inspect schedule permissions.", reason="configuration"
            )
        if self._warehouse_unavailable is not None:
            raise PrivilegeInspectionError(
                "The SQL warehouse didn't answer while inspecting schedule privileges.", reason="warehouse"
            )
        for part in name.split("."):
            validate_identifier(part)
        if principal:
            validate_identifier(principal)
        subject = f" {quote_ident(principal)}" if principal else ""
        try:
            resp = self._run_sql(self._obo, f"SHOW GRANTS{subject} ON {kind} {quote_fqn(name)}")
            if not resp.manifest or not resp.manifest.schema or not resp.result or resp.manifest.truncated:
                raise PrivilegeInspectionError("The SQL warehouse returned incomplete grant inspection results.")
            columns = [(column.name or "").casefold() for column in resp.manifest.schema.columns or []]
            if not {"principal", "actiontype"}.issubset(columns) or len(set(columns)) != len(columns):
                raise PrivilegeInspectionError("The SQL warehouse returned an unknown grant result schema.")
            rows: list[dict[str, str]] = []
            chunk = resp.result
            seen: set[int] = set()
            while True:
                for row in chunk.data_array or []:
                    if len(row) != len(columns):
                        raise PrivilegeInspectionError("The SQL warehouse returned an incomplete grant row.")
                    rows.append(dict(zip(columns, row)))
                index = chunk.next_chunk_index
                if index is None:
                    return rows
                if index in seen or not resp.statement_id:
                    raise PrivilegeInspectionError("The SQL warehouse returned incomplete grant chunks.")
                seen.add(index)
                chunk = self._obo.statement_execution.get_statement_result_chunk_n(resp.statement_id, index)
        except PrivilegeInspectionError:
            raise
        except (StatementFailedError, PermissionDenied, NotFound, ValueError):
            # The warehouse answered and rejected the inspection: the caller can't read these grants.
            raise PrivilegeInspectionError(
                "Could not inspect schedule privileges. Verify as an owner, MANAGE or READ METADATA holder, "
                "or metastore administrator with CAN_USE on the SQL warehouse and parent usage privileges."
            ) from None
        except Exception as e:
            # No definitive answer (cold or restarting warehouse, 5xx, timeout): transient, like _probe_read.
            self._warehouse_unavailable = (
                e if isinstance(e, WarehouseUnavailableError) else WarehouseUnavailableError(str(e))
            )
            raise PrivilegeInspectionError(
                "The SQL warehouse didn't answer while inspecting schedule privileges.", reason="warehouse"
            ) from None

    def _effective_privileges(self, kind: str, name: str, principal: str, satisfying: frozenset[str]) -> set[str]:
        """Inspect a principal's effective privileges on a securable (*kind* is CATALOG, SCHEMA or TABLE).

        Reads via the app's REST grants API, falling back to the caller's SQL. *satisfying* names the
        privileges the caller needs. Direct grants that include one of them are returned as they are;
        otherwise group-granted privileges are merged in, so a SELECT granted to a group isn't lost
        behind a direct USE SCHEMA.

        The REST response is already filtered to *principal* by the server: each assignment is named
        after the principal or the group (including nested groups) that holds the privilege, so every
        assignment counts.
        """
        privileges: set[str] = set()
        page_token: str | None = None
        seen: set[str] = set()
        try:
            while True:
                resp = self._sp_ws.grants.get_effective(kind.lower(), name, principal=principal, page_token=page_token)
                for assignment in resp.privilege_assignments or []:
                    privileges.update(p.privilege.value for p in assignment.privileges or [] if p.privilege is not None)
                page_token = resp.next_page_token
                if not page_token:
                    return privileges
                if page_token in seen:
                    raise PrivilegeInspectionError("Incomplete effective grant pagination.")
                seen.add(page_token)
        except Exception:
            # Never accept a partial REST result after an inspection failure.
            # A principal-filtered SHOW GRANTS is resolved by the server: rows name the
            # principal or the group (including nested groups) holding each privilege, and
            # include privileges inherited from parents. Every row therefore counts, which
            # matters because a non-admin app SP can't read another SP's group memberships.
            rows = self._show_grants(kind, name, principal)
            direct = {row["actiontype"].upper().replace(" ", "_") for row in rows}
            if direct & satisfying:
                return direct
            principals = self._scheduler_principals(principal)
            # A principal-filtered SHOW may omit grants to its groups. Inspect
            # all assignments and match only independently verified membership.
            return direct | {
                row["actiontype"].upper().replace(" ", "_")
                for row in self._show_grants(kind, name)
                if row["principal"].strip().casefold() in principals
            }

    def _is_builtin_sample_table(self, fqn: str) -> bool:
        """Return whether *fqn* is in the built-in ``samples`` system catalog (checked once per request).

        A failed lookup counts as not built-in, so the table goes through the normal checks.
        """
        if fqn.split(".", 1)[0].casefold() != _SAMPLES_CATALOG:
            return False
        if self._builtin_samples is None:
            try:
                catalog_type = self._sp_ws.catalogs.get(_SAMPLES_CATALOG).catalog_type
            except Exception:
                logger.debug("Could not read the samples catalog type", exc_info=True)
                catalog_type = None
            self._builtin_samples = catalog_type == CatalogType.SYSTEM_CATALOG
        return self._builtin_samples

    def _service_principal(self, application_id: str) -> ServicePrincipal | None:
        """Look up a service principal by application id once per request, with app credentials.

        Returns None unless exactly one service principal matches. Lookup errors propagate
        and are not cached.
        """
        if application_id not in self._service_principal_cache:
            matches = [
                sp
                for sp in self._sp_ws.service_principals.list(filter=f"applicationId eq {json.dumps(application_id)}")
                if (sp.application_id or "").casefold() == application_id.casefold()
            ]
            self._service_principal_cache[application_id] = matches[0] if len(matches) == 1 else None
        return self._service_principal_cache[application_id]

    def service_principal_name(self, application_id: str) -> str:
        """Return a service principal's display name, or *application_id* when it can't be read.

        Unity Catalog names a service principal by its application id, which means
        nothing to the people reading Studio's messages.
        """
        try:
            sp = self._service_principal(application_id.strip())
        except Exception:
            logger.debug("Could not read a service principal display name", exc_info=True)
            sp = None
        return ((sp.display_name or "").strip() if sp else "") or application_id

    def _scheduler_principals(self, principal: str) -> set[str]:
        """Resolve scheduler group membership with app credentials, never OBO impersonation."""
        if principal not in self._scheduler_principals_cache:
            try:
                sp = self._service_principal(principal)
            except Exception:
                sp = None
            if sp is None:
                raise PrivilegeInspectionError(
                    "Scheduler group membership could not be verified.", reason="configuration"
                )
            self._scheduler_principals_cache[principal] = {principal.casefold()} | {
                value.strip().casefold() for group in sp.groups or [] for value in (group.display, group.value) if value
            }
        return self._scheduler_principals_cache[principal]

    def _parent_owner(self, kind: str, name: str, principal: str) -> bool:
        """Check ownership of the exact securable (TABLE, SCHEMA or CATALOG), without impersonating the runner."""
        inspected = False
        owners: set[str] = set()
        for ws in (self._sp_ws, self._obo):
            try:
                owner = self._parent_owner_name(ws, kind, name)
                inspected = True
                if owner and owner.strip().casefold() == principal.casefold():
                    return True
                if owner:
                    owners.add(owner.strip().casefold())
            except Exception:
                continue
        if not inspected:
            raise PrivilegeInspectionError("Could not inspect source-parent ownership.")
        return bool(owners and owners.intersection(self._scheduler_principals(principal)))

    def _parent_owner_name(self, ws: WorkspaceClient, kind: str, name: str) -> str | None:
        """Read each parent's owner once per client in this request."""
        key = (ws, kind, name)
        if key not in self._parent_owner_cache:
            try:
                if kind == "CATALOG":
                    self._parent_owner_cache[key] = ws.catalogs.get(name).owner
                elif kind == "SCHEMA":
                    self._parent_owner_cache[key] = ws.schemas.get(name).owner
                else:
                    self._parent_owner_cache[key] = ws.tables.get(name).owner
            except Exception:
                # A failed metadata lookup must not look like an ownerless parent.
                self._parent_owner_cache[key] = PrivilegeInspectionError("Could not inspect source-parent ownership.")
        owner = self._parent_owner_cache[key]
        if isinstance(owner, PrivilegeInspectionError):
            raise owner
        return owner

    def _parent_has_usage(self, kind: str, name: str, principal: str, required: str) -> bool:
        """Memoize complete usage decisions, including unknowns, for this request."""
        key = (kind, name, principal)
        cached = self._parent_usage_cache.get(key)
        if isinstance(cached, PrivilegeInspectionError):
            raise cached
        if cached is not None:
            return cached
        try:
            try:
                privileges = self._effective_privileges(
                    kind, name, principal, frozenset({required}) | _ALL_OR_OWNERSHIP_PRIVILEGES
                )
            except PrivilegeInspectionError:
                # Positive ownership still proves usage when grant inspection fails.
                if not self._parent_owner(kind, name, principal):
                    raise
                allowed = True
            else:
                allowed = (
                    required in privileges
                    or bool(privileges.intersection(_ALL_OR_OWNERSHIP_PRIVILEGES))
                    or self._parent_owner(kind, name, principal)
                )
        except PrivilegeInspectionError as error:
            self._parent_usage_cache[key] = error
            raise
        self._parent_usage_cache[key] = allowed
        return allowed

    def _scheduler_identities(self) -> tuple[str, str]:
        """Return the (app SP, task-runner SP) application ids, validated for use in SQL.

        Raises :class:`PrivilegeInspectionError` (``configuration``) when either is unknown.
        """
        app_id = self.app_sp_id()
        if not app_id:
            raise PrivilegeInspectionError(
                "Could not resolve the app service principal identity.", reason="configuration"
            )
        try:
            validate_identifier(app_id)
        except ValueError:
            raise PrivilegeInspectionError(
                "The app service principal identity is invalid.", reason="configuration"
            ) from None
        return app_id, self._task_runner_principal()

    def _missing_usage_grants(self, fqn: str, principals: tuple[str, ...]) -> list[dict[str, str]]:
        """List the USE CATALOG / USE SCHEMA grants *principals* lack on the parents of *fqn*."""
        catalog, schema, _table = fqn.split(".", 2)
        missing: list[dict[str, str]] = []
        for principal in dict.fromkeys(principals):
            for kind, name, required in (
                ("CATALOG", catalog, "USE_CATALOG"),
                ("SCHEMA", f"{catalog}.{schema}", "USE_SCHEMA"),
            ):
                if self._parent_has_usage(kind, name, principal, required):
                    continue
                missing.append(
                    {
                        "principal": principal,
                        "type": "service_principal",
                        "privilege": required,
                        "securable_type": kind,
                        "securable": name,
                        "remediation": (f"GRANT {required} ON {kind} {quote_fqn(name)} TO {quote_ident(principal)};"),
                    }
                )
        return missing

    def _require_source_parents(self, fqn: str) -> bool:
        """Require parent usage for both identities; record precise admin remediation."""
        app_id, runner_id = self._scheduler_identities()
        missing = self._missing_usage_grants(fqn, (app_id, runner_id))
        self._parent_blocks[fqn] = missing
        return not missing

    @staticmethod
    def _classify_principal(principal: str) -> str:
        """Best-effort principal classification for display in the warning card.

        A service principal holds UC grants under its **application id** — a
        bare UUID with no ``@`` — so an "@"/else split mislabels it as a group
        and the warning card then tells the blocked user to go ask a "group"
        that cannot act on the request. UUID-shaped principals are therefore
        reported as service principals.
        """
        if _UUID_RE.fullmatch(principal.strip()):
            return "service_principal"
        return "user" if "@" in principal else "group"

    # ------------------------------------------------------------------
    # Public checks
    # ------------------------------------------------------------------

    def user_can_manage(self, fqn: str) -> bool:
        """Return whether the OBO caller can GRANT on *fqn*.

        A caller can grant if they own the table (or a containing schema/catalog)
        or hold ``MANAGE`` — directly, inherited from a parent securable, or via
        a group they belong to. ``ALL PRIVILEGES`` alone does *not* confer
        re-grant in Unity Catalog, so only ``MANAGE`` (and ownership) count.
        Synthetic (non-real) FQNs return ``False``.

        ``False`` is returned only when every check gave a definite answer. When the
        nested-group membership check fails, can't cover every holder, or ownership
        couldn't be read, this raises :class:`PrivilegeInspectionError` instead: a member
        of a nested group must not be told they lack access. Callers report that as
        unverified (preflight) or as a retryable 503 (save), not as a denial.
        """
        validate_fqn(fqn)
        if not _is_real_three_part_fqn(fqn):
            return False

        _user_name, principals = self._caller_identity()
        if not principals:
            raise PrivilegeInspectionError(
                "Could not resolve the caller identity for grant inspection.", reason="configuration"
            )

        # Owners of the table or a parent, then MANAGE holders on the table or a parent.
        authorities = [owner for owner in self._owners(fqn) if owner]
        if any(owner in principals for owner in authorities):
            return True
        grantees = [who.lower() for who in self._grant_authority_grantees(fqn)]
        if any(who in principals for who in grantees):
            return True
        # SCIM lists only direct groups, so authority held by a parent group is checked in UC.
        if self._caller_in_any_group([*self._grant_authority_grantees(fqn), *authorities], principals):
            return True
        if fqn in self._owner_inspection_failed:
            raise PrivilegeInspectionError("Could not inspect ownership to verify grant authority.")
        return False

    def _grant_authority_grantees(self, fqn: str) -> list[str]:
        """Return the principals holding MANAGE (or ownership) on *fqn*, its schema or its catalog.

        MANAGE on a schema or catalog covers every table below it, and the table's own
        SHOW GRANTS lists only grants made directly on the table, so the parents are read
        too. A parent whose grants the caller can't read contributes nothing (the caller
        then can't hold MANAGE there either); a warehouse that doesn't answer still fails.
        Memoized per request; names keep their original case for display.
        """
        if fqn not in self._grant_authority_cache:
            catalog, schema, _table = fqn.split(".", 2)
            grantees: list[str] = []
            for kind, name in (("TABLE", fqn), ("SCHEMA", f"{catalog}.{schema}"), ("CATALOG", catalog)):
                try:
                    rows = self._show_grants(kind, name)
                except PrivilegeInspectionError as error:
                    if kind == "TABLE" or error.reason != "permissions":
                        raise
                    logger.debug("Could not read parent grants for the manage check", exc_info=True)
                    continue
                grantees.extend(
                    row["principal"].strip()
                    for row in rows
                    if row["principal"].strip()
                    and row["actiontype"].upper().replace(" ", "_") in _GRANT_AUTHORITY_PRIVILEGES
                )
            self._grant_authority_cache[fqn] = list(dict.fromkeys(grantees))
        return self._grant_authority_cache[fqn]

    def _caller_in_any_group(self, candidates: list[str], principals: set[str]) -> bool:
        """Return whether the OBO caller belongs, directly or through nested groups, to any group in *candidates*.

        Uses *is_account_group_member*, which Unity Catalog evaluates for the session user
        including indirect membership; Unity Catalog grants only go to account groups. Grant
        listings don't say whether a principal is a user or a group, and account groups can
        have email-shaped names, so only UUID-shaped service principals are skipped; checking
        a user's name is harmless (it is never a group the caller belongs to). Email-shaped
        names are checked after the rest so they can't push plain group names past the cap.
        Names already matched directly are skipped. A name that can't be a safe SQL literal,
        or one past the cap, can't be checked: when no checked group matches, that leaves the
        answer unknown, so it raises rather than denying. Raises
        :class:`PrivilegeInspectionError` when the check is rejected or incomplete, so an
        unknown answer never reads as a denial.
        """
        # Keep each name's original case for the check (the first spelling wins); match on lowercase.
        spellings: dict[str, str] = {}
        for candidate in candidates:
            spellings.setdefault(candidate.strip().lower(), candidate.strip())
        eligible = [
            (key, name)
            for key, name in spellings.items()
            if key
            and key not in principals
            and key not in self._group_membership_cache
            and not _UUID_RE.fullmatch(name)
        ]
        checkable = sorted(
            [(key, name) for key, name in eligible if _is_safe_literal(name)], key=lambda item: "@" in item[1]
        )
        groups = checkable[:_MAX_MEMBERSHIP_CHECKS]
        unsupported_names = len(eligible) - len(checkable)
        past_cap = len(checkable) - len(groups)
        if groups and self._warehouse_id:
            if self._warehouse_unavailable is not None:
                raise self._warehouse_unavailable
            columns = ", ".join(
                f"is_account_group_member('{escape_sql_string_strict(name)}') AS m{i}"
                for i, (_key, name) in enumerate(groups)
            )
            try:
                resp = self._run_sql(self._obo, f"SELECT {columns}")
            except (StatementFailedError, PermissionDenied, NotFound, ValueError):
                raise PrivilegeInspectionError("Could not check the caller's group membership.") from None
            except WarehouseUnavailableError as e:
                self._warehouse_unavailable = e
                raise
            except Exception as e:
                # No definitive answer (5xx, network): transient, like _show_grants.
                self._warehouse_unavailable = WarehouseUnavailableError(str(e))
                raise PrivilegeInspectionError(
                    "The SQL warehouse didn't answer while checking group membership.", reason="warehouse"
                ) from None
            row = (resp.result.data_array or [[]])[0] if resp.result else []
            if len(row) != len(groups):
                raise PrivilegeInspectionError("The SQL warehouse returned an incomplete group membership result.")
            for (key, _name), value in zip(groups, row):
                self._group_membership_cache[key] = str(value).strip().lower() == "true"
        if any(self._group_membership_cache.get(c.strip().lower(), False) for c in candidates):
            return True
        if unsupported_names or past_cap:
            # Counts only: the names come from Unity Catalog grants and aren't safe to log.
            logger.warning(
                f"Could not check membership of {unsupported_names + past_cap} principal(s) holding grant "
                f"authority ({unsupported_names} with unsupported names, {past_cap} past the limit of "
                f"{_MAX_MEMBERSHIP_CHECKS}); reporting access as unverified."
            )
            raise PrivilegeInspectionError("Some principals holding grant authority couldn't be checked.")
        return False

    def scheduler_can_read(self, fqn: str) -> bool:
        """Return whether the app SP can already ``SELECT`` from *fqn*.

        Probed by running ``SELECT 1 ... LIMIT 0`` as the app SP, which covers
        ownership, direct and inherited grants, and account-wide access (e.g.
        ``samples``). Any failure — including no warehouse — reads as ``False``
        so the caller falls back to granting. Memoized per request.
        """
        return self._probe_read(self._sp_ws, fqn, self._scheduler_can_read_cache)

    def user_can_read(self, fqn: str) -> bool:
        """Return whether the OBO caller can ``SELECT`` from *fqn* (same probe, as the caller)."""
        return self._probe_read(self._obo, fqn, self._user_can_read_cache)

    def _probe_read(self, ws: WorkspaceClient, fqn: str, cache: dict[str, bool]) -> bool:
        """Probe read access, caching only definitive answers.

        A rejected statement (or a permission/not-found API error) means "not
        readable". Anything else — cold start, timeout, network error — raises
        :class:`WarehouseUnavailableError` uncached, so a transient hiccup is
        never reported to the user as a missing grant. After the first such
        error, the remaining probes in this request re-raise it straight away
        rather than each waiting out the warehouse deadline again.
        """
        if fqn not in cache:
            readable = False
            if self._warehouse_id and _is_real_three_part_fqn(fqn):
                if self._warehouse_unavailable is not None:
                    raise self._warehouse_unavailable
                try:
                    validate_fqn(fqn)
                    self._run_sql(ws, f"SELECT 1 FROM {quote_fqn(fqn)} LIMIT 0")
                    readable = True
                except (StatementFailedError, PermissionDenied, NotFound, ValueError):
                    logger.debug("Read probe denied for %s", fqn, exc_info=True)
                except WarehouseUnavailableError as e:
                    self._warehouse_unavailable = e
                    raise
                except Exception as e:
                    self._warehouse_unavailable = WarehouseUnavailableError(
                        f"Could not verify read access to '{fqn}': {e}"
                    )
                    raise self._warehouse_unavailable from e
            cache[fqn] = readable
        return cache[fqn]

    def prime_read_probes(self, fqns: list[str]) -> None:
        """Run the scheduler and caller read probes for *fqns* concurrently.

        Each probe is a warehouse round-trip, so checking N tables one probe at
        a time costs up to 2N sequential statements. This fills the per-request
        caches in parallel; later checks read from them.
        """
        if not self._warehouse_id:
            return
        targets = [
            f for f in dict.fromkeys(fqns) if f and _is_real_three_part_fqn(f) and not self._is_builtin_sample_table(f)
        ]
        jobs = [(self._sp_ws, f, self._scheduler_can_read_cache) for f in targets] + [
            (self._obo, f, self._user_can_read_cache) for f in targets
        ]
        jobs = [job for job in jobs if job[1] not in job[2]]
        if len(jobs) < 2:
            return
        with ThreadPoolExecutor(max_workers=min(_PROBE_CONCURRENCY, len(jobs))) as pool:
            # Transient failures are re-raised by the per-table checks: nothing
            # was cached for them, and the request is marked unavailable.
            list(pool.map(lambda job: self._probe_read_or_none(*job), jobs))

    def _probe_read_or_none(self, ws: WorkspaceClient, fqn: str, cache: dict[str, bool]) -> bool | None:
        try:
            return self._probe_read(ws, fqn, cache)
        except WarehouseUnavailableError:
            return None

    def _has_separate_task_runner(self) -> bool:
        task_id = self.task_runner_sp_id()
        return bool(task_id) and task_id != self.app_sp_id()

    def _needs_no_grant(self, fqn: str) -> bool:
        """Both schedulers can already read *fqn* and so can the caller — nothing to grant.

        The app SP's and the caller's access are probed. A separate task-runner SP
        can't be probed, so its SELECT (direct, inherited from the schema or catalog,
        through a group, or by ownership) is inspected instead. This lets an
        administrator grant the schedulers read access once, so readers can schedule
        without holding MANAGE.
        """
        self.prime_read_probes([fqn])
        if not (self.scheduler_can_read(fqn) and self.user_can_read(fqn)):
            return False
        return not self._has_separate_task_runner() or self._runner_can_select(fqn)

    def _runner_can_select(self, fqn: str) -> bool:
        """Return whether the task-runner SP can read *fqn* (memoized per request)."""
        runner_id = self._task_runner_principal()
        key = (fqn, runner_id)
        if key not in self._principal_select_cache:
            self._principal_select_cache[key] = self._principal_can_select(fqn, runner_id)
        return self._principal_select_cache[key]

    def can_schedule(self, fqn: str) -> bool:
        """Return whether a schedule on *fqn* can be saved by the OBO caller.

        True when both the scheduler and the caller can already read the table
        (nothing to grant), or the caller can grant the scheduler access.
        Raises :class:`WarehouseUnavailableError` when the read probes were
        inconclusive and the caller also lacks MANAGE, rather than reporting a
        missing grant that may not exist.
        """
        validate_fqn(fqn)
        if not _is_real_three_part_fqn(fqn):
            return False
        if self._is_builtin_sample_table(fqn):
            return True
        if not self._require_source_parents(fqn):
            return False
        try:
            if self._needs_no_grant(fqn):
                return True
        except WarehouseUnavailableError:
            if self.user_can_manage(fqn):
                return True
            raise
        return self.user_can_manage(fqn)

    def manage_holders(self, fqn: str) -> list[dict[str, str]]:
        """Return the users/groups that can grant on *fqn*: MANAGE holders + owners.

        Best-effort — reading the full grant list requires elevated privileges,
        so a caller who lacks them may only see the owners we can read. Each
        entry is ``{"principal": <name>, "type": "user"|"group"|"service_principal"}``
        (type is a display heuristic).
        """
        validate_fqn(fqn)
        holders: dict[str, str] = {}
        if not _is_real_three_part_fqn(fqn):
            return []
        if self._parent_blocks.get(fqn):
            return self._parent_blocks[fqn]

        for owner in self._owners(fqn):
            holders.setdefault(owner, self._classify_principal(owner))

        for who in self._grant_authority_grantees(fqn):
            holders.setdefault(who, self._classify_principal(who))

        return [{"principal": p, "type": t} for p, t in holders.items()]

    def preflight(self, fqns: list[str]) -> list[TablePreflight]:
        """Per-table grantability + manage-holder enumeration for the UI editor."""
        self.prime_read_probes(fqns)
        out: list[TablePreflight] = []
        seen: set[str] = set()
        for fqn in fqns:
            if not fqn or fqn in seen:
                continue
            seen.add(fqn)
            try:
                validate_fqn(fqn)
            except ValueError:
                out.append(TablePreflight(fqn=fqn, can_manage=False, manage_holders=[]))
                continue
            if not _is_real_three_part_fqn(fqn):
                # Synthetic cross-table checks need no source-table grant — never block.
                out.append(TablePreflight(fqn=fqn, can_manage=True, manage_holders=[]))
                continue
            try:
                can_manage = self.can_schedule(fqn)
                missing_grants = [] if can_manage else self._parent_blocks.get(fqn, [])
                # Missing catalog/schema usage blocks the schedule whoever saves it,
                # so report those grants instead of who could grant on the table.
                holders = [] if can_manage or missing_grants else self.manage_holders(fqn)
                # Display names are only shown here, so the save path never looks them up.
                missing_grants = [
                    {**g, "display_name": self.service_principal_name(g["principal"])} for g in missing_grants
                ]
                holders = [
                    {
                        **h,
                        "display_name": (
                            self.service_principal_name(h["principal"])
                            if h["type"] == "service_principal"
                            else h["principal"]
                        ),
                    }
                    for h in holders
                ]
            except WarehouseUnavailableError as e:
                # Report this table as unverified rather than failing the whole
                # preflight, so the other tables still show their grantability.
                out.append(
                    TablePreflight(
                        fqn=fqn,
                        can_manage=False,
                        manage_holders=[],
                        access_unverified=True,
                        unverified_reason=inspection_failure_reason(e),
                    )
                )
                continue
            out.append(
                TablePreflight(fqn=fqn, can_manage=can_manage, manage_holders=holders, missing_grants=missing_grants)
            )
        return out

    # ------------------------------------------------------------------
    # Grant
    # ------------------------------------------------------------------

    def _task_runner_principal(self) -> str:
        """Return the task-runner SP application id, or raise when Studio's setup can't name it."""
        runner_id = self.task_runner_sp_id()
        if not runner_id:
            raise PrivilegeInspectionError(
                "Could not resolve the task-runner service principal identity.", reason="configuration"
            )
        try:
            validate_identifier(runner_id)
        except ValueError:
            raise PrivilegeInspectionError(
                "The task-runner service principal identity is invalid.", reason="configuration"
            ) from None
        return runner_id

    def _principal_can_select(self, fqn: str, principal: str) -> bool:
        """Return whether *principal* can read *fqn*: SELECT or a broader privilege, or owning it.

        Inspected, not probed: only the signed-in caller's and the app SP's access can be
        tested directly, so the runner's grants are read from the grants API. SELECT granted
        on the schema or catalog is inherited by the table; the parents are also read because
        the SQL fallback for the table lists only grants made directly on it. Ownership of the
        table or a parent counts too, as it does for usage.
        """
        catalog, schema, _table = fqn.split(".", 2)
        securables = (("TABLE", fqn), ("SCHEMA", f"{catalog}.{schema}"), ("CATALOG", catalog))
        if any(
            self._effective_privileges(kind, name, principal, _READ_PRIVILEGES).intersection(_READ_PRIVILEGES)
            for kind, name in securables
        ):
            return True
        return any(self._parent_owner(kind, name, principal) for kind, name in securables)

    def _reference_check(self, fqn: str) -> TablePreflight:
        """Check one joined table for the task-runner SP; raises when it can't be verified."""
        runner_id = self._task_runner_principal()
        missing = self._missing_usage_grants(fqn, (runner_id,))
        select_granted = self._principal_can_select(fqn, runner_id)
        if not missing and select_granted:
            return TablePreflight(fqn=fqn, can_manage=True, manage_holders=[])
        can_grant = self.user_can_manage(fqn)
        if not select_granted and can_grant:
            missing.append(
                {
                    "principal": runner_id,
                    "type": "service_principal",
                    "privilege": "SELECT",
                    "securable_type": "TABLE",
                    "securable": fqn,
                    "remediation": f"GRANT SELECT ON TABLE {quote_fqn(fqn)} TO {quote_ident(runner_id)};",
                }
            )
        # Holders are named whenever the caller can't grant a missing SELECT, even alongside
        # missing usage grants, so the author sees both before running anything.
        holders = [] if can_grant or select_granted else self.manage_holders(fqn)
        missing = [{**g, "display_name": self.service_principal_name(g["principal"])} for g in missing]
        holders = [
            {
                **h,
                "display_name": (
                    self.service_principal_name(h["principal"]) if h["type"] == "service_principal" else h["principal"]
                ),
            }
            for h in holders
        ]
        return TablePreflight(fqn=fqn, can_manage=can_grant, manage_holders=holders, missing_grants=missing)

    def reference_preflight(self, fqns: list[str]) -> list[TablePreflight]:
        """Check that the task-runner SP can read each table a rule joins or reads.

        A rule's joined tables are read by the task-runner job as its service principal,
        not the signed-in user, so each needs SELECT for the runner plus USE CATALOG and
        USE SCHEMA on its parents. Missing grants are returned as statements the caller
        can run. A missing SELECT the caller can't grant blocks the rule and names who can.
        Built-in samples need nothing. A table whose access can't be read is reported as
        unverified rather than failing the other tables.
        """
        out: list[TablePreflight] = []
        for fqn in dict.fromkeys(f for f in fqns if f):
            if not _is_real_three_part_fqn(fqn) or self._is_builtin_sample_table(fqn):
                out.append(TablePreflight(fqn=fqn, can_manage=True, manage_holders=[]))
                continue
            try:
                out.append(self._reference_check(fqn))
            except WarehouseUnavailableError as e:
                out.append(self._unverified_reference(fqn, inspection_failure_reason(e)))
            except (StatementFailedError, PermissionDenied, NotFound):
                # The table's grants couldn't be read (for example a name that doesn't
                # exist yet while the author is still typing): report it, don't fail the rest.
                out.append(self._unverified_reference(fqn, "permissions"))
        return out

    @staticmethod
    def _unverified_reference(fqn: str, reason: InspectionFailureReason) -> TablePreflight:
        return TablePreflight(
            fqn=fqn, can_manage=False, manage_holders=[], access_unverified=True, unverified_reason=reason
        )

    def _run_sql(self, ws: WorkspaceClient, statement: str) -> StatementResponse:
        """Run *statement* on the app warehouse as *ws*; raise with UC's message on failure."""
        resp = ws.statement_execution.execute_statement(
            statement=statement, warehouse_id=self._warehouse_id, wait_timeout="30s"
        )
        deadline = time.monotonic() + 90
        delay = 0.25
        while resp.status is None or resp.status.state in (None, StatementState.PENDING, StatementState.RUNNING):
            if not resp.statement_id:
                raise WarehouseUnavailableError("The SQL warehouse returned no statement status.")
            if time.monotonic() > deadline:
                raise WarehouseUnavailableError("Timed out waiting for the SQL warehouse.")
            time.sleep(delay)
            delay = min(delay * 2, 2.0)
            resp = ws.statement_execution.get_statement(resp.statement_id)
        state = resp.status.state
        if state == StatementState.SUCCEEDED:
            return resp
        error = resp.status.error
        message = error.message if error and error.message else None
        if state == StatementState.FAILED:
            raise StatementFailedError(message or "The SQL statement failed.")
        raise WarehouseUnavailableError(message or f"The SQL statement ended as {state.value}.")

    def _grant_select(self, fqn: str, principal: str) -> None:
        if self._warehouse_id:
            self._run_sql(self._obo, f"GRANT SELECT ON TABLE {quote_fqn(fqn)} TO {quote_ident(principal)}")
            return
        raise PrivilegeInspectionError("A SQL warehouse is required to grant scheduler SELECT.", reason="configuration")

    def grant_select_to_schedulers(self, fqn: str) -> list[str]:
        """Grant ``SELECT`` on *fqn* to the app SP (essential) + task-runner SP.

        Checks grantability first and raises :class:`CannotManageError` when the
        caller cannot grant (the route maps it to a hard block). The app-SP grant
        and task-runner grants are essential and any failure propagates.
        Idempotent — re-granting an existing privilege is a no-op.
        Returns the list of principals granted.
        """
        validate_fqn(fqn)
        if not _is_real_three_part_fqn(fqn):
            # Nothing to grant on a synthetic cross-table key.
            return []

        if not self.can_schedule(fqn):
            raise CannotManageError(fqn, self.manage_holders(fqn))

        return self._grant_to_schedulers_unchecked(fqn)

    def grant_select_precleared(self, fqn: str) -> list[str]:
        """Grant ``SELECT`` to the scheduler SPs for an already MANAGE-gated *fqn*.

        Public counterpart to :meth:`grant_select_to_schedulers` for callers that
        have *already* established the caller can grant on *fqn* (via
        :meth:`user_can_manage` or :meth:`preflight`). Skipping the redundant
        re-check halves the Unity Catalog round-trips on a multi-table save.

        Args:
            fqn: Fully qualified table name, already MANAGE-gated.

        Returns:
            The principals granted (empty for a synthetic cross-table key).
        """
        return self._grant_to_schedulers_unchecked(fqn)

    def _grant_to_schedulers_unchecked(self, fqn: str) -> list[str]:
        """Grant SELECT to the scheduler SPs **without** re-checking MANAGE.

        The caller must have already gated on :meth:`user_can_manage` for *fqn*
        (the enforce path does this once per table). Splitting the grant from the
        gate is a performance fix — it avoids re-issuing the ownership +
        effective-privilege round-trips that :meth:`user_can_manage` performs. The
        security guarantee is unchanged: every table is still MANAGE-gated before
        any grant is attempted.
        """
        validate_fqn(fqn)
        if not _is_real_three_part_fqn(fqn) or self._is_builtin_sample_table(fqn):
            # Synthetic keys have no table, and sample tables are readable by everyone.
            return []
        if not self._require_source_parents(fqn):
            raise CannotManageError(fqn, self._parent_blocks[fqn])

        granted: list[str] = []
        app_id = self.app_sp_id()
        try:
            sp_can_read = self.scheduler_can_read(fqn)
        except WarehouseUnavailableError:
            sp_can_read = False  # re-granting is idempotent
        if not sp_can_read:
            if not app_id:
                raise RuntimeError("Could not resolve the app service principal identity to grant SELECT.")
            self._grant_select(fqn, app_id)  # essential — propagate on failure
            granted.append(app_id)

        task_id = self.task_runner_sp_id()
        # Skip the runner only when the no-grant gate already confirmed it can read the
        # table. Otherwise the caller passed the gate by holding MANAGE, so granting
        # (idempotent) is cheaper than inspecting the runner's privileges again.
        if task_id and task_id != app_id and self._principal_select_cache.get((fqn, task_id)) is not True:
            self._grant_select(fqn, task_id)
            granted.append(task_id)
        return granted

    def apply_missing_grants(self, fqns: list[str], executor: SqlExecutor) -> ScheduleGrantApplication:
        """Run the catalog and schema grants the preflight lists for *fqns*, as the signed-in user.

        The statements are re-derived here by the preflight, never taken from the
        client, and run through *executor*, which must be the caller's own SQL
        executor so Unity Catalog decides whether they may grant. A statement shared
        by several tables runs once, and a failure doesn't stop the rest. Tables are
        then checked again with the caches cleared, so the result shows only what is
        still missing.

        Args:
            fqns: Tables the schedule will run against.
            executor: The signed-in user's SQL executor.

        Returns:
            The fresh preflight with how many statements ran and which failed. When
            the check after the grants fails, the counts are still returned with
            *recheck_failed* set and the preflight taken before the grants.

        Raises:
            WarehouseUnavailableError: If nothing could run because the SQL warehouse didn't
                answer the check before the grants.
        """
        return self._apply_grants(fqns, executor, self.preflight)

    def apply_reference_grants(self, fqns: list[str], executor: SqlExecutor) -> ScheduleGrantApplication:
        """Run the grants :meth:`reference_preflight` lists for *fqns*, as the signed-in user.

        Same contract as :meth:`apply_missing_grants`: statements are re-derived server-side
        and run through the caller's own *executor*, so Unity Catalog decides what is allowed.
        """
        return self._apply_grants(fqns, executor, self.reference_preflight)

    def _apply_grants(
        self,
        fqns: list[str],
        executor: SqlExecutor,
        check: Callable[[list[str]], list[TablePreflight]],
    ) -> ScheduleGrantApplication:
        """Run the grants *check* lists for *fqns*, then re-check. See :meth:`apply_missing_grants`."""
        before = check(fqns)
        table_of: dict[str, str] = {}
        for table in before:
            for grant in table.missing_grants:
                table_of.setdefault(grant["remediation"], table.fqn)
        if not table_of:
            if any(table.access_unverified and table.unverified_reason == "warehouse" for table in before):
                # The warehouse gave no answer, so there is no list of grants to run yet.
                raise WarehouseUnavailableError("The SQL warehouse didn't answer the check before the grants.")
            return ScheduleGrantApplication(preflight=before, applied=0, total=0, failed=())
        run = run_grant_statements(list(table_of), executor)
        failed = tuple(
            ScheduleGrantFailure(fqn=table_of[f.statement], statement=f.statement, error_code=f.error_code)
            for f in run.failed
        )
        # This service memoized the access it saw before the grants ran.
        self.clear_caches()
        try:
            after = check(fqns)
        except Exception as e:
            # The grants already ran; report them rather than failing the request.
            logger.warning(f"Re-checking schedule grants failed ({type(e).__name__})")
            return ScheduleGrantApplication(
                preflight=before, applied=run.applied, total=run.total, failed=failed, recheck_failed=True
            )
        return ScheduleGrantApplication(preflight=after, applied=run.applied, total=run.total, failed=failed)

    # ------------------------------------------------------------------
    # Async wrappers (SDK calls are blocking)
    # ------------------------------------------------------------------

    async def preflight_async(self, fqns: list[str]) -> list[TablePreflight]:
        return await asyncio.to_thread(self.preflight, fqns)

    async def apply_missing_grants_async(self, fqns: list[str], executor: SqlExecutor) -> ScheduleGrantApplication:
        """Async wrapper for :meth:`apply_missing_grants`."""
        return await asyncio.to_thread(self.apply_missing_grants, fqns, executor)

    async def reference_preflight_async(self, fqns: list[str]) -> list[TablePreflight]:
        """Async wrapper for :meth:`reference_preflight`."""
        return await asyncio.to_thread(self.reference_preflight, fqns)

    async def apply_reference_grants_async(self, fqns: list[str], executor: SqlExecutor) -> ScheduleGrantApplication:
        """Async wrapper for :meth:`apply_reference_grants`."""
        return await asyncio.to_thread(self.apply_reference_grants, fqns, executor)

    async def can_schedule_async(self, fqn: str) -> bool:
        return await asyncio.to_thread(self.can_schedule, fqn)

    async def user_can_manage_async(self, fqn: str) -> bool:
        return await asyncio.to_thread(self.user_can_manage, fqn)

    async def manage_holders_async(self, fqn: str) -> list[dict[str, str]]:
        return await asyncio.to_thread(self.manage_holders, fqn)

    async def grant_select_precleared_async(self, fqn: str) -> list[str]:
        """Async wrapper for :meth:`grant_select_precleared` (MANAGE pre-gated)."""
        return await asyncio.to_thread(self.grant_select_precleared, fqn)
