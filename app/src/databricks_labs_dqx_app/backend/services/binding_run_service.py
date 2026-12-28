"""Single-binding run submission (Data Products Task 3).

Resolves a monitored table's checks per design spec §4.1's matrix
(draft render / pinned frozen snapshot / latest approved snapshot), then
submits EXACTLY the same way ``routes/v1/dryrun.py:batch_run_from_catalog``
does today: create a view via :class:`ViewService` (including the
synthetic ``__sql_check__/`` SQL-view branch for cross-table rules), mint
an app-level ``run_id``, call ``JobService.submit_run`` /
``JobService.record_dryrun_started``. The runner/job-submission contract
is untouched — this service only decides WHICH checks flow into
``config["checks"]``.

Every submission mints (or joins) a :class:`~.run_sets.RunSetService`
run set — a run set of one for single-table runs — so run history can be
grouped consistently with product runs (Task 4).
"""

import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, Literal
from uuid import uuid4

from databricks.labs.dqx.errors import DQXError
from databricks.labs.dqx.rule_fingerprint import compute_rule_set_fingerprint_by_metadata

from databricks_labs_dqx_app.backend.registry_models import SCAN_MODE_DEFAULT, RunSetTrigger, ScanMode
from databricks_labs_dqx_app.backend.services.app_settings_service import (
    DRAFT_RUN_SAMPLE_LIMIT_DEFAULT,
    AppSettingsService,
)
from databricks_labs_dqx_app.backend.services.job_service import JobService
from databricks_labs_dqx_app.backend.services.materializer import Materializer
from databricks_labs_dqx_app.backend.services.monitored_table_service import MonitoredTableService
from databricks_labs_dqx_app.backend.services.monitored_table_versions import MonitoredTableVersionService
from databricks_labs_dqx_app.backend.services.run_sets import RunSetService
from databricks_labs_dqx_app.backend.services.score_view_service import (
    BINDING_VERSION_TAG,
    RUN_MODE_DRAFT,
    RUN_MODE_PUBLISHED,
    RUN_MODE_TAG,
)
from databricks_labs_dqx_app.backend.services.incremental_planner import (
    BaseRun,
    FullPlan,
    HistoryEntry,
    IncrementalPlan,
    ScanPlan,
    SkipPlan,
    match_row_key,
    plan_incremental,
)
from databricks_labs_dqx_app.backend.services.view_service import ViewService, schema_hash
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor
from databricks_labs_dqx_app.backend.sql_utils import escape_sql_string

logger = logging.getLogger(__name__)

_SQL_CHECK_PREFIX = "__sql_check__/"
_HISTORY_LIMIT = 1000
# Sampling policy inside run_binding:
#   * source='approved' → caller-supplied sample_size, defaulting to 0 (whole
#     table) when omitted. Manual runs get it from the run-scope dialog;
#     scheduled runs from the schedule's own ``schedule_sample_size``, which is
#     NULL (→ whole table) unless someone set it.
#   * source='draft'    → caller-supplied sample_size, or
#     DRAFT_RUN_SAMPLE_LIMIT_DEFAULT (0 = unlimited) when omitted.
# Dryrun/preview routes (routes/v1/dryrun.py) are a separate flow with
# their own explicit sampling.

RunSource = Literal["approved", "draft"]


class BindingRunError(Exception):
    """Base class for :meth:`BindingRunService.run_binding` failures."""


class BindingNotFoundError(BindingRunError, LookupError):
    """The requested monitored-table binding does not exist."""


class MissingSnapshotError(BindingRunError, LookupError):
    """No frozen snapshot exists for the requested ``(binding_id, version)``."""


class NeverApprovedError(BindingRunError, ValueError):
    """``source='approved'`` with no pinned version, but the binding has never been approved."""


class IncrementalNotAllowedError(BindingRunError, ValueError):
    """An incremental scan was requested for a sampled or draft run."""


NO_NEW_VERSIONS_CODE = "no_new_versions"


class NoNewVersionsError(BindingRunError):
    """An incremental scan was requested but the table has no versions since the last scan."""


class ConcurrentScanError(BindingRunError):
    """An incremental scan was requested while another run of the table is still running."""


def check_incremental_allowed(scan_mode: ScanMode, source: str, sample_size: int | None) -> None:
    """Reject incremental scans of draft or sampled runs.

    Raises:
        IncrementalNotAllowedError: *scan_mode* is incremental and the run is a draft or sampled.
    """
    if scan_mode != "incremental":
        return
    if source == "draft":
        raise IncrementalNotAllowedError("Draft runs cannot be incrementalized and scan the full dataset.")
    if sample_size:
        raise IncrementalNotAllowedError("Incremental scans read every changed row and can't be sampled.")


@dataclass
class BindingRunResult:
    """Outcome of :meth:`BindingRunService.run_binding`."""

    run_set_id: str
    run_id: str
    job_run_id: int
    view_fqn: str
    scan_mode: ScanMode = SCAN_MODE_DEFAULT
    fallback_reason: str | None = None


def _stamp_run_provenance(
    checks: list[dict[str, Any]], run_mode: str, binding_version: int | None
) -> list[dict[str, Any]]:
    """Return a copy of *checks* with uniform run-provenance tags merged into
    every check's ``user_metadata``.

    The frozen runner's ``_aggregate_rule_labels`` (READ-ONLY
    ``app/tasks/.../runner.py``) collapses the per-check maps into the
    run-level ``dq_metrics.user_metadata`` by intersection-with-equal-values,
    so a tag stamped with the SAME value on EVERY check is guaranteed to
    survive into the run-level map — that is the carrier the score views read
    ``run_mode`` / ``binding_version`` back out of. Stamping happens at
    run-assembly time only: the checks list is copied per check (and the
    ``user_metadata`` dict re-built), so neither the materializer's rendered
    output nor the frozen version snapshot is ever mutated.

    Note on fingerprints: *compute_rule_fingerprint* hashes only
    name/criticality/function/arguments/filter/for_each_column —
    ``user_metadata`` does not participate — so the stamped tags never change
    ``rule_set_fingerprint`` and a draft and published run of identical rules
    still fingerprint identically.
    """
    tags: dict[str, str] = {RUN_MODE_TAG: run_mode}
    if binding_version is not None:
        tags[BINDING_VERSION_TAG] = str(binding_version)
    stamped: list[dict[str, Any]] = []
    for check in checks:
        if not isinstance(check, dict):
            stamped.append(check)
            continue
        existing = check.get("user_metadata")
        merged: dict[str, Any] = dict(existing) if isinstance(existing, dict) else {}
        merged.update(tags)
        new_check = dict(check)
        new_check["user_metadata"] = merged
        stamped.append(new_check)
    return stamped


def _parse_utc(value: str) -> datetime:
    """Parse a warehouse timestamp string as UTC."""
    parsed = datetime.fromisoformat(value.replace(" ", "T"))
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=timezone.utc)


def _state_row_key(scan_state_json: str) -> list[str] | None:
    """Return the row key columns a run's stored state is keyed by, or None when it doesn't record them."""
    try:
        row_key = json.loads(scan_state_json).get("row_key")
    except (ValueError, AttributeError):
        return None
    return [str(name) for name in row_key] if isinstance(row_key, list) else None


def _extract_sql_query(checks: list[dict[str, Any]]) -> str | None:
    """Return the SQL query from the first ``sql_query`` check, or None.

    Mirrors ``routes/v1/dryrun.py:_extract_sql_query`` exactly — kept as a
    private copy rather than a shared import so this module has no
    dependency on the dryrun route module (Global Constraints: dryrun.py
    stays untouched).
    """
    for check in checks:
        fn = (check.get("check") or {}).get("function", "")
        if fn == "sql_query":
            return (check.get("check") or {}).get("arguments", {}).get("query")
    return None


def _filter_checks_by_registry_rule_ids(
    checks: list[dict[str, Any]], rule_ids: list[str] | None
) -> list[dict[str, Any]]:
    """Keep only checks whose provenance ``registry_rule_id`` is in *rule_ids*."""
    if not rule_ids:
        return checks
    allowed = set(rule_ids)
    out: list[dict[str, Any]] = []
    for check in checks:
        if not isinstance(check, dict):
            continue
        meta = check.get("user_metadata")
        rid = meta.get("registry_rule_id") if isinstance(meta, dict) else None
        if rid in allowed:
            out.append(check)
    return out


class BindingRunService:
    """Resolves a monitored table's checks and submits a run via the existing job path."""

    def __init__(
        self,
        monitored_tables: MonitoredTableService,
        version_service: MonitoredTableVersionService,
        materializer: Materializer,
        view_service: ViewService,
        job_service: JobService,
        run_set_service: RunSetService,
        settings_service: AppSettingsService,
        runs_table: str,
        runs_sql: SqlExecutor | None = None,
    ) -> None:
        self._monitored_tables = monitored_tables
        self._version_service = version_service
        self._materializer = materializer
        self._view_service = view_service
        self._job_service = job_service
        self._run_set_service = run_set_service
        self._settings_service = settings_service
        self._runs_table = runs_table
        self._runs_sql = runs_sql

    def run_binding(
        self,
        binding_id: str,
        source: RunSource,
        version: int | None,
        user_email: str,
        trigger: RunSetTrigger = "manual",
        run_set_id: str | None = None,
        rule_ids: list[str] | None = None,
        sample_size: int | None = None,
        scan_mode: ScanMode = SCAN_MODE_DEFAULT,
    ) -> BindingRunResult:
        """Resolve checks for *binding_id* and submit a run.

        Scan mode: every approved, unsampled run reads the table pinned at its
        latest version and, when the table has a row key, rebuilds its per-row
        state. ``incremental`` plans the run with
        :func:`~.incremental_planner.plan_incremental`: only the rows changed
        since the last scan when the plan allows, otherwise a full scan that
        records why. Cross-table SQL checks always scan in full.

        Resolution (design spec §4.1):
        - ``source == "draft"``: render the binding's current persisted
          applied-rules state (no writes); the run-set member records
          ``binding_version=None``.
        - ``source == "approved"`` and *version* is given: that frozen
          snapshot.
        - ``source == "approved"`` and *version* is None: the latest
          approved snapshot (``binding.version``); raises
          :class:`NeverApprovedError` if the binding has never been
          approved (``version == 0``).

        Mints a new run set when *run_set_id* is None (a run set of one);
        otherwise joins the caller-supplied run set (product fan-out).

        Sampling:
        - approved runs use *sample_size* when provided (0 = unlimited);
          otherwise the whole table. Manual callers pass the run-scope
          dialog's answer; the scheduler passes the schedule's
          ``schedule_sample_size``.
        - draft runs use *sample_size* when provided (0 = unlimited);
          otherwise ``DRAFT_RUN_SAMPLE_LIMIT_DEFAULT`` (0 = the whole table).

        Naming note: the task entrypoint submitted here is historically
        called ``dryrun`` — that is the frozen runner's task_type for
        every app-submitted check run, NOT a statement about the run
        being a preview. The authoritative draft/published signal is the
        ``run_mode`` provenance tag stamped onto every check below; the
        manual-vs-scheduled signal is the ``run_type`` derived from
        *trigger* and threaded through the job config (see below). Approved
        runs submitted through this method are real monitoring runs; they
        run full-table unless the caller asked for a sample.

        Raises:
            BindingNotFoundError: *binding_id* does not exist.
            MissingSnapshotError: *version* was pinned but no snapshot
                exists for it.
            NeverApprovedError: ``source == "approved"``, *version* is
                None, and the binding has never been approved.
            IncrementalNotAllowedError: incremental was requested for a
                draft or sampled run.
            NoNewVersionsError: incremental was requested and the table has
                no versions since the last scan (no job is submitted).
            ConcurrentScanError: incremental was requested while another run
                of the table is still running.
            BindingRunError: the resolved checks are empty, or a
                synthetic cross-table binding is missing its
                ``sql_query``.
        """
        check_incremental_allowed(scan_mode, source, sample_size)
        detail = self._monitored_tables.get(binding_id)
        if detail is None:
            raise BindingNotFoundError(f"Monitored table not found: {binding_id}")
        table_fqn = detail.table.table_fqn

        checks, binding_version = self._resolve_checks(binding_id, detail.table.version, source, version, rule_ids)
        if not checks:
            if rule_ids:
                raise BindingRunError(
                    f"No checks resolved for binding {binding_id} (source={source}, rule_ids={rule_ids})"
                )
            raise BindingRunError(f"No checks resolved for binding {binding_id} (source={source})")

        # Stamp uniform run-provenance tags onto every check so the frozen
        # runner's label intersection carries run_mode / binding_version
        # into the run-level dq_metrics.user_metadata map (copy-on-write —
        # the resolved snapshot / rendered checks are never mutated).
        run_mode = RUN_MODE_DRAFT if source == "draft" else RUN_MODE_PUBLISHED
        checks = _stamp_run_provenance(checks, run_mode, binding_version)

        # Approved runs honour the caller's scope and fall back to a full
        # table; draft runs fall back to the admin-configured draft-run sample
        # limit (compiled-in default of 0 = whole table when unset)
        # everywhere. Resolving from the setting here is belt-and-suspenders:
        # the UI now sends the configured size on draft runs, but a caller that
        # omits it (or a scheduled/programmatic path) still honours the admin
        # knob rather than silently scanning the whole table.
        if sample_size is not None:
            resolved_sample_size = sample_size
        elif source == "approved":
            resolved_sample_size = 0
        else:
            configured = self._settings_service.get_draft_run_sample_limit()
            resolved_sample_size = configured if configured is not None else DRAFT_RUN_SAMPLE_LIMIT_DEFAULT

        run_id = uuid4().hex[:16]
        # Persisted ``run_type`` for the ``dq_validation_runs`` row — the
        # Runs History "Manual"/"Scheduled" sub-label reads this. Derive it
        # from the run-set trigger so a scheduler-fired binding run is
        # recorded as ``scheduled`` while a UI-triggered run stays ``dryrun``
        # (rendered as "Manual"). Threaded through the job config below so the
        # runner stamps both the RUNNING placeholder and the terminal row with
        # it — no longer inferred from the sample size, which cannot tell a
        # manual full-table run from a scheduled one.
        run_type = "scheduled" if trigger == "scheduled" else "dryrun"
        is_synthetic = table_fqn.startswith(_SQL_CHECK_PREFIX)
        sql_query: str | None = None
        scan: dict[str, Any] | None = None
        changes_view_fqn: str | None = None
        if is_synthetic:
            sql_query = _extract_sql_query(checks)
            if not sql_query:
                raise BindingRunError(f"{table_fqn}: cross-table rule is missing its sql_query")
            view_fqn = self._view_service.create_view_from_sql(sql_query)
        else:
            if source == "approved" and not resolved_sample_size:
                scan = self._plan_scan(table_fqn, checks, detail.table.row_key_columns, scan_mode)
            if scan is None or scan["end_version"] is None:
                scan = None
                view_fqn = self._view_service.create_view(table_fqn)
            else:
                view_fqn = self._view_service.create_view(table_fqn, version=scan["end_version"])
                if scan["mode"] == "incremental":
                    try:
                        changes_view_fqn = self._view_service.create_changes_view(
                            table_fqn, scan["start_version"], scan["end_version"]
                        )
                        scan["changes_view_fqn"] = changes_view_fqn
                    except Exception as exc:
                        logger.warning("Change data feed view for %s failed; scanning in full: %s", table_fqn, exc)
                        scan.update(mode="full", fallback_reason="cdf_unavailable")

        # Write order matters here (fail-closed): a run-set member row must
        # never be persisted unless it can point at an existing
        # ``dq_validation_runs`` row. So ``record_dryrun_started`` — which
        # inserts that row — runs BEFORE the run set is minted/joined and
        # BEFORE the member is added. If it throws, no run-set state has
        # been written yet, so there is nothing to roll back beyond the
        # temp view.
        #
        # The view-drop cleanup scope ends at ``record_dryrun_started``:
        # once that call succeeds, the job run is LIVE and tracked (it is
        # actively reading ``view_fqn``), so nothing after this point may
        # drop the view — doing so would fail a healthy, already-submitted
        # job run out from under it. If the LATER run-set create/add_member
        # step throws, the validation-run row already exists standalone
        # (not part of any run set) — that is an accepted, lesser-severity
        # gap (the invariant is member => validation row, not the reverse)
        # and requires no cleanup of ``dq_validation_runs`` or the view. We
        # deliberately re-raise (rather than log-and-continue) so the
        # caller is told the run-set bookkeeping failed, even though the
        # submission itself succeeded and the job keeps running. The one
        # additional dangling state introduced by minting our own run set
        # is a run set left with zero members if ``add_member`` then
        # fails; that is cleaned up explicitly below via ``delete_empty``,
        # but only when we minted the run set ourselves (a caller-supplied
        # *run_set_id* may already have other members and must not be
        # touched).
        try:
            config: dict[str, Any] = {
                "checks": checks,
                "sample_size": resolved_sample_size,
                "source_table_fqn": table_fqn,
                "is_sql_check": sql_query is not None,
                "run_type": run_type,
            }
            custom_metrics = self._settings_service.get_custom_metrics()
            if custom_metrics:
                config["custom_metrics"] = custom_metrics
            if scan is not None:
                config["scan"] = scan

            job_run_id = self._job_service.submit_run(
                task_type="dryrun",
                view_fqn=view_fqn,
                config=config,
                run_id=run_id,
                requesting_user=user_email,
            )

            self._job_service.record_dryrun_started(
                table=self._runs_table,
                run_id=run_id,
                requesting_user=user_email,
                source_table_fqn=table_fqn,
                view_fqn=view_fqn,
                sample_size=resolved_sample_size,
                run_type=run_type,
                job_run_id=job_run_id,
            )
        except Exception:
            for created_view in (view_fqn, changes_view_fqn):
                if created_view is None:
                    continue
                try:
                    self._view_service.drop_view(created_view)
                except Exception as cleanup_err:
                    logger.warning(
                        "Failed to drop temp view %s after submit failure for %s: %s",
                        created_view,
                        binding_id,
                        cleanup_err,
                    )
            raise

        minted_run_set = run_set_id is None
        resolved_run_set_id = run_set_id or self._run_set_service.create(
            product_id=None,
            product_version=None,
            source=source,
            trigger=trigger,
            created_by=user_email,
        )
        try:
            self._run_set_service.add_member(resolved_run_set_id, run_id, binding_id, binding_version)
        except Exception:
            if minted_run_set:
                try:
                    self._run_set_service.delete_empty(resolved_run_set_id)
                except Exception as cleanup_err:
                    logger.warning(
                        "Failed to roll back empty run set %s after add_member failure for %s: %s",
                        resolved_run_set_id,
                        binding_id,
                        cleanup_err,
                    )
            raise

        return BindingRunResult(
            run_set_id=resolved_run_set_id,
            run_id=run_id,
            job_run_id=job_run_id,
            view_fqn=view_fqn,
            scan_mode=scan["mode"] if scan is not None else SCAN_MODE_DEFAULT,
            fallback_reason=scan.get("fallback_reason") if scan is not None else None,
        )

    def _plan_scan(
        self, table_fqn: str, checks: list[dict[str, Any]], row_key_columns: list[str], scan_mode: ScanMode
    ) -> dict[str, Any]:
        """Plan a version-pinned run and return its runner *scan* config.

        Each approved, unsampled run is pinned to the table's latest version and, when the table has a
        row key, rebuilds or folds its per-row state. A full run while another run of the table is still
        running leaves the state alone. Row key columns are matched to the table's columns case-insensitively.
        An incremental request scans in full when the table's columns can't be read, when a row key column
        isn't in the table, or when its rule fingerprint can't be computed, for example for
        *has_valid_json_schema* with a DDL schema, which needs Spark.

        Returns:
            The *scan* config. *end_version* is None when the table has no Delta history; the run then
            scans in full without a pinned version.

        Raises:
            NoNewVersionsError: The plan is to skip the run.
            ConcurrentScanError: An incremental scan was requested while another run is running.
        """
        now = datetime.now(timezone.utc)
        running = self._has_running_run(table_fqn)
        if scan_mode == "incremental" and running:
            raise ConcurrentScanError(f"{table_fqn} has a run in progress; try the incremental scan when it finishes")
        end_version = self._view_service.latest_version(table_fqn)
        if end_version is None:
            return {"mode": "full", "end_version": None}
        columns = self._view_service.column_types(table_fqn)
        key = self._view_service.primary_key_columns(table_fqn) or row_key_columns
        matched = match_row_key(key, [name for name, _ in columns])
        row_key = [] if running else matched or []
        current_schema_hash = schema_hash(columns) if columns else None
        full_scan: dict[str, Any] = {
            "mode": "full",
            "end_version": end_version,
            "row_key": row_key,
            "schema_hash": current_schema_hash,
            "reference_time": now.isoformat(),
            "fallback_reason": None,
        }
        if scan_mode == "full":
            return full_scan
        if current_schema_hash is None:
            return {**full_scan, "fallback_reason": "schema_unavailable"}
        if key and matched is None:
            return {**full_scan, "fallback_reason": "row_key_invalid"}
        try:
            fingerprint = compute_rule_set_fingerprint_by_metadata(checks)
        except DQXError as exc:
            logger.warning("Rule fingerprint failed for %s; scanning in full: %s", table_fqn, exc)
            return {**full_scan, "fallback_reason": "fingerprint_unavailable"}
        base = self._latest_base_run(table_fqn)
        history: list[HistoryEntry] = []
        if base is not None and 0 < end_version - base.end_version <= _HISTORY_LIMIT:
            history = self._view_service.history(table_fqn, end_version - base.end_version)
        plan: ScanPlan = plan_incremental(
            end_version=end_version,
            row_key=row_key,
            rule_set_fingerprint=fingerprint,
            schema_hash=current_schema_hash,
            base=base,
            history=history,
            now=now,
            rebaseline_days=self._settings_service.get_incremental_rebaseline_days(),
        )
        if isinstance(plan, SkipPlan):
            raise NoNewVersionsError(f"{table_fqn} has no new versions since run {plan.base_run_id}")
        scan: dict[str, Any] = {
            "mode": "incremental" if isinstance(plan, IncrementalPlan) else "full",
            "end_version": end_version,
            "row_key": row_key,
            "schema_hash": current_schema_hash,
            "reference_time": now.isoformat(),
            "fallback_reason": plan.reason if isinstance(plan, FullPlan) else None,
        }
        if isinstance(plan, IncrementalPlan) and base is not None:
            scan.update(
                start_version=plan.start_version,
                base_run_id=plan.base_run_id,
                base_state=base.scan_state_json,
                uncertainty_threshold=self._settings_service.get_incremental_uncertainty_threshold(),
            )
        return scan

    def _has_running_run(self, table_fqn: str) -> bool:
        """Whether a run of *table_fqn* submitted in the last day has no terminal row yet."""
        if self._runs_sql is None:
            return False
        sql = (
            f"SELECT run_id FROM {self._runs_table} "
            f"WHERE source_table_fqn = '{escape_sql_string(table_fqn)}' "
            "AND created_at > current_timestamp() - INTERVAL 24 HOURS "
            "GROUP BY run_id HAVING SUM(CASE WHEN status <> 'RUNNING' THEN 1 ELSE 0 END) = 0 LIMIT 1"
        )
        try:
            return bool(self._runs_sql.query(sql))
        except Exception as e:
            logger.warning("Lookup of active runs failed for %s: %s", table_fqn, e)
            return False

    def _latest_base_run(self, table_fqn: str) -> BaseRun | None:
        """Return the latest successful run that left per-row state for *table_fqn*, or None."""
        if self._runs_sql is None:
            return None
        fqn = escape_sql_string(table_fqn)
        state_runs = (
            f"FROM {self._runs_table} WHERE source_table_fqn = '{fqn}' AND status = 'SUCCESS' "
            "AND end_version IS NOT NULL AND scan_state_json IS NOT NULL AND rule_set_fingerprint IS NOT NULL"
        )
        sql = (
            "SELECT run_id, end_version, rule_set_fingerprint, schema_hash, scan_state_json, "
            f"CAST((SELECT MAX(updated_at) {state_runs} AND scan_mode = 'full') AS STRING) AS last_full_scan_at "
            f"{state_runs} ORDER BY updated_at DESC LIMIT 1"
        )
        try:
            rows = self._runs_sql.query_dicts(sql)
        except Exception as e:
            logger.warning("Base-run lookup failed for %s: %s", table_fqn, e)
            return None
        if not rows:
            return None
        row = rows[0]
        last_full = row.get("last_full_scan_at")
        return BaseRun(
            run_id=str(row["run_id"]),
            end_version=int(str(row["end_version"])),
            rule_set_fingerprint=row.get("rule_set_fingerprint"),
            schema_hash=row.get("schema_hash"),
            scan_state_json=str(row["scan_state_json"]),
            last_full_scan_at=_parse_utc(last_full) if last_full else None,
            row_key=_state_row_key(str(row["scan_state_json"])),
        )

    def _resolve_checks(
        self,
        binding_id: str,
        current_version: int,
        source: RunSource,
        version: int | None,
        rule_ids: list[str] | None = None,
    ) -> tuple[list[dict[str, Any]], int | None]:
        if source == "draft":
            return self._materializer.render_binding_checks(binding_id, rule_ids=rule_ids), None

        pinned = version if version is not None else current_version
        if version is None and current_version == 0:
            raise NeverApprovedError(
                f"Monitored table {binding_id} has never been approved; " "run source='draft' or pin a version instead."
            )
        try:
            checks = self._version_service.get_checks(binding_id, pinned)
        except LookupError as exc:
            raise MissingSnapshotError(str(exc)) from exc
        return _filter_checks_by_registry_rule_ids(checks, rule_ids), pinned
