import base64
import json
import logging
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Literal

from databricks.labs.dqx.config import WorkspaceConfig
from pydantic import TypeAdapter, ValidationError

from databricks_labs_dqx_app.backend.common.approvals import ApprovalMode, normalize_approvals_mode
from databricks_labs_dqx_app.backend.common.branding import (
    CUSTOM_PRESET_PREFIX,
    LOGO_SLOTS,
    PRESET_IDS,
    MAX_CUSTOM_PRESETS,
    BrandingValidationError,
    custom_preset_number,
    logo_hash,
    normalize_colors,
    parse_stored_branding,
    sanitize_company_name,
    sanitize_preset_name,
    validate_preset,
)
from databricks_labs_dqx_app.backend.sanitization import replace_control_characters
from databricks_labs_dqx_app.backend.services.incremental_planner import (
    INCREMENTAL_REBASELINE_DAYS_DEFAULT,
    INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT,
    INCREMENTAL_UNCERTAINTY_THRESHOLD_MAX,
)
from databricks_labs_dqx_app.backend.services.model_services import model_service_name
from databricks_labs_dqx_app.backend.setup.configuration import SETUP_SETTING_KEY_PREFIX
from databricks_labs_dqx_app.backend.sql_executor import OltpExecutorProtocol, RawSql

logger = logging.getLogger(__name__)

_CONFIG_KEY = "workspace_config"
SETUP_TASK_RUNNER_JOB_ID_KEY = f"{SETUP_SETTING_KEY_PREFIX}task_runner_job_id"
_SETUP_COMPLETED_AT_KEY = f"{SETUP_SETTING_KEY_PREFIX}completed_at"
_SETUP_COMPLETED_BY_KEY = f"{SETUP_SETTING_KEY_PREFIX}completed_by"
_BRANDING_KEY = "branding_v1"
_BRANDING_LOGO_KEY_PREFIX = "branding_logo_"

# Compiled-in fallback for the ``draft_run_sample_limit`` setting — the
# row cap applied to DRAFT monitored-table runs when the admin has not
# configured one. 0 means unlimited, so out of the box a draft run scans the
# whole table, matching approved runs; a pass rate measured on a subset is not
# the table's pass rate. Shared by ``BindingRunService`` and the
# ``/config/draft-run-sample-limit`` admin endpoints.
DRAFT_RUN_SAMPLE_LIMIT_DEFAULT = 0

# Compiled-in fallback for the ``default_pass_threshold`` setting — the
# org-wide minimum pass rate (%) below which a check warns. Shared by
# the breach evaluator (results service) and the admin settings endpoint.
DEFAULT_PASS_THRESHOLD_DEFAULT = 70

# Compiled-in fallbacks for the profiler sampling setting — how much of a
# source table the profiler reads. ``kind`` is one of ``full`` (whole
# table), ``records`` (a random row cap) or ``percent`` (a random
# fraction); ``value`` is the row count or the percentage respectively
# and is ignored for ``full``. Shared by the profiler routes and the
# ``/compute/profiler-sample`` admin endpoints.
ProfilerSampleKind = Literal["full", "records", "percent"]
AiEnabledSource = Literal["default", "admin", "setup"]
PROFILER_SAMPLE_KIND_FULL: ProfilerSampleKind = "full"
PROFILER_SAMPLE_KIND_RECORDS: ProfilerSampleKind = "records"
PROFILER_SAMPLE_KIND_PERCENT: ProfilerSampleKind = "percent"


@dataclass(frozen=True)
class StoredLogo:
    """A stored branding logo."""

    mime: str
    data: bytes
    hash: str


PROFILER_SAMPLE_KIND_DEFAULT: ProfilerSampleKind = PROFILER_SAMPLE_KIND_PERCENT
PROFILER_SAMPLE_VALUE_DEFAULT = 10
# Per-kind fallback when the kind is set but the value is missing or corrupt.
# A single global fallback is unsafe across units: 50,000 as a *percentage*
# clamps to 100, which silently means "whole table" — the opposite of a cap.
PROFILER_SAMPLE_VALUE_DEFAULT_BY_KIND: dict[str, int] = {
    PROFILER_SAMPLE_KIND_PERCENT: 10,
    PROFILER_SAMPLE_KIND_RECORDS: 50_000,
}
# Sanity ceiling for the ``records`` form. Admins who genuinely want the
# whole table pick ``full`` rather than an enormous row count.
PROFILER_SAMPLE_RECORDS_MAX = 10_000_000


@dataclass(frozen=True)
class ProfilerSample:
    """Resolved profiler sampling policy.

    Attributes:
        kind: One of ``full``, ``records`` or ``percent``.
        value: Row count when *kind* is ``records``, percentage 1-100 when
            *kind* is ``percent``, and 0 when *kind* is ``full``.
    """

    kind: ProfilerSampleKind
    value: int

    @property
    def is_full_table(self) -> bool:
        """Whether the profiler should read the whole table."""
        return self.kind == PROFILER_SAMPLE_KIND_FULL


def parse_profiler_sample_kind(raw: str | None) -> ProfilerSampleKind | None:
    """Narrow *raw* to a known sampling kind, or ``None`` if unrecognised.

    Explicit literal returns so the type checker can prove the result is a
    :data:`ProfilerSampleKind` rather than a bare ``str``.
    """
    kind = (raw or "").strip().lower()
    if kind == "full":
        return "full"
    if kind == "records":
        return "records"
    if kind == "percent":
        return "percent"
    return None


def clamp_profiler_sample_value(kind: ProfilerSampleKind, value: int) -> int:
    """Clamp *value* into the range valid for *kind*.

    Percentages clamp to 1-100; row counts clamp to
    1-:data:`PROFILER_SAMPLE_RECORDS_MAX`. Callers rely on this so a
    corrupt or hostile stored value can never widen the scan.
    """
    if kind == PROFILER_SAMPLE_KIND_PERCENT:
        return max(1, min(100, int(value)))
    return max(1, min(PROFILER_SAMPLE_RECORDS_MAX, int(value)))


# Module-level adapter so we pay the type-tree walk once at import time
# rather than on every ``get_config`` call. ``TypeAdapter`` is Pydantic's
# public v2 surface for validating non-BaseModel types against a target
# type (here, the DQX ``WorkspaceConfig`` dataclass). We use this
# instead of :func:`databricks.labs.blueprint.installation.Installation._unmarshal_type`
# — that one is a leading-underscore private API in blueprint and the
# next blueprint release can change its signature without warning.
#
# Pydantic round-trips ``WorkspaceConfig`` exactly the same way the
# blueprint helper does (verified against blueprint output during
# refactor). And it's the same path the project's ``ConfigIn`` /
# ``ConfigOut`` BaseModel response models already use to deserialize
# the user-POSTed config — so we're aligning the LOAD path with the
# trusted SAVE path rather than relying on a separate, private
# deserializer.
_WORKSPACE_CONFIG_ADAPTER: TypeAdapter[WorkspaceConfig] = TypeAdapter(WorkspaceConfig)


class AppSettingsService:
    """Manages app configuration backed by ``dq_app_settings``.

    Config is stored as a JSON blob keyed by a well-known key.  All
    operations use the app's service principal, not the calling
    user's OBO token.

    The ``dq_app_settings`` table is one of the OLTP tables that lives
    in Lakebase Postgres.
    """

    def __init__(self, sql: OltpExecutorProtocol) -> None:
        self._sql = sql
        self._table = sql.fqn("dq_app_settings")

    # ------------------------------------------------------------------
    # Public API
    # ------------------------------------------------------------------

    def ensure_table(self) -> None:
        """No-op kept for backwards compatibility.

        The migration runner now owns table creation for both backends
        (see :mod:`backend.migrations` and
        :mod:`backend.migrations.postgres`); calling code that still
        invokes this method gets a quiet ``DEBUG`` log and we move on.
        """
        logger.debug("AppSettingsService.ensure_table() is a no-op; migrations handle DDL")

    def get_config(self) -> WorkspaceConfig:
        """Load the workspace config from the settings table.

        Deserialization goes through :data:`_WORKSPACE_CONFIG_ADAPTER`
        (a module-level Pydantic ``TypeAdapter[WorkspaceConfig]``) so
        we depend only on Pydantic — already a project dependency for
        the route models — and not on any private blueprint helper.

        Defensive fallback: malformed JSON or a payload that doesn't
        match the ``WorkspaceConfig`` shape returns an empty default
        rather than propagating. This keeps a corrupt settings row from
        bricking the admin UI; the bad row stays visible to operators
        via the WARNING log without short-circuiting the rest of the
        app.
        """
        sql = f"SELECT setting_value FROM {self._table} WHERE setting_key = '{_CONFIG_KEY}'"
        rows = self._sql.query(sql)
        if not rows:
            logger.info("No config found in settings table, returning default")
            return WorkspaceConfig(run_configs=[])

        raw = rows[0][0]
        try:
            data = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            logger.warning("workspace_config row is not valid JSON; returning default")
            return WorkspaceConfig(run_configs=[])

        try:
            return _WORKSPACE_CONFIG_ADAPTER.validate_python(data)
        except ValidationError:
            logger.warning("workspace_config row failed schema validation; returning default", exc_info=True)
            return WorkspaceConfig(run_configs=[])

    def save_config(self, config: WorkspaceConfig, user_email: str | None = None) -> WorkspaceConfig:
        """Save the workspace config to the settings table."""
        config_dict = config.as_dict()
        self.save_setting(_CONFIG_KEY, json.dumps(config_dict), user_email=user_email)
        logger.info("Saved workspace config to settings table")
        return config

    def get_setting(self, key: str) -> str | None:
        """Read a single setting value by key."""
        from databricks_labs_dqx_app.backend.sql_utils import escape_sql_string

        escaped_key = escape_sql_string(key)
        sql = f"SELECT setting_value FROM {self._table} WHERE setting_key = '{escaped_key}'"
        rows = self._sql.query(sql)
        return rows[0][0] if rows else None

    def save_setting(self, key: str, value: str, *, user_email: str | None = None) -> None:
        """Upsert a single setting value, recording who wrote it."""
        self._sql.upsert(
            self._table,
            key_cols={"setting_key": key},
            value_cols={
                "setting_value": value,
                "updated_at": RawSql("current_timestamp()"),
                "updated_by": user_email,
            },
        )
        logger.info("Saved setting: %s (by=%s)", key, user_email or "system")

    def delete_setting(self, key: str) -> None:
        """Delete a single setting by key (no-op when absent)."""
        from databricks_labs_dqx_app.backend.sql_utils import escape_sql_string

        self._sql.execute(f"DELETE FROM {self._table} WHERE setting_key = '{escape_sql_string(key)}'")
        logger.info("Deleted setting: %s", key)

    def saved_task_runner_job_id(self) -> int | None:
        """Return the task-runner job ID setup saved, or None when none (or an unusable value) is stored."""
        raw = (self.get_setting(SETUP_TASK_RUNNER_JOB_ID_KEY) or "").strip()
        if not raw.isdigit() or int(raw) <= 0:
            return None
        return int(raw)

    def save_task_runner_job_id(self, job_id: int) -> None:
        """Save the task-runner job ID setup resolved, so a restart uses this job and never looks for one."""
        if job_id <= 0:
            raise ValueError("The setup task-runner job ID must be positive.")
        self.save_setting(SETUP_TASK_RUNNER_JOB_ID_KEY, str(job_id))

    def forget_task_runner_job_id(self) -> None:
        """Remove the saved task-runner job ID, after its job was deleted."""
        self.delete_setting(SETUP_TASK_RUNNER_JOB_ID_KEY)

    def record_setup_completion(
        self,
        job_id: int,
        completed_at: datetime,
        user_name: str | None,
    ) -> None:
        """Persist setup runtime state and a sanitized completion audit.

        This method is called only after Postgres migrations have made the
        application-settings table available. It stores no credentials or
        platform error details.

        Args:
            job_id: Setup-resolved task-runner job identifier.
            completed_at: Setup completion timestamp.
            user_name: Optional setup administrator identity.
        """
        if job_id <= 0:
            raise ValueError("The setup task-runner job ID must be positive.")
        timestamp = completed_at.astimezone(timezone.utc).isoformat()
        actor = _sanitize_audit_identity(user_name)
        for key, value in (
            (SETUP_TASK_RUNNER_JOB_ID_KEY, str(job_id)),
            (_SETUP_COMPLETED_AT_KEY, timestamp),
            (_SETUP_COMPLETED_BY_KEY, actor or "system"),
        ):
            self.save_setting(key, value, user_email=actor)

    # ------------------------------------------------------------------
    # Custom metrics — global SQL-expression list passed to DQMetricsObserver.
    # Stored as a JSON array of strings under ``custom_metrics_v1``. Each
    # entry must be of the form ``<aggregate_expression> as <alias>`` and
    # be safe per ``is_sql_query_safe``.
    # ------------------------------------------------------------------

    def get_custom_metrics(self) -> list[str]:
        """Return the configured global custom-metric SQL expressions, or [] if unset."""
        raw = self.get_setting("custom_metrics_v1")
        if not raw:
            return []
        try:
            parsed = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            logger.warning("custom_metrics_v1 setting is not valid JSON; ignoring")
            return []
        if not isinstance(parsed, list):
            logger.warning("custom_metrics_v1 setting is not a list; ignoring")
            return []
        return [s for s in parsed if isinstance(s, str) and s.strip()]

    def save_custom_metrics(self, expressions: list[str], *, user_email: str | None = None) -> list[str]:
        """Persist the global custom-metric list. Returns the cleaned list."""
        cleaned = [s.strip() for s in expressions if isinstance(s, str) and s.strip()]
        self.save_setting("custom_metrics_v1", json.dumps(cleaned), user_email=user_email)
        return cleaned

    # ------------------------------------------------------------------
    # Retention — daily DELETE sweep window for analytical tables.
    # Two knobs:
    #   * ``retention_days``            — applied to dq_validation_runs,
    #                                     dq_profiling_results, dq_metrics
    #                                     and the OLTP history tables
    #                                     (default 90).
    #   * ``quarantine_retention_days`` — applied only to
    #                                     dq_quarantine_records, which
    #                                     stores the full source row
    #                                     payload (PII surface). Default
    #                                     30 so row-level data ages out
    #                                     faster than trend tables.
    # Both keys store a plain integer string. The scheduler reads them
    # via ``SchedulerService._resolve_setting_days`` which floors at 7
    # days so a misconfiguration cannot wipe data inside the safety
    # window. Returning ``None`` means the setting is unset and the
    # consumer should fall back to its compiled-in default.
    # ------------------------------------------------------------------

    _RETENTION_KEY = "retention_days"
    _QUARANTINE_RETENTION_KEY = "quarantine_retention_days"

    def get_retention_days(self) -> int | None:
        """Return the configured global retention window, or ``None`` if unset."""
        return self._get_int_setting(self._RETENTION_KEY)

    def get_quarantine_retention_days(self) -> int | None:
        """Return the configured quarantine retention window, or ``None`` if unset."""
        return self._get_int_setting(self._QUARANTINE_RETENTION_KEY)

    def save_retention_days(self, days: int, *, user_email: str | None = None) -> int:
        """Persist the global retention window. Returns the saved value."""
        self.save_setting(self._RETENTION_KEY, str(int(days)), user_email=user_email)
        return int(days)

    def save_quarantine_retention_days(self, days: int, *, user_email: str | None = None) -> int:
        """Persist the quarantine retention window. Returns the saved value."""
        self.save_setting(self._QUARANTINE_RETENTION_KEY, str(int(days)), user_email=user_email)
        return int(days)

    # ------------------------------------------------------------------
    # Draft-run sampling. Surfaced to admins under Settings -> Compute ->
    # Draft runs, and honoured by the run endpoints when the request omits
    # ``sample_size``. The compiled-in fallback is
    # :data:`DRAFT_RUN_SAMPLE_LIMIT_DEFAULT` (0 = whole table). See
    # ``BindingRunService.run_binding``.
    # ------------------------------------------------------------------

    _DRAFT_RUN_SAMPLE_LIMIT_KEY = "draft_run_sample_limit"

    def get_draft_run_sample_limit(self) -> int | None:
        """Return the configured draft-run sample limit, or ``None`` if unset.

        0 means unlimited (whole table). Negative stored values are
        treated as unset so a corrupt row can never disable sampling by
        accident.
        """
        value = self._get_int_setting(self._DRAFT_RUN_SAMPLE_LIMIT_KEY)
        if value is not None and value < 0:
            logger.warning("Setting %s is negative (%d); treating as unset", self._DRAFT_RUN_SAMPLE_LIMIT_KEY, value)
            return None
        return value

    def save_draft_run_sample_limit(self, limit: int, *, user_email: str | None = None) -> int:
        """Persist the draft-run sample limit (0 = unlimited). Returns the saved value."""
        self.save_setting(self._DRAFT_RUN_SAMPLE_LIMIT_KEY, str(int(limit)), user_email=user_email)
        return int(limit)

    _INCREMENTAL_REBASELINE_DAYS_KEY = "incremental_rebaseline_days"
    _INCREMENTAL_UNCERTAINTY_THRESHOLD_KEY = "incremental_uncertainty_threshold"

    def get_incremental_rebaseline_days(self) -> int:
        """Return the re-baseline interval in days (default 7; unset or non-positive values use the default)."""
        value = self._get_int_setting(self._INCREMENTAL_REBASELINE_DAYS_KEY)
        return value if value is not None and value > 0 else INCREMENTAL_REBASELINE_DAYS_DEFAULT

    def save_incremental_rebaseline_days(self, days: int, *, user_email: str | None = None) -> int:
        """Persist the re-baseline interval in days. Returns the saved value."""
        self.save_setting(self._INCREMENTAL_REBASELINE_DAYS_KEY, str(int(days)), user_email=user_email)
        return int(days)

    def get_incremental_uncertainty_threshold(self) -> float:
        """Return the percent probability of a wrong sketch verdict above which a check re-runs on the full table.

        Unset, unparseable or out-of-range values use the default of 1.
        """
        raw = self.get_setting(self._INCREMENTAL_UNCERTAINTY_THRESHOLD_KEY)
        try:
            value = float(raw) if raw else None
        except ValueError:
            value = None
        if value is None or not 0 <= value <= INCREMENTAL_UNCERTAINTY_THRESHOLD_MAX:
            return INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT
        return value

    def save_incremental_uncertainty_threshold(self, percent: float, *, user_email: str | None = None) -> float:
        """Persist the uncertainty threshold in percent. Returns the saved value."""
        self.save_setting(self._INCREMENTAL_UNCERTAINTY_THRESHOLD_KEY, str(float(percent)), user_email=user_email)
        return float(percent)

    # ------------------------------------------------------------------
    # Profiler sampling — how much of a source table the profiler reads.
    # Stored as two keys so the shape stays greppable in dq_app_settings
    # and a corrupt value in one cannot silently change the other:
    #   * ``profiler_sample_kind``  — ``full`` | ``records`` | ``percent``
    #   * ``profiler_sample_value`` — row count (records) or 1-100 (percent)
    # The two forms are mutually exclusive by construction: ``kind`` picks
    # which one ``value`` means. An unset or unparseable pair reads back as
    # the compiled-in default so profiling always has a bounded default.
    # ------------------------------------------------------------------

    _PROFILER_SAMPLE_KIND_KEY = "profiler_sample_kind"
    _PROFILER_SAMPLE_VALUE_KEY = "profiler_sample_value"

    def get_profiler_sample(self) -> ProfilerSample:
        """Return the configured profiler sampling policy, falling back to the default.

        Never raises: an unset, unknown or out-of-range stored value is
        logged and replaced by the compiled-in default so a corrupt row
        cannot make profiling read an unbounded table by accident.
        """
        raw_kind = self.get_setting(self._PROFILER_SAMPLE_KIND_KEY)
        parsed = parse_profiler_sample_kind(raw_kind)
        if parsed is None:
            if raw_kind:
                logger.warning(
                    "Setting %s is not a known kind (%r); using default",
                    self._PROFILER_SAMPLE_KIND_KEY,
                    replace_control_characters(str(raw_kind)),
                )
            parsed = PROFILER_SAMPLE_KIND_DEFAULT
        kind = parsed

        if kind == PROFILER_SAMPLE_KIND_FULL:
            return ProfilerSample(kind=kind, value=0)

        value = self._get_int_setting(self._PROFILER_SAMPLE_VALUE_KEY)
        if value is None:
            # Fall back in the unit the kind actually uses — see
            # PROFILER_SAMPLE_VALUE_DEFAULT_BY_KIND for why this must not be a
            # single global default.
            value = PROFILER_SAMPLE_VALUE_DEFAULT_BY_KIND.get(kind, PROFILER_SAMPLE_VALUE_DEFAULT)
        return ProfilerSample(kind=kind, value=clamp_profiler_sample_value(kind, value))

    def save_profiler_sample(self, kind: str, value: int, *, user_email: str | None = None) -> ProfilerSample:
        """Persist the profiler sampling policy. Returns the saved value.

        Args:
            kind: One of ``full``, ``records`` or ``percent``.
            value: Row count (*records*) or percentage 1-100 (*percent*).
                Ignored when *kind* is ``full``.
            user_email: Acting admin, recorded for audit.

        Raises:
            ValueError: If *kind* is not a known sampling kind.
        """
        cleaned_kind = parse_profiler_sample_kind(kind)
        if cleaned_kind is None:
            raise ValueError(f"Unknown profiler sample kind: {kind!r}")

        stored_value = (
            0 if cleaned_kind == PROFILER_SAMPLE_KIND_FULL else clamp_profiler_sample_value(cleaned_kind, value)
        )
        self.save_setting(self._PROFILER_SAMPLE_KIND_KEY, cleaned_kind, user_email=user_email)
        self.save_setting(self._PROFILER_SAMPLE_VALUE_KEY, str(stored_value), user_email=user_email)
        return ProfilerSample(kind=cleaned_kind, value=stored_value)

    def _get_int_setting(self, key: str) -> int | None:
        raw = self.get_setting(key)
        if raw is None or raw == "":
            return None
        try:
            return int(raw)
        except (TypeError, ValueError):
            logger.warning("Setting %s is not parseable as int (%r); ignoring", key, raw)
            return None

    # ------------------------------------------------------------------
    # Rules Registry — automatic rule upgrades always require approval.
    # The former admin toggle was removed; compatibility reads and writes
    # remain so older clients receive a stable ``False`` policy.
    # ------------------------------------------------------------------

    _AUTO_UPGRADE_WITHOUT_APPROVAL_KEY = "auto_upgrade_without_approval"

    def get_auto_upgrade_without_approval(self) -> bool:
        """Return ``False``: automatic rule upgrades always require approval."""
        return False

    def save_auto_upgrade_without_approval(self, enabled: bool, *, user_email: str | None = None) -> bool:
        """Compatibility write that preserves the always-off policy."""
        self.save_setting(self._AUTO_UPGRADE_WITHOUT_APPROVAL_KEY, "false", user_email=user_email)
        return False

    # ------------------------------------------------------------------
    # Approvals mode — app-wide submit→approve gate (issue #94). A 3-value
    # enum string (see :class:`~backend.common.approvals.ApprovalMode`):
    #   * ``enabled`` (default) — authors submit, approvers/admins approve.
    #   * ``auto_bypass`` — gate stays on, but a submit auto-approves when the
    #     acting user could approve it themselves (admin, or approve_rules +
    #     edit rights on the object). Everyone else still lands in
    #     ``pending_approval``.
    #   * ``disabled`` — no approval step; every submit auto-approves.
    # An unset/corrupt row reads back as ``enabled`` so the gate can never be
    # silently disabled by a bad value (see ``normalize_approvals_mode``).
    # ------------------------------------------------------------------

    _APPROVALS_MODE_KEY = "approvals_mode"

    def get_approvals_mode(self) -> str:
        """Return the configured approvals mode; defaults to ``enabled`` when unset."""
        return normalize_approvals_mode(self.get_setting(self._APPROVALS_MODE_KEY))

    def save_approvals_mode(self, mode: str, *, user_email: str | None = None) -> str:
        """Persist the approvals mode. Returns the normalised (validated) value.

        Raises:
            ValueError: *mode* is not one of the accepted values (mapped to a
                400 by the route).
        """
        candidate = (mode or "").strip().lower()
        if candidate not in ApprovalMode.ALL:
            raise ValueError(f"Invalid approvals mode: {mode!r}. Must be one of {sorted(ApprovalMode.ALL)}.")
        self.save_setting(self._APPROVALS_MODE_KEY, candidate, user_email=user_email)
        return candidate

    # ------------------------------------------------------------------
    # Object permissions — per-grant inheritance default. Always ON
    # (cascade to child objects). The admin Configuration toggle was removed;
    # individual grants can still override inherit on the Permissions tab.
    # ------------------------------------------------------------------

    _PERMISSIONS_DEFAULT_INHERIT_KEY = "permissions_default_inherit"

    def get_permissions_default_inherit(self) -> bool:
        """Return the default for the per-grant inheritance toggle — always ``True``."""
        return True

    def save_permissions_default_inherit(self, enabled: bool, *, user_email: str | None = None) -> bool:
        """No-op persistence kept for API compatibility; cascade default stays ON."""
        # Still write for audit/compat if someone hits the old PUT endpoint,
        # but reads always return True.
        self.save_setting(self._PERMISSIONS_DEFAULT_INHERIT_KEY, "true" if enabled else "false", user_email=user_email)
        return True

    # ------------------------------------------------------------------
    # Rules Registry — default-auto-upgrade (P21-G).
    # ``default_auto_upgrade`` governs the PIN CHOSEN AT
    #     ATTACH TIME for a brand-new rule application / data-product
    #     member, when the caller does not explicitly request a pin:
    #       - ``True`` (default): the new attachment follows latest
    #         (``pinned_version = None``), matching today's behaviour.
    #       - ``False``: the new attachment is pinned to the rule's (or
    #         binding's) CURRENT version at attach time, so it only moves
    #         forward when an owner explicitly re-pins/unpins it.
    #     This mirrors dqlake's ``default_auto_upgrade`` app-setting
    #     (``backend/routers/bindings.py:_resolve_pinned_version``).
    #     It is applied ONLY when a NEW row is inserted — never on an
    #     update of an existing application/member, where an explicit
    #     ``pinned_version=None`` from the caller already means "the
    #     owner explicitly chose to follow latest / clear the pin" and
    #     must be honoured as-is. See
    #     :meth:`resolve_pinned_version_for_new_attachment` and its call
    #     sites in ``ApplyRulesService.apply_rule`` / ``DataProductService.add_member``.
    # ------------------------------------------------------------------

    _DEFAULT_AUTO_UPGRADE_KEY = "default_auto_upgrade"

    def get_default_auto_upgrade(self) -> bool:
        """Return whether new attachments default to following latest; defaults to ``True`` when unset."""
        raw = self.get_setting(self._DEFAULT_AUTO_UPGRADE_KEY)
        if raw is None:
            return True
        return raw.strip().lower() == "true"

    def save_default_auto_upgrade(self, enabled: bool, *, user_email: str | None = None) -> bool:
        """Persist the default-auto-upgrade setting. Returns the saved value."""
        self.save_setting(self._DEFAULT_AUTO_UPGRADE_KEY, "true" if enabled else "false", user_email=user_email)
        return enabled

    def resolve_pinned_version_for_new_attachment(
        self, explicit_pinned_version: int | None, current_version: int
    ) -> int | None:
        """Resolve the pin to store for a BRAND-NEW rule application / data-product member.

        Call this ONLY from the insert path of a new attachment — never
        when updating an existing row (see the module-level comment on
        ``default_auto_upgrade`` above for why this is attach-time-only).

        Args:
            explicit_pinned_version: The pin the caller explicitly requested,
                or ``None`` if the caller left it unspecified (the common
                case — most attach flows have no pin control at all).
            current_version: The rule's (or binding's) current published/
                approved version, used as the pin when ``default_auto_upgrade``
                is off.

        Returns:
            ``explicit_pinned_version`` unchanged if the caller specified one;
            otherwise ``None`` (follow latest) when ``default_auto_upgrade`` is
            on, or ``current_version`` when it's off.
        """
        if explicit_pinned_version is not None:
            return explicit_pinned_version
        if self.get_default_auto_upgrade():
            return None
        return current_version

    # ------------------------------------------------------------------
    # Global Results tab — the app-wide, all-tables Results surface
    # (``routes/_sidebar/results.tsx`` + its sidebar entry). ON by default
    # (admin Configuration toggles removed). An explicit ``"false"`` still
    # reads as off for API backwards compatibility. The UI always shows the
    # Results nav and homepage score explainer regardless of this setting.
    # ------------------------------------------------------------------

    _GLOBAL_RESULTS_ENABLED_KEY = "global_results_enabled"

    def get_global_results_enabled(self) -> bool:
        """Return whether the global Results tab is enabled; defaults to ``True`` when unset."""
        raw = self.get_setting(self._GLOBAL_RESULTS_ENABLED_KEY)
        if raw is None:
            return True
        return raw.strip().lower() == "true"

    def save_global_results_enabled(self, enabled: bool, *, user_email: str | None = None) -> bool:
        """Persist the global-Results-tab setting. Returns the saved value."""
        self.save_setting(self._GLOBAL_RESULTS_ENABLED_KEY, "true" if enabled else "false", user_email=user_email)
        return enabled

    # ------------------------------------------------------------------
    # Rules Results tab — whether the per-rule "Results" tab is surfaced
    # inside the Rules Registry rule dialog. Distinct from
    # ``global_results_enabled`` above (that gates the app-wide, all-tables
    # Results SURFACE + its sidebar entry); this gates only the Results TAB on
    # an individual rule. ON by default (admin Configuration toggles removed).
    # An explicit ``"false"`` still reads as off for API backwards compatibility.
    # ------------------------------------------------------------------

    _RULES_RESULTS_TAB_ENABLED_KEY = "rules_results_tab_enabled"

    def get_rules_results_tab_enabled(self) -> bool:
        """Return whether the per-rule Results tab is enabled; defaults to ``True`` when unset."""
        raw = self.get_setting(self._RULES_RESULTS_TAB_ENABLED_KEY)
        if raw is None:
            return True
        return raw.strip().lower() == "true"

    def save_rules_results_tab_enabled(self, enabled: bool, *, user_email: str | None = None) -> bool:
        """Persist the rules-Results-tab setting. Returns the saved value."""
        self.save_setting(self._RULES_RESULTS_TAB_ENABLED_KEY, "true" if enabled else "false", user_email=user_email)
        return enabled

    # ------------------------------------------------------------------
    # Require-draft-run-before-submit (issue B2-12) — a governance gate that,
    # when ON, refuses to SUBMIT a monitored table / table space (or a
    # per-table applied rule) for review — and equally refuses the
    # auto-approve shortcut that the approvals-mode setting would otherwise
    # take — until a draft run has been recorded for the target table(s). This
    # forces authors to dry-run-test their checks before they enter review.
    #
    # Defaults to ``False`` (OFF) so existing deploys keep today's behaviour:
    # a submit never requires a prior run. Only an explicit ``"true"`` reads as
    # on; an unset or any other value reads as off. Registry rules are
    # table-agnostic (no single table to validate) and cross-table SQL checks
    # have no home table, so the gate does not apply to those submits — see
    # ``DraftRunGateService`` and the route call sites for the exact scoping.
    # ------------------------------------------------------------------

    _REQUIRE_DRAFT_RUN_BEFORE_SUBMIT_KEY = "require_draft_run_before_submit"

    def get_require_draft_run_before_submit(self) -> bool:
        """Return whether a draft run is required before submit; defaults to ``False`` (off) when unset."""
        raw = self.get_setting(self._REQUIRE_DRAFT_RUN_BEFORE_SUBMIT_KEY)
        return raw is not None and raw.strip().lower() == "true"

    def save_require_draft_run_before_submit(self, enabled: bool, *, user_email: str | None = None) -> bool:
        """Persist the require-draft-run-before-submit setting. Returns the saved value."""
        self.save_setting(
            self._REQUIRE_DRAFT_RUN_BEFORE_SUBMIT_KEY, "true" if enabled else "false", user_email=user_email
        )
        return enabled

    # ------------------------------------------------------------------
    # Share new tables / collections with the workspace users group.
    # When ON, ``PermissionsService.seed_default_grants`` materialises the
    # users-group default grant on newly created monitored tables and
    # collections. When OFF (the default), only the owner grant is seeded —
    # tables/collections stay private until someone explicitly grants access.
    # Registry rules always seed the users-group grant (rules are meant to be
    # discoverable/reusable workspace-wide).
    # ------------------------------------------------------------------

    _SHARE_TABLES_WITH_WORKSPACE_USERS_KEY = "share_tables_with_workspace_users"

    def get_share_tables_with_workspace_users(self) -> bool:
        """Return whether new tables/collections get a users-group grant; defaults to ``False`` (off)."""
        raw = self.get_setting(self._SHARE_TABLES_WITH_WORKSPACE_USERS_KEY)
        return raw is not None and raw.strip().lower() == "true"

    def save_share_tables_with_workspace_users(self, enabled: bool, *, user_email: str | None = None) -> bool:
        """Persist the share-tables-with-workspace-users setting. Returns the saved value."""
        self.save_setting(
            self._SHARE_TABLES_WITH_WORKSPACE_USERS_KEY,
            "true" if enabled else "false",
            user_email=user_email,
        )
        return enabled

    # ------------------------------------------------------------------
    # Run review statuses — admin-managed list of labels surfaced on the
    # Runs detail page (next to comments) and as a Runs History filter.
    # Stored as a JSON array under ``run_review_statuses_v1``. One entry
    # MUST be flagged ``is_default``; that value is what
    # ``ReviewStatusService`` returns virtually for runs that have never
    # been explicitly reviewed.
    #
    # The seed catalogue below is persisted once at startup via
    # :meth:`seed_run_review_statuses_if_absent` (called from the app
    # lifespan after migrations). The read path is side-effect free: if
    # the setting is somehow still unset it returns the seed *virtually*
    # without writing, so a GET (e.g. the Runs listing) never turns into
    # a write and read-only health probes don't mutate state.
    # ------------------------------------------------------------------

    _RUN_REVIEW_STATUSES_KEY = "run_review_statuses_v1"

    # Default catalogue shipped on first read. The colors are token
    # names the UI maps to its design-system palette so we can rebrand
    # without touching backend data.
    _RUN_REVIEW_STATUSES_SEED: list[dict] = [
        {
            "value": "Pending review",
            "description": "Awaiting business review",
            "color": "gray",
            "is_default": True,
        },
        {
            "value": "False positive",
            "description": "Rule is wrong, not a real issue",
            "color": "amber",
            "is_default": False,
        },
        {
            "value": "Confirmed",
            "description": "Known issue, accepted by owners",
            "color": "red",
            "is_default": False,
        },
        {
            "value": "Resolved",
            "description": "Fixed upstream",
            "color": "green",
            "is_default": False,
        },
    ]

    def get_run_review_statuses(self) -> list[dict]:
        """Return the admin-managed catalogue of run review status values.

        Pure read — never writes. When the setting is unset (or
        malformed) this returns the normalised seed list *virtually*
        rather than persisting it; the seed is written once at startup by
        :meth:`seed_run_review_statuses_if_absent`. Keeping this read-only
        means the Runs listing GET (which calls this) and read-only health
        probes don't trigger a ``dq_app_settings`` write.

        Returned entries are always normalised — ``value`` trimmed,
        ``description`` defaulted to empty string, ``color`` defaulted
        to ``"gray"``, ``is_default`` coerced to bool — so call sites
        can index by field without defensive lookups.
        """
        raw = self.get_setting(self._RUN_REVIEW_STATUSES_KEY)
        if not raw:
            return [self._normalise_status_entry(e) for e in self._RUN_REVIEW_STATUSES_SEED]

        try:
            parsed = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            logger.warning("run_review_statuses_v1 is not valid JSON; falling back to seed")
            return [self._normalise_status_entry(e) for e in self._RUN_REVIEW_STATUSES_SEED]
        if not isinstance(parsed, list):
            logger.warning("run_review_statuses_v1 is not a list; falling back to seed")
            return [self._normalise_status_entry(e) for e in self._RUN_REVIEW_STATUSES_SEED]

        out: list[dict] = []
        for item in parsed:
            if not isinstance(item, dict):
                continue
            normalised = self._normalise_status_entry(item)
            if normalised["value"]:
                out.append(normalised)
        # Defensive: if the persisted list is malformed and we end up
        # with nothing, surface the seed rather than an empty dropdown.
        return out or [self._normalise_status_entry(e) for e in self._RUN_REVIEW_STATUSES_SEED]

    def seed_run_review_statuses_if_absent(self, *, user_email: str | None = None) -> bool:
        """Persist the seed catalogue iff no value exists yet.

        Called once at startup (after migrations) so the read path stays
        side-effect free. Idempotent: returns ``False`` (no write) when a
        value is already present, ``True`` when it seeded. ``save_setting``
        is an upsert keyed by ``setting_key``, so the rare case of two
        first-start workers racing converges instead of conflicting.
        """
        if self.get_setting(self._RUN_REVIEW_STATUSES_KEY):
            return False
        logger.info("Seeding default run_review_statuses at startup")
        self._persist_run_review_statuses(self._RUN_REVIEW_STATUSES_SEED, user_email=user_email)
        return True

    def save_run_review_statuses(
        self,
        statuses: list[dict],
        *,
        user_email: str | None = None,
    ) -> list[dict]:
        """Replace the admin-managed catalogue, enforcing exactly one default.

        Validation rules (raise ``ValueError`` on violation so the route
        can turn them into a 400):
        - At least one entry is required (callers always need a default
          to surface for unreviewed runs).
        - ``value`` must be non-empty, trimmed, and unique within the list.
        - Exactly one entry must have ``is_default=True``.
        """
        cleaned: list[dict] = []
        seen: set[str] = set()
        for item in statuses or []:
            if not isinstance(item, dict):
                continue
            normalised = self._normalise_status_entry(item)
            value = normalised["value"]
            if not value:
                raise ValueError("Run review status 'value' must be non-empty.")
            if value in seen:
                raise ValueError(f"Duplicate run review status value: {value!r}.")
            seen.add(value)
            cleaned.append(normalised)

        if not cleaned:
            raise ValueError("At least one run review status is required.")

        defaults = [e for e in cleaned if e["is_default"]]
        if len(defaults) != 1:
            raise ValueError(f"Exactly one run review status must be marked as default; got {len(defaults)}.")

        self._persist_run_review_statuses(cleaned, user_email=user_email)
        return cleaned

    def get_default_run_review_status(self) -> str:
        """Return the ``value`` of the catalogue entry flagged ``is_default``.

        Called by ``ReviewStatusService`` to surface an effective status
        for runs that have no explicit row. Guaranteed non-empty because
        :meth:`save_run_review_statuses` enforces the invariant.
        """
        for entry in self.get_run_review_statuses():
            if entry["is_default"]:
                return entry["value"]
        # Should be unreachable thanks to the save-side invariant, but
        # we fall back to the seed default rather than raise so a buggy
        # write can't take down the whole listings endpoint.
        return self._RUN_REVIEW_STATUSES_SEED[0]["value"]

    def _persist_run_review_statuses(
        self,
        entries: list[dict],
        *,
        user_email: str | None,
    ) -> None:
        self.save_setting(
            self._RUN_REVIEW_STATUSES_KEY,
            json.dumps([self._normalise_status_entry(e) for e in entries]),
            user_email=user_email,
        )
        logger.info("Saved %d run review status(es) (by=%s)", len(entries), user_email or "system")

    # ------------------------------------------------------------------
    # Reserved label definitions — Rules Registry Phase 1. Dimensions &
    # severity are TAGS, not new tables: they are pre-built entries in the
    # same ``label_definitions`` JSON blob (see ``routes.v1.config``),
    # flagged ``is_builtin`` so the save endpoint can refuse to delete or
    # rename them. Seeded once at startup (mirrors
    # ``seed_run_review_statuses_if_absent`` above); the read path
    # (``routes.v1.config.get_label_definitions``) stays side-effect free.
    #
    # Kept as raw dicts (not the ``LabelDefinition`` pydantic model) to
    # avoid a services -> routes import — ``routes.v1.config`` already
    # imports ``AppSettingsService``, so importing back would cycle.
    # ------------------------------------------------------------------

    _LABEL_DEFINITIONS_KEY = "label_definitions"

    _RESERVED_LABEL_DEFINITION_SEEDS: list[dict] = [
        {
            "key": "dimension",
            "description": "Data quality dimension the rule measures.",
            "values": ["Validity", "Completeness", "Accuracy", "Consistency", "Uniqueness", "Timeliness"],
            # Fixed, admin-curated catalog — rule authors pick from this list,
            # they don't extend it inline. Enforced server-side regardless of
            # this seed value; see ``_NO_CUSTOM_VALUE_BUILTIN_KEYS`` in
            # ``routes.v1.config``.
            "allow_custom_values": False,
            "is_builtin": True,
            "value_colors": {
                "Validity": "#2563EB",
                "Completeness": "#16A34A",
                "Accuracy": "#D97706",
                "Consistency": "#7C3AED",
                "Uniqueness": "#0891B2",
                "Timeliness": "#DB2777",
            },
            # One-line explanations lifted from the DQ dimension glossary so
            # authors get the same definitions wherever the value is shown
            # (admin editor, label picker tooltip).
            "value_descriptions": {
                "Validity": "Whether values match the expected format or rules.",
                "Completeness": "Whether all required values are present (no missing data).",
                "Accuracy": "Whether values reflect the real-world truth they represent.",
                "Consistency": "Whether values agree across systems, tables, or time.",
                "Uniqueness": "Whether records that should be unique actually are.",
                "Timeliness": "Whether data is available within the expected time window.",
            },
        },
        {
            "key": "severity",
            "description": "Rule severity, independent of DQX criticality (warn/error).",
            "values": ["Low", "Medium", "High", "Critical"],
            "allow_custom_values": False,
            "is_builtin": True,
            "value_colors": {
                "Low": "#6B7280",
                "Medium": "#D97706",
                "High": "#EA580C",
                "Critical": "#DC2626",
            },
            # Admin-editable severity -> DQX criticality mapping consumed by
            # ``registry_models.resolve_criticality`` (materializer). Matches
            # the historical hardcoded defaults
            # (``registry_models.SEVERITY_TO_CRITICALITY``).
            "value_criticality": {
                "Low": "warn",
                "Medium": "warn",
                "High": "error",
                "Critical": "error",
            },
            # One-line explanations shown alongside each severity wherever the
            # value is surfaced (admin editor, label picker tooltip) — parallel
            # to the dimension seed's ``value_descriptions`` above.
            "value_descriptions": {
                "Critical": (
                    "Blocking issues with severe impact on pipelines, use-case outcomes, or regulatory "
                    "requirements — must be resolved before the data is trusted or consumed."
                ),
                "High": (
                    "Serious issues that significantly undermine data reliability or downstream decisions "
                    "and should be addressed promptly."
                ),
                "Medium": (
                    "Moderate issues worth investigating that may affect some consumers but don't block "
                    "usage of the data."
                ),
                "Low": "Minor issues with limited impact — track and address opportunistically.",
            },
        },
    ]

    def get_label_definitions(self, *, strict: bool = False) -> list[dict]:
        """Return the stored ``label_definitions`` list as raw dicts.

        The default read is defensive, shared by the seeding path below and
        ``registry_models.resolve_criticality``: malformed JSON, a non-list
        payload, or non-dict entries degrade to an empty / filtered list with a
        WARNING rather than propagating. Kept as raw dicts (not the
        ``LabelDefinition`` pydantic model) to avoid a services -> routes import
        cycle — see the class-level note.

        Args:
            strict: Raise instead of degrading when the stored value is
                malformed. Used by gates that must fail closed, such as the
                mandatory-tag check on submission.

        Raises:
            ValueError: *strict* is set and the stored value is not a JSON
                list of objects.
        """
        raw = self.get_setting(self._LABEL_DEFINITIONS_KEY)
        if not raw:
            return []
        try:
            parsed = json.loads(raw)
        except (TypeError, json.JSONDecodeError) as error:
            if strict:
                raise ValueError("label_definitions setting is not valid JSON") from error
            logger.warning("label_definitions setting is not valid JSON; treating as empty")
            return []
        if not isinstance(parsed, list):
            if strict:
                raise ValueError("label_definitions setting is not a list")
            logger.warning("label_definitions setting is not a list; treating as empty")
            return []
        definitions = [item for item in parsed if isinstance(item, dict)]
        if strict and len(definitions) != len(parsed):
            raise ValueError("label_definitions setting contains non-object entries")
        return definitions

    def seed_reserved_label_definitions_if_absent(self, *, user_email: str | None = None) -> bool:
        """Ensure the reserved ``dimension``/``severity`` label keys exist.

        Idempotent and non-destructive: reads the current
        ``label_definitions`` list, adds only the reserved seed entries
        whose ``key`` is not already present, and leaves every existing
        entry (admin-edited or not) untouched. Returns ``True`` iff a
        write happened.
        """
        existing = self.get_label_definitions()
        existing_keys = {item.get("key") for item in existing}
        missing = [seed for seed in self._RESERVED_LABEL_DEFINITION_SEEDS if seed["key"] not in existing_keys]
        if not missing:
            return False

        updated = existing + [json.loads(json.dumps(seed)) for seed in missing]
        self.save_setting(self._LABEL_DEFINITIONS_KEY, json.dumps(updated), user_email=user_email)
        logger.info("Seeded reserved label definition(s): %s", [s["key"] for s in missing])
        return True

    def backfill_reserved_value_descriptions_if_missing(self, *, user_email: str | None = None) -> bool:
        """Fill in seed ``value_descriptions`` for already-seeded reserved keys.

        The seed above is only applied to keys that don't yet exist
        (:meth:`seed_reserved_label_definitions_if_absent`), so a deployment
        that was seeded before a description was added to the seed never picks
        it up. This closes that gap: for each stored reserved definition, it
        copies over any ``value_descriptions`` entry the seed defines but the
        stored definition is missing.

        Safe and non-destructive: an existing (admin-authored) description is
        never overwritten, descriptions are only added for values the stored
        definition still lists, and no other field or user-created definition
        is touched. Idempotent — returns ``True`` iff a write happened.
        """
        seeds_by_key = {seed["key"]: seed for seed in self._RESERVED_LABEL_DEFINITION_SEEDS}
        existing = self.get_label_definitions()
        changed = False

        for definition in existing:
            seed = seeds_by_key.get(definition.get("key"))
            if seed is None:
                continue
            seed_descriptions = seed.get("value_descriptions")
            if not seed_descriptions:
                continue
            current = definition.get("value_descriptions")
            if not isinstance(current, dict):
                current = {}
            defined_values = set(definition.get("values") or seed.get("values") or [])
            for value, description in seed_descriptions.items():
                if value in defined_values and not current.get(value):
                    current[value] = description
                    changed = True
            if current:
                definition["value_descriptions"] = current

        if not changed:
            return False

        self.save_setting(self._LABEL_DEFINITIONS_KEY, json.dumps(existing), user_email=user_email)
        logger.info("Backfilled reserved label value_descriptions for keys: %s", list(seeds_by_key))
        return True

    # ------------------------------------------------------------------
    # AI Gateway settings — Rules Registry Phase 4A. Kill-switch, serving
    # endpoint name, and per-user hourly rate limit for AIGateway
    # (services/ai_gateway.py). AI is ON by default (per explicit product
    # request) so the AI-assisted authoring surfaces work out of the box on
    # a fresh deploy. The admin kill-switch remains: setting ``ai_enabled``
    # to ``false`` turns every AI affordance off app-wide. Note the cost
    # implication — AI model calls run On-Behalf-Of the caller
    # (see ``get_ai_gateway``), so an enabled default means those calls can
    # be incurred without an explicit opt-in.
    # ------------------------------------------------------------------

    _AI_ENABLED_KEY = "ai_enabled"
    _AI_ENABLED_SOURCE_KEY = "ai_enabled_source"
    _AI_ENDPOINT_NAME_KEY = "ai_endpoint_name"
    _AI_RATE_LIMIT_KEY = "ai_rate_limit_per_user_per_hour"

    AI_RATE_LIMIT_DEFAULT = 30

    # Seeded default AI model service — a reasonable out-of-the-box
    # selection for the admin dropdown (Rules Registry Phase 7F). AI is ON by
    # default (see :meth:`get_ai_enabled`) and this endpoint is what shows up
    # pre-selected. An admin who explicitly saves an empty value gets that
    # empty value back (see the ``raw is None`` check below) rather than being
    # forced back to the default on every read.
    #
    # Chosen over the previous gpt-5-4-nano default because a
    # live golden-set eval against field-eng (see
    # ``tests/ai_eval/test_rule_suggester_live.py``) showed nano returning
    # NO suggestions on tables past ~50 columns (blew the fixed max_tokens
    # budget mid-JSON), and taking three of seven planted wrong-column
    # bindings that structural post-processing cannot catch. Sonnet held
    # recall at 0.917, took only one wrong-column binding, and completed
    # wide tables successfully. Admins can still switch to nano/mini/haiku
    # via the AI settings dropdown, but the fresh-deploy default now points
    # at a model that works on realistic (wide) tables out of the box.
    #
    # Names are Unity Gateway model services (``system.ai.*``): the legacy
    # ``databricks-*`` pay-per-token serving endpoints are retired on
    # March 30, 2027. Names saved before the migration are mapped onto their
    # model service on read (see :func:`model_service_name`).
    #
    # Claude Sonnet 5.5 replaced Claude Sonnet 4.5, the default of the eval
    # above: Databricks deprecated Sonnet 4.5 (retired March 15, 2027) and
    # only workspaces that already used it can still call it. Sonnet 5.5
    # rejects ``temperature``; :class:`AIGateway` retries without it.
    AI_ENDPOINT_NAME_DEFAULT = "system.ai.claude-sonnet-5-5"

    def get_ai_enabled(self) -> bool:
        """Return whether the AI kill-switch is on; defaults to ``True`` (on) when unset.

        AI features are enabled by default so a fresh deploy is usable without
        an explicit opt-in. An admin can still turn everything off by saving
        ``ai_enabled = false`` (the kill-switch). Only an unset value (no row)
        or an explicit ``"true"`` reads as on; any other stored value — including
        ``"false"`` — is off.
        """
        raw = self.get_setting(self._AI_ENABLED_KEY)
        if raw is None:
            return True
        return raw.strip().lower() == "true"

    def save_ai_enabled(
        self,
        enabled: bool,
        *,
        user_email: str | None = None,
        source: AiEnabledSource = "admin",
    ) -> bool:
        """Persist the AI kill-switch setting. Returns the saved value.

        Args:
            enabled: Whether AI features are on.
            user_email: Who made the change.
            source: *admin* for an administrator's choice, *setup* when setup turned AI
                off (or back on) because Studio users could not use the AI model. Setup
                never overrides an administrator's choice.
        """
        self.save_setting(self._AI_ENABLED_KEY, "true" if enabled else "false", user_email=user_email)
        self.save_setting(self._AI_ENABLED_SOURCE_KEY, source, user_email=user_email)
        return enabled

    def get_ai_enabled_source(self) -> AiEnabledSource:
        """Return who decided the AI kill-switch: the *default*, an *admin*, or *setup*."""
        if self.get_setting(self._AI_ENABLED_KEY) is None:
            return "default"
        return "setup" if self.get_setting(self._AI_ENABLED_SOURCE_KEY) == "setup" else "admin"

    def get_ai_endpoint_name(self) -> str:
        """Return the configured AI model service name.

        Defaults to :data:`AI_ENDPOINT_NAME_DEFAULT` when the setting has
        never been saved (no row). An admin who explicitly saves an empty
        value gets ``""`` back, not the default — the row exists, it's just
        empty. A legacy ``databricks-*`` endpoint name is returned as its
        ``system.ai`` model service.
        """
        raw = self.get_setting(self._AI_ENDPOINT_NAME_KEY)
        if raw is None:
            return self.AI_ENDPOINT_NAME_DEFAULT
        return model_service_name(raw)

    def save_ai_endpoint_name(self, endpoint_name: str, *, user_email: str | None = None) -> str:
        """Persist the AI model service name. Returns the cleaned value (legacy names mapped)."""
        cleaned = model_service_name(endpoint_name)
        self.save_setting(self._AI_ENDPOINT_NAME_KEY, cleaned, user_email=user_email)
        return cleaned

    def get_ai_rate_limit_per_user_per_hour(self) -> int:
        """Return the configured per-user hourly AI call cap; defaults to :data:`AI_RATE_LIMIT_DEFAULT`."""
        value = self._get_int_setting(self._AI_RATE_LIMIT_KEY)
        return value if value is not None else self.AI_RATE_LIMIT_DEFAULT

    def save_ai_rate_limit_per_user_per_hour(self, limit: int, *, user_email: str | None = None) -> int:
        """Persist the per-user hourly AI call cap. Returns the saved value."""
        self.save_setting(self._AI_RATE_LIMIT_KEY, str(int(limit)), user_email=user_email)
        return int(limit)

    # ------------------------------------------------------------------
    # Pass-threshold setting — org-wide default minimum pass rate (%).
    # Resolution order: per-column override → per-rule override →
    # registry-rule default → this admin default (compiled fallback 70).
    # ------------------------------------------------------------------

    _DEFAULT_PASS_THRESHOLD_KEY = "default_pass_threshold"

    def get_default_pass_threshold(self) -> int:
        """Org-wide default minimum pass rate (%) below which a check warns.

        Returns the compiled default (70) when unset or unparseable. Clamped to
        [0, 100] defensively so a hand-edited row can never escape the range.
        """
        value = self._get_int_setting(self._DEFAULT_PASS_THRESHOLD_KEY)
        if value is None:
            return DEFAULT_PASS_THRESHOLD_DEFAULT
        return max(0, min(100, value))

    def save_default_pass_threshold(self, value: int, *, user_email: str | None = None) -> int:
        """Persist the org-wide default pass threshold. Returns the clamped value."""
        clamped = max(0, min(100, int(value)))
        self.save_setting(self._DEFAULT_PASS_THRESHOLD_KEY, str(clamped), user_email=user_email)
        return clamped

    # ------------------------------------------------------------------
    # Pass-threshold feature toggle — master switch. When False, the UI
    # hides all threshold controls and the materializer emits no threshold
    # metadata; breach evaluation is also disabled server-side.
    # ------------------------------------------------------------------

    _PASS_THRESHOLD_ENABLED_KEY = "pass_threshold_enabled"

    def get_pass_threshold_enabled(self) -> bool:
        """Master switch for the pass-threshold feature (default ON).

        Returns *True* when the setting has never been persisted (``raw is
        None``) so the feature is enabled by default across all deployments.
        """
        raw = self.get_setting(self._PASS_THRESHOLD_ENABLED_KEY)
        return raw is None or raw.strip().lower() == "true"

    def save_pass_threshold_enabled(self, enabled: bool, *, user_email: str | None = None) -> bool:
        """Persist the pass-threshold feature toggle. Returns the saved value."""
        self.save_setting(self._PASS_THRESHOLD_ENABLED_KEY, "true" if enabled else "false", user_email=user_email)
        return enabled

    # ------------------------------------------------------------------
    # Embeddings settings — Rules Registry Phase 4B/4C, auto-derived since
    # Phase 8B. The admin UI only exposes the AI enable toggle + serving-
    # endpoint dropdown; the embedding endpoint defaults so cosine rule
    # suggestions work from that alone.
    #
    #   * ``embedding_endpoint_name`` — Unity Gateway model service that
    #     turns rule/query text into an embedding vector
    #     (``services/rule_embeddings.py``). Defaults to
    #     :data:`EMBEDDING_ENDPOINT_NAME_DEFAULT`, a Databricks-provided
    #     embedding model available out-of-the-box in most workspaces.
    #
    # The setter is kept (and the setting remains independently overridable
    # via direct API calls) for backwards compatibility/testing — nothing
    # in the UI writes to it anymore. ``AiBootstrap.ensure_ai_ready`` /
    # the suggester degrade gracefully if the embedding model isn't
    # usable yet — see ``services/ai_bootstrap.py``.
    # ------------------------------------------------------------------

    _EMBEDDING_ENDPOINT_NAME_KEY = "embedding_endpoint_name"

    # A widely-available Databricks-provided embedding model service — a
    # reasonable out-of-the-box default so the rule-mapping suggester
    # works the moment an admin flips "Enable AI" on, without a separate
    # embedding-endpoint field to fill in.
    EMBEDDING_ENDPOINT_NAME_DEFAULT = "system.ai.gte-large-en"

    def get_embedding_endpoint_name(self) -> str:
        """Return the embedding model service name.

        Defaults to :data:`EMBEDDING_ENDPOINT_NAME_DEFAULT` when the
        setting is unset — either no row at all, or a row holding an
        empty/whitespace-only value. A legacy ``databricks-*`` endpoint
        name is returned as its ``system.ai`` model service.
        """
        raw = self.get_setting(self._EMBEDDING_ENDPOINT_NAME_KEY)
        if raw is None or not raw.strip():
            return self.EMBEDDING_ENDPOINT_NAME_DEFAULT
        return model_service_name(raw)

    def save_embedding_endpoint_name(self, endpoint_name: str, *, user_email: str | None = None) -> str:
        """Persist the embedding model service name. Returns the cleaned value (legacy names mapped)."""
        cleaned = model_service_name(endpoint_name)
        self.save_setting(self._EMBEDDING_ENDPOINT_NAME_KEY, cleaned, user_email=user_email)
        return cleaned

    # ------------------------------------------------------------------
    # Tag auto-apply (apply-on-tag feature) — when ON, tag-mapped rules
    # are eagerly auto-attached to tables that receive a matching UC tag,
    # rather than only feeding them as suggestions for an owner to review.
    # Defaults to ``False`` (suggestion-only) so a fresh deploy or an unset
    # row never silently auto-applies rules; an admin must explicitly opt in.
    # Only an explicit ``"true"`` reads as on; any other value reads as off.
    # ------------------------------------------------------------------

    _TAG_AUTO_APPLY_KEY = "tag_auto_apply"

    def get_tag_auto_apply(self) -> bool:
        """Whether tag-mapped rules eagerly auto-attach (True) vs. only feed suggestions (False, default)."""
        raw = self.get_setting(self._TAG_AUTO_APPLY_KEY)
        return raw is not None and raw.strip().lower() == "true"

    def save_tag_auto_apply(self, enabled: bool, *, user_email: str | None = None) -> bool:
        """Persist the tag-auto-apply setting. Returns the saved value."""
        self.save_setting(self._TAG_AUTO_APPLY_KEY, "true" if enabled else "false", user_email=user_email)
        return enabled

    # ------------------------------------------------------------------
    # Compute settings (P22-B) — the SQL warehouse used for app-side
    # ad-hoc SQL (View Data preview, discovery-style reads) and the jobs
    # compute used for the task-runner submission path. Both mirror
    # dqlake's Settings "jobs" section.
    #
    #   * ``sql_warehouse_id`` — a bare warehouse id. When unset (no row,
    #     or an empty value) callers fall back to the bundle-bound
    #     ``DATABRICKS_WAREHOUSE_ID`` env var, i.e. today's behaviour.
    #     :meth:`get_sql_warehouse_id` returns ``None`` in that case so
    #     the resolver (:func:`resolve_warehouse_id`) can apply the env
    #     fallback in one place.
    #   * ``jobs_compute_v1`` — a small JSON object describing the compute
    #     the task-runner job should use. ``{"kind": "serverless"}``
    #     (default) or ``{"kind": "existing_cluster", "cluster_id": "..."}``.
    #     Persisted + surfaced now; the submission-side wiring is a
    #     documented follow-up because ``job_service.py`` is frozen (see the
    #     route docstring in ``routes/v1/compute.py``).
    # ------------------------------------------------------------------

    _SQL_WAREHOUSE_ID_KEY = "sql_warehouse_id"
    _JOBS_COMPUTE_KEY = "jobs_compute_v1"

    JOBS_COMPUTE_SERVERLESS = "serverless"
    JOBS_COMPUTE_EXISTING_CLUSTER = "existing_cluster"

    def get_sql_warehouse_id(self) -> str | None:
        """Return the configured SQL warehouse id, or ``None`` when unset.

        ``None`` means "no admin override" — the caller should fall back
        to the ``DATABRICKS_WAREHOUSE_ID`` env var. An empty/whitespace
        stored value is treated the same as unset.
        """
        raw = self.get_setting(self._SQL_WAREHOUSE_ID_KEY)
        if raw is None or not raw.strip():
            return None
        return raw.strip()

    def save_sql_warehouse_id(self, warehouse_id: str, *, user_email: str | None = None) -> str:
        """Persist the SQL warehouse id (trimmed). An empty value clears the override."""
        cleaned = (warehouse_id or "").strip()
        self.save_setting(self._SQL_WAREHOUSE_ID_KEY, cleaned, user_email=user_email)
        return cleaned

    def get_jobs_compute(self) -> dict:
        """Return the configured jobs-compute selection.

        Defaults to ``{"kind": "serverless"}`` when unset or malformed so
        callers always get a well-formed object. An ``existing_cluster``
        selection carries a non-empty ``cluster_id``; anything else
        collapses back to serverless.
        """
        raw = self.get_setting(self._JOBS_COMPUTE_KEY)
        if not raw:
            return {"kind": self.JOBS_COMPUTE_SERVERLESS}
        try:
            parsed = json.loads(raw)
        except (TypeError, json.JSONDecodeError):
            logger.warning("jobs_compute_v1 setting is not valid JSON; defaulting to serverless")
            return {"kind": self.JOBS_COMPUTE_SERVERLESS}
        if not isinstance(parsed, dict):
            return {"kind": self.JOBS_COMPUTE_SERVERLESS}
        return self._normalise_jobs_compute(parsed)

    def save_jobs_compute(self, compute: dict, *, user_email: str | None = None) -> dict:
        """Persist the jobs-compute selection. Returns the normalised value."""
        normalised = self._normalise_jobs_compute(compute if isinstance(compute, dict) else {})
        self.save_setting(self._JOBS_COMPUTE_KEY, json.dumps(normalised), user_email=user_email)
        return normalised

    @classmethod
    def _normalise_jobs_compute(cls, compute: dict) -> dict:
        kind = compute.get("kind")
        if kind == cls.JOBS_COMPUTE_EXISTING_CLUSTER:
            cluster_id = compute.get("cluster_id")
            if isinstance(cluster_id, str) and cluster_id.strip():
                return {"kind": cls.JOBS_COMPUTE_EXISTING_CLUSTER, "cluster_id": cluster_id.strip()}
        return {"kind": cls.JOBS_COMPUTE_SERVERLESS}

    @staticmethod
    def _normalise_status_entry(item: dict) -> dict:
        value = (item.get("value") or "").strip() if isinstance(item.get("value"), str) else ""
        description = item.get("description") or ""
        if not isinstance(description, str):
            description = ""
        color = item.get("color") or "gray"
        if not isinstance(color, str) or not color.strip():
            color = "gray"
        return {
            "value": value,
            "description": description.strip(),
            "color": color.strip(),
            "is_default": bool(item.get("is_default")),
        }

    # ------------------------------------------------------------------
    # Branding — company name, header logos and colour theme (custom styling).
    # ``branding_v1`` holds the JSON value, including each logo's content hash;
    # each logo's bytes have their own key so the (small) branding read never
    # carries image bytes.
    # ------------------------------------------------------------------

    def get_branding(self) -> dict[str, object]:
        """Return the stored branding, with invalid fields dropped."""
        return parse_stored_branding(self.get_setting(_BRANDING_KEY))

    def _save_branding(self, branding: dict[str, object], user_email: str | None) -> dict[str, object]:
        self.save_setting(_BRANDING_KEY, json.dumps(branding), user_email=user_email)
        return branding

    def save_branding_company_name(self, name: object, *, user_email: str | None = None) -> dict[str, object]:
        """Validate and store the company name (empty clears it)."""
        branding = self.get_branding()
        branding["company_name"] = sanitize_company_name(name)
        return self._save_branding(branding, user_email)

    def save_branding_theme(
        self,
        preset: object,
        light_colors: object,
        dark_customised: bool,
        dark_colors: object,
        *,
        user_email: str | None = None,
    ) -> dict[str, object]:
        """Validate and store the colour theme.

        Saving with a preset selected updates that preset: a custom preset's colours, or the saved
        edit of a built-in preset (its original colours stay available to "Reset theme"). A theme
        with colours but no preset (a new theme) is kept as a new custom preset, "Custom N",
        reusing an existing custom preset with the same colours.
        """
        branding = self.get_branding()
        custom = branding_custom_presets(branding)
        dark_map = normalize_colors(dark_colors)
        light: dict[str, object] = {"colors": normalize_colors(light_colors)}
        dark: dict[str, object] = {"customised": bool(dark_customised) and bool(dark_map), "colors": dark_map}
        chosen = validate_preset(preset, tuple(str(c["id"]) for c in custom))
        if chosen is None and (light["colors"] or dark_map):
            chosen = self._custom_preset_for(custom, light, dark)
        else:
            for existing in custom:
                if existing["id"] == chosen:
                    existing["light"] = light
                    existing["dark"] = dark
        edited = branding_edited_presets(branding)
        if chosen in PRESET_IDS:
            edited = [e for e in edited if e["id"] != chosen] + [{"id": chosen, "light": light, "dark": dark}]
        branding["edited_presets"] = edited
        branding["preset"] = chosen
        branding["light"] = light
        branding["dark"] = dark
        branding["custom_presets"] = custom
        return self._save_branding(branding, user_email)

    @staticmethod
    def _custom_preset_for(custom: list[dict[str, object]], light: dict[str, object], dark: dict[str, object]) -> str:
        for existing in custom:
            if existing["light"] == light and existing["dark"] == dark:
                return str(existing["id"])
        if len(custom) >= MAX_CUSTOM_PRESETS:
            raise BrandingValidationError(
                f"You can keep up to {MAX_CUSTOM_PRESETS} custom presets. Delete one to save a new one."
            )
        numbers = [custom_preset_number(str(c["id"])) or 0 for c in custom]
        preset_id = f"{CUSTOM_PRESET_PREFIX}{max(numbers, default=0) + 1}"
        custom.append({"id": preset_id, "name": None, "light": light, "dark": dark})
        return preset_id

    def rename_branding_custom_preset(
        self, preset_id: str, name: object, *, user_email: str | None = None
    ) -> dict[str, object]:
        """Rename a saved custom preset; an empty name shows it as "Custom N" again."""
        branding = self.get_branding()
        custom = branding_custom_presets(branding)
        target = next((c for c in custom if c["id"] == preset_id), None)
        if target is None:
            raise LookupError("Unknown custom preset.")
        target["name"] = sanitize_preset_name(name)
        branding["custom_presets"] = custom
        return self._save_branding(branding, user_email)

    def delete_branding_custom_preset(self, preset_id: str, *, user_email: str | None = None) -> dict[str, object]:
        """Delete a saved custom preset; the current colours are kept even if they came from it."""
        branding = self.get_branding()
        custom = branding_custom_presets(branding)
        remaining = [c for c in custom if c["id"] != preset_id]
        if len(remaining) == len(custom):
            raise LookupError("Unknown custom preset.")
        branding["custom_presets"] = remaining
        if branding.get("preset") == preset_id:
            branding["preset"] = None
        return self._save_branding(branding, user_email)

    @staticmethod
    def _logo_key(slot: str) -> str:
        if slot not in LOGO_SLOTS:
            raise BrandingValidationError("Logo slot must be 'light' or 'dark'.")
        return f"{_BRANDING_LOGO_KEY_PREFIX}{slot}"

    def get_branding_logo(self, slot: str) -> StoredLogo | None:
        """Return the stored logo for *slot*, or None when unset or unreadable."""
        raw = self.get_setting(self._logo_key(slot))
        if not raw:
            return None
        try:
            payload = json.loads(raw)
            data = base64.b64decode(payload["data_base64"], validate=True)
            return StoredLogo(mime=str(payload["content_type"]), data=data, hash=logo_hash(data))
        except (ValueError, KeyError, TypeError):
            logger.warning(f"Stored {slot} logo is unreadable; ignoring it")
            return None

    def save_branding_logo(self, slot: str, mime: str, raw: bytes, *, user_email: str | None = None) -> StoredLogo:
        """Store an already-validated logo.

        The first logo is shared by light and dark mode, whichever *slot* it was uploaded to. Once a
        logo exists, each upload replaces only *slot*'s logo, and the other mode keeps the one it
        showed before.
        """
        self._logo_key(slot)
        branding = self.get_branding()
        hashes = branding_logo_hashes(branding)
        if not hashes["light"] and not hashes["dark"]:
            target = "light"
            branding["logo_mode"] = "shared"
        else:
            target = slot
            if branding.get("logo_mode") != "separate":
                # Leaving shared mode: the dark slot gets the shared logo unless it is being replaced.
                if slot == "light" and not hashes["dark"]:
                    shared = self.get_branding_logo("light")
                    if shared is not None:
                        hashes["dark"] = self._write_logo("dark", shared.mime, shared.data, user_email)
                branding["logo_mode"] = "separate"
        hashes[target] = self._write_logo(target, mime, raw, user_email)
        branding["logos"] = hashes
        self._save_branding(branding, user_email)
        return StoredLogo(mime=mime, data=raw, hash=hashes[target] or "")

    def _write_logo(self, slot: str, mime: str, raw: bytes, user_email: str | None) -> str:
        digest = logo_hash(raw)
        payload = {"content_type": mime, "data_base64": base64.b64encode(raw).decode(), "sha256": digest}
        self.save_setting(self._logo_key(slot), json.dumps(payload), user_email=user_email)
        return digest

    def delete_branding_logo(self, slot: str, *, user_email: str | None = None) -> None:
        """Remove the logo for *slot*; with no logos left, the next upload is shared again."""
        self.delete_setting(self._logo_key(slot))
        branding = self.get_branding()
        hashes = branding_logo_hashes(branding)
        hashes[slot] = None
        branding["logos"] = hashes
        if not hashes["light"] and not hashes["dark"]:
            branding["logo_mode"] = "shared"
        self._save_branding(branding, user_email)

    def get_branding_logo_hashes(self) -> dict[str, str | None]:
        """Return each slot's logo hash (None when unset), read from the small branding value."""
        return branding_logo_hashes(self.get_branding())


def branding_edited_presets(branding: dict[str, object]) -> list[dict[str, object]]:
    """Return the saved edits of built-in presets held in a parsed branding value.

    Args:
        branding: A value returned by get_branding().

    Returns:
        A new list of edits, each with a built-in preset *id*, *light* and *dark*.
    """
    stored = branding.get("edited_presets")
    return [e for e in stored if isinstance(e, dict)] if isinstance(stored, list) else []


def branding_custom_presets(branding: dict[str, object]) -> list[dict[str, object]]:
    """Return the saved custom presets held in a parsed branding value.

    Args:
        branding: A value returned by get_branding().

    Returns:
        A new list of custom presets, each with *id*, *light* and *dark*.
    """
    stored = branding.get("custom_presets")
    return [c for c in stored if isinstance(c, dict)] if isinstance(stored, list) else []


def branding_logo_hashes(branding: dict[str, object]) -> dict[str, str | None]:
    """Return the per-slot logo hashes held in a parsed branding value.

    Args:
        branding: A value returned by get_branding().

    Returns:
        Each logo slot mapped to its content hash, or None when unset.
    """
    stored = branding.get("logos")
    hashes: dict[str, str | None] = {slot: None for slot in LOGO_SLOTS}
    if isinstance(stored, dict):
        for slot in LOGO_SLOTS:
            digest = stored.get(slot)
            hashes[slot] = digest if isinstance(digest, str) else None
    return hashes


def _sanitize_audit_identity(value: str | None) -> str | None:
    if value is None:
        return None
    sanitized = replace_control_characters(value)
    return sanitized.strip() or None
