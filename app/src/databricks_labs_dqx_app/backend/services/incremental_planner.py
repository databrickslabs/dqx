"""Decide how an incremental-requested run reads its table.

Pure: the caller gathers the table's Delta history, the base run and the row key; *plan_incremental*
only decides. An incremental scan reads the Change Data Feed in [start_version, end_version] and folds
the changes into the base run's per-row state; everything else is a full scan pinned at end_version.
"""

from collections.abc import Iterable, Mapping
from dataclasses import dataclass
from datetime import datetime, timedelta

INCREMENTAL_REBASELINE_DAYS_DEFAULT = 7
INCREMENTAL_UNCERTAINTY_THRESHOLD_DEFAULT = 1.0
INCREMENTAL_UNCERTAINTY_THRESHOLD_MAX = 50.0

_REWRITE_OPERATIONS = ("RESTORE", "TRUNCATE")


@dataclass(frozen=True)
class BaseRun:
    """The latest successful run that left per-row state for the table.

    Attributes:
        run_id: The run's id.
        end_version: Table version the run read.
        rule_set_fingerprint: Fingerprint of the rules it ran.
        schema_hash: Hash of the table schema it read.
        scan_state_json: Its row-check totals (the fold's base).
        last_full_scan_at: When the last full scan that seeded the state finished.
        row_key: Row key columns its state is keyed by, or None when the state doesn't record them.
    """

    run_id: str
    end_version: int
    rule_set_fingerprint: str | None
    schema_hash: str | None
    scan_state_json: str
    last_full_scan_at: datetime | None
    row_key: list[str] | None = None


@dataclass(frozen=True)
class HistoryEntry:
    """One *DESCRIBE HISTORY* row."""

    version: int
    operation: str
    operation_parameters: Mapping[str, str]


@dataclass(frozen=True)
class IncrementalPlan:
    """Read changes in [start_version, end_version] and fold them into *base_run_id*'s state."""

    start_version: int
    end_version: int
    base_run_id: str


@dataclass(frozen=True)
class FullPlan:
    """Scan the whole table at *end_version* and rebuild its state; *reason* says why it isn't incremental."""

    end_version: int
    reason: str


@dataclass(frozen=True)
class SkipPlan:
    """The table has no versions after the base run; there is nothing to scan."""

    end_version: int
    base_run_id: str


ScanPlan = IncrementalPlan | FullPlan | SkipPlan


def rewrite_operation(history: Iterable[HistoryEntry]) -> str | None:
    """Return the first operation that replaces the table's rows rather than changing them, or None.

    The Change Data Feed of a replace, restore, truncate or overwrite is not a diff of the rows, so a
    range containing one can't be folded.
    """
    for entry in history:
        operation = entry.operation.upper()
        if operation.startswith(_REWRITE_OPERATIONS) or "REPLACE" in operation:
            return entry.operation
        if operation == "WRITE" and str(entry.operation_parameters.get("mode", "")).lower() == "overwrite":
            return entry.operation
    return None


def match_row_key(row_key: list[str], column_names: list[str]) -> list[str] | None:
    """Return the table's spelling of each *row_key* column, matched case-insensitively.

    Returns:
        The matched column names in *row_key* order, or None when one isn't a column of the table.
    """
    by_lower = {name.lower(): name for name in column_names}
    if any(name.lower() not in by_lower for name in row_key):
        return None
    return [by_lower[name.lower()] for name in row_key]


def plan_incremental(
    *,
    end_version: int,
    row_key: list[str],
    rule_set_fingerprint: str,
    schema_hash: str,
    base: BaseRun | None,
    history: Iterable[HistoryEntry],
    now: datetime,
    rebaseline_days: int = INCREMENTAL_REBASELINE_DAYS_DEFAULT,
) -> ScanPlan:
    """Plan an incremental-requested run.

    Args:
        end_version: Latest table version, read at submit time.
        row_key: Columns identifying a row; empty when the table has none.
        rule_set_fingerprint: Fingerprint of the rules to run.
        schema_hash: Hash of the current table schema.
        base: The latest run that left per-row state, or None.
        history: History entries for versions after the base run up to *end_version*.
        now: Current time, for the re-baseline check.
        rebaseline_days: Run a full scan when the last one is older than this many days.

    Returns:
        *SkipPlan* when nothing changed since the base run, *IncrementalPlan* when the changes can be
        folded, otherwise *FullPlan* with the reason.
    """
    if not row_key:
        return FullPlan(end_version, "no_row_key")
    if base is None:
        return FullPlan(end_version, "no_base_run")
    if base.rule_set_fingerprint != rule_set_fingerprint:
        return FullPlan(end_version, "fingerprint_changed")
    if base.schema_hash != schema_hash:
        return FullPlan(end_version, "schema_changed")
    if base.row_key != row_key:
        return FullPlan(end_version, "row_key_changed")
    if end_version < base.end_version:
        return FullPlan(end_version, "version_regressed")
    if base.last_full_scan_at is None or now - base.last_full_scan_at > timedelta(days=rebaseline_days):
        return FullPlan(end_version, "rebaseline_due")
    start_version = base.end_version + 1
    if start_version > end_version:
        return SkipPlan(end_version, base.run_id)
    in_range = [entry for entry in history if start_version <= entry.version <= end_version]
    if len({entry.version for entry in in_range}) < end_version - start_version + 1:
        return FullPlan(end_version, "history_unavailable")
    if rewrite_operation(in_range) is not None:
        return FullPlan(end_version, "table_rewritten")
    return IncrementalPlan(start_version, end_version, base.run_id)
