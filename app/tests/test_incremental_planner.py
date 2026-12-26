"""Planning incremental-requested runs (services.incremental_planner.plan_incremental)."""

from datetime import datetime, timedelta, timezone

import pytest

from databricks_labs_dqx_app.backend.services.incremental_planner import (
    BaseRun,
    FullPlan,
    HistoryEntry,
    IncrementalPlan,
    SkipPlan,
    match_row_key,
    plan_incremental,
    rewrite_operation,
)

NOW = datetime(2026, 12, 1, 12, 0, tzinfo=timezone.utc)


def _base(**overrides: object) -> BaseRun:
    values: dict = {
        "run_id": "base-1",
        "end_version": 11,
        "rule_set_fingerprint": "fp",
        "schema_hash": "sh",
        "scan_state_json": "{}",
        "last_full_scan_at": NOW - timedelta(days=1),
        "row_key": ["id"],
    }
    values.update(overrides)
    return BaseRun(**values)


def _history(*ops: tuple[int, str] | tuple[int, str, dict[str, str]]) -> list[HistoryEntry]:
    return [HistoryEntry(op[0], op[1], op[2] if len(op) > 2 else {}) for op in ops]  # type: ignore[misc]


def _plan(**overrides: object):
    values: dict = {
        "end_version": 14,
        "row_key": ["id"],
        "rule_set_fingerprint": "fp",
        "schema_hash": "sh",
        "base": _base(),
        "history": _history((12, "WRITE", {"mode": "Append"}), (13, "MERGE"), (14, "DELETE")),
        "now": NOW,
    }
    values.update(overrides)
    return plan_incremental(**values)


def test_folds_appends_merges_and_deletes():
    assert _plan() == IncrementalPlan(start_version=12, end_version=14, base_run_id="base-1")


def test_no_new_versions_skips():
    assert _plan(end_version=11, history=[]) == SkipPlan(end_version=11, base_run_id="base-1")


@pytest.mark.parametrize(
    ("overrides", "reason"),
    [
        ({"row_key": []}, "no_row_key"),
        ({"base": None}, "no_base_run"),
        ({"rule_set_fingerprint": "other"}, "fingerprint_changed"),
        ({"schema_hash": "changed"}, "schema_changed"),
        ({"base": _base(schema_hash=None)}, "schema_changed"),
        ({"base": _base(row_key=["order_id"])}, "row_key_changed"),
        ({"base": _base(row_key=None)}, "row_key_changed"),
        ({"base": _base(end_version=20)}, "version_regressed"),
        ({"base": _base(last_full_scan_at=NOW - timedelta(days=8))}, "rebaseline_due"),
        ({"base": _base(last_full_scan_at=None)}, "rebaseline_due"),
        ({"history": _history((12, "WRITE"), (14, "MERGE"))}, "history_unavailable"),
        (
            {"history": _history((12, "WRITE"), (13, "CREATE OR REPLACE TABLE AS SELECT"), (14, "MERGE"))},
            "table_rewritten",
        ),
        ({"history": _history((12, "RESTORE"), (13, "MERGE"), (14, "MERGE"))}, "table_rewritten"),
        ({"history": _history((12, "TRUNCATE"), (13, "MERGE"), (14, "MERGE"))}, "table_rewritten"),
        ({"history": _history((12, "WRITE", {"mode": "Overwrite"}), (13, "MERGE"), (14, "MERGE"))}, "table_rewritten"),
    ],
)
def test_falls_back_to_a_full_scan(overrides: dict, reason: str):
    assert _plan(**overrides) == FullPlan(end_version=14, reason=reason)


def test_rebaseline_interval_is_configurable():
    base = _base(last_full_scan_at=NOW - timedelta(days=3))
    assert _plan(base=base, rebaseline_days=2) == FullPlan(end_version=14, reason="rebaseline_due")
    assert isinstance(_plan(base=base, rebaseline_days=7), IncrementalPlan)


def test_a_due_rebaseline_runs_even_without_new_versions():
    base = _base(last_full_scan_at=NOW - timedelta(days=8))
    assert _plan(end_version=11, history=[], base=base) == FullPlan(end_version=11, reason="rebaseline_due")


def test_a_recreated_table_at_a_lower_version_scans_in_full():
    assert _plan(end_version=0, history=[], base=_base(end_version=11)) == FullPlan(
        end_version=0, reason="version_regressed"
    )


def test_row_key_columns_match_case_insensitively_in_key_order():
    assert match_row_key(["ID", "Line_No"], ["line_no", "id", "amount"]) == ["id", "line_no"]
    assert match_row_key([], ["id"]) == []


def test_row_key_with_an_unknown_column_does_not_match():
    assert match_row_key(["id", "missing"], ["id"]) is None
    assert match_row_key(["id"], []) is None


def test_history_outside_the_range_is_ignored():
    history = _history((11, "CREATE OR REPLACE TABLE"), (12, "WRITE"), (13, "MERGE"), (14, "MERGE"))
    assert isinstance(_plan(history=history), IncrementalPlan)


def test_rewrite_operation_reports_the_operation():
    assert rewrite_operation(_history((1, "WRITE", {"mode": "Append"}))) is None
    assert rewrite_operation(_history((1, "REPLACE TABLE"))) == "REPLACE TABLE"
