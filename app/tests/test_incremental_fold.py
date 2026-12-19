"""Folding Change Data Feed changes into a table's row-check totals (dqx_task_runner.incremental)."""

import json
import sys
from pathlib import Path

import pytest

_TASKS_SRC = Path(__file__).resolve().parent.parent / "tasks" / "src"
if str(_TASKS_SRC) not in sys.path:
    sys.path.insert(0, str(_TASKS_SRC))

from dqx_task_runner.incremental import (  # type: ignore[import-not-found]  # noqa: E402
    Change,
    CheckTotals,
    DatasetIssues,
    RowResult,
    batch_metrics,
    cdf_fallback_reason,
    check_entry,
    dataset_check_modes,
    dataset_marker_reason,
    final_changes,
    fold,
    fold_changes,
    observed_metrics,
    reference_time_argument,
    state_basis_reason,
    tracked_dataset_checks,
    totals_from_json,
    totals_of,
    totals_to_json,
    with_dataset_issues,
)

PASS = RowResult()
NOT_NULL_FAIL = RowResult(errors=frozenset({"id_not_null"}))
FRESH_FAIL = RowResult(warnings=frozenset({"ts_is_data_fresh"}))


def _state(**rows: RowResult) -> dict[str, RowResult]:
    return dict(rows)


def _full(state: dict[str, RowResult]) -> CheckTotals:
    return totals_of(state.values())


def _fold(stored: dict[str, RowResult], changes: list[Change], checked: dict[str, RowResult]):
    return fold_changes(_full(stored), stored, changes, checked)


def test_insert_adds_the_new_row():
    stored = _state(a=PASS)
    folded, state = _fold(stored, [Change("b", "insert", 3)], {"b": NOT_NULL_FAIL})
    assert folded == _full({"a": PASS, "b": NOT_NULL_FAIL})
    assert state == {"b": NOT_NULL_FAIL}


def test_update_fail_to_pass_removes_the_failure():
    stored = _state(a=NOT_NULL_FAIL, b=PASS)
    changes = [Change("a", "update_preimage", 4), Change("a", "update_postimage", 4)]
    folded, state = _fold(stored, changes, {"a": PASS})
    assert folded == _full({"a": PASS, "b": PASS})
    assert folded.error_counts.get("id_not_null", 0) == 0
    assert state == {"a": PASS}


def test_update_pass_to_fail_adds_the_failure():
    stored = _state(a=PASS, b=PASS)
    changes = [Change("a", "update_preimage", 4), Change("a", "update_postimage", 4)]
    folded, _ = _fold(stored, changes, {"a": NOT_NULL_FAIL})
    assert folded.error_row_count == 1
    assert folded.valid_row_count == 1
    assert folded.input_row_count == 2


def test_delete_subtracts_the_stored_result():
    stored = _state(a=NOT_NULL_FAIL, b=PASS)
    folded, state = _fold(stored, [Change("a", "delete", 5)], {})
    assert folded == _full({"b": PASS})
    assert state == {"a": None}


def test_multiple_updates_in_range_count_the_row_once():
    stored = _state(a=PASS)
    changes = [
        Change("a", "update_preimage", 2),
        Change("a", "update_postimage", 2),
        Change("a", "update_preimage", 3),
        Change("a", "update_postimage", 3),
    ]
    folded, state = _fold(stored, changes, {"a": NOT_NULL_FAIL})
    assert folded.input_row_count == 1
    assert folded.error_row_count == 1
    assert state == {"a": NOT_NULL_FAIL}


def test_insert_then_delete_in_range_leaves_totals_unchanged():
    stored = _state(a=PASS)
    folded, state = _fold(stored, [Change("b", "insert", 2), Change("b", "delete", 3)], {})
    assert folded == _full(stored)
    assert state == {"b": None}


def test_delete_subtracts_what_the_time_check_found_when_it_ran():
    # Row "a" was stale when the full scan checked it; re-checking it today could pass or fail,
    # but the delete must subtract exactly the stored warning.
    stored = _state(a=FRESH_FAIL, b=PASS)
    folded, _ = _fold(stored, [Change("a", "delete", 6)], {})
    assert folded.warning_row_count == 0
    assert folded.warning_counts.get("ts_is_data_fresh", 0) == 0
    assert folded.input_row_count == 1


def test_check_present_on_one_side_only():
    base = CheckTotals(input_row_count=2, error_row_count=1, error_counts={"a_check": 1}, valid_row_count=1)
    added = CheckTotals(input_row_count=1, warning_row_count=1, warning_counts={"b_check": 1})
    removed = CheckTotals(input_row_count=1, error_row_count=1, error_counts={"a_check": 1})
    folded = fold(base, added, removed)
    assert folded.error_counts == {}
    assert folded.warning_counts == {"b_check": 1}
    assert folded.input_row_count == 2
    assert folded.valid_row_count == 1


def test_evaluated_rows_of_filtered_checks_fold():
    stored = _state(a=RowResult(evaluated=frozenset({"amount_positive"})), b=PASS)
    changes = [Change("b", "update_preimage", 2), Change("b", "update_postimage", 2)]
    folded, _ = _fold(stored, changes, {"b": RowResult(evaluated=frozenset({"amount_positive"}))})
    assert folded.evaluated_counts == {"amount_positive": 2}


def test_postimage_wins_over_delete_in_the_same_commit():
    final = final_changes([Change("a", "insert", 7), Change("a", "delete", 7)])
    assert final["a"].change_type == "insert"


def test_totals_round_trip_through_json():
    totals = _full(_state(a=NOT_NULL_FAIL, b=FRESH_FAIL, c=PASS))
    assert totals_from_json(totals_to_json(totals, ["id"], ["id_unique"])) == totals


def test_a_state_built_the_same_way_can_be_folded_into():
    raw = totals_to_json(CheckTotals(), ["id", "line_no"], ["b_unique", "a_unique"])
    assert state_basis_reason(raw, ["id", "line_no"], {"a_unique": None, "b_unique": None}) is None


@pytest.mark.parametrize(
    ("row_key", "tracked", "reason"),
    [
        (["line_no", "id"], ["a_unique"], "row_key_changed"),
        (["id"], ["a_unique"], "row_key_changed"),
        (["id", "line_no"], [], "tracked_checks_changed"),
        (["id", "line_no"], ["a_unique", "c_unique"], "tracked_checks_changed"),
    ],
)
def test_a_state_built_another_way_is_rebuilt(row_key: list[str], tracked: list[str], reason: str):
    raw = totals_to_json(CheckTotals(), ["id", "line_no"], ["a_unique"])
    assert state_basis_reason(raw, row_key, tracked) == reason


def test_a_state_that_does_not_record_how_it_was_built_is_rebuilt():
    assert state_basis_reason('{"input_row_count": 1}', ["id"], []) == "row_key_changed"


def test_dataset_issues_union_with_row_issues():
    totals = _full(_state(a=NOT_NULL_FAIL, b=PASS, c=PASS))
    issues = DatasetIssues(error_rows=2, issue_rows=2, error_overlap=1, issue_overlap=1)
    assert with_dataset_issues(totals, issues) == (2, 0, 1)


def test_observed_metrics_use_folded_counts_under_the_observer_names():
    totals = _full(_state(a=NOT_NULL_FAIL, b=PASS))
    row_entries = [{"check_name": "id_not_null", "rule_fingerprint": "f1", "error_count": 9, "warning_count": 0}]
    dataset_entries = [{"check_name": "id_unique", "error_count": 0, "warning_count": 0}]
    metrics = observed_metrics(totals, row_entries, dataset_entries, DatasetIssues(), [])
    assert metrics["input_row_count"] == "2"
    assert metrics["error_row_count"] == "1"
    assert metrics["valid_row_count"] == "1"
    entries = json.loads(metrics["check_metrics"])
    assert entries[0] == {
        "check_name": "id_not_null",
        "rule_fingerprint": "f1",
        "error_count": 1,
        "warning_count": 0,
        "checked_count": 2,
    }
    assert entries[1]["check_name"] == "id_unique"
    assert "check_evaluated_rows" not in metrics


def test_batch_metrics_are_prefixed():
    assert batch_metrics({"input_row_count": "3", "avg_amount": "1.5", "skip": None}) == {
        "batch_input_row_count": "3",
        "batch_avg_amount": "1.5",
    }


@pytest.mark.parametrize(
    ("message", "reason"),
    [
        ("[DELTA_MISSING_CHANGE_DATA] Error getting change data for range [3, 5]", "cdf_unavailable"),
        ("[DELTA_MISSING_ROW_TRACKING_FOR_CDC] row tracking", "cdf_unavailable"),
        ("[DELTA_CDC_START_VERSION_AFTER_LATEST] start 9 after 7", "cdf_out_of_range"),
        ("[DELTA_CHANGE_DATA_FEED_INCOMPATIBLE_SCHEMA_CHANGE] column dropped", "cdf_schema_change"),
        (
            "[FAILED_READ_FILE.DBR_FILE_NOT_EXIST] Error while reading file s3://b/t/_change_data/cdc-00000.parquet. "
            "[DELTA_CHANGE_DATA_FILE_NOT_FOUND] File s3://b/t/_change_data/cdc-00000.parquet referenced in the "
            "transaction log cannot be found. SQLSTATE: KD001",
            "cdf_files_removed",
        ),
        ("[TABLE_OR_VIEW_NOT_FOUND] nope", None),
    ],
)
def test_cdf_errors_map_to_fallback_reasons(message: str, reason: str | None):
    assert cdf_fallback_reason(RuntimeError(message)) == reason


@pytest.mark.parametrize(
    ("function", "bound", "expected"),
    [
        ("is_not_in_future", {"column", "offset"}, "curr_timestamp"),
        ("is_not_in_near_future", {"column"}, "curr_timestamp"),
        ("is_older_than_n_days", {"column", "days"}, "curr_date"),
        ("is_data_fresh", {"column", "max_age_minutes"}, "base_timestamp"),
        ("is_data_fresh", {"column", "max_age_minutes", "base_timestamp"}, None),
        ("is_not_null", {"column"}, None),
    ],
)
def test_time_checks_get_the_scan_reference_time_unless_they_set_one(function, bound, expected):
    assert reference_time_argument(function, bound) == expected


def test_folded_metrics_score_like_a_full_scan_of_the_final_table():
    from databricks_labs_dqx_app.backend.metrics_utils import parse_check_metrics
    from databricks_labs_dqx_app.backend.services.score_service import ScoreService

    filtered = RowResult(evaluated=frozenset({"amount_positive"}))
    filtered_fail = RowResult(errors=frozenset({"amount_positive"}), evaluated=frozenset({"amount_positive"}))
    stored = _state(a=NOT_NULL_FAIL, b=PASS, c=filtered, d=filtered_fail)
    changes = [
        Change("a", "update_preimage", 2),
        Change("a", "update_postimage", 2),
        Change("b", "delete", 3),
        Change("e", "insert", 3),
    ]
    checked = {"a": PASS, "e": NOT_NULL_FAIL}
    folded, _ = _fold(stored, changes, checked)
    final_table = {"a": PASS, "c": filtered, "d": filtered_fail, "e": NOT_NULL_FAIL}
    entries = [
        {"check_name": "id_not_null", "error_count": 0, "warning_count": 0},
        {"check_name": "amount_positive", "error_count": 0, "warning_count": 0},
    ]

    def score(totals: CheckTotals) -> float | None:
        metrics = observed_metrics(totals, entries, [], DatasetIssues(), ["amount_positive"])
        breakdown = parse_check_metrics(metrics["check_metrics"], metrics["check_evaluated_rows"])
        return ScoreService.compute_table_score(breakdown, int(metrics["input_row_count"]))

    assert folded == _full(final_table)
    assert score(folded) == pytest.approx(score(_full(final_table)))
    assert score(folded) == pytest.approx(((1 - 1 / 4) + (1 - 1 / 2)) / 2)


@pytest.mark.parametrize(
    ("marker", "reason"),
    [
        (("base-1", 15), None),
        (None, "state_mismatch"),
        (("base-1", 14), "state_mismatch"),
        (("base-1", 16), "state_mismatch"),
        (("other", 15), "state_mismatch"),
        (("run-1", 18), "retry_after_partial_write"),
        (("run-1", None), "retry_after_partial_write"),
        (("base-1", None), "state_mismatch"),
        (("other", None), "state_mismatch"),
    ],
)
def test_stored_state_must_be_exactly_the_base_runs(marker, reason):
    from dqx_task_runner.incremental import state_marker_reason  # type: ignore[import-not-found]

    assert state_marker_reason("run-1", "base-1", 15, marker) == reason


def test_dataset_results_merge_row_and_dataset_arrays_without_losing_either_side():
    from pyspark.sql import functions as F

    from dqx_task_runner.incremental import concat_results  # type: ignore[import-not-found]

    expression = str(concat_results(F.col("_errors"), F.col("_dqx_d_errors")))
    assert "CASE WHEN and(isNull(_errors), isNull(_dqx_d_errors)) THEN NULL" in expression
    assert "concat(coalesce(_errors, filter(_dqx_d_errors" in expression
    assert "coalesce(_dqx_d_errors, filter(_errors" in expression


def test_dataset_results_join_one_dataset_row_per_changed_row():
    from unittest.mock import MagicMock

    from pyspark.sql import functions as F

    from dqx_task_runner.incremental import with_dataset_results  # type: ignore[import-not-found]

    checked, flagged = MagicMock(name="checked"), MagicMock(name="flagged")
    key = F.col("id")
    result = with_dataset_results(checked, flagged, key)

    flagged.dropDuplicates.assert_called_once_with(["row_key"])
    checked.withColumn.assert_called_once_with("_dqx_k", key)
    joined = checked.withColumn.return_value.join
    joined.assert_called_once()
    assert joined.call_args.args[1:] == ("_dqx_k", "left")
    renamed = joined.return_value.withColumn.return_value.withColumn.return_value
    renamed.drop.assert_called_once_with("_dqx_k", "_dqx_d_errors", "_dqx_d_warnings")
    assert result is renamed.drop.return_value


UNIQUE_FAIL = RowResult(errors=frozenset({"k_is_not_unique"}))


def test_restated_rows_of_a_flipped_key_fold_like_a_full_scan():
    stored = _state(a=PASS, b=NOT_NULL_FAIL)
    changes = {"c": UNIQUE_FAIL}
    restated = {"a": UNIQUE_FAIL}
    folded = fold(_full(stored), totals_of([*changes.values(), *restated.values()]), totals_of([stored["a"]]))
    assert folded == _full(_state(a=UNIQUE_FAIL, b=NOT_NULL_FAIL, c=UNIQUE_FAIL))


def test_deleting_a_duplicate_restates_the_remaining_row():
    stored = _state(a=UNIQUE_FAIL, b=UNIQUE_FAIL, c=PASS)
    folded = fold(_full(stored), totals_of([PASS]), totals_of([stored["a"], stored["b"]]))
    assert folded == _full(_state(a=PASS, c=PASS))


def test_dataset_state_needs_the_base_runs_marker():
    assert dataset_marker_reason("run", "base", 11, ("base", 11)) is None
    assert dataset_marker_reason("run", "base", 11, None) == "dataset_state_missing"
    assert dataset_marker_reason("run", "base", 11, ("other", 11)) == "state_mismatch"
    assert dataset_marker_reason("run", "base", 11, ("run", None)) == "retry_after_partial_write"


def test_filtered_checks_report_their_folded_evaluated_rows_even_when_zero():
    totals = CheckTotals(input_row_count=5, valid_row_count=5, evaluated_counts={"recent_unique": 2})
    entries = [{"check_name": "recent_unique"}, {"check_name": "none_selected"}, {"check_name": "all_rows"}]
    metrics = observed_metrics(totals, entries, [], DatasetIssues(), ["recent_unique", "none_selected"], [])
    checked = {e["check_name"]: e["checked_count"] for e in json.loads(metrics["check_metrics"])}
    assert checked == {"recent_unique": 2, "none_selected": 0, "all_rows": 5}
    assert "check_evaluated_rows" not in metrics


def test_check_entry_matches_the_observer_entry_shape():
    from databricks.labs.dqx import check_funcs
    from databricks.labs.dqx.rule import DQDatasetRule

    rule = DQDatasetRule(
        check_func=check_funcs.is_unique, columns=["k"], user_metadata={"owner": "ops", "tier": 1, "pii": False}
    )
    assert check_entry(rule) == {
        "check_name": "k_is_not_unique",
        "rule_fingerprint": rule.rule_fingerprint,
        "user_metadata": {"owner": "ops", "tier": "1", "pii": "false"},
    }


def test_dataset_check_modes_list_both_kinds():
    assert json.loads(dataset_check_modes(["a"], ["b"]) or "") == {
        "incremental": ["a"],
        "full_table": ["b"],
        "approximate": [],
        "uncertain": [],
    }
    assert dataset_check_modes([], []) is None


def test_dataset_check_modes_label_sketch_verdicts():
    modes = json.loads(dataset_check_modes(["a", "q"], ["b", "d"], approximate=["q"], uncertain=["d"]) or "")
    assert (modes["approximate"], modes["uncertain"]) == (["q"], ["d"])


def test_approximate_check_entries_are_marked():
    from databricks.labs.dqx import check_funcs
    from databricks.labs.dqx.rule import DQDatasetRule

    rule = DQDatasetRule(
        check_func=check_funcs.is_aggr_not_greater_than,
        column="id",
        check_func_kwargs={"limit": 1, "aggr_type": "median"},
    )
    assert check_entry(rule, approximate=True)["approximate"] is True
    assert "approximate" not in check_entry(rule)


def _unique_rule_and_schema():
    from pyspark.sql.types import StringType, StructField, StructType

    from databricks.labs.dqx import check_funcs
    from databricks.labs.dqx.rule import DQDatasetRule

    return DQDatasetRule(check_func=check_funcs.is_unique, columns=["k"]), StructType([StructField("k", StringType())])


class _AbsentPackage:
    """Finds no module for *name*, as when an installed DQX release has no such package."""

    def __init__(self, name: str) -> None:
        self.name = name

    def find_spec(self, fullname, path, target=None):
        """Raises *ModuleNotFoundError* for the absent package and leaves every other module to the next finder."""
        if fullname == self.name:
            raise ModuleNotFoundError(f"No module named {fullname!r}", name=fullname)
        return None


def test_dataset_checks_are_rerun_in_full_when_dqx_has_no_incremental_package(monkeypatch):
    package = "databricks.labs.dqx.incremental"
    rule, schema = _unique_rule_and_schema()
    for name in [n for n in sys.modules if n == package or n.startswith(f"{package}.")]:
        monkeypatch.delitem(sys.modules, name)
    monkeypatch.setattr(sys, "meta_path", [_AbsentPackage(package), *sys.meta_path])
    assert tracked_dataset_checks([rule], schema) == {}


def test_a_missing_incremental_module_fails_instead_of_rerunning_in_full(monkeypatch):
    rule, schema = _unique_rule_and_schema()
    monkeypatch.setitem(sys.modules, "databricks.labs.dqx.incremental.operators", None)
    with pytest.raises(ModuleNotFoundError):
        tracked_dataset_checks([rule], schema)


def test_a_missing_incremental_name_fails_instead_of_rerunning_in_full(monkeypatch):
    import types

    rule, schema = _unique_rule_and_schema()
    monkeypatch.setitem(
        sys.modules,
        "databricks.labs.dqx.incremental.operators",
        types.ModuleType("databricks.labs.dqx.incremental.operators"),
    )
    with pytest.raises(ImportError, match="cannot import name"):
        tracked_dataset_checks([rule], schema)


def test_supported_dataset_checks_are_tracked_by_name():
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    from databricks.labs.dqx import check_funcs
    from databricks.labs.dqx.rule import DQDatasetRule, DQRowRule

    schema = StructType([StructField("id", LongType()), StructField("k", StringType())])
    unique = DQDatasetRule(check_func=check_funcs.is_unique, columns=["k"])
    outliers = DQDatasetRule(
        check_func=check_funcs.is_aggr_not_greater_than, column="id", check_func_kwargs={"limit": 1, "aggr_type": "max"}
    )
    not_null = DQRowRule(check_func=check_funcs.is_not_null, column="id")
    assert list(tracked_dataset_checks([not_null, unique, outliers], schema)) == ["k_is_not_unique"]
    assert tracked_dataset_checks([unique, unique], schema) == {}


def _median_rule():
    from databricks.labs.dqx import check_funcs
    from databricks.labs.dqx.rule import DQDatasetRule

    return DQDatasetRule(
        check_func=check_funcs.is_aggr_not_greater_than,
        column="id",
        check_func_kwargs={"limit": 1, "aggr_type": "median"},
    )


def test_sketch_checks_are_tracked_only_when_the_runtime_has_the_sketch_functions():
    from unittest.mock import create_autospec

    from pyspark.errors import AnalysisException
    from pyspark.sql import SparkSession
    from pyspark.sql.types import LongType, StructField, StructType

    from databricks.labs.dqx.incremental.sketches import QuantileSketchState

    schema = StructType([StructField("id", LongType())])
    median = _median_rule()
    with_sketches = create_autospec(SparkSession)
    without_sketches = create_autospec(SparkSession)
    without_sketches.sql.side_effect = AnalysisException("[UNRESOLVED_ROUTINE] kll_merge_agg_bigint")
    assert isinstance(tracked_dataset_checks([median], schema, with_sketches)[median.name], QuantileSketchState)
    assert tracked_dataset_checks([median], schema, without_sketches) == {}
    assert tracked_dataset_checks([median], schema) == {}


def test_the_sketch_probe_runs_only_for_rules_that_could_use_a_sketch():
    from unittest.mock import create_autospec

    from pyspark.sql import SparkSession
    from pyspark.sql.types import StringType, StructField, StructType

    from databricks.labs.dqx import check_funcs
    from databricks.labs.dqx.rule import DQDatasetRule

    spark = create_autospec(SparkSession)
    unique = DQDatasetRule(check_func=check_funcs.is_unique, columns=["k"])
    tracked_dataset_checks([unique], StructType([StructField("k", StringType())]), spark)
    spark.sql.assert_not_called()
