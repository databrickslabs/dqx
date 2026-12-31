import math
from datetime import date, datetime
from enum import IntEnum
from unittest.mock import Mock, create_autospec

import pytest
import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql import types

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.check_funcs import (
    sql_query,
    is_data_fresh_per_time_window,
    has_no_gaps_per_time_window,
    is_in_distribution,
)
from databricks.labs.dqx.check_funcs import DatasetAggregate, add_dataset_aggregates
from databricks.labs.dqx.executor import DQDatasetRuleExecutor
from databricks.labs.dqx.profiling_utils import median_absolute_deviation_bounds_df
from databricks.labs.dqx.rule import DQDatasetRule
from databricks.labs.dqx.errors import InvalidParameterError, UnsafeSqlQueryError, MissingParameterError

_UPPER_CODE = F.upper("code").alias("code")


@pytest.mark.parametrize(
    "ref_df_name, ref_table, ref_columns, columns, expected_exception, expected_message",
    [
        ("ref_df", "table", ["a"], ["a"], InvalidParameterError, "Both 'ref_df_name' and 'ref_table' were provided"),
        (
            None,
            None,
            ["a"],
            ["a"],
            MissingParameterError,
            "Either 'ref_df_name' or 'ref_table' is required but neither was provided.",
        ),
        (
            "",
            None,
            ["a"],
            ["a"],
            MissingParameterError,
            "Either 'ref_df_name' or 'ref_table' is required but neither was provided.",
        ),
        (
            None,
            "",
            ["a"],
            ["a"],
            MissingParameterError,
            "Either 'ref_df_name' or 'ref_table' is required but neither was provided.",
        ),
        (
            None,
            "table",
            ["a", "b"],
            ["a"],
            InvalidParameterError,
            "'columns' has 1 entries but 'ref_columns' has 2. Both must have the same length to allow comparison.",
        ),
    ],
)
def test_foreign_key_exceptions(ref_df_name, ref_table, ref_columns, columns, expected_exception, expected_message):
    with pytest.raises(expected_exception, match=expected_message):
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.foreign_key,
            columns=columns,
            check_func_kwargs={
                "ref_columns": ref_columns,
                "ref_df_name": ref_df_name,
                "ref_table": ref_table,
            },
        )


@pytest.mark.parametrize(
    "ref_df_name, ref_table, ref_columns, columns, expected_exception, expected_message",
    [
        (
            "ref_df",
            "table",
            ["a"],
            ["a"],
            InvalidParameterError,
            "Both 'ref_df_name' and 'ref_table' were provided. Please provide only one to avoid ambiguity.",
        ),
        (
            None,
            None,
            ["a"],
            ["a"],
            MissingParameterError,
            "Either 'ref_df_name' or 'ref_table' is required but neither was provided.",
        ),
        (
            "",
            None,
            ["a"],
            ["a"],
            MissingParameterError,
            "Either 'ref_df_name' or 'ref_table' is required but neither was provided.",
        ),
        (
            None,
            "",
            ["a"],
            ["a"],
            MissingParameterError,
            "Either 'ref_df_name' or 'ref_table' is required but neither was provided.",
        ),
        (
            None,
            "table",
            ["a", "b"],
            ["a"],
            InvalidParameterError,
            "'columns' has 1 entries but 'ref_columns' has 2. Both must have the same length to allow comparison.",
        ),
    ],
)
def test_compare_datasets_exceptions(
    ref_df_name, ref_table, ref_columns, columns, expected_exception, expected_message
):
    with pytest.raises(expected_exception, match=expected_message):
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.compare_datasets,
            columns=columns,
            check_func_kwargs={
                "ref_columns": ref_columns,
                "ref_df_name": ref_df_name,
                "ref_table": ref_table,
            },
        )


@pytest.mark.parametrize(
    "abs_tolerance, rel_tolerance",
    [
        (-1, None),
        (None, -1),
        (-1, -1),
    ],
)
def test_compare_datasets_invalid_tolerance_exceptions(abs_tolerance, rel_tolerance):
    with pytest.raises(
        InvalidParameterError, match="Absolute and/or relative tolerances if provided must be non-negative"
    ):
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.compare_datasets,
            columns=["col1"],
            check_func_kwargs={
                "ref_columns": ["col1"],
                "ref_table": "ref_table",
                "abs_tolerance": abs_tolerance,
                "rel_tolerance": rel_tolerance,
            },
        )


@pytest.mark.parametrize("streaming_side", ["source", "reference"])
@pytest.mark.parametrize("raise_on_duplicate_keys", [False, True])
def test_compare_datasets_rejects_streaming_dataframes(streaming_side: str, raise_on_duplicate_keys: bool):
    _, apply = check_funcs.compare_datasets(
        columns=["id"], ref_columns=["id"], ref_df_name="ref_df", raise_on_duplicate_keys=raise_on_duplicate_keys
    )
    df = create_autospec(DataFrame, instance=True)
    df.isStreaming = streaming_side == "source"
    ref_df = create_autospec(DataFrame, instance=True)
    ref_df.isStreaming = streaming_side == "reference"
    spark = create_autospec(SparkSession, instance=True)

    with pytest.raises(InvalidParameterError, match="does not support streaming inputs"):
        apply(df, spark, {"ref_df": ref_df})


def _streaming_dataframe() -> DataFrame:
    """A DataFrame that compare_datasets rejects as soon as it reads it, which shows where it read from."""
    frame = create_autospec(DataFrame, instance=True)
    frame.isStreaming = True
    return frame


def test_ref_table_reads_a_supplied_dataframe_when_ref_dfs_resolve_ref_tables():
    _, apply = check_funcs.compare_datasets(columns=["id"], ref_columns=["id"], ref_table="cat.sch.ref")
    df = create_autospec(DataFrame, instance=True)
    df.isStreaming = False
    spark = create_autospec(SparkSession, instance=True)

    with pytest.raises(InvalidParameterError, match="does not support streaming inputs"):
        apply(df, spark, check_funcs.RefTableDataFrames({"cat.sch.ref": _streaming_dataframe()}))
    spark.table.assert_not_called()


@pytest.mark.parametrize(
    "resolves_ref_tables, supplied_name",
    [
        (False, "cat.sch.ref"),  # a plain dict only serves ref_df_name
        (True, "cat.sch.other"),  # opted in, but nothing is supplied under this table's name
    ],
)
def test_ref_table_reads_the_catalog_unless_a_dataframe_is_supplied_for_it(
    resolves_ref_tables: bool, supplied_name: str
):
    _, apply = check_funcs.compare_datasets(columns=["id"], ref_columns=["id"], ref_table="cat.sch.ref")
    df = create_autospec(DataFrame, instance=True)
    df.isStreaming = False
    supplied = create_autospec(DataFrame, instance=True)
    ref_dfs: dict[str, DataFrame] = (
        check_funcs.RefTableDataFrames({supplied_name: supplied}) if resolves_ref_tables else {supplied_name: supplied}
    )
    spark = create_autospec(SparkSession, instance=True)
    spark.table.return_value = _streaming_dataframe()

    with pytest.raises(InvalidParameterError, match="does not support streaming inputs"):
        apply(df, spark, ref_dfs)
    spark.table.assert_called_once_with("cat.sch.ref")


def test_sql_query_empty_merge_columns():
    """Test that empty list for merge_columns is treated the same as None (dataset-level check)."""
    # Should not raise an error - empty list is normalized to None
    rule = DQDatasetRule(
        criticality="error",
        check_func=sql_query,
        check_func_kwargs={"query": "SELECT FALSE AS condition", "merge_columns": [], "condition_column": "condition"},
    )
    assert rule.check_func is sql_query


def test_sql_query_without_merge_columns():
    """Test that merge_columns is optional and can be None."""
    # Should not raise an error
    rule = DQDatasetRule(
        criticality="error",
        check_func=sql_query,
        check_func_kwargs={"query": "SELECT FALSE AS condition", "condition_column": "condition"},
    )
    assert rule.check_func is sql_query


def test_sql_query_unsafe():
    query = "SELECT * FROM {{ input }} JOIN {{ validname; DROP TABLE sensitive_data -- }} ON id = id"
    with pytest.raises(UnsafeSqlQueryError, match="Provided SQL query is not safe for execution"):
        DQDatasetRule(
            criticality="error",
            check_func=sql_query,
            check_func_kwargs={"query": query, "merge_columns": ["col1"], "condition_column": "condition"},
        )


@pytest.mark.parametrize(
    "query",
    [
        "CALL system.fn()",
        "SELECT false AS condition; CALL system.fn()",
        "WITH x AS (SELECT 1 AS a) MERGE INTO c.s.t USING x ON true WHEN MATCHED THEN DELETE",
    ],
)
def test_sql_query_rejects_statements_that_are_not_read_only_queries(query):
    with pytest.raises(UnsafeSqlQueryError, match="Provided SQL query is not safe for execution"):
        DQDatasetRule(criticality="error", check_func=sql_query, check_func_kwargs={"query": query})


def test_sql_query_validates_the_query_after_placeholder_substitution():
    input_df = create_autospec(DataFrame)
    input_df.isStreaming = False
    spark = create_autospec(SparkSession)
    rule = DQDatasetRule(
        check_func=sql_query,
        check_func_kwargs={"query": "SELECT false AS condition FROM {{ input_view }}", "name": "x; CALL system.fn()"},
    )

    with pytest.raises(UnsafeSqlQueryError, match="Resolved SQL query is not safe for execution"):
        DQDatasetRuleExecutor(rule).apply(input_df, spark)

    spark.sql.assert_not_called()


@pytest.mark.parametrize("merge_columns", [None, ["id"]])
@pytest.mark.parametrize(
    "ending, expected_ending",
    [(" -- a comment", " -- a comment"), (" -- a comment \\", " -- a comment \\"), (";", "")],
)
def test_sql_query_runs_the_query_as_a_subquery(merge_columns, ending, expected_ending):
    input_df = create_autospec(DataFrame)
    input_df.isStreaming = False
    spark = create_autospec(SparkSession)
    rule = DQDatasetRule(
        check_func=sql_query,
        check_func_kwargs={
            "query": f"SELECT id, false AS condition FROM {{{{ input_view }}}}{ending}",
            "merge_columns": merge_columns,
        },
    )

    DQDatasetRuleExecutor(rule).apply(input_df, spark)

    view_name = input_df.createOrReplaceTempView.call_args.args[0]
    spark.sql.assert_called_once_with(
        f"SELECT * FROM (\nSELECT id, false AS condition FROM {view_name}{expected_ending}\n\n) AS dqx_sql_query"
    )


@pytest.mark.parametrize("merge_columns", [None, ["id"]])
def test_sql_query_runs_the_streaming_detection_query_as_a_subquery(merge_columns):
    input_df = create_autospec(DataFrame)
    input_df.isStreaming = True
    spark = create_autospec(SparkSession)
    spark.sql.return_value.isStreaming = False
    ref_df = create_autospec(DataFrame)
    rule = DQDatasetRule(
        check_func=sql_query,
        check_func_kwargs={
            "query": "SELECT id, false AS condition FROM {{ ref }}",
            "merge_columns": merge_columns,
        },
    )

    DQDatasetRuleExecutor(rule).apply(input_df, spark, ref_dfs={"ref": ref_df})

    queries = [call.args[0] for call in spark.sql.call_args_list]
    assert len(queries) == 2
    assert all(
        query.startswith("SELECT * FROM (\nSELECT id, false AS condition FROM ")
        and query.endswith("\n\n) AS dqx_sql_query")
        for query in queries
    )


def test_sql_query_merge_columns_as_string_raises():
    """Ensure merge_columns must be provided as a sequence, not a single string."""
    with pytest.raises(
        InvalidParameterError, match="'merge_columns' must be a sequence of column names \\(e.g., list or tuple\\)"
    ):
        DQDatasetRule(
            criticality="error",
            check_func=sql_query,
            check_func_kwargs={
                "query": "SELECT FALSE AS condition",
                "merge_columns": "id",
                "condition_column": "condition",
            },
        )


def test_sql_query_merge_columns_invalid_entries_raise():
    """Ensure merge_columns entries must be non-empty strings."""
    with pytest.raises(InvalidParameterError, match="'merge_columns' entries must be non-empty strings."):
        DQDatasetRule(
            criticality="error",
            check_func=sql_query,
            check_func_kwargs={
                "query": "SELECT FALSE AS condition",
                "merge_columns": ["id", ""],
                "condition_column": "condition",
            },
        )


@pytest.mark.parametrize(
    "lookback_windows, min_records_per_window, window_minutes, expected_message",
    [
        (-1, 10, 15, "lookback_windows must be a positive integer if provided"),
        (0, 10, 15, "lookback_windows must be a positive integer if provided"),
        (5, 0, 15, "min_records_per_window must be a positive integer"),
        (5, -1, 15, "min_records_per_window must be a positive integer"),
        (5, None, 15, "min_records_per_window must be a positive integer"),
        (5, 10, 0, "window_minutes must be a positive integer"),
        (5, 10, -1, "window_minutes must be a positive integer"),
        (5, 10, None, "window_minutes must be a positive integer"),
    ],
)
def test_is_data_fresh_per_time_window_exceptions(
    lookback_windows, min_records_per_window, window_minutes, expected_message
):
    with pytest.raises(InvalidParameterError, match=expected_message):
        is_data_fresh_per_time_window(
            column="timestamp",
            window_minutes=window_minutes,
            min_records_per_window=min_records_per_window,
            lookback_windows=lookback_windows,
        )


@pytest.mark.parametrize("window_minutes", [0, -1, None, 1440.5, True, False])
def test_has_no_gaps_per_time_window_exceptions(window_minutes):
    with pytest.raises(InvalidParameterError, match="window_minutes must be a positive integer"):
        has_no_gaps_per_time_window(column="event_date", window_minutes=window_minutes)


def test_has_no_gaps_per_time_window_invalid_group_by():
    with pytest.raises(InvalidParameterError, match="group_by must be a list"):
        has_no_gaps_per_time_window(column="event_date", window_minutes=1440, group_by="device")


def test_has_no_gaps_per_time_window_curr_timestamp_without_trailing_gap():
    with pytest.raises(InvalidParameterError, match="curr_timestamp can only be provided when trailing_gap is enabled"):
        has_no_gaps_per_time_window(
            column="event_date",
            window_minutes=1440,
            curr_timestamp=F.current_timestamp(),
        )


@pytest.mark.parametrize(
    "expected_schema, ref_df_name, ref_table",
    [
        ("a: string, b: int", None, "catalog.schema.table"),
        ("a: string, b: int", "ref_df", None),
        (None, "ref_df", "catalog.schema.table"),
        ("a: string, b: int", "ref_df", "catalog.schema.table"),
        (None, None, None),
    ],
)
def test_has_valid_schema_parameter_validation(expected_schema, ref_df_name, ref_table):
    with pytest.raises(
        InvalidParameterError,
        match="Must specify one of 'expected_schema', 'ref_df_name', or 'ref_table' when using 'has_valid_schema'",
    ):
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.has_valid_schema,
            check_func_kwargs={
                "expected_schema": expected_schema,
                "ref_df_name": ref_df_name,
                "ref_table": ref_table,
            },
        )


@pytest.mark.parametrize(
    "ref_df_name, ref_table, expected_exception, expected_message",
    [
        (
            "ref_df",
            "table",
            InvalidParameterError,
            "Both 'ref_df_name' and 'ref_table' were provided. Please provide only one to avoid ambiguity.",
        ),
        (
            None,
            None,
            MissingParameterError,
            "Either 'ref_df_name' or 'ref_table' is required but neither was provided.",
        ),
        (
            "",
            None,
            MissingParameterError,
            "Either 'ref_df_name' or 'ref_table' is required but neither was provided.",
        ),
        (
            None,
            "",
            MissingParameterError,
            "Either 'ref_df_name' or 'ref_table' is required but neither was provided.",
        ),
    ],
)
def test_aggr_matches_dataset_ref_params_exceptions(ref_df_name, ref_table, expected_exception, expected_message):
    """ref_df_name/ref_table must be exactly one of the two, otherwise the rule fails to build."""
    with pytest.raises(expected_exception, match=expected_message):
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.aggr_matches_dataset,
            column="id",
            check_func_kwargs={
                "ref_df_name": ref_df_name,
                "ref_table": ref_table,
            },
        )


@pytest.mark.parametrize(
    "abs_tolerance, rel_tolerance",
    [
        (-1, None),
        (None, -1),
        (-1, -1),
    ],
)
def test_aggr_matches_dataset_invalid_tolerance_exceptions(abs_tolerance, rel_tolerance):
    """Negative abs_tolerance/rel_tolerance must be rejected at rule-build time."""
    with pytest.raises(
        InvalidParameterError, match="Absolute and/or relative tolerances if provided must be non-negative"
    ):
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.aggr_matches_dataset,
            column="id",
            check_func_kwargs={
                "ref_table": "catalog.schema.ref_table",
                "abs_tolerance": abs_tolerance,
                "rel_tolerance": rel_tolerance,
            },
        )


# ---------------------------------------------------------------------------
# is_in_distribution — validation rules
# ---------------------------------------------------------------------------
# Column-type validation (unsupported Spark types) requires a real DataFrame
# and belongs in integration tests. The unit tests below cover every input
# validation performed by the outer function call.


_VALID_DISTRIBUTION = {"A": 0.5, "B": 0.5}
_VALID_DISTANCE = 0.1


def _call(**overrides):
    """Invoke is_in_distribution with valid defaults and per-test overrides."""
    kwargs = {"column": "col1", "distribution": _VALID_DISTRIBUTION, "distance": _VALID_DISTANCE}
    kwargs.update(overrides)
    return is_in_distribution(**kwargs)


@pytest.mark.parametrize(
    "overrides, expected_message",
    [
        ({"distribution": None}, "'distribution' is not provided."),
        ({"distance": None}, "'distance' is not provided."),
    ],
)
def test_is_in_distribution_missing_required_params(overrides, expected_message):
    with pytest.raises(MissingParameterError) as excinfo:
        _call(**overrides)
    assert str(excinfo.value) == expected_message


@pytest.mark.parametrize(
    "distribution, expected_message",
    [
        ([("A", 0.5), ("B", 0.5)], "'distribution' must be a dict, got list instead."),
        ("A=0.5,B=0.5", "'distribution' must be a dict, got str instead."),
        (42, "'distribution' must be a dict, got int instead."),
        ((("A", 0.5),), "'distribution' must be a dict, got tuple instead."),
    ],
)
def test_is_in_distribution_distribution_not_a_dict(distribution, expected_message):
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution=distribution)
    assert str(excinfo.value) == expected_message


def test_is_in_distribution_empty_distribution():
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution={})
    assert str(excinfo.value) == "'distribution' must not be empty."


def test_is_in_distribution_none_key():
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution={None: 0.5, "A": 0.5})
    assert str(excinfo.value) == "'distribution' must not contain None as a key."


def test_is_in_distribution_none_value():
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution={"A": None, "B": 0.5})
    assert str(excinfo.value) == "'distribution' must not contain None as a value (key='A')."


@pytest.mark.parametrize(
    "bad_value, expected_message",
    [
        ("0.5", "'distribution' value for key 'A' must be a number, got str instead."),
        ([0.5], "'distribution' value for key 'A' must be a number, got list instead."),
        ({"nested": 0.5}, "'distribution' value for key 'A' must be a number, got dict instead."),
        (True, "'distribution' value for key 'A' must be a number, got bool instead."),
    ],
)
def test_is_in_distribution_non_numeric_values(bad_value, expected_message):
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution={"A": bad_value, "B": 0.5})
    assert str(excinfo.value) == expected_message


@pytest.mark.parametrize(
    "bad_distance, expected_message",
    [
        ("0.5", "'distance' must be a number, got str instead."),
        ([0.5], "'distance' must be a number, got list instead."),
        ({"nested": 0.5}, "'distance' must be a number, got dict instead."),
        (True, "'distance' must be a number, got bool instead."),
    ],
)
def test_is_in_distribution_non_numeric_distance(bad_distance, expected_message):
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distance=bad_distance)
    assert str(excinfo.value) == expected_message


@pytest.mark.parametrize(
    "bad_value, expected_message",
    [
        (math.inf, "'distribution' value inf for key 'A' must be finite (no inf, -inf, or nan)."),
        (-math.inf, "'distribution' value -inf for key 'A' must be finite (no inf, -inf, or nan)."),
        (math.nan, "'distribution' value nan for key 'A' must be finite (no inf, -inf, or nan)."),
    ],
)
def test_is_in_distribution_non_finite_values(bad_value, expected_message):
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution={"A": bad_value, "B": 0.5})
    assert str(excinfo.value) == expected_message


@pytest.mark.parametrize(
    "bad_value, expected_message",
    [
        (-0.1, "'distribution' value -0.1 for key 'A' must be non-negative."),
        (-1.0, "'distribution' value -1.0 for key 'A' must be non-negative."),
        (-0.0001, "'distribution' value -0.0001 for key 'A' must be non-negative."),
    ],
)
def test_is_in_distribution_negative_values(bad_value, expected_message):
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution={"A": bad_value, "B": 0.5})
    assert str(excinfo.value) == expected_message


@pytest.mark.parametrize(
    "distribution, expected_message",
    [
        (
            {"A": 0.7, "B": 0.5},
            "'distribution' values sum (1.2) is greater than 1.",
        ),
        (
            {"A": 1.0, "B": 0.5, "C": 0.5},
            "'distribution' values sum (2.0) is greater than 1.",
        ),
        (
            {"A": 1.01},
            "'distribution' values sum (1.01) is greater than 1.",
        ),
    ],
)
def test_is_in_distribution_sum_greater_than_one(distribution, expected_message):
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution=distribution)
    assert str(excinfo.value) == expected_message


@pytest.mark.parametrize(
    "distance, expected_message",
    [
        (-0.0001, "'distance' must be between 0 and 1 (inclusive), got -0.0001."),
        (-0.1, "'distance' must be between 0 and 1 (inclusive), got -0.1."),
        (-1.0, "'distance' must be between 0 and 1 (inclusive), got -1.0."),
        (1.0001, "'distance' must be between 0 and 1 (inclusive), got 1.0001."),
        (1.1, "'distance' must be between 0 and 1 (inclusive), got 1.1."),
        (2.0, "'distance' must be between 0 and 1 (inclusive), got 2.0."),
    ],
)
def test_is_in_distribution_distance_out_of_range(distance, expected_message):
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distance=distance)
    assert str(excinfo.value) == expected_message


@pytest.mark.parametrize(
    "distribution, expected_message",
    [
        (
            {"A": 0.5, 1: 0.5},  # str + int
            "'distribution' keys must be homogeneous (all of the same type), got mixed types: ['int', 'str'].",
        ),
        (
            {"A": 0.5, True: 0.5},  # str + bool
            "'distribution' keys must be homogeneous (all of the same type), got mixed types: ['bool', 'str'].",
        ),
        (
            {1: 0.5, 2.0: 0.5},  # int + float (also unsupported key type — but heterogeneity fires first)
            "'distribution' keys must be homogeneous (all of the same type), got mixed types: ['float', 'int'].",
        ),
    ],
)
def test_is_in_distribution_heterogeneous_keys(distribution, expected_message):
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution=distribution)
    assert str(excinfo.value) == expected_message


@pytest.mark.parametrize(
    "distribution, expected_message",
    [
        (
            {"US": 0.5, "us": 0.5},
            "'distribution' keys collide after case-insensitive normalisation: {'us': ['US', 'us']}.",
        ),
        (
            {"Hello": 0.5, "HELLO": 0.5},
            "'distribution' keys collide after case-insensitive normalisation: {'hello': ['Hello', 'HELLO']}.",
        ),
        (
            {"a": 0.3, "A": 0.3, "b": 0.4},
            "'distribution' keys collide after case-insensitive normalisation: {'a': ['a', 'A']}.",
        ),
    ],
)
def test_is_in_distribution_case_insensitive_key_collision(distribution, expected_message):
    with pytest.raises(InvalidParameterError) as excinfo:
        _call(distribution=distribution, case_sensitive=False)
    assert str(excinfo.value) == expected_message


def test_is_in_distribution_case_sensitive_keys_do_not_collide():
    """When case_sensitive is True (default), keys differing only in case must not raise."""
    # This exercises the negative side of the collision rule — no error should be raised
    # for these keys under the default case-sensitive semantics. The call may still return
    # something falsy (until the implementation lands), but must not raise.
    try:
        _call(distribution={"US": 0.5, "us": 0.5}, case_sensitive=True)
    except InvalidParameterError:
        pytest.fail("case_sensitive=True must not treat 'US' and 'us' as colliding keys")


# ---------------------------------------------------------------------------
# is_in_distribution — column/key type compatibility (mocked DataFrame)
# ---------------------------------------------------------------------------
# These exercise the compatibility check that runs inside the returned closure via a
# create_autospec(DataFrame) whose select().schema advertises the desired column type.
# This keeps the coverage fast and Spark-free while still going through the public API.


class _Grade(IntEnum):
    A = 1
    B = 2


class _MyStr(str):
    pass


def _mock_df_with_column_type(column_type: types.DataType, column_name: str = "col1") -> DataFrame:
    """Return a DataFrame mock whose select().schema[0].dataType is *column_type*."""
    selected = create_autospec(DataFrame, instance=True)
    selected.schema = types.StructType([types.StructField(column_name, column_type, True)])
    df = create_autospec(DataFrame, instance=True)
    df.select.return_value = selected
    return df


@pytest.mark.parametrize(
    "column_type, distribution, key_type_display, expected_python_type_display",
    [
        # str keys against a non-string column
        (types.IntegerType(), {"A": 0.5, "B": 0.5}, "str", "int"),
        (types.BooleanType(), {"A": 0.5, "B": 0.5}, "str", "bool"),
        (types.DateType(), {"A": 0.5, "B": 0.5}, "str", "date"),
        # int keys against a non-integer column
        (types.StringType(), {1: 0.5, 2: 0.5}, "int", "str"),
        (types.BooleanType(), {1: 0.5, 2: 0.5}, "int", "bool"),
        (types.DateType(), {1: 0.5, 2: 0.5}, "int", "date"),
        # bool keys must not silently match integer columns even though bool subclasses int
        (types.IntegerType(), {True: 0.5, False: 0.5}, "bool", "int"),
        (types.LongType(), {True: 0.5, False: 0.5}, "bool", "int"),
        (types.StringType(), {True: 0.5, False: 0.5}, "bool", "str"),
        # date keys against a non-date column
        (types.IntegerType(), {date(2024, 1, 1): 0.5, date(2024, 2, 1): 0.5}, "date", "int"),
        (types.StringType(), {date(2024, 1, 1): 0.5, date(2024, 2, 1): 0.5}, "date", "str"),
    ],
)
def test_is_in_distribution_column_key_type_mismatch(
    column_type: types.DataType,
    distribution: dict,
    key_type_display: str,
    expected_python_type_display: str,
):
    """The compatibility check must reject mismatched key/column type families with a clear error."""
    _, apply = is_in_distribution("col1", distribution, distance=_VALID_DISTANCE)
    df = _mock_df_with_column_type(column_type)
    with pytest.raises(InvalidParameterError) as excinfo:
        apply(df)
    assert str(excinfo.value) == (
        f"Column 'col1' type '{column_type.simpleString()}' is not compatible with "
        f"'distribution' key type '{key_type_display}'; expected '{expected_python_type_display}'."
    )


@pytest.mark.parametrize(
    "column_type, distribution",
    [
        # Compatible subclasses: IntEnum values must be accepted against every integer-family column
        (types.ByteType(), {_Grade.A: 0.5, _Grade.B: 0.5}),
        (types.ShortType(), {_Grade.A: 0.5, _Grade.B: 0.5}),
        (types.IntegerType(), {_Grade.A: 0.5, _Grade.B: 0.5}),
        (types.LongType(), {_Grade.A: 0.5, _Grade.B: 0.5}),
        # Compatible subclasses: str subclass against string/char columns
        (types.StringType(), {_MyStr("A"): 0.5, _MyStr("B"): 0.5}),
        (types.CharType(3), {_MyStr("A"): 0.5, _MyStr("B"): 0.5}),
        # datetime is a subclass of date — accepted against DateType
        (types.DateType(), {datetime(2024, 1, 1): 0.5, datetime(2024, 2, 1): 0.5}),
        # Exact matches
        (types.BooleanType(), {True: 0.5, False: 0.5}),
        (types.IntegerType(), {1: 0.5, 2: 0.5}),
        (types.StringType(), {"A": 0.5, "B": 0.5}),
        (types.DateType(), {date(2024, 1, 1): 0.5, date(2024, 2, 1): 0.5}),
    ],
)
def test_is_in_distribution_column_key_type_compatible(
    column_type: types.DataType,
    distribution: dict,
):
    """Compatible key/column combinations — including subclasses like IntEnum — must pass the compat
    check without raising an InvalidParameterError."""
    _, apply = is_in_distribution("col1", distribution, distance=_VALID_DISTANCE)
    df = _mock_df_with_column_type(column_type)
    # apply() proceeds past the compat check and interacts with the mocked DataFrame; the only
    # thing under test here is that the compat check itself does not reject the input.
    try:
        apply(df)
    except InvalidParameterError as exc:
        pytest.fail(f"compat check unexpectedly rejected {distribution!r} for {column_type}: {exc}")


@pytest.mark.parametrize("column", ["*", F.expr("*"), F.col("*")])
def test_resolve_aggregate_column_canonicalizes_star_forms(column):
    """Contract for #1435: every "*" form (the string "*", F.expr("*"), F.col("*")) must resolve to the
    same canonical ("", "*") name pair, so count(*) checks are identical however they are constructed and
    the CASE WHEN placeholder substitution can rely on aggr_col_str == "*". This pins the Spark string
    rendering the canonicalization depends on (notably F.col("*") -> "unresolvedstar()")."""
    col_str_norm, col_str, _ = check_funcs.resolve_aggregate_column(column)
    assert (col_str_norm, col_str) == ("", "*")


def test_resolve_aggregate_column_preserves_non_star_columns():
    """A non-star column is returned unchanged by resolve_aggregate_column."""
    col_str_norm, col_str, _ = check_funcs.resolve_aggregate_column(F.col("revenue"))
    assert (col_str_norm, col_str) == ("revenue", "revenue")


@pytest.mark.parametrize("uses_placeholder", [True, False])
def test_validate_star_aggregate_rejects_single_arg_aggregates(uses_placeholder):
    """A star column never works with single-arg aggregates (sum, avg, ...) on either path. See #1435."""
    with pytest.raises(InvalidParameterError, match="Column '\\*'.*only supported with"):
        check_funcs.validate_star_aggregate("*", "sum", uses_placeholder=uses_placeholder)


def test_validate_star_aggregate_allows_count_everywhere_and_non_star():
    """count(*) is valid on both paths, and a non-star column is never rejected."""
    check_funcs.validate_star_aggregate("*", "count", uses_placeholder=True)
    check_funcs.validate_star_aggregate("*", "count", uses_placeholder=False)
    check_funcs.validate_star_aggregate("revenue", "sum", uses_placeholder=True)


def test_validate_star_aggregate_count_distinct_native_only():
    """count(DISTINCT *) works natively (allowed) but the filtered-count placeholder collapses it to 1,
    so it is rejected on the placeholder path. See #1435."""
    check_funcs.validate_star_aggregate("*", "count_distinct", uses_placeholder=False)  # native: allowed
    with pytest.raises(InvalidParameterError, match="with a row filter is only supported with 'count'"):
        check_funcs.validate_star_aggregate("*", "count_distinct", uses_placeholder=True)


def test_validate_star_aggregate_is_case_sensitive():
    """Aggregate names resolve case-sensitively elsewhere (getattr(F, aggr_type)), so 'COUNT' with the star
    column must be rejected rather than passing validation and failing later with a confusing error (#1435)."""
    with pytest.raises(InvalidParameterError, match="only supported with"):
        check_funcs.validate_star_aggregate("*", "COUNT", uses_placeholder=False)


@pytest.mark.parametrize("column", ["*", F.col("*"), F.expr("*")])
def test_is_aggr_star_rejects_single_arg_aggregate(column):
    """is_aggr_* with column='*' and a single-arg aggregate is rejected at build time, regardless of the
    star form, rather than failing later in Spark. See #1435."""
    with pytest.raises(InvalidParameterError, match="only supported with"):
        check_funcs.is_aggr_not_less_than(column, limit=1, aggr_type="sum")


@pytest.mark.parametrize("column", ["*", F.col("*"), F.expr("*")])
def test_is_aggr_star_count_distinct_allowed_unfiltered_rejected_when_filtered(column):
    """count(DISTINCT *) is valid unfiltered (must not raise), but the filtered-count placeholder would make
    it silently wrong, so it is rejected when a row_filter is present. See #1435."""
    check_funcs.is_aggr_not_less_than(column, limit=1, aggr_type="count_distinct")  # unfiltered: allowed
    with pytest.raises(InvalidParameterError, match="with a row filter is only supported with 'count'"):
        check_funcs.is_aggr_not_less_than(column, limit=1, aggr_type="count_distinct", row_filter="id > 0")


@pytest.mark.parametrize("ref_column", ["*", F.col("*"), F.expr("*")])
def test_aggr_matches_dataset_star_ref_column_rejects_single_arg(ref_column):
    """A star *reference* column with a single-arg aggregate is rejected at build time, since the reference
    aggregate is built directly (bypassing _is_aggr_compare's validation). See #1435."""
    with pytest.raises(InvalidParameterError, match="only supported with"):
        check_funcs.aggr_matches_dataset("revenue", ref_table="cat.sch.ref", ref_column=ref_column, aggr_type="sum")


@pytest.mark.parametrize("ref_column", ["*", F.col("*"), F.expr("*")])
def test_aggr_matches_dataset_star_ref_column_allows_count_distinct(ref_column):
    """count(DISTINCT *) as a reference column is valid: the reference side aggregates natively via
    DataFrame.filter, so it must not be rejected. See #1435."""
    check_funcs.aggr_matches_dataset("id", ref_table="cat.sch.ref", ref_column=ref_column, aggr_type="count_distinct")


@pytest.mark.parametrize("group_by, shared", [(None, True), (["g"], False), (["g", "h"], False)])
def test_only_aggregate_checks_over_all_rows_share_their_aggregation(group_by, shared):
    _, apply = check_funcs.is_aggr_not_greater_than("a", limit=1, group_by=group_by)

    assert hasattr(apply, check_funcs.DATASET_AGGREGATE_ATTRIBUTE) is shared


def test_mad_bounds_are_built_without_driver_action():
    input_df = create_autospec(DataFrame)

    median_absolute_deviation_bounds_df(input_df, "value", None, "lower", "upper")

    input_df.collect.assert_not_called()
    input_df.select.return_value.collect.assert_not_called()


def test_dataset_sql_query_builds_lazy_single_row_validation():
    current_df = create_autospec(DataFrame)
    original_df = create_autospec(DataFrame)
    original_df.isStreaming = False
    spark = create_autospec(SparkSession)
    rule = DQDatasetRule(
        check_func=check_funcs.sql_query,
        check_func_kwargs={"query": "SELECT false AS condition FROM {{ input_view }}"},
    )

    DQDatasetRuleExecutor(rule).apply(current_df, spark, input_df=original_df)

    query_df = spark.sql.return_value.select.return_value
    query_df.take.assert_not_called()
    query_df.collect.assert_not_called()
    current_df.crossJoin.assert_called_once()


def test_sql_query_runs_on_result_of_previous_checks():
    current_df = create_autospec(DataFrame)
    current_df.columns = ["id", "_errors"]
    original_df = create_autospec(DataFrame)
    original_df.isStreaming = False
    original_df.columns = ["id"]
    spark = create_autospec(SparkSession)
    rule = DQDatasetRule(
        check_func=check_funcs.sql_query,
        check_func_kwargs={"query": "SELECT count(*) > 0 AS condition FROM {{ input_view }} WHERE _ERRORS IS NULL"},
    )

    DQDatasetRuleExecutor(rule).apply(current_df, spark, input_df=original_df)

    current_df.createOrReplaceTempView.assert_called_once()
    original_df.createOrReplaceTempView.assert_not_called()


@pytest.mark.parametrize("merge_columns", [None, ["id"]])
def test_sql_query_runs_on_input_when_not_referring_to_added_columns(merge_columns):
    current_df = create_autospec(DataFrame)
    current_df.columns = ["id", "_errors"]
    original_df = create_autospec(DataFrame)
    original_df.isStreaming = False
    original_df.columns = ["id"]
    spark = create_autospec(SparkSession)
    rule = DQDatasetRule(
        check_func=check_funcs.sql_query,
        check_func_kwargs={
            "query": "SELECT id, id_errors IS NULL AS condition FROM {{ input_view }}",
            "merge_columns": merge_columns,
        },
    )

    DQDatasetRuleExecutor(rule).apply(current_df, spark, input_df=original_df)

    original_df.createOrReplaceTempView.assert_called_once()
    current_df.createOrReplaceTempView.assert_not_called()


def test_sql_query_registers_only_referenced_dataframes():
    current_df = create_autospec(DataFrame)
    original_df = create_autospec(DataFrame)
    original_df.isStreaming = False
    used_ref = create_autospec(DataFrame)
    unused_ref = create_autospec(DataFrame)
    spark = create_autospec(SparkSession)
    rule = DQDatasetRule(
        check_func=check_funcs.sql_query,
        check_func_kwargs={
            "query": "SELECT false AS condition FROM {{ input_view }} CROSS JOIN {{ used_ref }}",
        },
    )

    DQDatasetRuleExecutor(rule).apply(
        current_df,
        spark,
        ref_dfs={"used_ref": used_ref, "unused_ref": unused_ref},
        input_df=original_df,
    )

    used_ref.createOrReplaceTempView.assert_called_once()
    unused_ref.createOrReplaceTempView.assert_not_called()


def test_foreign_key_checks_share_reference_projection() -> None:
    current_df = create_autospec(DataFrame)
    original_df = create_autospec(DataFrame)
    reference_df = create_autospec(DataFrame)
    spark = create_autospec(SparkSession)
    reference_cache: dict[tuple[str, str], DataFrame] = {}

    for source_column in ("first_id", "second_id"):
        rule = DQDatasetRule(
            check_func=check_funcs.foreign_key,
            check_func_kwargs={
                "columns": [source_column],
                "ref_columns": ["id"],
                "ref_df_name": "reference",
            },
        )
        DQDatasetRuleExecutor(rule).apply(
            current_df,
            spark,
            ref_dfs={"reference": reference_df},
            input_df=original_df,
            reference_cache=reference_cache,
        )

    reference_df.select.assert_called_once()


@pytest.mark.parametrize(
    "first_kwargs, second_kwargs, reference_reads",
    [
        # same column names share one reference projection
        ({"columns": ["first_id"], "ref_columns": ["id"]}, {"columns": ["second_id"], "ref_columns": ["id"]}, 1),
        # a nested field a.b and a column literally named a.b are different names
        ({"columns": ["id"], "ref_columns": ["a.b"]}, {"columns": ["id"], "ref_columns": ["`a.b`"]}, 2),
        # null-safe keys are structs, so they differ from the plain key
        ({"columns": ["id"], "ref_columns": ["id"]}, {"columns": ["id"], "ref_columns": ["id"], "null_safe": True}, 2),
        # composite key structs take their field names from the source columns
        ({"columns": ["a", "b"], "ref_columns": ["x", "y"]}, {"columns": ["c", "d"], "ref_columns": ["x", "y"]}, 2),
        # Column inputs are never cached, even the same expression
        ({"columns": ["id"], "ref_columns": [_UPPER_CODE]}, {"columns": ["id"], "ref_columns": [_UPPER_CODE]}, 2),
        ({"columns": ["id"], "ref_columns": ["code"]}, {"columns": ["id"], "ref_columns": [_UPPER_CODE]}, 2),
    ],
)
def test_foreign_key_reference_projection_is_shared_only_for_the_same_column_names(
    first_kwargs, second_kwargs, reference_reads
) -> None:
    current_df = create_autospec(DataFrame)
    reference_df = create_autospec(DataFrame)
    spark = create_autospec(SparkSession)
    reference_cache: dict[tuple[str, str], DataFrame] = {}

    for kwargs in (first_kwargs, second_kwargs):
        rule = DQDatasetRule(
            check_func=check_funcs.foreign_key, check_func_kwargs={**kwargs, "ref_df_name": "reference"}
        )
        DQDatasetRuleExecutor(rule).apply(
            current_df, spark, ref_dfs={"reference": reference_df}, reference_cache=reference_cache
        )

    assert reference_df.select.call_count == reference_reads


def test_foreign_key_broadcast_is_opt_in(monkeypatch):
    current_df = create_autospec(DataFrame)
    reference_df = create_autospec(DataFrame)
    spark = create_autospec(SparkSession)
    broadcast = Mock(side_effect=lambda df: df)
    monkeypatch.setattr(check_funcs.F, "broadcast", broadcast)

    def apply_foreign_key(broadcast_ref: bool) -> None:
        rule = DQDatasetRule(
            check_func=check_funcs.foreign_key,
            check_func_kwargs={
                "columns": ["id"],
                "ref_columns": ["id"],
                "ref_df_name": "reference",
                "broadcast_ref": broadcast_ref,
            },
        )
        DQDatasetRuleExecutor(rule).apply(current_df, spark, ref_dfs={"reference": reference_df})

    apply_foreign_key(False)
    broadcast.assert_not_called()

    apply_foreign_key(True)
    broadcast.assert_called_once()


def test_compatible_aggregates_share_original_input_aggregation_and_join():
    current_df = create_autospec(DataFrame)
    original_df = create_autospec(DataFrame)
    first = DatasetAggregate("metric_1", "count", _count_expression, _add_no_condition)
    second = DatasetAggregate("metric_2", "count", _count_expression, _add_no_condition)

    add_dataset_aggregates(current_df, original_df, [first, second])

    original_df.select.assert_called_once()
    current_df.select.assert_not_called()
    current_df.crossJoin.assert_called_once_with(original_df.select.return_value.limit.return_value)


def _count_expression() -> Column:
    return F.count(F.lit(1))


def _add_no_condition(df: DataFrame) -> DataFrame:
    return df


def test_compare_datasets_fuzzy_match_rejects_empty_key_columns():
    with pytest.raises(InvalidParameterError, match="requires at least one key column"):
        check_funcs.compare_datasets([], [], "ref_df", fuzzy_matching_options={"max_distance": 1})


def test_has_fuzzy_match_rejects_empty_key_columns():
    with pytest.raises(InvalidParameterError, match="requires at least one key column"):
        check_funcs.has_fuzzy_match([], [], {"max_distance": 1}, "ref_df")


@pytest.mark.parametrize(
    "negate, expected_name", [(False, "a_has_no_fuzzy_match_in_ref_ref_a"), (True, "a_has_fuzzy_match_in_ref_ref_a")]
)
def test_has_fuzzy_match_result_name(negate, expected_name):
    rule = DQDatasetRule(
        check_func=check_funcs.has_fuzzy_match,
        columns=["a"],
        check_func_kwargs={
            "ref_columns": ["ref_a"],
            "ref_df_name": "ref_df",
            "fuzzy_matching_options": {"max_distance": 1},
            "negate": negate,
        },
    )
    assert rule.name == expected_name


def test_has_fuzzy_match_requires_fuzzy_match():
    with pytest.raises(MissingParameterError, match="'fuzzy_matching_options' is required"):
        DQDatasetRule(
            check_func=check_funcs.has_fuzzy_match,
            columns=["a"],
            check_func_kwargs={"ref_columns": ["a"], "ref_df_name": "ref_df", "fuzzy_matching_options": None},
        )


@pytest.mark.parametrize(
    "ref_df_name, ref_table, ref_columns, expected_exception, expected_message",
    [
        ("ref_df", "table", ["a"], InvalidParameterError, "Both 'ref_df_name' and 'ref_table' were provided"),
        (None, None, ["a"], MissingParameterError, "Either 'ref_df_name' or 'ref_table' is required"),
        (None, "table", ["a", "b"], InvalidParameterError, "'columns' has 1 entries but 'ref_columns' has 2"),
    ],
)
def test_has_fuzzy_match_reference_exceptions(
    ref_df_name, ref_table, ref_columns, expected_exception, expected_message
):
    with pytest.raises(expected_exception, match=expected_message):
        check_funcs.has_fuzzy_match(["a"], ref_columns, {"max_distance": 1}, ref_df_name, ref_table)


def test_has_fuzzy_match_rejects_streaming_dataframes():
    _, apply = check_funcs.has_fuzzy_match(["a"], ["a"], {"max_distance": 1}, "ref_df")
    df = create_autospec(DataFrame, instance=True)
    df.isStreaming = True
    ref_df = create_autospec(DataFrame, instance=True)
    spark = create_autospec(SparkSession, instance=True)
    with pytest.raises(InvalidParameterError, match="does not support streaming inputs"):
        apply(df, spark, {"ref_df": ref_df})


@pytest.mark.parametrize("conflict", [{"check_missing_records": True}, {"raise_on_duplicate_keys": True}])
def test_compare_datasets_rejects_fuzzy_match_with_incompatible_options(conflict):
    with pytest.raises(InvalidParameterError, match="Fuzzy matching cannot be combined"):
        check_funcs.compare_datasets(["id"], ["id"], "ref_df", fuzzy_matching_options={"max_distance": 1}, **conflict)


def test_compare_datasets_rejects_invalid_fuzzy_match():
    with pytest.raises(InvalidParameterError, match="Unknown 'fuzzy_matching_options' options: threshold"):
        check_funcs.compare_datasets(["id"], ["id"], "ref_df", fuzzy_matching_options={"threshold": 1})
