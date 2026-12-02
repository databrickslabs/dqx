"""Integration tests for checks on columns whose names Spark SQL parses as an expression, e.g. "amount (usd)" or "a.b".

Built-in checks registered for column name resolution fall back to the top-level column with that name when the name is
not valid as an expression. Names that already resolve keep their existing behaviour.
"""

import pyspark.sql.functions as F
import pytest
import yaml
from pyspark.errors import AnalysisException
from pyspark.sql import Column, Row

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.check_funcs import make_condition
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.rule import DQDatasetRule, DQRowRule, register_rule
from tests.integration.conftest import EXTRA_PARAMS

SCHEMA = "id int, `amount (usd)` int, `a.b` string, a string"


def _results(row: Row, field: str) -> list[tuple]:
    return sorted(
        (result["name"], result["message"], result["columns"], result["skipped"]) for result in row[field] or []
    )


@register_rule("row")
def custom_is_null_by_column_name(column: str) -> Column:
    """A custom check, not registered for column name resolution, that uses the column name as given."""
    return make_condition(F.col(column).isNull(), f"Column '{column}' value is null", "custom_is_null")


def test_apply_checks_by_metadata_on_column_names_parsed_as_expressions(ws, spark):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    test_df = spark.createDataFrame([[1, 10, "x", "y"], [2, None, None, "y"], [3, 200, "x", "y"]], SCHEMA)

    checks = yaml.safe_load(
        """
        - criticality: error
          check:
            function: is_not_null
            arguments:
              column: amount (usd)
        - criticality: error
          check:
            function: is_not_null
            arguments:
              column: a.b
        - criticality: warn
          name: amount_max_not_greater_than_100
          check:
            function: is_aggr_not_greater_than
            arguments:
              column: amount (usd)
              limit: 100
              aggr_type: max
        - criticality: warn
          name: amount_and_a_b_unique
          check:
            function: is_unique
            arguments:
              columns:
              - amount (usd)
              - a.b
        """
    )

    rows = {row["id"]: row for row in dq_engine.apply_checks_by_metadata(test_df, checks).collect()}

    assert rows[1]["_errors"] is None
    assert _results(rows[2], "_errors") == [
        ("a_b_is_null", "Column '`a.b`' value is null", ["a.b"], None),
        ("amount_usd_is_null", "Column 'amount (usd)' value is null", ["amount (usd)"], None),
    ]
    assert rows[3]["_errors"] is None
    for row in rows.values():
        warnings = _results(row, "_warnings")
        assert [(name, columns, skipped) for name, _, columns, skipped in warnings] == [
            ("amount_max_not_greater_than_100", ["amount (usd)"], None)
        ]


def test_apply_checks_with_column_names_parsed_as_expressions_passed_positionally(ws, spark):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    test_df = spark.createDataFrame([[1, 10, "x", "y"], [2, None, None, "y"]], SCHEMA)

    checks = [
        DQRowRule(criticality="error", check_func=check_funcs.is_not_null, check_func_args=["amount (usd)"]),
        DQRowRule(criticality="error", check_func=check_funcs.is_not_null, check_func_args=["a.b"]),
        DQDatasetRule(
            name="amount_max_not_greater_than_5",
            criticality="warn",
            check_func=check_funcs.is_aggr_not_greater_than,
            check_func_args=["amount (usd)", 5, "max"],
        ),
    ]

    rows = {row["id"]: row for row in dq_engine.apply_checks(test_df, checks).collect()}

    assert rows[1]["_errors"] is None
    assert _results(rows[2], "_errors") == [
        ("a_b_is_null", "Column '`a.b`' value is null", None, None),
        ("amount_usd_is_null", "Column 'amount (usd)' value is null", None, None),
    ]
    for row in rows.values():
        assert [(name, skipped) for name, _, _, skipped in _results(row, "_warnings")] == [
            ("amount_max_not_greater_than_5", None)
        ]


def test_apply_checks_nested_field_takes_precedence_over_top_level_dotted_column(ws, spark):
    """When "a.b" resolves as the nested field b of struct a, that field is checked, as before."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    test_df = spark.createDataFrame([[1, None, ("x",)], [2, "x", (None,)]], "id int, `a.b` string, a struct<b: string>")

    checks = [DQRowRule(criticality="error", check_func=check_funcs.is_not_null, column="a.b")]

    rows = {row["id"]: row for row in dq_engine.apply_checks(test_df, checks).collect()}

    assert rows[1]["_errors"] is None
    assert _results(rows[2], "_errors") == [("a_b_is_null", "Column 'a.b' value is null", ["a.b"], None)]


def test_apply_checks_matches_column_names_parsed_as_expressions_case_insensitively(ws, spark):
    """The column is found by name with Spark's case rules (case-insensitive by default), as for any other column."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    test_df = spark.createDataFrame([[1, 10, "x"], [2, None, None]], "id int, `Amount (USD)` int, `A.B` string")

    checks = [
        DQRowRule(criticality="error", check_func=check_funcs.is_not_null, column="amount (usd)"),
        DQRowRule(criticality="error", check_func=check_funcs.is_not_null, column="a.b"),
    ]

    rows = {row["id"]: row for row in dq_engine.apply_checks(test_df, checks).collect()}

    assert rows[1]["_errors"] is None
    assert _results(rows[2], "_errors") == [
        ("a_b_is_null", "Column '`a.b`' value is null", ["a.b"], None),
        ("amount_usd_is_null", "Column 'amount (usd)' value is null", ["amount (usd)"], None),
    ]


def test_apply_checks_skips_column_name_parsed_as_expression_that_is_ambiguous_ignoring_case(ws, spark):
    """If two columns have names that differ only in case, the name is ambiguous, so the check is skipped as before."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    test_df = spark.createDataFrame([[1, None, 1]], "id int, `Amount (USD)` int, `amount (usd)` int")

    checks = [DQRowRule(criticality="error", check_func=check_funcs.is_not_null, column="amount (usd)")]

    row = dq_engine.apply_checks(test_df, checks).collect()[0]

    assert _results(row, "_errors") == [
        (
            "amount_usd_is_null",
            "Check evaluation skipped due to invalid check columns: ['`amount (usd)`']",
            ["amount (usd)"],
            True,
        )
    ]


def test_apply_checks_on_column_names_parsed_as_expressions_still_skips_unresolved_columns(ws, spark):
    """Checks are skipped as before for missing columns and for custom checks not registered for name resolution."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    test_df = spark.createDataFrame([[1, None, None, "y"]], SCHEMA)

    checks = [
        DQRowRule(name="missing", criticality="error", check_func=check_funcs.is_not_null, column="missing (col)"),
        DQRowRule(name="custom", criticality="error", check_func=custom_is_null_by_column_name, column="amount (usd)"),
    ]

    row = dq_engine.apply_checks(test_df, checks).collect()[0]

    assert _results(row, "_errors") == [
        (
            "custom",
            "Check evaluation skipped due to invalid check columns: ['`amount (usd)`']",
            ["amount (usd)"],
            True,
        ),
        (
            "missing",
            "Check evaluation skipped due to invalid check columns: ['`missing (col)`']",
            ["missing (col)"],
            True,
        ),
    ]


def test_apply_checks_with_unresolvable_column_passed_positionally_fails_as_before(ws, spark):
    """A column passed positionally is not validated up front, so an unresolvable one fails the run, as before."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    test_df = spark.createDataFrame([[1, None, None, "y"]], SCHEMA)

    checks = [DQRowRule(criticality="error", check_func=check_funcs.is_not_null, check_func_args=["missing (col)"])]

    with pytest.raises(AnalysisException):
        dq_engine.apply_checks(test_df, checks).collect()


def test_apply_checks_on_column_name_parsed_as_expression_with_invalid_arguments_is_skipped_as_before(ws, spark):
    """A check whose column is resolved by name but whose other arguments cannot be resolved (here a limit and
    reference columns that are not back-quoted) is skipped with the same message as before, and does not fail the
    run. Other checks are applied as usual."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    test_df = spark.createDataFrame(
        [[1, 10, 5, "a"], [2, None, 5, "zz"]], "id int, `amount (usd)` int, `lo (x)` int, `k (1)` string"
    )
    ref_df = spark.createDataFrame([["a"]], "`k (1)` string")

    checks = [
        DQRowRule(
            name="amount_in_range",
            criticality="error",
            check_func=check_funcs.is_in_range,
            column="amount (usd)",
            check_func_kwargs={"min_limit": "lo (x)", "max_limit": 100},
        ),
        DQDatasetRule(
            name="k_in_ref",
            criticality="error",
            check_func=check_funcs.foreign_key,
            columns=["k (1)"],
            check_func_kwargs={"ref_columns": ["k (1)"], "ref_df_name": "ref"},
        ),
        DQRowRule(
            name="amount_not_null", criticality="warn", check_func=check_funcs.is_not_null, column="amount (usd)"
        ),
    ]

    rows = {row["id"]: row for row in dq_engine.apply_checks(test_df, checks, ref_dfs={"ref": ref_df}).collect()}

    for row in rows.values():
        assert _results(row, "_errors") == [
            (
                "amount_in_range",
                "Check evaluation skipped due to invalid check columns: ['`amount (usd)`']",
                ["amount (usd)"],
                True,
            ),
            ("k_in_ref", "Check evaluation skipped due to invalid check columns: ['`k (1)`']", ["k (1)"], True),
        ]
    assert rows[1]["_warnings"] is None
    assert _results(rows[2], "_warnings") == [
        ("amount_not_null", "Column 'amount (usd)' value is null", ["amount (usd)"], None)
    ]
