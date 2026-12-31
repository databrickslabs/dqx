from collections.abc import Callable
from datetime import date, datetime, timedelta
from typing import Any
import json
import itertools
from decimal import Decimal
import pytest
import pyspark.sql.functions as F
from pyspark.errors import AnalysisException
from pyspark.testing.utils import assertDataFrameEqual
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

from databricks.labs.dqx.check_funcs import (
    is_unique,
    is_aggr_not_greater_than,
    is_aggr_not_less_than,
    is_aggr_equal,
    is_aggr_not_equal,
    has_no_outliers,
    foreign_key,
    has_fuzzy_match,
    compare_datasets,
    is_data_fresh_per_time_window,
    has_no_gaps_per_time_window,
    has_valid_schema,
    is_in_distribution,
    sql_query,
    aggr_matches_dataset,
)
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.profiling_utils import calculate_median_absolute_deviation_bounds
from databricks.labs.dqx.rule import DQDatasetRule, DQRowRule
from databricks.labs.dqx.utils import get_column_name_or_alias
from databricks.labs.dqx.errors import (
    InvalidCheckError,
    InvalidParameterError,
    MissingParameterError,
    UnsafeSqlQueryError,
)

from tests.constants import TEST_CATALOG


SCHEMA = "a: string, b: int"
EMBEDDING_SCHEMA = "a: string, embedding: array<float>"


@pytest.mark.parametrize(
    "schema, merge_columns, rows",
    [
        (
            "row_id: string, amount: int",
            ["row_id"],
            [(None, 100), ("row-1", 100), ("row-2", -1)],
        ),
        (
            "row_id: string, part_id: string, amount: int",
            ["row_id", "part_id"],
            [(None, "part-1", 100), ("row-1", None, 100), ("row-2", "part-2", -1)],
        ),
    ],
)
def test_sql_query_with_null_merge_columns(
    spark: SparkSession,
    schema: str,
    merge_columns: list[str],
    rows: list[tuple[str | int | None, ...]],
):
    """A true query condition must survive null keys in single and composite joins."""
    test_df = spark.createDataFrame(rows, schema)
    query_columns = ", ".join(merge_columns)
    condition, apply_method = sql_query(
        f"SELECT {query_columns}, amount > 0 AS condition FROM {{{{ input_view }}}}",
        merge_columns=merge_columns,
        msg="positive amount",
    )

    actual = apply_method(test_df, spark, {}).select(*merge_columns, "amount", condition.alias("violation"))
    assert actual.count() == len(rows)
    violations = {tuple(row[column] for column in merge_columns): row["violation"] for row in actual.collect()}

    expected = {}
    for row in rows:
        amount = row[-1]
        assert isinstance(amount, int)
        expected[tuple(row[:-1])] = "positive amount" if amount > 0 else None

    assert violations == expected


@pytest.mark.parametrize("merge_columns", [None, ["id"]])
@pytest.mark.parametrize("ending", [";", " -- a comment ending with a backslash \\"])
def test_sql_query_runs_queries_with_comments_ctes_and_trailing_semicolons_or_comments(
    spark: SparkSession, merge_columns, ending
):
    test_df = spark.createDataFrame([(1, 5), (2, -1)], "id: int, amount: int")
    query = (
        "-- the amounts must not be negative\n"
        "WITH t AS (SELECT id, amount FROM {{ input_view }} /* every row */)\n"
        f"SELECT id, amount < 0 AS condition FROM t WHERE id = 2{ending}"
    )
    condition, apply_method = sql_query(query, merge_columns=merge_columns, msg="negative amount")

    actual = apply_method(test_df, spark, {}).select("id", condition.alias("violation"))

    expected: dict[int, str | None] = {1: "negative amount", 2: "negative amount"}
    if merge_columns:
        expected[1] = None
    assert {row["id"]: row["violation"] for row in actual.collect()} == expected


@pytest.mark.parametrize("query", ["SHOW TABLES", "DESCRIBE TABLE {{ input_view }}"])
def test_sql_query_rejects_inspection_statements_when_run_as_a_subquery(spark: SparkSession, query: str):
    test_df = spark.createDataFrame([(1,)], "id: int")
    _, apply_method = sql_query(query)

    with pytest.raises(AnalysisException):
        apply_method(test_df, spark, {}).collect()


def test_has_no_outliers_int_numeric_types(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            [1, 10],
            [2, 12],
            [3, 14],
            [4, 13],
            [5, 11],
            [6, 20],  # outlier
            [7, 9],  # outlier
            [8, 15],
            [9, 14],
            [10, 13],
        ],
        "a: int, b: int",
    )

    condition, apply_method = has_no_outliers("b")
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [1, 10, None],
            [2, 12, None],
            [3, 14, None],
            [4, 13, None],
            [5, 11, None],
            [6, 20, "Value '20' in Column 'b' is an outlier as per MAD."],
            [7, 9, "Value '9' in Column 'b' is an outlier as per MAD."],
            [8, 15, None],
            [9, 14, None],
            [10, 13, None],
        ],
        "a: int, b: int, b_has_outliers: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df, checkRowOrder=False)


def test_has_no_outliers_float_numeric_types(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            [1, 10.0],
            [2, 12.0],
            [3, 14.0],
            [4, 13.0],
            [5, 11.0],
            [6, 20.0],  # outlier
            [7, 9.0],  # outlier
            [8, 15.0],
            [9, 14.0],
            [10, 13.0],
        ],
        "a: int, b: float",
    )

    condition, apply_method = has_no_outliers("b")
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [1, 10.0, None],
            [2, 12.0, None],
            [3, 14.0, None],
            [4, 13.0, None],
            [5, 11.0, None],
            [6, 20.0, "Value '20.0' in Column 'b' is an outlier as per MAD."],
            [7, 9.0, "Value '9.0' in Column 'b' is an outlier as per MAD."],
            [8, 15.0, None],
            [9, 14.0, None],
            [10, 13.0, None],
        ],
        "a: int, b: float, b_has_outliers: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df, checkRowOrder=False)


def test_has_no_outliers_long_numeric_types(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            [1, 10],
            [2, 12],
            [3, 14],
            [4, 13],
            [5, 11],
            [6, 20],  # outlier
            [7, 9],  # outlier
            [8, 15],
            [9, 14],
            [10, 13],
        ],
        "a: int, b: long",
    )

    condition, apply_method = has_no_outliers("b")
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [1, 10, None],
            [2, 12, None],
            [3, 14, None],
            [4, 13, None],
            [5, 11, None],
            [6, 20, "Value '20' in Column 'b' is an outlier as per MAD."],
            [7, 9, "Value '9' in Column 'b' is an outlier as per MAD."],
            [8, 15, None],
            [9, 14, None],
            [10, 13, None],
        ],
        "a: int, b: long, b_has_outliers: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df, checkRowOrder=False)


def test_has_no_outliers_decimal_numeric_types(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            [1, Decimal("10.00")],
            [2, Decimal("12.00")],
            [3, Decimal("14.00")],
            [4, Decimal("13.00")],
            [5, Decimal("11.00")],
            [6, Decimal("20.00")],  # outlier
            [7, Decimal("9.00")],  # outlier
            [8, Decimal("15.00")],
            [9, Decimal("14.00")],
            [10, Decimal("13.00")],
        ],
        "a: int, b: decimal(10,2)",
    )

    condition, apply_method = has_no_outliers("b")
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [1, Decimal("10.00"), None],
            [2, Decimal("12.00"), None],
            [3, Decimal("14.00"), None],
            [4, Decimal("13.00"), None],
            [5, Decimal("11.00"), None],
            [6, Decimal("20.00"), "Value '20.00' in Column 'b' is an outlier as per MAD."],
            [7, Decimal("9.00"), "Value '9.00' in Column 'b' is an outlier as per MAD."],
            [8, Decimal("15.00"), None],
            [9, Decimal("14.00"), None],
            [10, Decimal("13.00"), None],
        ],
        "a: int, b: decimal(10,2), b_has_outliers: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df, checkRowOrder=False)


def test_has_no_outliers_empty_dataframe(spark: SparkSession):
    test_df = spark.createDataFrame(
        [],
        "a: int, b: decimal(10,2)",
    )

    condition, apply_method = has_no_outliers("b")
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [],
        "a: int, b: decimal(10,2), b_has_outliers: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df, checkRowOrder=False)


def test_has_no_outliers_with_row_filter(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            [1, 10],
            [2, 12],
            [3, 5],  # outlier
            [3, 13],
            [3, 11],
            [3, 22],  # outlier
            [7, 9],
            [3, 15],
            [4, 16],
            [10, 25],
        ],
        "a: int, b: int",
    )

    condition, apply_method = has_no_outliers("b", row_filter="a = 3")
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [1, 10, None],
            [2, 12, None],
            [3, 5, "Value '5' in Column 'b' is an outlier as per MAD."],
            [3, 13, None],
            [3, 11, None],
            [3, 22, "Value '22' in Column 'b' is an outlier as per MAD."],  # outlier
            [7, 9, None],
            [3, 15, None],
            [4, 16, None],
            [10, 25, None],
        ],
        "a: int, b: int, b_has_outliers: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df, checkRowOrder=False)


def test_has_no_outliers_rejects_destructive_row_filter(spark: SparkSession):
    """has_no_outliers routes row_filter through safe_filter_expr, so a destructive filter is rejected
    instead of being applied as a raw string (regression test for the previous MAD bypass)."""
    test_df = spark.createDataFrame([[1, 10], [2, 12], [3, 11]], "a: int, b: int")

    _, apply_method = has_no_outliers("b", row_filter="a = 3 OR DROP TABLE users")
    with pytest.raises(UnsafeSqlQueryError):
        apply_method(test_df)


def test_has_no_outliers_with_none_median(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            [1, None],
            [2, None],
            [3, None],
            [3, None],
            [3, None],
            [3, None],
            [7, None],
            [3, None],
            [4, None],
            [10, None],
        ],
        "a: int, b: int",
    )

    condition, apply_method = has_no_outliers("b")
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [1, None, None],
            [2, None, None],
            [3, None, None],
            [3, None, None],
            [3, None, None],
            [3, None, None],
            [7, None, None],
            [3, None, None],
            [4, None, None],
            [10, None, None],
        ],
        "a: int, b: int, b_has_outliers: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df, checkRowOrder=False)


def test_has_no_outliers_in_string_columns(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["str1", 10],
            ["str2", 12],
            ["str3", 14],
            ["str4", 13],
            ["str5", 11],
            ["str6", 20],
        ],
        "a: string, b: int",
    )
    apply_method = has_no_outliers("a")[1]

    with pytest.raises(
        InvalidParameterError,
        match="Column 'a' must be of numeric type to perform outlier detection using MAD method, "
        "but got type 'string' instead.",
    ):
        apply_method(test_df)


def test_is_unique(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["str1", 1],
            ["str2", 1],
            ["str2", 2],
            ["str3", 3],
        ],
        SCHEMA,
    )

    condition, apply_method = is_unique(["a"])
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            ["str1", 1, None],
            ["str2", 2, "Value 'str2' in column 'a' is not unique, found 2 duplicates"],
            ["str3", 3, None],
            ["str2", 1, "Value 'str2' in column 'a' is not unique, found 2 duplicates"],
        ],
        SCHEMA + ", a_is_not_unique: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df, checkRowOrder=False)


def test_is_unique_row_filter_excludes_non_matching_rows(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["duplicate", 1],
            ["duplicate", 1],
            ["duplicate", 0],
            ["single", 1],
        ],
        SCHEMA,
    )

    condition, apply_method = is_unique(["a"], row_filter="b = 1")
    actual_condition_df = apply_method(test_df).select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            ["duplicate", 1, "Value 'duplicate' in column 'a' is not unique, found 2 duplicates"],
            ["duplicate", 1, "Value 'duplicate' in column 'a' is not unique, found 2 duplicates"],
            ["duplicate", 0, None],
            ["single", 1, None],
        ],
        SCHEMA + ", a_is_not_unique: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df, checkRowOrder=False)


def test_is_unique_null_distinct(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["str1", 1],
            ["str1", 1],
            [None, 1],
            [None, 1],
        ],
        SCHEMA,
    )

    condition, apply_method = is_unique(["a", "b"], nulls_distinct=True)
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [None, 1, None],
            [None, 1, None],
            ["str1", 1, "Value '{str1, 1}' in column 'struct(a, b)' is not unique, found 2 duplicates"],
            ["str1", 1, "Value '{str1, 1}' in column 'struct(a, b)' is not unique, found 2 duplicates"],
        ],
        SCHEMA + ", struct_a_b_is_not_unique: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_is_unique_nulls_not_distinct(spark: SparkSession):
    test_df = spark.createDataFrame([["", None], ["", None], [None, 1], [None, 1], [None, None]], SCHEMA)

    condition, apply_method = is_unique(["a", "b"], nulls_distinct=False)
    actual_apply_df = apply_method(test_df)
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [None, None, None],
            [None, 1, "Value '{null, 1}' in column 'struct(a, b)' is not unique, found 2 duplicates"],
            [None, 1, "Value '{null, 1}' in column 'struct(a, b)' is not unique, found 2 duplicates"],
            ["", None, "Value '{, null}' in column 'struct(a, b)' is not unique, found 2 duplicates"],
            ["", None, "Value '{, null}' in column 'struct(a, b)' is not unique, found 2 duplicates"],
        ],
        SCHEMA + ", struct_a_b_is_not_unique: string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_foreign_key(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["key1", 1],
            ["key2", 2],
            ["key3", 3],
            ["key4", 3],
            [None, 4],
        ],
        SCHEMA,
    )

    ref_df = spark.createDataFrame(
        [
            ["key1"],
            ["key3"],
        ],
        "ref_col: string",
    )

    ref_dfs = {"ref_df": ref_df}
    checks = [
        foreign_key(["a"], ["ref_col"], "ref_df"),
        foreign_key([F.col("a")], [F.col("ref_col")], "ref_df", row_filter="b = 3"),
    ]

    actual_df = _apply_checks(test_df, checks, ref_dfs, spark)

    expected_condition_df = spark.createDataFrame(
        [
            ["key1", 1, None, None],
            ["key2", 2, "Value 'key2' in column 'a' not found in reference column 'ref_col'", None],
            ["key3", 3, None, None],
            [
                "key4",
                3,
                "Value 'key4' in column 'a' not found in reference column 'ref_col'",
                "Value 'key4' in column 'a' not found in reference column 'ref_col'",
            ],
            [None, 4, None, None],
        ],
        SCHEMA + ", a_not_exists_in_ref_ref_col: string, a_not_exists_in_ref_ref_col: string",
    )
    assertDataFrameEqual(actual_df, expected_condition_df)


def test_foreign_key_negate(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["key1", 1],
            ["key2", 2],
            ["key3", 3],
            ["key4", 3],
            [None, 4],
        ],
        SCHEMA,
    )

    ref_df = spark.createDataFrame(
        [
            ["key1"],
            ["key4"],
        ],
        "ref_col: string",
    )

    ref_dfs = {"ref_df": ref_df}
    checks = [
        foreign_key(["a"], ["ref_col"], "ref_df", negate=True),
        foreign_key([F.col("a")], [F.col("ref_col")], "ref_df", row_filter="b = 3", negate=True),
    ]

    actual_df = _apply_checks(test_df, checks, ref_dfs, spark)

    expected_condition_df = spark.createDataFrame(
        [
            ["key1", 1, "Value 'key1' in column 'a' found in reference column 'ref_col'", None],
            ["key2", 2, None, None],
            ["key3", 3, None, None],
            [
                "key4",
                3,
                "Value 'key4' in column 'a' found in reference column 'ref_col'",
                "Value 'key4' in column 'a' found in reference column 'ref_col'",
            ],
            [None, 4, None, None],
        ],
        SCHEMA + ", a_exists_in_ref_ref_col: string, a_exists_in_ref_ref_col: string",
    )
    assertDataFrameEqual(actual_df, expected_condition_df)


def test_has_fuzzy_match_levenshtein_distance(spark: SparkSession):
    ref_df = spark.createDataFrame([["apple"], ["banana"]], "ref_col: string")
    checks = [
        has_fuzzy_match(["a"], ["ref_col"], {"max_distance": 1}, "ref_df"),
        has_fuzzy_match(
            [F.col("a")],
            [F.col("ref_col")],
            {"max_distance": 1, "case_sensitive": False},
            "ref_df",
            row_filter="b = 3",
        ),
    ]

    actual_df = _apply_checks(_fuzzy_test_df(spark), checks, {"ref_df": ref_df}, spark)

    def no_match(value: str) -> str:
        return f"Value '{value}' in column 'a' has no similar value in reference column 'ref_col' (levenshtein)"

    expected_df = spark.createDataFrame(
        [
            ["apple", 1, None, None],
            ["aple", 2, None, None],
            ["APPLE", 3, no_match("APPLE"), None],
            ["banana", 4, None, None],
            ["cherry", 3, no_match("cherry"), no_match("cherry")],
            [None, 5, None, None],
        ],
        SCHEMA + ", a_has_no_fuzzy_match_in_ref_ref_col: string, a_has_no_fuzzy_match_in_ref_ref_col: string",
    )
    assertDataFrameEqual(actual_df, expected_df)


def test_has_fuzzy_match_negated_similarity(spark: SparkSession):
    ref_df = spark.createDataFrame([["apple"], ["banana"]], "ref_col: string")
    checks = [has_fuzzy_match(["a"], ["ref_col"], {"min_similarity": 0.8}, "ref_df", negate=True)]

    actual_df = _apply_checks(_fuzzy_test_df(spark), checks, {"ref_df": ref_df}, spark)

    def match(value: str, distance: float) -> str:
        return (
            f"Value '{value}' in column 'a' has a similar value in reference column 'ref_col' "
            f"(levenshtein, distance {distance})"
        )

    expected_df = spark.createDataFrame(
        [
            ["apple", 1, match("apple", 0.0)],
            ["aple", 2, match("aple", 1.0)],
            ["APPLE", 3, None],
            ["banana", 4, match("banana", 0.0)],
            ["cherry", 3, None],
            [None, 5, None],
        ],
        SCHEMA + ", a_has_fuzzy_match_in_ref_ref_col: string",
    )
    assertDataFrameEqual(actual_df, expected_df)


def test_has_fuzzy_match_keeps_each_row_once(spark: SparkSession):
    test_df = spark.createDataFrame([["aple", 1], ["aple", 1], ["apply", 2]], SCHEMA)
    ref_df = spark.createDataFrame([["apple"], ["apple"], ["apples"], ["ample"]], "ref_col: string")
    condition, apply = has_fuzzy_match(
        ["a"], ["ref_col"], {"max_distance": 2, "trim_strings": True}, "ref_df", broadcast_ref=True
    )

    rows = apply(test_df, spark, {"ref_df": ref_df}).select("a", condition.alias("violation")).collect()

    assert len(rows) == 3
    assert all(row["violation"] is None for row in rows)


def test_has_fuzzy_match_composite_key(spark: SparkSession):
    ref_df = spark.createDataFrame([["apple", 1], ["banana", 4]], "ref_a: string, ref_b: int")
    condition, apply = has_fuzzy_match(["a", "b"], ["ref_a", "ref_b"], {"max_distance": 1}, "ref_df")

    rows = apply(_fuzzy_test_df(spark), spark, {"ref_df": ref_df}).select("a", condition.alias("violation")).collect()
    flagged = {row["a"] for row in rows if row["violation"] is not None}

    assert len(rows) == 6
    assert flagged == {"aple", "APPLE", "cherry"}


def test_has_fuzzy_match_composite_key_skips_nulls(spark: SparkSession):
    test_df = spark.createDataFrame([["apple", None], [None, 1], ["aple", 1], ["cherry", 1]], SCHEMA)
    ref_df = spark.createDataFrame([["apple", 1], [None, None]], "ref_a: string, ref_b: int")
    condition, apply = has_fuzzy_match(["a", "b"], ["ref_a", "ref_b"], {"max_distance": 1}, "ref_df")

    rows = apply(test_df, spark, {"ref_df": ref_df}).select("a", "b", condition.alias("violation")).collect()
    flagged = {(row["a"], row["b"]) for row in rows if row["violation"] is not None}

    assert len(rows) == 4
    assert flagged == {("cherry", 1)}


def _dbr_version(spark: SparkSession) -> tuple[int, int] | None:
    version = (spark.sql("select current_version().dbr_version as v").collect()[0]["v"] or "").removeprefix("dlt:")
    parts = version.split(".")
    if not parts[0].isdigit():
        return None
    minor = parts[1] if len(parts) > 1 and parts[1].isdigit() else "99"
    return int(parts[0]), int(minor)


def test_vector_matching_runtime_is_supported_on_serverless(ws, spark: SparkSession, skip_if_classic_compute):
    test_df = spark.createDataFrame([["near", [1.0, 0.0]], ["far", [6.0, 8.0]]], EMBEDDING_SCHEMA)
    ref_df = spark.createDataFrame([[[0.0, 0.0]]], "ref_embedding: array<float>")
    rule = DQDatasetRule(
        criticality="error",
        check_func=has_fuzzy_match,
        columns=["embedding"],
        check_func_kwargs={
            "ref_columns": ["ref_embedding"],
            "ref_df_name": "ref_df",
            "fuzzy_matching_options": {"method": "vector_l2", "max_distance": 1},
        },
    )

    rows = DQEngine(ws).apply_checks(test_df, [rule], ref_dfs={"ref_df": ref_df}).select("a", "_errors").collect()

    assert {row["a"] for row in rows if row["_errors"]} == {"far"}


def test_has_fuzzy_match_vector_l2(spark: SparkSession, skip_if_classic_compute):
    test_df = spark.createDataFrame(
        [["exact", [0.0, 0.0]], ["boundary", [3.0, 0.0]], ["far", [6.0, 0.0]], ["missing", None]],
        EMBEDDING_SCHEMA,
    )
    ref_df = spark.createDataFrame([[[0.0, 0.0]], [[3.0, 4.0]]], "ref_embedding: array<float>")
    condition, apply = has_fuzzy_match(
        ["embedding"], ["ref_embedding"], {"method": "vector_l2", "max_distance": 3}, "ref_df"
    )

    rows = apply(test_df, spark, {"ref_df": ref_df}).select("a", condition.alias("violation")).collect()

    assert len(rows) == 4
    assert {row["a"] for row in rows if row["violation"] is not None} == {"far"}


def test_has_fuzzy_match_vector_cosine(spark: SparkSession, skip_if_classic_compute):
    test_df = spark.createDataFrame(
        [["same", [1.0, 0.0]], ["boundary", [2.0, 0.0]], ["diagonal", [1.0, 1.0]], ["zero", [0.0, 0.0]]],
        EMBEDDING_SCHEMA,
    )
    ref_df = spark.createDataFrame([[[1.0, 0.0]]], "ref_embedding: array<float>")
    checks = [
        has_fuzzy_match(["embedding"], ["ref_embedding"], {"method": "vector_cosine", "min_similarity": 1.0}, "ref_df"),
        has_fuzzy_match(
            ["embedding"],
            ["ref_embedding"],
            {"method": "vector_cosine", "max_distance": 0.5},
            "ref_df",
            negate=True,
        ),
    ]

    actual = test_df
    for _, apply in checks:
        actual = apply(actual, spark, {"ref_df": ref_df})
    rows = actual.select("a", *[condition for condition, _ in checks]).collect()
    not_similar = {row["a"] for row in rows if row["embedding_has_no_fuzzy_match_in_ref_ref_embedding"] is not None}
    similar = {row["a"] for row in rows if row["embedding_has_fuzzy_match_in_ref_ref_embedding"] is not None}

    assert len(rows) == 4
    assert not_similar == {"diagonal", "zero"}
    assert similar == {"same", "boundary", "diagonal"}


def test_compare_datasets_with_vector_l2_row_matching_breaks_ties(spark: SparkSession, skip_if_classic_compute):
    df = spark.createDataFrame(
        [([0.0, 0.0], "origin"), ([1.5, 2.0], "tie"), ([6.0, 0.0], "far")], "embedding array<float>, value string"
    )
    ref_df = spark.createDataFrame(
        [([3.0, 4.0], "corner"), ([0.0, 0.0], "zero"), ([0.0, 0.0], "origin")], "embedding array<float>, value string"
    )
    condition, apply = compare_datasets(
        columns=["embedding"],
        ref_columns=["embedding"],
        ref_df_name="ref_df",
        fuzzy_matching_options={"method": "vector_l2", "max_distance": 3},
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("value", condition.alias("violation")).collect()
    actual = {row["value"]: row["violation"] for row in rows}

    assert len(rows) == 3
    assert actual["origin"] is None
    assert json.loads(actual["tie"]) == {
        "row_missing": False,
        "row_extra": False,
        "changed": {"value": {"df": "tie", "ref": "origin"}},
    }
    assert json.loads(actual["far"]) == {"row_missing": False, "row_extra": True, "changed": {"value": {"df": "far"}}}


def test_compare_datasets_with_vector_cosine_row_matching_breaks_ties(spark: SparkSession, skip_if_classic_compute):
    df = spark.createDataFrame([([1.0, 1.0], "diagonal")], "embedding array<float>, value string")
    ref_df = spark.createDataFrame(
        [([1.0, 0.0], "east"), ([0.0, 1.0], "north")], "embedding array<float>, value string"
    )
    condition, apply = compare_datasets(
        columns=["embedding"],
        ref_columns=["embedding"],
        ref_df_name="ref_df",
        fuzzy_matching_options={"method": "vector_cosine", "min_similarity": 0.7},
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select(condition.alias("violation")).collect()

    assert [json.loads(row["violation"]) for row in rows] == [
        {"row_missing": False, "row_extra": False, "changed": {"value": {"df": "diagonal", "ref": "north"}}}
    ]


def test_has_fuzzy_match_vector_fails_on_unsupported_runtime(ws, spark: SparkSession):
    version = _dbr_version(spark)
    if version is None or version >= (18, 1):
        pytest.skip("Requires a known Databricks Runtime below 18.1")
    test_df = spark.createDataFrame([["a", [1.0, 0.0]]], EMBEDDING_SCHEMA)
    rule = DQDatasetRule(
        check_func=has_fuzzy_match,
        columns=["embedding"],
        check_func_kwargs={
            "ref_columns": ["embedding"],
            "ref_df_name": "ref_df",
            "fuzzy_matching_options": {"method": "vector_l2", "max_distance": 0.5},
        },
    )

    with pytest.raises(InvalidCheckError, match=r"require Databricks Runtime >= 18\.1"):
        DQEngine(ws).apply_checks(test_df, [rule], ref_dfs={"ref_df": test_df})


def test_is_aggr_not_greater_than(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["a", 1],
            ["b", 3],
            ["c", None],
        ],
        SCHEMA,
    )

    checks = [
        is_aggr_not_greater_than("a", limit=1, aggr_type="count"),
        is_aggr_not_greater_than(F.col("a"), limit=0, aggr_type="count", row_filter="b is not null"),
        is_aggr_not_greater_than("a", limit=F.lit(0), aggr_type="count", row_filter="b is not null", group_by=["a"]),
        is_aggr_not_greater_than(F.col("b"), limit=F.lit(0), aggr_type="count", group_by=[F.col("b")]),
        is_aggr_not_greater_than("b", limit=0.0, aggr_type="avg"),
        is_aggr_not_greater_than("b", limit=Decimal("0.0"), aggr_type="sum"),
        is_aggr_not_greater_than("b", limit=0.0, aggr_type="min"),
        is_aggr_not_greater_than("b", limit=Decimal("0.0"), aggr_type="max"),
        is_aggr_not_greater_than("b", limit="2.0", aggr_type="avg"),
    ]

    actual = _apply_checks(test_df, checks)

    expected_schema = (
        f"{SCHEMA}, a_count_greater_than_limit STRING, "
        "a_count_greater_than_limit STRING, "
        "a_count_group_by_a_greater_than_limit STRING,"
        "b_count_group_by_b_greater_than_limit STRING, "
        "b_avg_greater_than_limit STRING, "
        "b_sum_greater_than_limit STRING, "
        "b_min_greater_than_limit STRING, "
        "b_max_greater_than_limit STRING, "
        "b_avg_greater_than_limit STRING"
    )

    expected = spark.createDataFrame(
        [
            [
                "c",
                None,
                "Count value 3 in column 'a' is greater than limit: 1",
                # displayed since filtering is done after, filter only applied for calculation inside the check
                "Count value 2 in column 'a' is greater than limit: 0",
                None,
                None,
                "Average value 2.0 in column 'b' is greater than limit: 0.0",
                "Sum value 4 in column 'b' is greater than limit: 0.0",
                "Min value 1 in column 'b' is greater than limit: 0.0",
                "Max value 3 in column 'b' is greater than limit: 0.0",
                None,
            ],
            [
                "a",
                1,
                "Count value 3 in column 'a' is greater than limit: 1",
                "Count value 2 in column 'a' is greater than limit: 0",
                "Count value 1 in column 'a' per group of columns 'a' is greater than limit: 0",
                "Count value 1 in column 'b' per group of columns 'b' is greater than limit: 0",
                "Average value 2.0 in column 'b' is greater than limit: 0.0",
                "Sum value 4 in column 'b' is greater than limit: 0.0",
                "Min value 1 in column 'b' is greater than limit: 0.0",
                "Max value 3 in column 'b' is greater than limit: 0.0",
                None,
            ],
            [
                "b",
                3,
                "Count value 3 in column 'a' is greater than limit: 1",
                "Count value 2 in column 'a' is greater than limit: 0",
                "Count value 1 in column 'a' per group of columns 'a' is greater than limit: 0",
                "Count value 1 in column 'b' per group of columns 'b' is greater than limit: 0",
                "Average value 2.0 in column 'b' is greater than limit: 0.0",
                "Sum value 4 in column 'b' is greater than limit: 0.0",
                "Min value 1 in column 'b' is greater than limit: 0.0",
                "Max value 3 in column 'b' is greater than limit: 0.0",
                None,
            ],
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected)


def test_is_aggr_not_less_than(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["a", 1],
            ["b", 3],
            ["c", None],
        ],
        SCHEMA,
    )

    checks = [
        is_aggr_not_less_than("a", limit=4, aggr_type="count"),
        is_aggr_not_less_than(F.col("a"), limit=3, aggr_type="count", row_filter="b is not null"),
        is_aggr_not_less_than(
            "a", limit=F.lit(2), aggr_type="count", row_filter="b is not null", group_by=[F.col("a")]
        ),
        is_aggr_not_less_than(F.col("b"), limit=F.lit(2), aggr_type="count", group_by=["b"]),
        is_aggr_not_less_than("b", limit=3.0, aggr_type="avg"),
        is_aggr_not_less_than("b", limit=Decimal("5.0"), aggr_type="sum"),
        is_aggr_not_less_than("b", limit=2.0, aggr_type="min"),
        is_aggr_not_less_than("b", limit=Decimal("4.0"), aggr_type="max"),
        is_aggr_not_less_than("b", limit="1.0", aggr_type="avg"),
    ]
    actual = _apply_checks(test_df, checks)

    expected_schema = (
        f"{SCHEMA}, a_count_less_than_limit STRING, "
        "a_count_less_than_limit STRING, "
        "a_count_group_by_a_less_than_limit STRING,"
        "b_count_group_by_b_less_than_limit STRING, "
        "b_avg_less_than_limit STRING, "
        "b_sum_less_than_limit STRING, "
        "b_min_less_than_limit STRING, "
        "b_max_less_than_limit STRING, "
        "b_avg_less_than_limit STRING"
    )

    expected = spark.createDataFrame(
        [
            [
                "c",
                None,
                "Count value 3 in column 'a' is less than limit: 4",
                "Count value 2 in column 'a' is less than limit: 3",
                "Count value 0 in column 'a' per group of columns 'a' is less than limit: 2",
                "Count value 0 in column 'b' per group of columns 'b' is less than limit: 2",
                "Average value 2.0 in column 'b' is less than limit: 3.0",
                "Sum value 4 in column 'b' is less than limit: 5.0",
                "Min value 1 in column 'b' is less than limit: 2.0",
                "Max value 3 in column 'b' is less than limit: 4.0",
                None,
            ],
            [
                "a",
                1,
                "Count value 3 in column 'a' is less than limit: 4",
                "Count value 2 in column 'a' is less than limit: 3",
                "Count value 1 in column 'a' per group of columns 'a' is less than limit: 2",
                "Count value 1 in column 'b' per group of columns 'b' is less than limit: 2",
                "Average value 2.0 in column 'b' is less than limit: 3.0",
                "Sum value 4 in column 'b' is less than limit: 5.0",
                "Min value 1 in column 'b' is less than limit: 2.0",
                "Max value 3 in column 'b' is less than limit: 4.0",
                None,
            ],
            [
                "b",
                3,
                "Count value 3 in column 'a' is less than limit: 4",
                "Count value 2 in column 'a' is less than limit: 3",
                "Count value 1 in column 'a' per group of columns 'a' is less than limit: 2",
                "Count value 1 in column 'b' per group of columns 'b' is less than limit: 2",
                "Average value 2.0 in column 'b' is less than limit: 3.0",
                "Sum value 4 in column 'b' is less than limit: 5.0",
                "Min value 1 in column 'b' is less than limit: 2.0",
                "Max value 3 in column 'b' is less than limit: 4.0",
                None,
            ],
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected)


def _apply_checks(
    test_df: DataFrame,
    checks: list[tuple[Column, Callable]],
    ref_dfs: dict[str, DataFrame] | None = None,
    spark: SparkSession | None = None,
) -> DataFrame:
    df_checked = test_df

    kwargs: dict[str, Any] = {}
    if spark:
        kwargs["spark"] = spark
    if ref_dfs:
        kwargs["ref_dfs"] = ref_dfs

    for _, apply_closure in checks:
        df_checked = apply_closure(df_checked, **kwargs)

    # Now simply select the conditions directly without adding withColumn
    condition_columns = [condition for (condition, _) in checks]
    actual = df_checked.select("a", "b", *condition_columns)
    return actual


def test_is_aggr_equal(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["a", 1],
            ["b", 3],
            ["c", None],
        ],
        SCHEMA,
    )

    checks = [
        is_aggr_equal("a", limit=3, aggr_type="count"),
        is_aggr_equal(F.col("a"), limit=1, aggr_type="count", row_filter="b is not null"),
        is_aggr_equal("a", limit=F.lit(1), aggr_type="count", row_filter="b is not null", group_by=["a"]),
        is_aggr_equal(F.col("b"), limit=F.lit(2), aggr_type="count", group_by=[F.col("b")]),
        is_aggr_equal("b", limit=2.0, aggr_type="avg"),
        is_aggr_equal("b", limit=Decimal("10.0"), aggr_type="sum"),
        is_aggr_equal("b", limit=1.0, aggr_type="min"),
        is_aggr_equal("b", limit=Decimal("5.0"), aggr_type="max"),
        is_aggr_equal("b", limit="2.0", aggr_type="avg"),
    ]

    actual = _apply_checks(test_df, checks)

    expected_schema = (
        f"{SCHEMA}, a_count_not_equal_to_limit STRING, "
        "a_count_not_equal_to_limit STRING, "
        "a_count_group_by_a_not_equal_to_limit STRING,"
        "b_count_group_by_b_not_equal_to_limit STRING, "
        "b_avg_not_equal_to_limit STRING, "
        "b_sum_not_equal_to_limit STRING, "
        "b_min_not_equal_to_limit STRING, "
        "b_max_not_equal_to_limit STRING, "
        "b_avg_not_equal_to_limit STRING"
    )

    expected = spark.createDataFrame(
        [
            [
                "c",
                None,
                None,
                "Count value 2 in column 'a' is not equal to limit: 1",
                "Count value 0 in column 'a' per group of columns 'a' is not equal to limit: 1",
                "Count value 0 in column 'b' per group of columns 'b' is not equal to limit: 2",
                None,
                "Sum value 4 in column 'b' is not equal to limit: 10.0",
                None,
                "Max value 3 in column 'b' is not equal to limit: 5.0",
                None,
            ],
            [
                "a",
                1,
                None,
                "Count value 2 in column 'a' is not equal to limit: 1",
                None,
                "Count value 1 in column 'b' per group of columns 'b' is not equal to limit: 2",
                None,
                "Sum value 4 in column 'b' is not equal to limit: 10.0",
                None,
                "Max value 3 in column 'b' is not equal to limit: 5.0",
                None,
            ],
            [
                "b",
                3,
                None,
                "Count value 2 in column 'a' is not equal to limit: 1",
                None,
                "Count value 1 in column 'b' per group of columns 'b' is not equal to limit: 2",
                None,
                "Sum value 4 in column 'b' is not equal to limit: 10.0",
                None,
                "Max value 3 in column 'b' is not equal to limit: 5.0",
                None,
            ],
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected)


def test_is_aggr_equal_with_tolerance(spark: SparkSession):
    """Test is_aggr_equal with absolute and relative tolerance parameters, including edge cases with null values and float types."""
    # Test with null values in column
    test_df_with_nulls = spark.createDataFrame(
        [
            ["a", 100],
            ["b", 100],
            ["c", None],  # null value - should be ignored in aggregations
            ["d", 1],
        ],
        SCHEMA,
    )

    # Test with float values
    test_df_with_floats = spark.createDataFrame(
        [
            ["x", 10.5],
            ["y", 20.7],
            ["z", 15.3],
        ],
        "a: string, b: double",
    )

    # Tests with null values - avg ignores nulls: (100+100+1)/3 = 67.0, sum = 201
    checks_with_nulls = [
        # Test 1: Absolute tolerance - avg(b) = 67.0, limit = 67.05, abs_tol = 0.1 -> PASS (diff = 0.05 <= 0.1)
        is_aggr_equal("b", limit=67.05, aggr_type="avg", abs_tolerance=0.1),
        # Test 2: Absolute tolerance - sum(b) = 201, limit = 201.5, abs_tol = 0.1 -> FAIL (diff = 0.5 > 0.1)
        is_aggr_equal("b", limit=201.5, aggr_type="sum", abs_tolerance=0.1),
        # Test 3: Relative tolerance - avg(b) = 67.0, limit = 68, rel_tol = 0.02 (2%) -> PASS (diff = 1, rel_tol = 1.36, 1 <= 1.36)
        is_aggr_equal("b", limit=68, aggr_type="avg", rel_tolerance=0.02),
        # Test 4: Relative tolerance - max(b) = 100, limit = 105, rel_tol = 0.01 (1%) -> FAIL (diff = 5, rel_tol = 1.05, 5 > 1.05)
        is_aggr_equal("b", limit=105, aggr_type="max", rel_tolerance=0.01),
        # Test 5: Both tolerances (OR logic) - min(b) = 1, limit = 1.4, abs_tol = 0.5, rel_tol = 0.01 -> PASS via abs (diff = 0.4 <= 0.5)
        is_aggr_equal("b", limit=1.4, aggr_type="min", abs_tolerance=0.5, rel_tolerance=0.01),
        # Test 6: Both tolerances (OR logic) - count(a) = 4, limit = 5, abs_tol = 0.5, rel_tol = 0.3 -> PASS via rel (diff = 1, rel_tol = 1.5, 1 <= 1.5)
        is_aggr_equal("a", limit=5, aggr_type="count", abs_tolerance=0.5, rel_tolerance=0.3),
        # Test 7: Both tolerances fail - sum(b) = 201, limit = 210, abs_tol = 0.5, rel_tol = 0.01 -> FAIL both (diff = 9 > 0.5 AND 9 > 2.1)
        is_aggr_equal("b", limit=210, aggr_type="sum", abs_tolerance=0.5, rel_tolerance=0.01),
        # Test 8: Exact match with zero tolerance - count(a) = 4, limit = 4, abs_tol = 0.0 -> PASS
        is_aggr_equal("a", limit=4, aggr_type="count", abs_tolerance=0.0),
    ]

    # Tests with float values - avg = 15.5, sum = 46.5
    checks_with_floats = [
        # Test 9: Float avg with absolute tolerance - avg(b) = 15.5, limit = 15.6, abs_tol = 0.15 -> PASS (diff = 0.1 <= 0.15)
        is_aggr_equal("b", limit=15.6, aggr_type="avg", abs_tolerance=0.15),
        # Test 10: Float sum with relative tolerance - sum(b) = 46.5, limit = 46.6, rel_tol = 0.01 -> PASS (diff = 0.1, rel_tol = 0.466, 0.1 <= 0.466)
        is_aggr_equal("b", limit=46.6, aggr_type="sum", rel_tolerance=0.01),
        # Test 11: Float max with both tolerances - max(b) = 20.7, limit = 21.0, abs_tol = 0.2, rel_tol = 0.01 -> FAIL both (diff = 0.3 > 0.2 AND 0.3 > 0.21)
        is_aggr_equal("b", limit=21.0, aggr_type="max", abs_tolerance=0.2, rel_tolerance=0.01),
        # Test 12: Float min with absolute tolerance - min(b) = 10.5, limit = 10.45, abs_tol = 0.1 -> PASS (diff = 0.05 <= 0.1)
        is_aggr_equal("b", limit=10.45, aggr_type="min", abs_tolerance=0.1),
    ]

    # Test with nulls
    actual_nulls = _apply_checks(test_df_with_nulls, checks_with_nulls)

    expected_schema_nulls = (
        f"{SCHEMA}, "
        "b_avg_not_equal_to_limit STRING, "
        "b_sum_not_equal_to_limit STRING, "
        "b_avg_not_equal_to_limit STRING, "
        "b_max_not_equal_to_limit STRING, "
        "b_min_not_equal_to_limit STRING, "
        "a_count_not_equal_to_limit STRING, "
        "b_sum_not_equal_to_limit STRING, "
        "a_count_not_equal_to_limit STRING"
    )

    expected_nulls = spark.createDataFrame(
        [
            [
                "a",
                100,
                None,  # Test 1: avg passes with abs tolerance
                "Sum value 201 in column 'b' is not equal to limit: 201.5",  # Test 2: sum fails abs tolerance
                None,  # Test 3: avg passes with rel tolerance
                "Max value 100 in column 'b' is not equal to limit: 105",  # Test 4: max fails rel tolerance
                None,  # Test 5: min passes via abs tolerance (OR logic)
                None,  # Test 6: count passes via rel tolerance (OR logic)
                "Sum value 201 in column 'b' is not equal to limit: 210",  # Test 7: sum fails both tolerances
                None,  # Test 8: exact match passes
            ],
            [
                "b",
                100,
                None,
                "Sum value 201 in column 'b' is not equal to limit: 201.5",
                None,
                "Max value 100 in column 'b' is not equal to limit: 105",
                None,
                None,
                "Sum value 201 in column 'b' is not equal to limit: 210",
                None,
            ],
            [
                "c",
                None,
                None,
                "Sum value 201 in column 'b' is not equal to limit: 201.5",
                None,
                "Max value 100 in column 'b' is not equal to limit: 105",
                None,
                None,
                "Sum value 201 in column 'b' is not equal to limit: 210",
                None,
            ],
            [
                "d",
                1,
                None,
                "Sum value 201 in column 'b' is not equal to limit: 201.5",
                None,
                "Max value 100 in column 'b' is not equal to limit: 105",
                None,
                None,
                "Sum value 201 in column 'b' is not equal to limit: 210",
                None,
            ],
        ],
        expected_schema_nulls,
    )

    assertDataFrameEqual(actual_nulls, expected_nulls)

    # Test with floats
    actual_floats = _apply_checks(test_df_with_floats, checks_with_floats)

    expected_schema_floats = (
        "a: string, b: double, "
        "b_avg_not_equal_to_limit STRING, "
        "b_sum_not_equal_to_limit STRING, "
        "b_max_not_equal_to_limit STRING, "
        "b_min_not_equal_to_limit STRING"
    )

    expected_floats = spark.createDataFrame(
        [
            [
                "x",
                10.5,
                None,  # Test 9: avg passes with abs tolerance
                None,  # Test 10: sum passes with rel tolerance
                "Max value 20.7 in column 'b' is not equal to limit: 21.0",  # Test 11: max fails both tolerances
                None,  # Test 12: min passes with abs tolerance
            ],
            [
                "y",
                20.7,
                None,
                None,
                "Max value 20.7 in column 'b' is not equal to limit: 21.0",
                None,
            ],
            [
                "z",
                15.3,
                None,
                None,
                "Max value 20.7 in column 'b' is not equal to limit: 21.0",
                None,
            ],
        ],
        expected_schema_floats,
    )

    assertDataFrameEqual(actual_floats, expected_floats)


def test_is_aggr_not_equal(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["a", 1],
            ["b", 3],
            ["c", None],
        ],
        SCHEMA,
    )

    checks = [
        is_aggr_not_equal("a", limit=3, aggr_type="count"),
        is_aggr_not_equal(F.col("a"), limit=1, aggr_type="count", row_filter="b is not null"),
        is_aggr_not_equal("a", limit=F.lit(1), aggr_type="count", row_filter="b is not null", group_by=["a"]),
        is_aggr_not_equal(F.col("b"), limit=F.lit(2), aggr_type="count", group_by=[F.col("b")]),
        is_aggr_not_equal("b", limit=2.0, aggr_type="avg"),
        is_aggr_not_equal("b", limit=Decimal("10.0"), aggr_type="sum"),
        is_aggr_not_equal("b", limit=1.0, aggr_type="min"),
        is_aggr_not_equal("b", limit=Decimal("5.0"), aggr_type="max"),
        is_aggr_not_equal("b", limit="2.0", aggr_type="avg"),
    ]

    actual = _apply_checks(test_df, checks)

    expected_schema = (
        f"{SCHEMA}, a_count_equal_to_limit STRING, "
        "a_count_equal_to_limit STRING, "
        "a_count_group_by_a_equal_to_limit STRING,"
        "b_count_group_by_b_equal_to_limit STRING, "
        "b_avg_equal_to_limit STRING, "
        "b_sum_equal_to_limit STRING, "
        "b_min_equal_to_limit STRING, "
        "b_max_equal_to_limit STRING, "
        "b_avg_equal_to_limit STRING"
    )

    expected = spark.createDataFrame(
        [
            [
                "c",
                None,
                "Count value 3 in column 'a' is equal to limit: 3",
                None,
                None,
                None,
                "Average value 2.0 in column 'b' is equal to limit: 2.0",
                None,
                "Min value 1 in column 'b' is equal to limit: 1.0",
                None,
                "Average value 2.0 in column 'b' is equal to limit: 2.0",
            ],
            [
                "a",
                1,
                "Count value 3 in column 'a' is equal to limit: 3",
                None,
                "Count value 1 in column 'a' per group of columns 'a' is equal to limit: 1",
                None,
                "Average value 2.0 in column 'b' is equal to limit: 2.0",
                None,
                "Min value 1 in column 'b' is equal to limit: 1.0",
                None,
                "Average value 2.0 in column 'b' is equal to limit: 2.0",
            ],
            [
                "b",
                3,
                "Count value 3 in column 'a' is equal to limit: 3",
                None,
                "Count value 1 in column 'a' per group of columns 'a' is equal to limit: 1",
                None,
                "Average value 2.0 in column 'b' is equal to limit: 2.0",
                None,
                "Min value 1 in column 'b' is equal to limit: 1.0",
                None,
                "Average value 2.0 in column 'b' is equal to limit: 2.0",
            ],
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected)


def test_is_aggr_not_equal_with_tolerance(spark: SparkSession):
    """Test is_aggr_not_equal with absolute and relative tolerance parameters, including edge cases with null values and float types."""
    # Test with null values in column
    test_df_with_nulls = spark.createDataFrame(
        [
            ["a", 100],
            ["b", 100],
            ["c", None],  # null value - should be ignored in aggregations
            ["d", 1],
        ],
        SCHEMA,
    )

    # Test with float values
    test_df_with_floats = spark.createDataFrame(
        [
            ["x", 10.5],
            ["y", 20.7],
            ["z", 15.3],
        ],
        "a: string, b: double",
    )

    # Tests with null values - avg ignores nulls: (100+100+1)/3 = 67.0, sum = 201
    checks_with_nulls = [
        # Test 1: Absolute tolerance - avg(b) = 67.0, limit = 67.05, abs_tol = 0.1 -> FAIL (diff = 0.05 <= 0.1, values are equal within tolerance)
        is_aggr_not_equal("b", limit=67.05, aggr_type="avg", abs_tolerance=0.1),
        # Test 2: Absolute tolerance - sum(b) = 201, limit = 201.5, abs_tol = 0.1 -> PASS (diff = 0.5 > 0.1, values are not equal)
        is_aggr_not_equal("b", limit=201.5, aggr_type="sum", abs_tolerance=0.1),
        # Test 3: Relative tolerance - avg(b) = 67.0, limit = 68, rel_tol = 0.02 (2%) -> FAIL (diff = 1, rel_tol = 1.36, 1 <= 1.36, values are equal within tolerance)
        is_aggr_not_equal("b", limit=68, aggr_type="avg", rel_tolerance=0.02),
        # Test 4: Relative tolerance - max(b) = 100, limit = 105, rel_tol = 0.01 (1%) -> PASS (diff = 5, rel_tol = 1.05, 5 > 1.05, values are not equal)
        is_aggr_not_equal("b", limit=105, aggr_type="max", rel_tolerance=0.01),
        # Test 5: Both tolerances (OR logic) - min(b) = 1, limit = 1.4, abs_tol = 0.5, rel_tol = 0.01 -> FAIL via abs (diff = 0.4 <= 0.5, values are equal within tolerance)
        is_aggr_not_equal("b", limit=1.4, aggr_type="min", abs_tolerance=0.5, rel_tolerance=0.01),
        # Test 6: Both tolerances (OR logic) - count(a) = 4, limit = 5, abs_tol = 0.5, rel_tol = 0.3 -> FAIL via rel (diff = 1, rel_tol = 1.5, 1 <= 1.5, values are equal within tolerance)
        is_aggr_not_equal("a", limit=5, aggr_type="count", abs_tolerance=0.5, rel_tolerance=0.3),
        # Test 7: Both tolerances fail - sum(b) = 201, limit = 210, abs_tol = 0.5, rel_tol = 0.01 -> PASS both (diff = 9 > 0.5 AND 9 > 2.1, values are not equal)
        is_aggr_not_equal("b", limit=210, aggr_type="sum", abs_tolerance=0.5, rel_tolerance=0.01),
        # Test 8: Exact match with zero tolerance - count(a) = 4, limit = 4, abs_tol = 0.0 -> FAIL (exact match, values are equal)
        is_aggr_not_equal("a", limit=4, aggr_type="count", abs_tolerance=0.0),
    ]

    # Tests with float values - avg = 15.5, sum = 46.5
    checks_with_floats = [
        # Test 9: Float avg with absolute tolerance - avg(b) = 15.5, limit = 15.6, abs_tol = 0.15 -> FAIL (diff = 0.1 <= 0.15, values are equal within tolerance)
        is_aggr_not_equal("b", limit=15.6, aggr_type="avg", abs_tolerance=0.15),
        # Test 10: Float sum with relative tolerance - sum(b) = 46.5, limit = 46.6, rel_tol = 0.01 -> FAIL (diff = 0.1, rel_tol = 0.466, 0.1 <= 0.466, values are equal within tolerance)
        is_aggr_not_equal("b", limit=46.6, aggr_type="sum", rel_tolerance=0.01),
        # Test 11: Float max with both tolerances - max(b) = 20.7, limit = 21.0, abs_tol = 0.2, rel_tol = 0.01 -> PASS both (diff = 0.3 > 0.2 AND 0.3 > 0.21, values are not equal)
        is_aggr_not_equal("b", limit=21.0, aggr_type="max", abs_tolerance=0.2, rel_tolerance=0.01),
        # Test 12: Float min with absolute tolerance - min(b) = 10.5, limit = 10.45, abs_tol = 0.1 -> FAIL (diff = 0.05 <= 0.1, values are equal within tolerance)
        is_aggr_not_equal("b", limit=10.45, aggr_type="min", abs_tolerance=0.1),
    ]

    # Test with nulls
    actual_nulls = _apply_checks(test_df_with_nulls, checks_with_nulls)

    expected_schema_nulls = (
        f"{SCHEMA}, "
        "b_avg_equal_to_limit STRING, "
        "b_sum_equal_to_limit STRING, "
        "b_avg_equal_to_limit STRING, "
        "b_max_equal_to_limit STRING, "
        "b_min_equal_to_limit STRING, "
        "a_count_equal_to_limit STRING, "
        "b_sum_equal_to_limit STRING, "
        "a_count_equal_to_limit STRING"
    )

    expected_nulls = spark.createDataFrame(
        [
            [
                "a",
                100,
                "Average value 67.0 in column 'b' is equal to limit: 67.05",  # Test 1: avg fails - equal within abs tolerance
                None,  # Test 2: sum passes - not equal
                "Average value 67.0 in column 'b' is equal to limit: 68",  # Test 3: avg fails - equal within rel tolerance
                None,  # Test 4: max passes - not equal
                "Min value 1 in column 'b' is equal to limit: 1.4",  # Test 5: min fails - equal within abs tolerance (OR logic)
                "Count value 4 in column 'a' is equal to limit: 5",  # Test 6: count fails - equal within rel tolerance (OR logic)
                None,  # Test 7: sum passes - not equal (both tolerances fail)
                "Count value 4 in column 'a' is equal to limit: 4",  # Test 8: exact match fails
            ],
            [
                "b",
                100,
                "Average value 67.0 in column 'b' is equal to limit: 67.05",
                None,
                "Average value 67.0 in column 'b' is equal to limit: 68",
                None,
                "Min value 1 in column 'b' is equal to limit: 1.4",
                "Count value 4 in column 'a' is equal to limit: 5",
                None,
                "Count value 4 in column 'a' is equal to limit: 4",
            ],
            [
                "c",
                None,  # null value
                "Average value 67.0 in column 'b' is equal to limit: 67.05",
                None,
                "Average value 67.0 in column 'b' is equal to limit: 68",
                None,
                "Min value 1 in column 'b' is equal to limit: 1.4",
                "Count value 4 in column 'a' is equal to limit: 5",
                None,
                "Count value 4 in column 'a' is equal to limit: 4",
            ],
            [
                "d",
                1,
                "Average value 67.0 in column 'b' is equal to limit: 67.05",
                None,
                "Average value 67.0 in column 'b' is equal to limit: 68",
                None,
                "Min value 1 in column 'b' is equal to limit: 1.4",
                "Count value 4 in column 'a' is equal to limit: 5",
                None,
                "Count value 4 in column 'a' is equal to limit: 4",
            ],
        ],
        expected_schema_nulls,
    )

    assertDataFrameEqual(actual_nulls, expected_nulls)

    # Test with floats
    actual_floats = _apply_checks(test_df_with_floats, checks_with_floats)

    expected_schema_floats = (
        "a: string, b: double, "
        "b_avg_equal_to_limit STRING, "
        "b_sum_equal_to_limit STRING, "
        "b_max_equal_to_limit STRING, "
        "b_min_equal_to_limit STRING"
    )

    expected_floats = spark.createDataFrame(
        [
            [
                "x",
                10.5,
                "Average value 15.5 in column 'b' is equal to limit: 15.6",  # Test 9: avg fails - equal within abs tolerance
                "Sum value 46.5 in column 'b' is equal to limit: 46.6",  # Test 10: sum fails - equal within rel tolerance
                None,  # Test 11: max passes - not equal (both tolerances fail)
                "Min value 10.5 in column 'b' is equal to limit: 10.45",  # Test 12: min fails - equal within abs tolerance
            ],
            [
                "y",
                20.7,
                "Average value 15.5 in column 'b' is equal to limit: 15.6",
                "Sum value 46.5 in column 'b' is equal to limit: 46.6",
                None,
                "Min value 10.5 in column 'b' is equal to limit: 10.45",
            ],
            [
                "z",
                15.3,
                "Average value 15.5 in column 'b' is equal to limit: 15.6",
                "Sum value 46.5 in column 'b' is equal to limit: 46.6",
                None,
                "Min value 10.5 in column 'b' is equal to limit: 10.45",
            ],
        ],
        expected_schema_floats,
    )

    assertDataFrameEqual(actual_floats, expected_floats)


def test_is_aggr_with_count_distinct(spark: SparkSession):
    """Test count_distinct for exact cardinality (works without group_by)."""
    test_df = spark.createDataFrame(
        [
            ["val1", "data1"],
            ["val1", "data2"],  # Same first column
            ["val2", "data3"],  # Different first column
            ["val3", "data4"],
        ],
        "a: string, b: string",
    )

    checks = [
        # Global count_distinct (no group_by) - 3 distinct values in 'a', limit is 5, should pass
        is_aggr_not_greater_than("a", limit=5, aggr_type="count_distinct"),
    ]

    actual = _apply_checks(test_df, checks)

    expected = spark.createDataFrame(
        [
            ["val1", "data1", None],
            ["val1", "data2", None],
            ["val2", "data3", None],
            ["val3", "data4", None],
        ],
        "a: string, b: string, a_count_distinct_greater_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_with_count_distinct_and_group_by(spark: SparkSession):
    """Test that count_distinct with group_by works using two-stage aggregation."""
    test_df = spark.createDataFrame(
        [
            ["group1", "val1"],
            ["group1", "val1"],  # Same value
            ["group1", "val2"],  # Different value - 2 distinct
            ["group2", "val3"],
            ["group2", "val3"],  # Same value - only 1 distinct
        ],
        "a: string, b: string",
    )

    checks = [
        # group1 has 2 distinct values, should exceed limit of 1
        is_aggr_not_greater_than("b", limit=1, aggr_type="count_distinct", group_by=["a"]),
    ]

    actual = _apply_checks(test_df, checks)

    expected = spark.createDataFrame(
        [
            [
                "group1",
                "val1",
                "Distinct count value 2 in column 'b' per group of columns 'a' is greater than limit: 1",
            ],
            [
                "group1",
                "val1",
                "Distinct count value 2 in column 'b' per group of columns 'a' is greater than limit: 1",
            ],
            [
                "group1",
                "val2",
                "Distinct count value 2 in column 'b' per group of columns 'a' is greater than limit: 1",
            ],
            ["group2", "val3", None],
            ["group2", "val3", None],
        ],
        "a: string, b: string, b_count_distinct_group_by_a_greater_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_with_count_distinct_and_null_group(spark: SparkSession):
    """A violating null group must retain its aggregated metric after reattachment."""
    test_df = spark.createDataFrame(
        [[None, "val1"], [None, "val2"], ["group2", "val3"]],
        "a: string, b: string",
    )

    actual = _apply_checks(
        test_df,
        [is_aggr_not_greater_than("b", limit=1, aggr_type="count_distinct", group_by=["a"])],
    )

    message = "Distinct count value 2 in column 'b' per group of columns 'a' is greater than limit: 1"
    expected = spark.createDataFrame(
        [[None, "val1", message], [None, "val2", message], ["group2", "val3", None]],
        "a: string, b: string, b_count_distinct_group_by_a_greater_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_with_count_distinct_and_column_expression_in_group_by(spark: SparkSession):
    """Test count_distinct with Column expression (F.col) in group_by.

    This tests that the two-stage aggregation (groupBy + join) correctly handles
    Column expressions (not just string column names) in group_by.
    """
    test_df = spark.createDataFrame(
        [
            ["group1", "val1"],
            ["group1", "val2"],  # 2 distinct values in group1
            ["group2", "val3"],
            ["group2", "val3"],  # 1 distinct value in group2
        ],
        "a: string, b: string",
    )

    # Use Column expression (F.col) in group_by instead of string
    checks = [
        is_aggr_not_greater_than(
            "b",
            limit=1,
            aggr_type="count_distinct",
            group_by=[F.col("a")],  # Column expression without alias
        ),
    ]

    actual = _apply_checks(test_df, checks)

    # group1 has 2 distinct values > 1, should fail
    # group2 has 1 distinct value <= 1, should pass
    expected = spark.createDataFrame(
        [
            [
                "group1",
                "val1",
                "Distinct count value 2 in column 'b' per group of columns 'a' is greater than limit: 1",
            ],
            [
                "group1",
                "val2",
                "Distinct count value 2 in column 'b' per group of columns 'a' is greater than limit: 1",
            ],
            ["group2", "val3", None],
            ["group2", "val3", None],
        ],
        "a: string, b: string, b_count_distinct_group_by_a_greater_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_with_approx_count_distinct(spark: SparkSession):
    """Test approx_count_distinct for fast cardinality estimation with group_by."""
    test_df = spark.createDataFrame(
        [
            ["group1", "val1"],
            ["group1", "val1"],  # Same value
            ["group1", "val2"],  # Different value
            ["group2", "val3"],
            ["group2", "val3"],  # Same value - only 1 distinct
        ],
        "a: string, b: string",
    )

    checks = [
        # group1 has 2 distinct values, should exceed limit of 1
        is_aggr_not_greater_than("b", limit=1, aggr_type="approx_count_distinct", group_by=["a"]),
    ]

    actual = _apply_checks(test_df, checks)

    expected = spark.createDataFrame(
        [
            [
                "group1",
                "val1",
                "Approximate distinct count value 2 in column 'b' per group of columns 'a' is greater than limit: 1",
            ],
            [
                "group1",
                "val1",
                "Approximate distinct count value 2 in column 'b' per group of columns 'a' is greater than limit: 1",
            ],
            [
                "group1",
                "val2",
                "Approximate distinct count value 2 in column 'b' per group of columns 'a' is greater than limit: 1",
            ],
            ["group2", "val3", None],
            ["group2", "val3", None],
        ],
        "a: string, b: string, b_approx_count_distinct_group_by_a_greater_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_with_aggr_params_generic(spark: SparkSession):
    """Test aggr_params passed through to generic aggregate function (not percentile)."""
    test_df = spark.createDataFrame(
        [
            ["group1", "val1"],
            ["group1", "val1"],
            ["group1", "val2"],
            ["group1", "val3"],
            ["group2", "valA"],
            ["group2", "valA"],
        ],
        "a: string, b: string",
    )

    # Test approx_count_distinct with rsd (relative standard deviation) parameter
    # This tests the generic aggr_params pass-through (line 2313 in check_funcs.py)
    checks = [
        is_aggr_not_greater_than(
            "b",
            limit=5,
            aggr_type="approx_count_distinct",
            aggr_params={"rsd": 0.01},  # More accurate approximation (1% relative error)
            group_by=["a"],
        ),
    ]

    actual = _apply_checks(test_df, checks)

    # All rows should pass (group1 has ~3 distinct, group2 has ~1 distinct, both <= 5)
    expected = spark.createDataFrame(
        [
            ["group1", "val1", None],
            ["group1", "val1", None],
            ["group1", "val2", None],
            ["group1", "val3", None],
            ["group2", "valA", None],
            ["group2", "valA", None],
        ],
        "a: string, b: string, b_approx_count_distinct_group_by_a_greater_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_with_statistical_functions(spark: SparkSession):
    """Test statistical aggregate functions: stddev, variance, median."""
    test_df = spark.createDataFrame(
        [
            ["A", 10.0],
            ["A", 20.0],
            ["A", 30.0],
            ["B", 5.0],
            ["B", 5.0],
            ["B", 5.0],
        ],
        "a: string, b: double",
    )

    checks = [
        # Standard deviation check (group A stddev ~8.16, group B stddev=0, both <= 10.0)
        is_aggr_not_greater_than("b", limit=10.0, aggr_type="stddev", group_by=["a"]),
        # Variance check (group A variance ~66.67, group B variance=0, both <= 100.0)
        is_aggr_not_greater_than("b", limit=100.0, aggr_type="variance", group_by=["a"]),
        # Median check (dataset-level median 7.5, passes < 25.0)
        is_aggr_not_greater_than("b", limit=25.0, aggr_type="median"),
    ]

    actual = _apply_checks(test_df, checks)

    # All checks should pass
    expected = spark.createDataFrame(
        [
            ["A", 10.0, None, None, None],
            ["A", 20.0, None, None, None],
            ["A", 30.0, None, None, None],
            ["B", 5.0, None, None, None],
            ["B", 5.0, None, None, None],
            ["B", 5.0, None, None, None],
        ],
        "a: string, b: double, b_stddev_group_by_a_greater_than_limit: string, "
        "b_variance_group_by_a_greater_than_limit: string, b_median_greater_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_with_mode_function(spark: SparkSession):
    """Test mode aggregate function for detecting most common numeric value."""
    test_df = spark.createDataFrame(
        [
            # groupA: most common error code is 401 (appears 3 times)
            ["groupA", 401],
            ["groupA", 401],
            ["groupA", 401],
            ["groupA", 500],
            # groupB: most common error code is 200 (appears 2 times)
            ["groupB", 200],
            ["groupB", 200],
            ["groupB", 404],
        ],
        "a: string, b: int",
    )

    # Check that the most common error code value doesn't exceed threshold
    checks = [
        is_aggr_not_greater_than("b", limit=400, aggr_type="mode", group_by=["a"]),
    ]

    actual = _apply_checks(test_df, checks)

    # groupA should fail (mode=401 > limit=400), groupB should pass (mode=200 <= limit=400)
    expected = spark.createDataFrame(
        [
            ["groupA", 401, "Mode value 401 in column 'b' per group of columns 'a' is greater than limit: 400"],
            ["groupA", 401, "Mode value 401 in column 'b' per group of columns 'a' is greater than limit: 400"],
            ["groupA", 401, "Mode value 401 in column 'b' per group of columns 'a' is greater than limit: 400"],
            ["groupA", 500, "Mode value 401 in column 'b' per group of columns 'a' is greater than limit: 400"],
            ["groupB", 200, None],
            ["groupB", 200, None],
            ["groupB", 404, None],
        ],
        "a: string, b: int, b_mode_group_by_a_greater_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_with_percentile_functions(spark: SparkSession):
    """Test percentile and approx_percentile with aggr_params."""
    test_df = spark.createDataFrame(
        [(f"row{i}", float(i)) for i in range(1, 101)],
        "a: string, b: double",
    )

    checks = [
        # P95 should be around 95.95 (dataset-level), all pass (< 100.0)
        is_aggr_not_greater_than("b", limit=100.0, aggr_type="percentile", aggr_params={"percentile": 0.95}),
        # P99 with approx_percentile should be around 99 (dataset-level), all pass (< 100.0)
        is_aggr_not_greater_than("b", limit=100.0, aggr_type="approx_percentile", aggr_params={"percentile": 0.99}),
        # P50 (median) should be around 50.5 (dataset-level), all pass (>= 40.0)
        is_aggr_not_less_than(
            "b", limit=40.0, aggr_type="approx_percentile", aggr_params={"percentile": 0.50, "accuracy": 100}
        ),
    ]

    actual = _apply_checks(test_df, checks)

    # All checks should pass (P95 ~95 < 100, P99 ~99 < 100, P50 ~50 >= 40)
    expected = spark.createDataFrame(
        [(f"row{i}", float(i), None, None, None) for i in range(1, 101)],
        "a: string, b: double, b_percentile_greater_than_limit: string, "
        "b_approx_percentile_greater_than_limit: string, b_approx_percentile_less_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_message_includes_params(spark: SparkSession):
    """Test that violation messages include aggr_params for differentiation."""
    test_df = spark.createDataFrame(
        [("group1", 100.0), ("group1", 200.0), ("group1", 300.0)],
        "a: string, b: double",
    )

    # Create a check that will fail - P50 is 200, limit is 100
    checks = [
        is_aggr_not_greater_than(
            "b", limit=100.0, aggr_type="percentile", aggr_params={"percentile": 0.5}, group_by=["a"]
        ),
    ]

    actual = _apply_checks(test_df, checks)

    # Verify message includes the percentile parameter
    # Column name includes group_by info: b_percentile_group_by_a_greater_than_limit
    messages = [row.b_percentile_group_by_a_greater_than_limit for row in actual.collect()]
    assert all(msg is not None for msg in messages), "All rows should have violation messages"
    assert all("percentile=0.5" in msg for msg in messages), "Message should include percentile parameter"
    assert all("Percentile (percentile=0.5) value" in msg for msg in messages), "Message should have correct format"


def test_is_aggr_percentile_missing_params(spark: SparkSession):
    """Test that percentile functions require percentile parameter."""
    test_df = spark.createDataFrame([(1, 10.0)], "id: int, value: double")

    # Should raise error when percentile param is missing
    with pytest.raises(MissingParameterError, match="percentile.*requires aggr_params"):
        _, apply_fn = is_aggr_not_greater_than("value", limit=100.0, aggr_type="percentile")
        apply_fn(test_df)


def test_is_aggr_percentile_invalid_params_caught_by_spark(spark: SparkSession):
    """Test that invalid aggr_params are caught by Spark at runtime.

    This verifies our permissive strategy: we don't validate extra parameters,
    but Spark will raise an error for truly invalid ones.
    """
    test_df = spark.createDataFrame([(1, 10.0), (2, 20.0)], "id: int, value: double")

    # Pass an invalid parameter type (string instead of float for percentile)
    # Spark should raise an error when the DataFrame is evaluated
    with pytest.raises(Exception):  # Spark will raise AnalysisException or similar
        _, apply_fn = is_aggr_not_greater_than(
            "value",
            limit=100.0,
            aggr_type="approx_percentile",
            aggr_params={"percentile": "invalid_string"},  # Invalid: should be float
        )
        result_df = apply_fn(test_df)
        result_df.collect()  # Force evaluation to trigger Spark error


def test_is_aggr_with_invalid_parameter_name(spark: SparkSession):
    """Test that invalid parameter names in aggr_params raise clear errors."""
    test_df = spark.createDataFrame([(1, 10.0), (2, 20.0)], "id: int, value: double")

    # Pass an invalid parameter name - should raise InvalidParameterError with context
    with pytest.raises(InvalidParameterError, match="Failed to build 'approx_percentile' expression"):
        _, apply_fn = is_aggr_not_greater_than(
            "value",
            limit=100.0,
            aggr_type="approx_percentile",
            aggr_params={"percentile": 0.95, "invalid_param": 1},  # Invalid param name
        )
        apply_fn(test_df)


def test_is_aggr_with_invalid_aggregate_function(spark: SparkSession):
    """Test that invalid aggregate function names raise clear errors."""
    test_df = spark.createDataFrame([(1, 10)], "id: int, value: int")

    # Non-existent function should raise error
    with pytest.raises(InvalidParameterError, match="not found in pyspark.sql.functions"):
        _, apply_fn = is_aggr_not_greater_than("value", limit=100, aggr_type="nonexistent_function")
        apply_fn(test_df)


def test_is_aggr_with_collect_list_fails(spark: SparkSession):
    """Test that collect_list (returns array) fails with clear error message - no group_by."""
    test_df = spark.createDataFrame([(1, 10), (2, 20)], "id: int, value: int")

    # collect_list returns array which cannot be compared to numeric limit
    with pytest.raises(InvalidParameterError, match="array.*cannot be compared"):
        _, apply_fn = is_aggr_not_greater_than("value", limit=100, aggr_type="collect_list")
        apply_fn(test_df)


def test_is_aggr_with_collect_list_fails_with_group_by(spark: SparkSession):
    """Test that collect_list with group_by also fails with clear error message - bug fix verification."""
    test_df = spark.createDataFrame(
        [("A", 10), ("A", 20), ("B", 30)],
        "category: string, value: int",
    )

    # This is the bug fix: collect_list with group_by should fail gracefully, not with cryptic Spark error
    with pytest.raises(InvalidParameterError, match="array.*cannot be compared"):
        _, apply_fn = is_aggr_not_greater_than("value", limit=100, aggr_type="collect_list", group_by=["category"])
        apply_fn(test_df)


def test_is_aggr_non_curated_aggregate_with_warning(spark: SparkSession):
    """Test that non-curated (built-in but not in curated list) aggregates work but produce warning."""
    test_df = spark.createDataFrame(
        [("A", 10), ("B", 20), ("C", 30)],
        "a: string, b: int",
    )

    # Use a valid aggregate that's not in curated list (e.g., any_value)
    # any_value returns one arbitrary non-null value (likely 10, 20, or 30), all < 100
    with pytest.warns(UserWarning, match="non-curated.*any_value"):
        checks = [is_aggr_not_greater_than("b", limit=100, aggr_type="any_value")]
        actual = _apply_checks(test_df, checks)

    # Should still work - any_value returns an arbitrary value, all should pass (< 100)
    expected = spark.createDataFrame(
        [("A", 10, None), ("B", 20, None), ("C", 30, None)],
        "a: string, b: int, b_any_value_greater_than_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_ref_df_name_match(spark: SparkSession):
    """Row counts match against a reference DataFrame passed via ref_df_name -> no violation."""
    test_df = spark.createDataFrame([["a", 1], ["b", 2], ["c", 3]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 1], ["y", 2], ["z", 3]], SCHEMA)

    checks = [aggr_matches_dataset("a", ref_df_name="ref_df", aggr_type="count")]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected = spark.createDataFrame(
        [
            ["a", 1, None],
            ["b", 2, None],
            ["c", 3, None],
        ],
        f"{SCHEMA}, a_count_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_ref_df_name_mismatch(spark: SparkSession):
    """Row counts differ against a reference DataFrame -> violation with both counts in the message."""
    test_df = spark.createDataFrame([["a", 1], ["b", 2]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 1], ["y", 2], ["z", 3]], SCHEMA)

    checks = [aggr_matches_dataset("a", ref_df_name="ref_df", aggr_type="count")]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected_message = "Count value 2 in column 'a' is not equal to DataFrame 'ref_df' column 'a' limit: 3"
    expected = spark.createDataFrame(
        [
            ["a", 1, expected_message],
            ["b", 2, expected_message],
        ],
        f"{SCHEMA}, a_count_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_with_tolerance(spark: SparkSession):
    """Sum comparison via a differently-named ref_column: passes within abs_tolerance, flags outside it."""
    checked_schema = "a: string, b: int, c: int"
    test_df = spark.createDataFrame([["a", 50, 1000], ["b", 50, 1000]], checked_schema)

    ref_schema = "x: string, amount: int, other: int"
    ref_df = spark.createDataFrame([["p", 95, 500], ["q", 10, 500]], ref_schema)

    within_tolerance = [
        aggr_matches_dataset("b", ref_df_name="ref_df", ref_column="amount", aggr_type="sum", abs_tolerance=10)
    ]
    outside_tolerance = [
        aggr_matches_dataset("b", ref_df_name="ref_df", ref_column="amount", aggr_type="sum", abs_tolerance=1)
    ]

    actual_within = _apply_checks(test_df, within_tolerance, ref_dfs={"ref_df": ref_df}, spark=spark)
    actual_outside = _apply_checks(test_df, outside_tolerance, ref_dfs={"ref_df": ref_df}, spark=spark)

    # _apply_checks selects only "a", "b", plus the condition column - "c" is not part of the output
    expected_within = spark.createDataFrame(
        [["a", 50, None], ["b", 50, None]],
        "a: string, b: int, b_sum_not_equal_to_upstream_limit: string",
    )
    expected_outside_message = (
        "Sum value 100 in column 'b' is not equal to DataFrame 'ref_df' column 'amount' limit: 105"
    )
    expected_outside = spark.createDataFrame(
        [["a", 50, expected_outside_message], ["b", 50, expected_outside_message]],
        "a: string, b: int, b_sum_not_equal_to_upstream_limit: string",
    )

    assertDataFrameEqual(actual_within, expected_within, checkRowOrder=False)
    assertDataFrameEqual(actual_outside, expected_outside, checkRowOrder=False)


def test_aggr_matches_dataset_row_filters(spark: SparkSession):
    """row_filter/ref_row_filter exclude non-matching rows from the count on both sides before comparing."""
    test_df = spark.createDataFrame([["a", 1], ["b", None], ["c", 3]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 1], ["y", 3], ["z", None]], SCHEMA)

    checks = [
        aggr_matches_dataset(
            "a",
            ref_df_name="ref_df",
            aggr_type="count",
            row_filter="b is not null",
            ref_row_filter="b is not null",
        )
    ]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected = spark.createDataFrame(
        [
            ["a", 1, None],
            ["b", None, None],
            ["c", 3, None],
        ],
        f"{SCHEMA}, a_count_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_rejects_destructive_ref_row_filter(spark: SparkSession):
    """aggr_matches_dataset routes ref_row_filter through safe_filter_expr, so a destructive filter is
    rejected with UnsafeSqlQueryError instead of reaching ref_df.filter() as a raw string - matching the
    checked-side row_filter and the is_sql_query_safe requirement in CLAUDE.md."""
    test_df = spark.createDataFrame([["a", 1]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 1]], SCHEMA)

    _, apply_method = aggr_matches_dataset(
        "a", ref_df_name="ref_df", aggr_type="count", ref_row_filter="b = 1 OR DROP TABLE users"
    )
    with pytest.raises(UnsafeSqlQueryError):
        apply_method(test_df, spark, {"ref_df": ref_df})


def test_aggr_matches_dataset_star_column_with_row_filter(spark: SparkSession):
    """column='*' (count(*) over all rows) combined with row_filter counts filtered rows correctly, no violation."""
    # 5 rows total, but only 3 have b is not null
    test_df = spark.createDataFrame([["a", 1], ["b", None], ["c", 3], ["d", None], ["e", 5]], SCHEMA)
    # 4 rows total, but only 3 have b is not null
    ref_df = spark.createDataFrame([["v", 1], ["w", 2], ["x", 3], ["y", None]], SCHEMA)

    checks = [
        aggr_matches_dataset(
            "*",
            ref_df_name="ref_df",
            aggr_type="count",
            row_filter="b is not null",
            ref_row_filter="b is not null",
        )
    ]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    # both sides have exactly 3 rows with b is not null -> counts match, no violation
    expected = spark.createDataFrame(
        [
            ["a", 1, None],
            ["b", None, None],
            ["c", 3, None],
            ["d", None, None],
            ["e", 5, None],
        ],
        f"{SCHEMA}, count_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_star_column_with_row_filter_mismatch(spark: SparkSession):
    """column='*' with row_filter flags a violation when filtered row counts differ across sides."""
    # 5 rows total, only 3 have b is not null
    test_df = spark.createDataFrame([["a", 1], ["b", None], ["c", 3], ["d", None], ["e", 5]], SCHEMA)
    # 5 rows total, all 5 have b is not null
    ref_df = spark.createDataFrame([["v", 1], ["w", 2], ["x", 3], ["y", 4], ["z", 5]], SCHEMA)

    checks = [
        aggr_matches_dataset(
            "*",
            ref_df_name="ref_df",
            aggr_type="count",
            row_filter="b is not null",
            ref_row_filter="b is not null",
        )
    ]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    # 3 filtered rows on the checked side vs 5 filtered rows on the reference side -> violation
    expected_message = "Count value 3 in column '*' is not equal to DataFrame 'ref_df' column '*' limit: 5"
    expected = spark.createDataFrame(
        [
            ["a", 1, expected_message],
            ["b", None, expected_message],
            ["c", 3, expected_message],
            ["d", None, expected_message],
            ["e", 5, expected_message],
        ],
        f"{SCHEMA}, count_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_star_as_column_expression(spark: SparkSession):
    """Regression for #1435: passing the star as F.col("*") must report '*' consistently on both the
    checked and reference sides of the message (not the raw 'unresolvedstar()' rendering)."""
    # 5 rows total, only 3 have b is not null
    test_df = spark.createDataFrame([["a", 1], ["b", None], ["c", 3], ["d", None], ["e", 5]], SCHEMA)
    # 5 rows total, all 5 have b is not null
    ref_df = spark.createDataFrame([["v", 1], ["w", 2], ["x", 3], ["y", 4], ["z", 5]], SCHEMA)

    checks = [
        aggr_matches_dataset(
            F.col("*"),  # star as a column expression, not the string "*"
            ref_df_name="ref_df",
            aggr_type="count",
            row_filter="b is not null",
            ref_row_filter="b is not null",
        )
    ]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected_message = "Count value 3 in column '*' is not equal to DataFrame 'ref_df' column '*' limit: 5"
    expected = spark.createDataFrame(
        [
            ["a", 1, expected_message],
            ["b", None, expected_message],
            ["c", 3, expected_message],
            ["d", None, expected_message],
            ["e", 5, expected_message],
        ],
        f"{SCHEMA}, count_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_count_star_column_expr_with_row_filter(spark: SparkSession):
    """Regression for #1435: a count(*) check built programmatically with F.col("*") and a row_filter must
    not raise INVALID_USAGE_OF_STAR_OR_REGEX, and must count only the filtered rows exactly like the
    declarative string "*" form (identical metric, message and check name)."""
    # 2 of the 3 rows have b is not null
    test_df = spark.createDataFrame([["a", 1], ["b", None], ["c", 3]], SCHEMA)

    checks = [
        is_aggr_not_less_than(F.col("*"), limit=3, aggr_type="count", row_filter="b is not null"),
        is_aggr_not_greater_than(F.col("*"), limit=1, aggr_type="count", row_filter="b is not null"),
    ]
    actual = _apply_checks(test_df, checks)

    # count over the filtered rows is 2: 2 < 3 -> violation, 2 > 1 -> violation, reported on every row
    less_msg = "Count value 2 in column '*' is less than limit: 3"
    greater_msg = "Count value 2 in column '*' is greater than limit: 1"
    expected = spark.createDataFrame(
        [
            ["a", 1, less_msg, greater_msg],
            ["b", None, less_msg, greater_msg],
            ["c", 3, less_msg, greater_msg],
        ],
        f"{SCHEMA}, count_less_than_limit STRING, count_greater_than_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_count_distinct_star_unfiltered(spark: SparkSession):
    """Regression for #1435: count(DISTINCT *) over '*' is valid Spark and must run end-to-end (not be
    rejected by the star validation, which only guards the filtered-count placeholder path)."""
    # (a, 1) is duplicated -> 3 distinct rows out of 4
    test_df = spark.createDataFrame([["a", 1], ["b", 2], ["a", 1], ["c", 3]], SCHEMA)

    checks = [is_aggr_not_less_than("*", limit=10, aggr_type="count_distinct")]
    actual = _apply_checks(test_df, checks)

    msg = "Distinct count value 3 in column '*' is less than limit: 10"
    expected = spark.createDataFrame(
        [
            ["a", 1, msg],
            ["b", 2, msg],
            ["a", 1, msg],
            ["c", 3, msg],
        ],
        f"{SCHEMA}, count_distinct_less_than_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_aggr_star_column_expr_unfiltered_runs_natively(spark: SparkSession):
    """Regression for #1435: count(*) and count(DISTINCT *) built with F.col("*") and no row_filter must
    run end-to-end (F.count / F.countDistinct over F.col("*")), not just pass build-time validation."""
    # 4 rows, (a, 1) duplicated -> 3 distinct rows
    test_df = spark.createDataFrame([["a", 1], ["b", 2], ["a", 1], ["c", 3]], SCHEMA)

    checks = [
        is_aggr_not_less_than(F.col("*"), limit=10, aggr_type="count"),
        is_aggr_not_less_than(F.col("*"), limit=10, aggr_type="count_distinct"),
    ]
    actual = _apply_checks(test_df, checks)

    count_msg = "Count value 4 in column '*' is less than limit: 10"
    cd_msg = "Distinct count value 3 in column '*' is less than limit: 10"
    expected = spark.createDataFrame(
        [
            ["a", 1, count_msg, cd_msg],
            ["b", 2, count_msg, cd_msg],
            ["a", 1, count_msg, cd_msg],
            ["c", 3, count_msg, cd_msg],
        ],
        f"{SCHEMA}, count_less_than_limit STRING, count_distinct_less_than_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_count_distinct_star_runs_natively(spark: SparkSession):
    """Regression for #1435: count(DISTINCT *) on the reference side (built with F.col("*")) must run
    end-to-end via the native DataFrame aggregation, not just pass build-time validation."""
    # 2 distinct rows ((a, 1) duplicated)
    test_df = spark.createDataFrame([["a", 1], ["b", 2], ["a", 1]], SCHEMA)
    # 3 distinct rows
    ref_df = spark.createDataFrame([["x", 1], ["y", 2], ["z", 3]], SCHEMA)

    checks = [
        aggr_matches_dataset(
            "*",
            ref_df_name="ref_df",
            ref_column=F.col("*"),  # reference star as a column expression
            aggr_type="count_distinct",
        )
    ]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    # checked distinct rows = 2, reference distinct rows = 3 -> mismatch -> violation on every row
    expected_message = "Distinct count value 2 in column '*' is not equal to DataFrame 'ref_df' column '*' limit: 3"
    expected = spark.createDataFrame(
        [
            ["a", 1, expected_message],
            ["b", 2, expected_message],
            ["a", 1, expected_message],
        ],
        f"{SCHEMA}, count_distinct_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_ref_column_override(spark: SparkSession):
    """ref_column targets a differently-named column on the reference side and is correctly aggregated."""
    test_df = spark.createDataFrame([["p", 7, 500], ["q", 13, 500]], "a: string, b: int, c: int")
    ref_df = spark.createDataFrame([["m", 8, 900], ["n", 12, 900]], "x: string, y: int, z: int")

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", ref_column="y", aggr_type="sum")]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    # _apply_checks selects only "a", "b", plus the condition column - "c" is not part of the output
    expected = spark.createDataFrame(
        [["p", 7, None], ["q", 13, None]],
        "a: string, b: int, b_sum_not_equal_to_upstream_limit: string",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_empty_upstream_sum_flags(spark: SparkSession):
    """Regression: sum(b) over an empty upstream is NULL, which must still be flagged as a mismatch."""
    # Regression: an empty upstream yields sum(b)=NULL. Without null-safe handling the tolerance
    # comparison would evaluate to NULL, making the violation condition NULL (no violation) and
    # silently hiding total data loss. A one-sided NULL metric must be flagged as a mismatch.
    test_df = spark.createDataFrame([["a", 1], ["b", 2]], SCHEMA)
    ref_df = spark.createDataFrame([], SCHEMA)

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="sum")]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    # concat_ws skips the NULL upstream metric, leaving a trailing "limit: " with nothing after it
    expected_message = "Sum value 3 in column 'b' is not equal to DataFrame 'ref_df' column 'b' limit: "
    expected = spark.createDataFrame(
        [["a", 1, expected_message], ["b", 2, expected_message]],
        f"{SCHEMA}, b_sum_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_empty_upstream_count_flags(spark: SparkSession):
    """count(a) over an empty upstream is 0 (not NULL), and is correctly flagged as a mismatch."""
    # count is null-safe (empty upstream -> 0, not NULL) so a mismatch is flagged directly.
    test_df = spark.createDataFrame([["a", 1], ["b", 2]], SCHEMA)
    ref_df = spark.createDataFrame([], SCHEMA)

    checks = [aggr_matches_dataset("a", ref_df_name="ref_df", aggr_type="count")]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected_message = "Count value 2 in column 'a' is not equal to DataFrame 'ref_df' column 'a' limit: 0"
    expected = spark.createDataFrame(
        [["a", 1, expected_message], ["b", 2, expected_message]],
        f"{SCHEMA}, a_count_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_count_distinct(spark: SparkSession):
    """count_distinct compares distinct values (not row counts) across differently-named columns."""
    # Distinct value counts differ across sides (3 distinct b vs 2 distinct y) even though the row
    # counts match, so the check must compare distinct values (not rows) and flag the mismatch.
    test_df = spark.createDataFrame([["a", 1], ["b", 2], ["c", 3]], SCHEMA)
    ref_df = spark.createDataFrame([["m", 5], ["n", 5], ["o", 6]], "x: string, y: int")

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", ref_column="y", aggr_type="count_distinct")]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected_message = "Distinct count value 3 in column 'b' is not equal to DataFrame 'ref_df' column 'y' limit: 2"
    expected = spark.createDataFrame(
        [["a", 1, expected_message], ["b", 2, expected_message], ["c", 3, expected_message]],
        f"{SCHEMA}, b_count_distinct_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_with_ref_table(spark: SparkSession, make_schema, make_random):
    """ref_table (a real Unity Catalog table) is read and compared the same way as ref_df_name."""
    test_df = spark.createDataFrame([["a", 1], ["b", 2]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 1], ["y", 2], ["z", 3]], SCHEMA)

    catalog_name = TEST_CATALOG
    ref_table_schema = make_schema(catalog_name=catalog_name)
    ref_table = f"{catalog_name}.{ref_table_schema.name}.t{make_random(10).lower()}"
    ref_df.write.saveAsTable(ref_table)

    condition, apply = aggr_matches_dataset("a", ref_table=ref_table, aggr_type="count")
    actual = apply(test_df, spark, {}).select("a", "b", condition)

    expected_message = f"Count value 2 in column 'a' is not equal to table '{ref_table}' column 'a' limit: 3"
    expected = spark.createDataFrame(
        [["a", 1, expected_message], ["b", 2, expected_message]],
        f"{SCHEMA}, a_count_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_ref_params_missing():
    """Neither ref_df_name nor ref_table provided -> MissingParameterError."""
    with pytest.raises(
        MissingParameterError, match="Either 'ref_df_name' or 'ref_table' is required but neither was provided."
    ):
        aggr_matches_dataset("a")


def test_aggr_matches_dataset_ref_params_both_provided():
    """Both ref_df_name and ref_table provided -> InvalidParameterError."""
    with pytest.raises(InvalidParameterError, match="Both 'ref_df_name' and 'ref_table' were provided"):
        aggr_matches_dataset("a", ref_df_name="ref_df", ref_table="catalog.schema.table")


def test_aggr_matches_dataset_group_by_match(spark: SparkSession):
    """Per-group counts match on both sides via group_by -> no violation for any group."""
    test_df = spark.createDataFrame([["x", 1], ["x", 2], ["y", 3], ["y", 4]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 10], ["x", 20], ["y", 30], ["y", 40]], SCHEMA)

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="count", group_by=["a"])]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected = spark.createDataFrame(
        [["x", 1, None], ["x", 2, None], ["y", 3, None], ["y", 4, None]],
        f"{SCHEMA}, b_count_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_group_by_mismatch(spark: SparkSession):
    """Per-group counts differ for one group only -> only that group's rows are flagged."""
    test_df = spark.createDataFrame([["x", 1], ["x", 2], ["y", 3]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 10], ["x", 20], ["y", 30], ["y", 40]], SCHEMA)

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="count", group_by=["a"])]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected_message_y = (
        "Count value 1 in column 'b' per group of columns 'a' is not equal to DataFrame 'ref_df' column 'b' limit: 2"
    )
    expected = spark.createDataFrame(
        [["x", 1, None], ["x", 2, None], ["y", 3, expected_message_y]],
        f"{SCHEMA}, b_count_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_ref_group_by_different_names(spark: SparkSession):
    """ref_group_by targets a differently-named group column on the reference side, by position."""
    test_df = spark.createDataFrame([["x", 10], ["x", 20], ["y", 5]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 30], ["y", 100]], "r: string, amt: int")

    condition, apply_fn = aggr_matches_dataset(
        "b", ref_df_name="ref_df", ref_column="amt", aggr_type="sum", group_by=["a"], ref_group_by=["r"]
    )
    actual = apply_fn(test_df, spark, {"ref_df": ref_df}).select("a", "b", condition)

    # group "x": checked sum=30 matches ref sum=30 -> no violation
    # group "y": checked sum=5 vs ref sum=100 -> violation
    expected_message_y = (
        "Sum value 5 in column 'b' per group of columns 'a' is not equal to DataFrame 'ref_df' column 'amt' limit: 100"
    )
    expected = spark.createDataFrame(
        [["x", 10, None], ["x", 20, None], ["y", 5, expected_message_y]],
        f"{SCHEMA}, b_sum_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_group_by_null_key_match(spark: SparkSession):
    """Regression: a legitimately NULL group_by key must match via null-safe join, not be treated as a mismatch."""
    test_df = spark.createDataFrame([[None, 1], [None, 2], ["y", 3]], SCHEMA)
    ref_df = spark.createDataFrame([[None, 10], [None, 20], ["y", 30]], SCHEMA)

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="count", group_by=["a"])]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected = spark.createDataFrame(
        [[None, 1, None], [None, 2, None], ["y", 3, None]],
        f"{SCHEMA}, b_count_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_count_distinct_group_by_match(spark: SparkSession):
    """count_distinct combined with group_by: per-group distinct counts match on both sides -> no violation.

    Locks in grouped count_distinct for this check. Non-null group
    keys use the window-incompatible join, so this exercises the grouped distinct-count path end-to-end.
    """
    # group "x": distinct b = {1, 2} (2); group "y": distinct b = {3} (1)
    test_df = spark.createDataFrame([["x", 1], ["x", 1], ["x", 2], ["y", 3]], SCHEMA)
    # same distinct counts per group on the reference (values differ, distinct counts do not)
    ref_df = spark.createDataFrame([["x", 10], ["x", 20], ["y", 30], ["y", 30]], SCHEMA)

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="count_distinct", group_by=["a"])]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected = spark.createDataFrame(
        [["x", 1, None], ["x", 1, None], ["x", 2, None], ["y", 3, None]],
        f"{SCHEMA}, b_count_distinct_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_count_distinct_group_by_mismatch(spark: SparkSession):
    """count_distinct combined with group_by: a per-group distinct-count difference is flagged for that group."""
    # group "x": distinct b = {1, 2} (2); group "y": distinct b = {3, 4} (2)
    test_df = spark.createDataFrame([["x", 1], ["x", 2], ["y", 3], ["y", 4]], SCHEMA)
    # group "x": distinct = {10} (1) -> mismatch; group "y": distinct = {30, 40} (2) -> match
    ref_df = spark.createDataFrame([["x", 10], ["x", 10], ["y", 30], ["y", 40]], SCHEMA)

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="count_distinct", group_by=["a"])]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected_message_x = (
        "Distinct count value 2 in column 'b' per group of columns 'a' is not equal to "
        "DataFrame 'ref_df' column 'b' limit: 1"
    )
    expected = spark.createDataFrame(
        [["x", 1, expected_message_x], ["x", 2, expected_message_x], ["y", 3, None], ["y", 4, None]],
        f"{SCHEMA}, b_count_distinct_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_count_distinct_group_by_null_key(spark: SparkSession):
    """count_distinct + group_by with a NULL group key.

    count_distinct is a window-incompatible aggregate that uses a two-stage groupBy join, but that join is
    null-safe on both the checked and reference sides. A legitimately NULL group key is therefore matched to
    the reference and compared like any other group rather than being dropped. This test pins that behavior so
    a future change to the join is a conscious decision.
    """
    # NULL group: checked distinct b = {1, 2} (2), ref distinct b = {10, 20} (2) -> equal -> passes.
    # Group "y": checked distinct b = {3} (1), ref distinct b = {30} (1) -> equal -> passes.
    test_df = spark.createDataFrame([[None, 1], [None, 2], ["y", 3]], SCHEMA)
    ref_df = spark.createDataFrame([[None, 10], [None, 20], ["y", 30]], SCHEMA)

    condition, apply_fn = aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="count_distinct", group_by=["a"])
    checked = apply_fn(test_df, spark, {"ref_df": ref_df}).select("a", "b", condition.alias("cond"))
    # Both groups match null-safely and their distinct counts are equal, so no row is flagged.
    results = {(row["a"], row["b"]): row["cond"] for row in checked.collect()}
    assert results[("y", 3)] is None
    assert results[(None, 1)] is None
    assert results[(None, 2)] is None


def test_aggr_matches_dataset_group_by_null_key_mismatch(spark: SparkSession):
    """A NULL group_by key present on both sides with differing per-group metrics is still flagged."""
    test_df = spark.createDataFrame([[None, 1], [None, 2], ["y", 3]], SCHEMA)
    ref_df = spark.createDataFrame([[None, 10], ["y", 30]], SCHEMA)

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="count", group_by=["a"])]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected_message_null = (
        "Count value 2 in column 'b' per group of columns 'a' is not equal to DataFrame 'ref_df' column 'b' limit: 1"
    )
    expected = spark.createDataFrame(
        [[None, 1, expected_message_null], [None, 2, expected_message_null], ["y", 3, None]],
        f"{SCHEMA}, b_count_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_group_by_group_only_in_checked(spark: SparkSession):
    """A group present in the checked DataFrame but absent from the reference yields a NULL limit -> flagged."""
    test_df = spark.createDataFrame([["x", 1], ["z", 5]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 10]], SCHEMA)

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="count", group_by=["a"])]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    # concat_ws skips the NULL upstream metric, leaving a trailing "limit: " with nothing after it
    expected_message_z = (
        "Count value 1 in column 'b' per group of columns 'a' is not equal to DataFrame 'ref_df' column 'b' limit: "
    )
    expected = spark.createDataFrame(
        [["x", 1, None], ["z", 5, expected_message_z]],
        f"{SCHEMA}, b_count_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_group_by_with_tolerance(spark: SparkSession):
    """Grouped sum comparison: a per-group diff within abs_tolerance passes, outside it is flagged."""
    test_df = spark.createDataFrame([["x", 50], ["x", 50], ["y", 50], ["y", 50]], SCHEMA)
    ref_df = spark.createDataFrame([["x", 52], ["x", 53], ["y", 100], ["y", 100]], SCHEMA)

    checks = [aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="sum", group_by=["a"], abs_tolerance=10)]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    # group "x": checked sum=100, ref sum=105, diff=5 <= 10 -> passes
    # group "y": checked sum=100, ref sum=200, diff=100 > 10 -> flagged
    expected_message_y = (
        "Sum value 100 in column 'b' per group of columns 'a' is not equal to DataFrame 'ref_df' column 'b' limit: 200"
    )
    expected = spark.createDataFrame(
        [
            ["x", 50, None],
            ["x", 50, None],
            ["y", 50, expected_message_y],
            ["y", 50, expected_message_y],
        ],
        f"{SCHEMA}, b_sum_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_group_by_with_ref_row_filter(spark: SparkSession):
    """ref_row_filter is applied before the reference-side grouped aggregation."""
    test_df = spark.createDataFrame([["x", 1], ["x", 2], ["y", 3]], SCHEMA)
    # the extra x row (b=99) would break the match if not excluded by ref_row_filter first
    ref_df = spark.createDataFrame([["x", 10], ["x", 20], ["x", 99], ["y", 30]], SCHEMA)

    checks = [
        aggr_matches_dataset("b", ref_df_name="ref_df", aggr_type="count", group_by=["a"], ref_row_filter="b < 50")
    ]
    actual = _apply_checks(test_df, checks, ref_dfs={"ref_df": ref_df}, spark=spark)

    expected = spark.createDataFrame(
        [["x", 1, None], ["x", 2, None], ["y", 3, None]],
        f"{SCHEMA}, b_count_group_by_a_not_equal_to_upstream_limit STRING",
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_aggr_matches_dataset_ref_group_by_without_group_by():
    """ref_group_by provided without group_by -> InvalidParameterError."""
    with pytest.raises(InvalidParameterError, match="'ref_group_by' was provided without 'group_by'"):
        aggr_matches_dataset("a", ref_df_name="ref_df", ref_group_by=["x"])


def test_aggr_matches_dataset_group_by_length_mismatch():
    """group_by and ref_group_by lengths differ -> InvalidParameterError."""
    with pytest.raises(InvalidParameterError, match="'group_by' has 2 entries but 'ref_group_by' has 1"):
        aggr_matches_dataset("a", ref_df_name="ref_df", group_by=["a", "b"], ref_group_by=["x"])


def test_dataset_compare(spark: SparkSession, set_utc_timezone):
    schema = "id1 long, id2 long, name string, dt date, ts timestamp, score float, likes bigint, active boolean"

    df = spark.createDataFrame(
        [
            [1, 1, "Grzegorz", datetime(2017, 1, 1), datetime(2018, 1, 1, 12, 34, 56), 26.7, 123234234345, True],
            # extra row
            [2, 1, "Tim", datetime(2018, 1, 1), datetime(2018, 2, 1, 12, 34, 56), 36.7, 54545, True],
            [3, 1, "Mike", datetime(2019, 1, 1), datetime(2018, 3, 1, 12, 34, 56), 46.7, 5667888989, False],
        ],
        schema,
    )

    df_ref = spark.createDataFrame(
        [
            # diff in dt and score
            [1, 1, "Grzegorz", datetime(2018, 1, 1), datetime(2018, 1, 1, 12, 34, 56), 26.9, 123234234345, True],
            # no diff
            [3, 1, "Mike", datetime(2019, 1, 1), datetime(2018, 3, 1, 12, 34, 56), 46.7, 5667888989, False],
            # missing record
            [2, 2, "Timmy", datetime(2018, 1, 1), datetime(2018, 2, 1, 12, 34, 56), 36.7, 8754857845, True],
        ],
        schema,
    )

    columns = ["id1", "id2"]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=columns,
        ref_df_name="df_ref",
        check_missing_records=False,
    )

    actual: DataFrame = apply(df, spark, {"df_ref": df_ref})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {
                "id1": 1,
                "id2": 1,
                "name": "Grzegorz",
                "dt": datetime(2017, 1, 1),
                "ts": datetime(2018, 1, 1, 12, 34, 56),
                "score": 26.7,
                "likes": 123234234345,
                "active": True,
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": False,
                        "changed": {
                            "dt": {"df": "2017-01-01", "ref": "2018-01-01"},
                            "score": {"df": "26.7", "ref": "26.9"},
                        },
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id1": 2,
                "id2": 1,
                "name": "Tim",
                "dt": datetime(2018, 1, 1),
                "ts": datetime(2018, 2, 1, 12, 34, 56),
                "score": 36.7,
                "likes": 54545,
                "active": True,
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": True,
                        "changed": {
                            "name": {"df": "Tim"},
                            "dt": {"df": "2018-01-01"},
                            "ts": {"df": "2018-02-01 12:34:56"},
                            "score": {"df": "36.7"},
                            "likes": {"df": "54545"},
                            "active": {"df": "true"},
                        },
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id1": 3,
                "id2": 1,
                "name": "Mike",
                "dt": datetime(2019, 1, 1),
                "ts": datetime(2018, 3, 1, 12, 34, 56),
                "score": 46.7,
                "likes": 5667888989,
                "active": False,
                compare_status_column: None,
            },
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


@pytest.mark.parametrize("excluded_column", ["x.y z.", "`x.y z.`"])
def test_compare_datasets_with_excluded_column_name_containing_dots(spark: SparkSession, excluded_column: str):
    # The excluded column is still selected into the output; a dot in its name used to be read as a field path.
    # The back-quoted spelling must match the plain column name, or the column would be compared instead.
    df = spark.createDataFrame([[1, "a", 10], [2, "b", 20]], "id long, name string, `x.y z.` int")
    df_ref = spark.createDataFrame([[1, "a", 99], [2, "c", 20]], "id long, name string, `x.y z.` int")

    condition, apply = compare_datasets(
        columns=["id"], ref_columns=["id"], ref_df_name="df_ref", exclude_columns=[excluded_column]
    )
    rows = apply(df, spark, {"df_ref": df_ref}).select("id", "`x.y z.`", condition).orderBy("id").collect()

    assert [(row[0], row[1]) for row in rows] == [(1, 10), (2, 20)]
    assert rows[0][2] is None  # the only difference is in the excluded column
    assert '"name"' in rows[1][2]


@pytest.mark.parametrize(
    "options",
    [{}, {"row_filter": "id > 0"}, {"abs_tolerance": 0.5}, {"raise_on_duplicate_keys": True}],
    ids=["lazy_pairing", "exact_value_pairing", "tolerance", "unique_keys"],
)
def test_compare_datasets_with_compared_column_name_containing_dots(spark: SparkSession, options: dict):
    # A compared column is referenced while pairing, joining and diffing rows; a dot in its name used to be read
    # as a field path on every one of those paths.
    df = spark.createDataFrame([[1, 10], [2, 20]], "id long, `x.y z.` int")
    df_ref = spark.createDataFrame([[1, 10], [2, 25]], "id long, `x.y z.` int")

    condition, apply = compare_datasets(columns=["id"], ref_columns=["id"], ref_df_name="df_ref", **options)
    rows = apply(df, spark, {"df_ref": df_ref}).select("id", "`x.y z.`", condition).orderBy("id").collect()

    assert [(row[0], row[1]) for row in rows] == [(1, 10), (2, 20)]
    assert rows[0][2] is None
    assert json.loads(rows[1][2])["changed"] == {"x.y z.": {"df": "20", "ref": "25"}}


def test_compare_datasets_with_diff_col_names_and_check_missing(spark: SparkSession, set_utc_timezone):
    schema = "id1 long, id2 long, name string, dt date, ts timestamp, score float, likes bigint, active boolean"

    df = spark.createDataFrame(
        [
            [1, 1, "Grzegorz", datetime(2017, 1, 1), datetime(2018, 1, 1, 12, 34, 56), 26.7, 123234234345, True],
            # extra row
            [2, 1, "Tim", datetime(2018, 1, 1), datetime(2018, 2, 1, 12, 34, 56), 36.7, 54545, True],
            [3, 1, "Mike", datetime(2019, 1, 1), datetime(2018, 3, 1, 12, 34, 56), 46.7, 5667888989, False],
        ],
        schema,
    )

    schema_ref = "id1_ref long, id2_ref long, name string, dt date, ts timestamp, score float, likes bigint, active boolean, extra string"
    df_ref = spark.createDataFrame(
        [
            # diff in dt and score
            [1, 1, "Grzegorz", datetime(2018, 1, 1), datetime(2018, 1, 1, 12, 34, 56), 26.9, 123234234345, True, "a"],
            # no diff
            [3, 1, "Mike", datetime(2019, 1, 1), datetime(2018, 3, 1, 12, 34, 56), 1.7, 5667888989, False, "b"],
            # missing record
            [2, 2, "Timmy", datetime(2018, 1, 1), datetime(2018, 2, 1, 12, 34, 56), 36.7, 8754857845, True, "c"],
        ],
        schema_ref,
    )

    columns = [F.col("id1"), F.col("id2")]
    # ref columns having different name than columns
    ref_columns = [F.col("id1_ref"), F.col("id2_ref")]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=ref_columns,
        ref_df_name="df_ref",
        check_missing_records=True,
        exclude_columns=[F.col("score")],
    )

    actual: DataFrame = apply(df, spark, {"df_ref": df_ref})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {
                "id1": 1,
                "id2": 1,
                "name": "Grzegorz",
                "dt": datetime(2017, 1, 1),
                "ts": datetime(2018, 1, 1, 12, 34, 56),
                "score": 26.7,
                "likes": 123234234345,
                "active": True,
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": False,
                        "changed": {
                            "dt": {"df": "2017-01-01", "ref": "2018-01-01"},
                        },
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id1": 3,
                "id2": 1,
                "name": "Mike",
                "dt": datetime(2019, 1, 1),
                "ts": datetime(2018, 3, 1, 12, 34, 56),
                "score": 46.7,
                "likes": 5667888989,
                "active": False,
                compare_status_column: None,
            },
            {
                "id1": 2,
                "id2": 2,
                "name": None,
                "dt": None,
                "ts": None,
                "score": None,
                "likes": None,
                "active": None,
                compare_status_column: json.dumps(
                    {
                        "row_missing": True,
                        "row_extra": False,
                        "changed": {
                            "name": {"ref": "Timmy"},
                            "dt": {"ref": "2018-01-01"},
                            "ts": {"ref": "2018-02-01 12:34:56"},
                            "likes": {"ref": "8754857845"},
                            "active": {"ref": "true"},
                        },
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id1": 2,
                "id2": 1,
                "name": "Tim",
                "dt": datetime(2018, 1, 1),
                "ts": datetime(2018, 2, 1, 12, 34, 56),
                "score": 36.7,
                "likes": 54545,
                "active": True,
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": True,
                        "changed": {
                            "name": {"df": "Tim"},
                            "dt": {"df": "2018-01-01"},
                            "ts": {"df": "2018-02-01 12:34:56"},
                            "likes": {"df": "54545"},
                            "active": {"df": "true"},
                        },
                    },
                    separators=(",", ":"),
                ),
            },
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_dataset_compare_ref_as_table_and_skip_map_col(spark: SparkSession, set_utc_timezone, make_schema, make_random):
    schema = (
        "id1 long, id2 long, name string, dt date, ts timestamp, score float, likes bigint, active boolean, "
        "extra string, extra_map: map<string, string>"
    )

    df = spark.createDataFrame(
        [
            [
                1,
                1,
                "Pawel",
                datetime(2017, 1, 1),
                datetime(2018, 1, 1, 12, 34, 56),
                26.7,
                123234234345,
                True,
                "a",
                {"key1": "value1"},
            ],
            # extra row
            [
                2,
                1,
                "Tom",
                datetime(2018, 1, 1),
                datetime(2018, 2, 1, 12, 34, 56),
                36.7,
                54545,
                True,
                "b",
                {"key2": "value2"},
            ],
            [
                3,
                1,
                "Mike",
                datetime(2019, 1, 1),
                datetime(2018, 3, 1, 12, 34, 56),
                46.7,
                5667888989,
                False,
                "c",
                {"key3": "value3"},
            ],
        ],
        schema,
    )

    schema_ref = (
        "id1 long, id2 long, name string, dt date, ts timestamp, score float, likes bigint, active boolean, "
        "extra_map: map<string, string>"
    )
    df_ref = spark.createDataFrame(
        [
            # diff in dt and score
            [
                1,
                1,
                "Pawel",
                datetime(2018, 1, 1),
                datetime(2018, 1, 1, 12, 34, 56),
                26.9,
                123234234345,
                True,
                {"key": "value"},
            ],
            # no diff
            [
                3,
                1,
                "Mike",
                datetime(2019, 1, 1),
                datetime(2018, 3, 1, 12, 34, 56),
                46.7,
                5667888989,
                False,
                {"key": "value"},
            ],
            # missing record
            [
                2,
                2,
                "Timmy",
                datetime(2018, 1, 1),
                datetime(2018, 2, 1, 12, 34, 56),
                36.7,
                8754857845,
                True,
                {"key": "value"},
            ],
        ],
        schema_ref,
    )

    catalog_name = TEST_CATALOG
    ref_table_schema = make_schema(catalog_name=catalog_name)
    ref_table = f"{catalog_name}.{ref_table_schema.name}.t{make_random(10).lower()}"
    df_ref.write.saveAsTable(ref_table)

    columns = ["id1", "id2"]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=columns,
        ref_table=ref_table,
        check_missing_records=False,
    )

    actual: DataFrame = apply(df, spark, {})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {
                "id1": 1,
                "id2": 1,
                "name": "Pawel",
                "dt": datetime(2017, 1, 1),
                "ts": datetime(2018, 1, 1, 12, 34, 56),
                "score": 26.7,
                "likes": 123234234345,
                "active": True,
                "extra": "a",
                "extra_map": {"key1": "value1"},
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": False,
                        "changed": {
                            "dt": {"df": "2017-01-01", "ref": "2018-01-01"},
                            "score": {"df": "26.7", "ref": "26.9"},
                        },
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id1": 2,
                "id2": 1,
                "name": "Tom",
                "dt": datetime(2018, 1, 1),
                "ts": datetime(2018, 2, 1, 12, 34, 56),
                "score": 36.7,
                "likes": 54545,
                "active": True,
                "extra": "b",
                "extra_map": {"key2": "value2"},
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": True,
                        "changed": {
                            "name": {"df": "Tom"},
                            "dt": {"df": "2018-01-01"},
                            "ts": {"df": "2018-02-01 12:34:56"},
                            "score": {"df": "36.7"},
                            "likes": {"df": "54545"},
                            "active": {"df": "true"},
                        },
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id1": 3,
                "id2": 1,
                "name": "Mike",
                "dt": datetime(2019, 1, 1),
                "ts": datetime(2018, 3, 1, 12, 34, 56),
                "score": 46.7,
                "likes": 5667888989,
                "active": False,
                "extra": "c",
                "extra_map": {"key3": "value3"},
                compare_status_column: None,
            },
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected)


@pytest.mark.parametrize(
    "schema, value, ref_schema, ref_value",
    [
        ("id int, value string", "source", "id int, value map<string, string>", {"key": "reference"}),
        ("id int, value map<string, string>", {"key": "source"}, "id int, value string", "reference"),
    ],
)
def test_dataset_compare_skips_map_col_from_either_schema(
    spark: SparkSession, schema: str, value: Any, ref_schema: str, ref_value: Any
):
    df = spark.createDataFrame([[1, value]], schema)
    ref_df = spark.createDataFrame([[1, ref_value]], ref_schema)
    condition, apply = compare_datasets(columns=["id"], ref_columns=["id"], ref_df_name="ref_df")

    actual = apply(df, spark, {"ref_df": ref_df}).select(*df.columns, condition)
    expected = spark.createDataFrame([[1, value, None]], f"{schema}, {get_column_name_or_alias(condition)} string")

    assertDataFrameEqual(actual, expected)


@pytest.mark.parametrize("duplicate_side", ["source", "reference"])
@pytest.mark.parametrize("duplicate_key", [1, None])
def test_compare_datasets_rejects_duplicate_matching_keys(
    spark: SparkSession, duplicate_side: str, duplicate_key: int | None
):
    duplicate_rows = [(duplicate_key, "A"), (duplicate_key, "B")]
    unique_rows = [(duplicate_key, "A")]
    df = spark.createDataFrame(duplicate_rows if duplicate_side == "source" else unique_rows, "id int, value string")
    ref_df = spark.createDataFrame(
        duplicate_rows if duplicate_side == "reference" else unique_rows, "id int, value string"
    )
    _, apply = compare_datasets(columns=["id"], ref_columns=["id"], ref_df_name="ref_df", raise_on_duplicate_keys=True)

    with pytest.raises(
        InvalidParameterError,
        match=rf"The {duplicate_side} dataset contains duplicate matching keys for columns: id\.",
    ):
        apply(df, spark, {"ref_df": ref_df})


@pytest.mark.parametrize("raise_on_duplicate_keys", [False, True])
def test_compare_datasets_allows_duplicate_null_keys_when_null_safe_matching_disabled(
    spark: SparkSession, raise_on_duplicate_keys: bool
):
    df = spark.createDataFrame([(None, "A"), (None, "B")], "id int, value string")
    _, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        null_safe_row_matching=False,
        raise_on_duplicate_keys=raise_on_duplicate_keys,
    )

    assert apply(df, spark, {"ref_df": df}).count() == 2


def test_compare_datasets_is_lazy_by_default(spark: SparkSession):
    df = spark.range(1).select(F.raise_error("comparison was evaluated").cast("int").alias("id"))
    _, apply = compare_datasets(columns=["id"], ref_columns=["id"], ref_df_name="ref_df")

    # Building the comparison plan must not evaluate either dataset's matching keys.
    actual = apply(df, spark, {"ref_df": df})

    assert actual.columns[0] == "id"


def test_compare_datasets_preserves_input_column_order(spark: SparkSession):
    schema = "name string, id int, tags map<string, string>, value string"
    df = spark.createDataFrame([("a", 1, {"k": "v"}, "x")], schema)
    ref_df = df.withColumnRenamed("name", "ref_name")
    _, apply = compare_datasets(columns=["id"], ref_columns=["id"], ref_df_name="ref_df")

    actual = apply(df, spark, {"ref_df": ref_df})

    assert actual.columns[: len(df.columns)] == df.columns


def test_compare_datasets_pairs_duplicate_keys_by_compared_values(spark: SparkSession):
    df = spark.createDataFrame([(1, "A"), (1, "B")], "id int, value string")
    ref_df = spark.createDataFrame([(1, "A"), (1, "C")], "id int, value string")
    condition, apply = compare_datasets(columns=["id"], ref_columns=["id"], ref_df_name="ref_df")

    actual = {
        row["value"]: row["violation"]
        for row in apply(df, spark, {"ref_df": ref_df}).select("value", condition.alias("violation")).collect()
    }

    assert actual["A"] is None
    assert json.loads(actual["B"]) == {
        "row_missing": False,
        "row_extra": False,
        "changed": {"value": {"df": "B", "ref": "C"}},
    }


def test_compare_datasets_filter_excludes_rows_from_duplicate_pairing(spark: SparkSession):
    df = spark.createDataFrame(
        [(1, "A", False), (1, "B", True), (1, "C", None)],
        "id int, value string, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, "B")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("value", condition.alias("violation")).collect()
    actual = {row["value"]: row["violation"] for row in rows}

    assert len(rows) == 3
    assert actual == {"A": None, "B": None, "C": None}


def test_compare_datasets_strict_mode_ignores_duplicate_keys_outside_filter(spark: SparkSession):
    df = spark.createDataFrame(
        [(1, "A", False), (1, "B", True), (1, "C", None)], "id int, value string, in_scope boolean"
    )
    ref_df = spark.createDataFrame([(1, "B")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        raise_on_duplicate_keys=True,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("value", condition.alias("violation")).collect()
    assert len(rows) == 3
    assert all(row["violation"] is None for row in rows)


def test_compare_datasets_strict_mode_rejects_in_scope_duplicate_keys(spark: SparkSession):
    df = spark.createDataFrame([(1, "A", True), (1, "B", True)], "id int, value string, in_scope boolean")
    ref_df = spark.createDataFrame([(1, "B")], "id int, value string")
    _, apply = compare_datasets(
        columns=["id"], ref_columns=["id"], ref_df_name="ref_df", row_filter="in_scope", raise_on_duplicate_keys=True
    )

    with pytest.raises(InvalidParameterError, match="source dataset contains duplicate matching keys"):
        apply(df, spark, {"ref_df": ref_df})


def test_compare_datasets_filter_preserves_missing_reference_rows(spark: SparkSession):
    # A filtered source row (id=1) is still present in the source, so it must pair with its reference
    # counterpart (violation suppressed) rather than splitting into a phantom "missing" row. A reference
    # key that is genuinely absent from the source (id=2) must still be reported as missing (issue #1504).
    df = spark.createDataFrame([(1, "A", False)], "id int, value string, in_scope boolean")
    ref_df = spark.createDataFrame([(1, "B"), (2, "C")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        check_missing_records=True,
    )

    result = apply(df, spark, {"ref_df": ref_df})
    actual = result.select("id", "value", "in_scope", condition.alias("violation")).collect()
    excluded_row = next(row for row in actual if row["id"] == 1)
    missing_row = next(row for row in actual if row["id"] == 2)

    assert len(actual) == 2
    # The filtered source row pairs with reference id=1 and is not reported as missing.
    assert excluded_row["in_scope"] is False
    assert excluded_row["violation"] is None
    # The reference-only row (id=2) is still reported as missing.
    assert missing_row["in_scope"] is None
    assert json.loads(missing_row["violation"]) == {
        "row_missing": True,
        "row_extra": False,
        "changed": {"value": {"ref": "C"}},
    }


@pytest.mark.parametrize("excluded_scope", [False, None])
def test_compare_datasets_filter_reports_surplus_reference_with_duplicate_key(
    spark: SparkSession, excluded_scope: bool | None
):
    df = spark.createDataFrame([(1, "X", True), (1, "Z", excluded_scope)], "id int, value string, in_scope boolean")
    ref_df = spark.createDataFrame([(1, "X"), (1, "X")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        check_missing_records=True,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("value", "in_scope", condition.alias("violation")).collect()
    assert len(rows) == 3
    assert next(row for row in rows if row["in_scope"] is True)["violation"] is None
    assert next(row for row in rows if row["value"] == "Z")["violation"] is None
    assert json.loads(next(row for row in rows if row["value"] is None)["violation"]) == {
        "row_missing": True,
        "row_extra": False,
        "changed": {"value": {"ref": "X"}},
    }


def test_compare_datasets_filter_reports_surplus_reference_without_compared_columns(spark: SparkSession):
    df = spark.createDataFrame([(1, True), (1, False)], "id int, in_scope boolean")
    ref_df = spark.createDataFrame([(1,), (1,)], "id int")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        check_missing_records=True,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("in_scope", condition.alias("violation")).collect()
    assert len(rows) == 3
    assert all(row["violation"] is None for row in rows if row["in_scope"] is not None)
    assert json.loads(next(row for row in rows if row["in_scope"] is None)["violation"])["row_missing"] is True


def test_compare_datasets_filter_duplicate_keys_preserves_exact_matches(spark: SparkSession):
    df = spark.createDataFrame([(1, "B", True), (1, "A", False)], "id int, value string, in_scope boolean")
    ref_df = spark.createDataFrame([(1, "A"), (1, "B")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
    )

    result = apply(df, spark, {"ref_df": ref_df})
    actual = result.select("value", "in_scope", condition.alias("violation")).collect()
    in_scope_row = next(row for row in actual if row["in_scope"] is True)
    excluded_row = next(row for row in actual if row["in_scope"] is False)

    assert len(actual) == 2
    assert in_scope_row["violation"] is None
    assert excluded_row["violation"] is None


def test_compare_datasets_filter_compares_residual_in_scope_rows_to_full_reference(spark: SparkSession):
    df = spark.createDataFrame(
        [(1, "X", True), (1, "X", True), (1, "Y", False)],
        "id int, value string, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, "X"), (1, "Y")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        check_missing_records=True,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("value", "in_scope", condition.alias("violation")).collect()
    in_scope_rows = [row for row in rows if row["in_scope"] is True]

    assert len(rows) == 3
    assert sum(row["violation"] is None for row in in_scope_rows) == 1
    assert {
        json.loads(row["violation"])["changed"]["value"]["ref"] for row in in_scope_rows if row["violation"] is not None
    } == {"Y"}
    assert next(row for row in rows if row["in_scope"] is False)["violation"] is None


def test_compare_datasets_filter_prioritizes_tolerant_in_scope_match(spark: SparkSession):
    df = spark.createDataFrame([(1, 1.05, True), (1, 1.0, False)], "id int, value double, in_scope boolean")
    ref_df = spark.createDataFrame([(1, 1.0)], "id int, value double")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        abs_tolerance=0.1,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("in_scope", condition.alias("violation")).collect()

    assert len(rows) == 2
    assert all(row["violation"] is None for row in rows)


def test_compare_datasets_filter_tolerant_match_survives_interleaved_values(spark: SparkSession):
    # Regression (#1504 follow-up): residual pairing ranks rows by their compared values so the n-th
    # source row pairs with the n-th reference row. Ordering numeric values by their string cast sorted
    # "10.0" before "2.0", reordering the two sides differently and pairing 2.0<->9.7 and 10.0<->2.3 --
    # both flagged even though each in-scope row is within abs_tolerance of a reference partner
    # (2.0~2.3, 10.0~9.7). Native numeric ordering keeps the sides aligned so neither is flagged.
    df = spark.createDataFrame(
        [(1, 2.0, True), (1, 10.0, True)],
        "id int, value double, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, 2.3), (1, 9.7)], "id int, value double")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        abs_tolerance=0.5,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("in_scope", condition.alias("violation")).collect()

    assert len(rows) == 2
    assert all(row["violation"] is None for row in rows)


def test_compare_datasets_unfiltered_tolerant_match_survives_interleaved_values(spark: SparkSession):
    # The native-numeric ordering fix also feeds the unfiltered positional path (no row_filter), which
    # orders duplicate-key rows purely by their compared values. With the old string cast, "10.0" < "2.0"
    # reordered the two sides and mispaired 2.0<->9.7 and 10.0<->2.3 -- flagging both rows even though each
    # is within abs_tolerance of a reference partner (2.0~2.3, 10.0~9.7). Native ordering keeps them aligned.
    df = spark.createDataFrame([(1, 2.0), (1, 10.0)], "id int, value double")
    ref_df = spark.createDataFrame([(1, 2.3), (1, 9.7)], "id int, value double")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        abs_tolerance=0.5,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select(condition.alias("violation")).collect()

    assert len(rows) == 2
    assert all(row["violation"] is None for row in rows)


def test_compare_datasets_strict_mode_non_null_safe_excludes_null_keys_from_uniqueness(spark: SparkSession):
    # Strict mode (raise_on_duplicate_keys=True) + null_safe_row_matching=False + row_filter: null matching
    # keys are dropped before the scope-aware uniqueness aggregation, so two in-scope null-key rows are not
    # counted as duplicate keys and do NOT raise. The non-null in-scope key stays unique and matches exactly.
    df = spark.createDataFrame(
        [(1, "A", True), (None, "B", True), (None, "C", True)],
        "id int, value string, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, "A")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        null_safe_row_matching=False,
        raise_on_duplicate_keys=True,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("id", condition.alias("violation")).collect()

    assert len(rows) == 3  # no InvalidParameterError: null-key in-scope rows are excluded from the check
    assert next(row for row in rows if row["id"] == 1)["violation"] is None


def test_compare_datasets_null_filter_present_row_with_diff_is_suppressed(spark: SparkSession):
    # A present source row whose row_filter evaluates to NULL (in_scope is NULL) is treated as out-of-scope
    # and suppressed even when it genuinely differs from its reference on a compared column:
    # (row_missing | filter_col) & ~all_is_ok -> NULL & True -> NULL. An in-scope row with a real diff is
    # still flagged. Guards the intended behavior change from `filter_col.isNull() | filter_col`.
    df = spark.createDataFrame(
        [(1, "A", True), (2, "X", None)],
        "id int, value string, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, "B"), (2, "Y")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("id", condition.alias("violation")).collect()
    null_filter_row = next(row for row in rows if row["id"] == 2)
    in_scope_row = next(row for row in rows if row["id"] == 1)

    # NULL-evaluating filter suppresses the change on the present row, despite value X != ref Y.
    assert null_filter_row["violation"] is None
    # The genuinely in-scope diff is still reported.
    assert json.loads(in_scope_row["violation"])["changed"]["value"] == {"df": "A", "ref": "B"}


def test_compare_datasets_filter_default_drops_surplus_reference(spark: SparkSession):
    # With check_missing_records unset (default False), a surplus reference row on a filtered exact-value
    # pairing key must be silently dropped, not surfaced as missing. The single in-scope X pairs with one
    # reference X; the extra reference X does not appear in the output.
    df = spark.createDataFrame([(1, "X", True)], "id int, value string, in_scope boolean")
    ref_df = spark.createDataFrame([(1, "X"), (1, "X")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("value", condition.alias("violation")).collect()

    assert len(rows) == 1  # the surplus reference row is not reported
    assert rows[0]["violation"] is None


def test_compare_datasets_filter_null_values_not_flagged_without_null_safe_matching(spark: SparkSession):
    # Regression: the filtered exact-value pairing path (triggered by row_filter) groups compared
    # values null-safely, but change detection with null_safe_column_value_matching=False uses `!=`,
    # where NULL != NULL evaluates to NULL (not True). A paired NULL/NULL in-scope row must therefore
    # NOT be reported as a violation, while a genuine value change is still flagged.
    df = spark.createDataFrame(
        [(1, None, True), (1, None, True), (2, "a", True)],
        "id int, value string, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, None), (1, None), (2, "b")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        null_safe_column_value_matching=False,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("id", "value", condition.alias("violation")).collect()

    null_rows = [row for row in rows if row["id"] == 1]
    changed_row = next(row for row in rows if row["id"] == 2)

    assert len(null_rows) == 2
    # NULL == NULL under non-null-safe matching is not a change, so the paired rows carry no violation.
    assert all(row["violation"] is None for row in null_rows)
    # A real difference on the same filtered path is still detected.
    changed = json.loads(changed_row["violation"])["changed"]
    assert changed["value"]["df"] == "a"
    assert changed["value"]["ref"] == "b"


def test_compare_datasets_filter_drops_null_keys_without_null_safe_row_matching(spark: SparkSession):
    # Coverage gap #1: exact-value pairing path (row_filter set) with null_safe_row_matching=False.
    # Null matching keys are dropped before value-group counting, so a null-key in-scope row does not
    # pair with a null-key reference, while a non-null key still pairs exactly.
    df = spark.createDataFrame(
        [(1, "X", True), (None, "Y", True)],
        "id int, value string, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, "X"), (None, "Y")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        null_safe_row_matching=False,
        check_missing_records=True,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("id", "value", condition.alias("violation")).collect()
    matched = next(row for row in rows if row["id"] == 1)
    null_violations = [json.loads(row["violation"]) for row in rows if row["id"] is None and row["violation"]]

    # The non-null key pairs and matches exactly.
    assert matched["violation"] is None
    # The null-key source and reference rows do not match under non-null-safe matching, so they are
    # reported as extra (source) and missing (reference) rather than silently paired.
    assert any(v["row_extra"] for v in null_violations)
    assert any(v["row_missing"] for v in null_violations)


def test_compare_datasets_filter_pairs_null_keys_with_null_safe_row_matching(spark: SparkSession):
    # Coverage gap #2: exact-value pairing path with null matching keys under default null-safe row
    # matching. A null-key in-scope row pairs null-safely with its null-key reference.
    df = spark.createDataFrame(
        [(1, "X", True), (None, "Y", True)],
        "id int, value string, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, "X"), (None, "Y")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
        check_missing_records=True,
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("id", "value", condition.alias("violation")).collect()

    assert len(rows) == 2
    # Both the non-null and the null matching key pair (null-safe) and their values match.
    assert all(row["violation"] is None for row in rows)


def test_compare_datasets_filter_pairs_composite_keys(spark: SparkSession):
    # Coverage gap #3: exact-value pairing path with a composite (multi-column) matching key.
    df = spark.createDataFrame(
        [(1, 10, "X", True), (1, 20, "Y", True), (1, 30, "Z", False)],
        "id int, sub int, value string, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, 10, "X"), (1, 20, "W")], "id int, sub int, value string")
    condition, apply = compare_datasets(
        columns=["id", "sub"],
        ref_columns=["id", "sub"],
        ref_df_name="ref_df",
        row_filter="in_scope",
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("sub", condition.alias("violation")).collect()
    by_sub = {row["sub"]: row for row in rows}

    # (1, 10): X == X exact match on the composite key.
    assert by_sub[10]["violation"] is None
    # (1, 20): Y vs W is a genuine change.
    changed = json.loads(by_sub[20]["violation"])["changed"]["value"]
    assert changed["df"] == "Y"
    assert changed["ref"] == "W"
    # (1, 30) is out of scope and suppressed.
    assert by_sub[30]["violation"] is None


def test_compare_datasets_filter_exact_match_across_multiple_compare_columns(spark: SparkSession):
    # Coverage gap #4: exact-value pairing path grouping on multiple compare columns. Each in-scope
    # row exact-matches the reference row with the same (c1, c2); a residual row still reports its diff.
    df = spark.createDataFrame(
        [(1, "A", "X", True), (1, "A", "Y", True)],
        "id int, c1 string, c2 string, in_scope boolean",
    )
    ref_df = spark.createDataFrame([(1, "A", "X"), (1, "A", "Z")], "id int, c1 string, c2 string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="in_scope",
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("c2", condition.alias("violation")).collect()
    by_c2 = {row["c2"]: row for row in rows}

    # (A, X) exact-matches reference (A, X) across both compared columns.
    assert by_c2["X"]["violation"] is None
    # (A, Y) has no exact reference; it pairs with the remaining reference (A, Z) and reports the c2 diff.
    changed = json.loads(by_c2["Y"]["violation"])["changed"]["c2"]
    assert changed["df"] == "Y"
    assert changed["ref"] == "Z"


@pytest.mark.parametrize("duplicate_key", [1, None])
@pytest.mark.parametrize("compare_values", [False, True])
def test_compare_datasets_pairs_duplicate_keys_without_cartesian_fanout(
    spark: SparkSession, duplicate_key: int | None, compare_values: bool
):
    df = spark.createDataFrame([(duplicate_key, "A"), (duplicate_key, "B")], "id int, value string")
    ref_df = spark.createDataFrame([(duplicate_key, "B"), (duplicate_key, "A")], "id int, value string")
    if not compare_values:
        df, ref_df = df.select("id"), ref_df.select("id")
    condition, apply = compare_datasets(columns=["id"], ref_columns=["id"], ref_df_name="ref_df")

    actual = apply(df, spark, {"ref_df": ref_df}).select(*df.columns, condition.alias("violation"))

    assert actual.count() == 2
    assert all(row["violation"] is None for row in actual.collect())


@pytest.mark.parametrize("duplicate_key", [1, None])
@pytest.mark.parametrize("duplicate_side", ["source", "reference"])
def test_compare_datasets_reports_unpaired_duplicate(
    spark: SparkSession, duplicate_key: int | None, duplicate_side: str
):
    df = spark.createDataFrame([(duplicate_key, "A"), (duplicate_key, "B")], "id int, value string")
    ref_df = spark.createDataFrame([(duplicate_key, "A")], "id int, value string")
    if duplicate_side == "reference":
        df, ref_df = ref_df, df
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        check_missing_records=True,
    )

    actual = {
        row["value"]: row["violation"]
        for row in apply(df, spark, {"ref_df": ref_df}).select("value", condition.alias("violation")).collect()
    }

    assert len(actual) == 2
    assert actual["A"] is None
    assert json.loads(actual["B" if duplicate_side == "source" else None]) == {
        "row_missing": duplicate_side == "reference",
        "row_extra": duplicate_side == "source",
        "changed": {"value": {"df" if duplicate_side == "source" else "ref": "B"}},
    }


def test_dataset_compare_with_no_columns_to_compare_and_check_missing(spark: SparkSession):
    schema = "id long"

    df = spark.createDataFrame([[1]], schema)
    df_ref = spark.createDataFrame([[1]], schema)
    columns = ["id"]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=columns,
        ref_df_name="df_ref",
        check_missing_records=True,
    )

    actual: DataFrame = apply(df, spark, {"df_ref": df_ref})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {
                "id": 1,
                compare_status_column: None,
            },
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected)


def test_dataset_compare_with_empty_ref_and_check_missing(spark: SparkSession):
    schema = "id long, name string"

    df = spark.createDataFrame([[1, "Marcin"]], schema)
    df_ref = spark.createDataFrame([[None, "Marcin"]], schema)
    columns = ["id"]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=columns,
        ref_df_name="df_ref",
        check_missing_records=True,
    )

    actual: DataFrame = apply(df, spark, {"df_ref": df_ref})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {
                "id": 1,
                "name": "Marcin",
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": True,
                        "changed": {"name": {"df": "Marcin"}},
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id": None,
                "name": None,
                compare_status_column: json.dumps(
                    {
                        "row_missing": True,
                        "row_extra": False,
                        "changed": {"name": {"ref": "Marcin"}},
                    },
                    separators=(",", ":"),
                ),
            },
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_dataset_compare_with_empty_df_and_check_missing(spark: SparkSession):
    schema = "id long, id2 long, name string"

    df = spark.createDataFrame([[None, 1, "Marcin"]], schema)
    df_ref = spark.createDataFrame([[1, 1, "Marcin"]], schema)
    columns = ["id", "id2"]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=columns,
        ref_df_name="df_ref",
        check_missing_records=True,
    )

    actual: DataFrame = apply(df, spark, {"df_ref": df_ref})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {
                "id": 1,
                "id2": 1,
                "name": None,
                compare_status_column: json.dumps(
                    {
                        "row_missing": True,
                        "row_extra": False,
                        "changed": {"name": {"ref": "Marcin"}},
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id": None,
                "id2": 1,
                "name": "Marcin",
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": True,
                        "changed": {"name": {"df": "Marcin"}},
                    },
                    separators=(",", ":"),
                ),
            },
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_dataset_compare_with_empty_df_and_ref(spark: SparkSession):
    schema = "id long, name: string"

    df = spark.createDataFrame([[None, "Marcin"]], schema)
    df_ref = spark.createDataFrame([[None, "Marcin"]], schema)
    columns = ["id"]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=columns,
        ref_df_name="df_ref",
        check_missing_records=True,
    )

    actual: DataFrame = apply(df, spark, {"df_ref": df_ref})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {
                "id": None,
                "name": "Marcin",
                compare_status_column: None,
            },
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected)


@pytest.mark.parametrize("raise_on_duplicate_keys", [False, True])
def test_compare_datasets_matches_null_matching_key_on_both_sides(spark: SparkSession, raise_on_duplicate_keys: bool):
    # Regression: a single null-value matching key present on both sides matches via null-safe equality.
    # It must be reported as a value change, not as a row that is simultaneously missing and extra, and
    # the lazy (default) and eager (raise_on_duplicate_keys=True) paths must agree on the same input.
    df = spark.createDataFrame([(None, "X")], "id int, value string")
    ref_df = spark.createDataFrame([(None, "Y")], "id int, value string")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        check_missing_records=True,
        raise_on_duplicate_keys=raise_on_duplicate_keys,
    )

    actual = apply(df, spark, {"ref_df": ref_df}).select(*df.columns, condition.alias("violation"))
    rows = actual.collect()

    assert len(rows) == 1
    assert json.loads(rows[0]["violation"]) == {
        "row_missing": False,
        "row_extra": False,
        "changed": {"value": {"df": "X", "ref": "Y"}},
    }


def test_dataset_compare_unsorted_df_columns(spark: SparkSession):
    schema = "id1 long, id2 long, name string"

    df = spark.createDataFrame(
        [
            [1, 1, None],
            [1, None, None],
        ],
        schema,
    )

    schema_ref = "name string, id1 long, id2 long"

    df_ref = spark.createDataFrame(
        [
            [None, 1, 1],
            [None, 1, None],
        ],
        schema_ref,
    )

    columns = ["id1", "id2"]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=columns,  # columns are matched by position, so the order of columns must align exactly
        ref_df_name="df_ref",
        check_missing_records=True,
    )

    actual: DataFrame = apply(df, spark, {"df_ref": df_ref})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {"id1": 1, "id2": 1, "name": None, compare_status_column: None},
            {"id1": 1, "id2": None, "name": None, compare_status_column: None},
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_compare_dataset_disabled_null_safe_row_matching(spark: SparkSession):
    schema = "id1 long, id2 long, name string"

    df = spark.createDataFrame(
        [
            [1, 1, None],
            [2, 2, 2],
            [3, 3, None],
            [1, None, "val1"],
        ],
        schema,
    )

    df_ref = spark.createDataFrame(
        [
            [1, 1, None],
            [2, 2, None],
            [3, 3, 3],
            [1, None, "val2"],
        ],
        schema,
    )

    columns = ["id1", "id2"]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=columns,  # columns are matched by position, so the order of columns must align exactly
        ref_df_name="df_ref",
        check_missing_records=True,
        null_safe_row_matching=False,
        null_safe_column_value_matching=True,
    )

    actual: DataFrame = apply(df, spark, {"df_ref": df_ref})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {
                "id1": 1,
                "id2": None,
                "name": None,
                compare_status_column: json.dumps(
                    {
                        "row_missing": True,
                        "row_extra": False,
                        "changed": {"name": {"ref": "val2"}},
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id1": 2,
                "id2": 2,
                "name": 2,
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": False,
                        "changed": {"name": {"df": "2"}},
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id1": 3,
                "id2": 3,
                "name": None,
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": False,
                        "changed": {"name": {"ref": "3"}},
                    },
                    separators=(",", ":"),
                ),
            },
            {
                "id1": 1,
                "id2": None,
                "name": "val1",
                compare_status_column: json.dumps(
                    {
                        "row_missing": False,
                        "row_extra": True,
                        "changed": {"name": {"df": "val1"}},
                    },
                    separators=(",", ":"),
                ),
            },
            {"id1": 1, "id2": 1, "name": None, compare_status_column: None},
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_compare_dataset_disabled_null_safe_column_value_matching(spark: SparkSession):
    schema = "id long, name string"

    df = spark.createDataFrame(
        [
            [1, "val1"],
            [2, "val2"],
            [3, None],
        ],
        schema,
    )

    df_ref = spark.createDataFrame(
        [
            [1, None],  # should not show any diff in the name
            [2, "val2"],
            [3, "val3"],
        ],
        schema,
    )

    columns = ["id"]

    condition, apply = compare_datasets(
        columns=columns,
        ref_columns=columns,
        ref_df_name="df_ref",
        check_missing_records=True,
        null_safe_column_value_matching=False,
    )

    actual: DataFrame = apply(df, spark, {"df_ref": df_ref})
    actual = actual.select(*df.columns, condition)

    compare_status_column = get_column_name_or_alias(condition)
    expected_schema = f"{schema}, {compare_status_column} string"

    expected = spark.createDataFrame(
        [
            {
                "id": 1,
                "name": "val1",
                compare_status_column: None,
            },
            {
                "id": 2,
                "name": "val2",
                compare_status_column: None,
            },
            {
                "id": 3,
                "name": None,
                compare_status_column: None,
            },
        ],
        expected_schema,
    )

    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_data_fresh_per_time_window(spark: SparkSession, set_utc_timezone):
    schedule_schema = "a timestamp, b long"
    data_time = datetime(second=0, minute=59, hour=9, day=31, month=7, year=2025)
    # 2 records in first 2 min window: [base_time - 0, -1]
    first_window = [data_time - timedelta(minutes=i) for i in range(0, 2)]
    # 1 records in second 2 min window: [base_time - 2]
    second_window = [data_time - timedelta(minutes=i) for i in range(2, 3)]
    # 4 records in third 2 min window: [base_time - 4, -4.5, -5, -5.5]
    third_window = list(
        itertools.chain.from_iterable(
            [
                (data_time - timedelta(minutes=i, seconds=-30), data_time - timedelta(minutes=i, seconds=0))
                for i in range(4, 6)
            ]
        )
    )
    # 1 record in last window: [base_time - 6] which is not in the lookback window time range
    last_window = [data_time - timedelta(minutes=i) for i in range(6, 7)]
    timestamps = first_window + second_window + third_window + last_window
    values = list(range(1, len(timestamps) + 1))
    data = list(zip(timestamps, values))
    df = spark.createDataFrame(data, schedule_schema)

    condition, apply_method = is_data_fresh_per_time_window(
        column="a",
        window_minutes=2,
        min_records_per_window=2,
        lookback_windows=3,  # cover the whole period
        curr_timestamp=F.lit(data_time + timedelta(minutes=1)),  # 2023-01-01 00:01:00
        row_filter="b > 1",
    )
    actual: DataFrame = apply_method(df)

    actual = actual.select("a", "b", condition)
    condition_column = get_column_name_or_alias(condition)
    expected_schema = f"{schedule_schema}, {condition_column} string"

    expected = spark.createDataFrame(
        [
            {
                "a": datetime(2025, 7, 31, 9, 59, 0),
                "b": 1,
                condition_column: None,
            },
            {
                "a": datetime(2025, 7, 31, 9, 58, 0),
                "b": 2,
                # this is because we filtered the record 2025-07-31 09:59:00
                condition_column: "Data arrival completeness check failed: only 1 records found in 2-minute interval starting at 2025-07-31 09:58:00 and ending at 2025-07-31 10:00:00, expected at least 2 records",
            },
            {
                "a": datetime(2025, 7, 31, 9, 57, 0),
                "b": 3,
                condition_column: "Data arrival completeness check failed: only 1 records found in 2-minute interval starting at 2025-07-31 09:56:00 and ending at 2025-07-31 09:58:00, expected at least 2 records",
            },
            {
                "a": datetime(2025, 7, 31, 9, 55, 30),
                "b": 4,
                condition_column: None,
            },
            {
                "a": datetime(2025, 7, 31, 9, 55, 0),
                "b": 5,
                condition_column: None,
            },
            {
                "a": datetime(2025, 7, 31, 9, 54, 30),
                "b": 6,
                condition_column: None,
            },
            {
                "a": datetime(2025, 7, 31, 9, 54, 0),
                "b": 7,
                condition_column: None,
            },
            {
                "a": datetime(2025, 7, 31, 9, 53, 0),
                "b": 8,
                condition_column: None,
            },
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_data_fresh_per_time_window_with_cutt_off(spark: SparkSession, set_utc_timezone):
    schedule_schema = "a timestamp, b long"
    data_time = datetime(2023, 1, 1, 0, 0, 0)
    # 2 records in first 2 min window: [base_time - 0, -1]
    first_window = [data_time - timedelta(minutes=i) for i in range(0, 2)]
    # 1 records in second 2 min window: [base_time - 2]
    second_window = [data_time - timedelta(minutes=i) for i in range(2, 3)]
    # 4 records in third 2 min window: [base_time - 4, -4.5, -5, -5.5]
    third_window = list(
        itertools.chain.from_iterable(
            [
                (data_time - timedelta(minutes=i, seconds=-30), data_time - timedelta(minutes=i, seconds=0))
                for i in range(4, 6)
            ]
        )
    )
    timestamps = first_window + second_window + third_window
    values = list(range(1, len(timestamps) + 1))
    data = list(zip(timestamps, values))
    df = spark.createDataFrame(data, schedule_schema)

    condition, apply_method = is_data_fresh_per_time_window(
        column="a",
        window_minutes=3,
        min_records_per_window=5,
        lookback_windows=1,  # only look back one window (3 minutes), until 2023-01-01 00:02:00
        curr_timestamp=F.lit(data_time + timedelta(minutes=2)),
    )

    actual: DataFrame = apply_method(df)
    actual = actual.select("a", "b", condition)
    condition_column = get_column_name_or_alias(condition)
    expected_schema = f"{schedule_schema}, {condition_column} string"

    expected = spark.createDataFrame(
        [
            {
                "a": data_time,
                "b": 1,
                condition_column: "Data arrival completeness check failed: only 1 records found in 3-minute interval starting at 2023-01-01 00:00:00 and ending at 2023-01-01 00:03:00, expected at least 5 records",
            },
            {
                "a": data_time - timedelta(minutes=1),
                "b": 2,
                condition_column: "Data arrival completeness check failed: only 1 records found in 3-minute interval starting at 2022-12-31 23:57:00 and ending at 2023-01-01 00:00:00, expected at least 5 records",
            },
            {
                "a": data_time - timedelta(minutes=2),
                "b": 3,
                condition_column: None,
            },
            {
                "a": data_time - timedelta(minutes=4, seconds=-30),
                "b": 4,
                condition_column: None,
            },
            {
                "a": data_time - timedelta(minutes=4, seconds=0),
                "b": 5,
                condition_column: None,
            },
            {
                "a": data_time - timedelta(minutes=5, seconds=-30),
                "b": 6,
                condition_column: None,
            },
            {
                "a": data_time - timedelta(minutes=5, seconds=0),
                "b": 7,
                condition_column: None,
            },
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_data_fresh_per_time_window_check_entire_dataset(spark: SparkSession, set_utc_timezone):
    schedule_schema = "a timestamp, b long"
    data_time = datetime(2023, 1, 1, 0, 0, 0)
    # 2 records in first 2 min window: [base_time - 0, -1]
    first_window = [data_time - timedelta(minutes=i) for i in range(0, 2)]
    # 1 records in second 2 min window: [base_time - 2]
    second_window = [data_time - timedelta(minutes=i) for i in range(2, 3)]
    # 4 records in third 2 min window: [base_time - 4, -4.5, -5, -5.5]
    third_window = list(
        itertools.chain.from_iterable(
            [
                (data_time - timedelta(minutes=i, seconds=-30), data_time - timedelta(minutes=i, seconds=0))
                for i in range(4, 6)
            ]
        )
    )
    timestamps = first_window + second_window + third_window
    values = list(range(1, len(timestamps) + 1))
    data = list(zip(timestamps, values))
    df = spark.createDataFrame(data, schedule_schema)

    condition, apply_method = is_data_fresh_per_time_window(
        column="a",
        window_minutes=3,
        min_records_per_window=4,
        # no lookback, use the entire data
        curr_timestamp=F.lit(data_time + timedelta(minutes=1)),  # 2023-01-01 00:01:00
    )

    actual: DataFrame = apply_method(df)
    actual = actual.select("a", "b", condition)
    condition_column = get_column_name_or_alias(condition)
    expected_schema = f"{schedule_schema}, {condition_column} string"

    expected = spark.createDataFrame(
        [
            {
                "a": data_time,
                "b": 1,
                condition_column: "Data arrival completeness check failed: only 1 records found in 3-minute interval starting at 2023-01-01 00:00:00 and ending at 2023-01-01 00:03:00, expected at least 4 records",
            },
            {
                "a": data_time - timedelta(minutes=1),
                "b": 2,
                condition_column: "Data arrival completeness check failed: only 2 records found in 3-minute interval starting at 2022-12-31 23:57:00 and ending at 2023-01-01 00:00:00, expected at least 4 records",
            },
            {
                "a": data_time - timedelta(minutes=2),
                "b": 3,
                condition_column: "Data arrival completeness check failed: only 2 records found in 3-minute interval starting at 2022-12-31 23:57:00 and ending at 2023-01-01 00:00:00, expected at least 4 records",
            },
            {
                "a": data_time - timedelta(minutes=4, seconds=-30),
                "b": 4,
                condition_column: None,
            },
            {
                "a": data_time - timedelta(minutes=4, seconds=0),
                "b": 5,
                condition_column: None,
            },
            {
                "a": data_time - timedelta(minutes=5, seconds=-30),
                "b": 6,
                condition_column: None,
            },
            {
                "a": data_time - timedelta(minutes=5, seconds=0),
                "b": 7,
                condition_column: None,
            },
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def _gap_violation_message(window_start: str, next_window_start: str) -> str:
    return (
        f"Gap in time series: no data between the window starting at {window_start} "
        f"and the next present window starting at {next_window_start}"
    )


def _trailing_gap_violation_message(window_start: str, current_window_start: str) -> str:
    return (
        f"Gap in time series: no data between the window starting at {window_start} "
        f"and the current time; the current window starts at {current_window_start}"
    )


def test_has_no_gaps_per_time_window(spark: SparkSession, set_utc_timezone):
    schema = "event_date date, val int"
    data = [
        (date(2025, 7, 14), 1),
        (date(2025, 7, 14), 2),  # same daily window as the first row
        (date(2025, 7, 16), 3),  # 2025-07-15 is missing -> gap after 2025-07-14
        (date(2025, 7, 17), 4),  # consecutive with 2025-07-16 -> no gap
        (None, 5),  # null date passes with no violation
    ]
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(column="event_date", window_minutes=1440)
    actual: DataFrame = apply_method(df)
    condition_column = get_column_name_or_alias(condition)
    actual = actual.select("event_date", "val", condition)

    gap_violation = _gap_violation_message

    expected_schema = f"event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {
                "event_date": date(2025, 7, 14),
                "val": 1,
                condition_column: gap_violation("2025-07-14 00:00:00", "2025-07-16 00:00:00"),
            },
            {
                "event_date": date(2025, 7, 14),
                "val": 2,
                condition_column: gap_violation("2025-07-14 00:00:00", "2025-07-16 00:00:00"),
            },
            {"event_date": date(2025, 7, 16), "val": 3, condition_column: None},
            {"event_date": date(2025, 7, 17), "val": 4, condition_column: None},
            {"event_date": None, "val": 5, condition_column: None},
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_non_utc_timezone_dst_crossing(spark: SparkSession):
    original_tz = spark.conf.get("spark.sql.session.timeZone")
    assert original_tz is not None
    spark.conf.set("spark.sql.session.timeZone", "America/New_York")
    try:
        # Daily windows are anchored to UTC epoch boundaries regardless of session timezone, so window
        # starts land at UTC midnight, not local midnight; the DST transition (2025-03-09 02:00 local)
        # only shifts how that UTC instant renders back to a local string, not the window arithmetic.
        raw = spark.createDataFrame(
            [
                ("2025-03-08 20:00:00", 1),  # pre-DST (EST, UTC-5) -> UTC window start 2025-03-09 00:00 UTC
                ("2025-03-10 20:00:00", 2),  # post-DST (EDT, UTC-4) -> UTC window start 2025-03-11 00:00 UTC
            ],
            "ts_str string, val int",
        )
        df = raw.select(F.col("ts_str").cast("timestamp").alias("event_ts"), "val")

        condition, apply_method = has_no_gaps_per_time_window(column="event_ts", window_minutes=1440)
        condition_column = get_column_name_or_alias(condition)
        actual = apply_method(df).select("val", condition)

        expected = spark.createDataFrame(
            [
                {
                    "val": 1,
                    condition_column: _gap_violation_message("2025-03-08 19:00:00", "2025-03-10 20:00:00"),
                },
                {"val": 2, condition_column: None},
            ],
            f"val int, {condition_column} string",
        )
        assertDataFrameEqual(actual, expected, checkRowOrder=False)
    finally:
        spark.conf.set("spark.sql.session.timeZone", original_tz)


def test_has_no_gaps_per_time_window_sub_day_window(spark: SparkSession, set_utc_timezone):
    schema = "event_ts timestamp, val int"
    data = [
        (datetime(2025, 1, 1, 10, 15), 1),  # 10:00 window
        (datetime(2025, 1, 1, 10, 45), 2),  # same 10:00 window
        (datetime(2025, 1, 1, 11, 30), 3),  # 11:00 window, exactly one window after 10:00 -> no gap
        (datetime(2025, 1, 1, 13, 20), 4),  # 13:00 window, 12:00 window missing -> gap after 11:00
    ]
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(column="event_ts", window_minutes=60)
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("event_ts", "val", condition)

    expected_schema = f"event_ts timestamp, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {"event_ts": datetime(2025, 1, 1, 10, 15), "val": 1, condition_column: None},
            {"event_ts": datetime(2025, 1, 1, 10, 45), "val": 2, condition_column: None},
            {
                "event_ts": datetime(2025, 1, 1, 11, 30),
                "val": 3,
                condition_column: _gap_violation_message("2025-01-01 11:00:00", "2025-01-01 13:00:00"),
            },
            {"event_ts": datetime(2025, 1, 1, 13, 20), "val": 4, condition_column: None},
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_multiple_gaps(spark: SparkSession, set_utc_timezone):
    schema = "event_date date, val int"
    data = [
        (date(2025, 7, 14), 1),  # 2025-07-15 missing -> gap to 2025-07-16
        (date(2025, 7, 16), 2),  # 2025-07-17..19 missing -> multi-window gap to 2025-07-20
        (date(2025, 7, 20), 3),  # last present window -> trailing gap is not reported
    ]
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(column="event_date", window_minutes=1440)
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("event_date", "val", condition)

    expected_schema = f"event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {
                "event_date": date(2025, 7, 14),
                "val": 1,
                condition_column: _gap_violation_message("2025-07-14 00:00:00", "2025-07-16 00:00:00"),
            },
            {
                "event_date": date(2025, 7, 16),
                "val": 2,
                condition_column: _gap_violation_message("2025-07-16 00:00:00", "2025-07-20 00:00:00"),
            },
            {"event_date": date(2025, 7, 20), "val": 3, condition_column: None},
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_no_gaps(spark: SparkSession, set_utc_timezone):
    schema = "event_date date, val int"
    data = [(date(2025, 7, 14), 1), (date(2025, 7, 15), 2), (date(2025, 7, 16), 3)]
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(column="event_date", window_minutes=1440)
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("event_date", "val", condition)

    expected_schema = f"event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {"event_date": date(2025, 7, 14), "val": 1, condition_column: None},
            {"event_date": date(2025, 7, 15), "val": 2, condition_column: None},
            {"event_date": date(2025, 7, 16), "val": 3, condition_column: None},
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_single_row(spark: SparkSession, set_utc_timezone):
    schema = "event_date date, val int"
    df = spark.createDataFrame([(date(2025, 7, 14), 1)], schema)

    condition, apply_method = has_no_gaps_per_time_window(column="event_date", window_minutes=1440)
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("event_date", "val", condition)

    expected_schema = f"event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [{"event_date": date(2025, 7, 14), "val": 1, condition_column: None}],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_empty_dataframe(spark: SparkSession, set_utc_timezone):
    schema = "event_date date, val int"
    df = spark.createDataFrame([], schema)

    condition, apply_method = has_no_gaps_per_time_window(column="event_date", window_minutes=1440)
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("event_date", "val", condition)

    expected = spark.createDataFrame([], f"event_date date, val int, {condition_column} string")
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_group_by(spark: SparkSession, set_utc_timezone):
    schema = "device string, event_date date, val int"
    data = [
        ("A", date(2025, 7, 14), 1),  # device A: 2025-07-15 missing -> gap on this boundary row
        ("A", date(2025, 7, 16), 2),
        ("B", date(2025, 7, 14), 3),  # device B: consecutive, no gaps
        ("B", date(2025, 7, 15), 4),
        ("B", date(2025, 7, 16), 5),
    ]
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(column="event_date", window_minutes=1440, group_by=["device"])
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("device", "event_date", "val", condition)

    expected_schema = f"device string, event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {
                "device": "A",
                "event_date": date(2025, 7, 14),
                "val": 1,
                condition_column: _gap_violation_message("2025-07-14 00:00:00", "2025-07-16 00:00:00"),
            },
            {"device": "A", "event_date": date(2025, 7, 16), "val": 2, condition_column: None},
            {"device": "B", "event_date": date(2025, 7, 14), "val": 3, condition_column: None},
            {"device": "B", "event_date": date(2025, 7, 15), "val": 4, condition_column: None},
            {"device": "B", "event_date": date(2025, 7, 16), "val": 5, condition_column: None},
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_group_by_null_key(spark: SparkSession, set_utc_timezone):
    schema = "device string, event_date date, val int"
    df = spark.createDataFrame(
        [
            (None, date(2025, 7, 14), 1),
            (None, date(2025, 7, 16), 2),
        ],
        schema,
    )

    condition, apply_method = has_no_gaps_per_time_window(column="event_date", window_minutes=1440, group_by=["device"])
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("device", "event_date", "val", condition)

    expected_schema = f"device string, event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {
                "device": None,
                "event_date": date(2025, 7, 14),
                "val": 1,
                condition_column: _gap_violation_message("2025-07-14 00:00:00", "2025-07-16 00:00:00"),
            },
            {"device": None, "event_date": date(2025, 7, 16), "val": 2, condition_column: None},
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_group_by_mixed_null_and_named_keys(spark: SparkSession, set_utc_timezone):
    # A batch that mixes a NULL-key group with a named group: the null-safe join must keep each group's
    # gaps isolated (NULL rows must not match the named group's windows, and vice versa).
    schema = "device string, event_date date, val int"
    df = spark.createDataFrame(
        [
            (None, date(2025, 7, 14), 1),  # NULL group: 2025-07-15 missing -> gap on this boundary row
            (None, date(2025, 7, 16), 2),
            ("A", date(2025, 7, 20), 3),  # device A: 2025-07-21 missing -> gap on this boundary row
            ("A", date(2025, 7, 22), 4),
            ("B", date(2025, 7, 14), 5),  # device B: consecutive, no gaps
            ("B", date(2025, 7, 15), 6),
        ],
        schema,
    )

    condition, apply_method = has_no_gaps_per_time_window(column="event_date", window_minutes=1440, group_by=["device"])
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("device", "event_date", "val", condition)

    expected_schema = f"device string, event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {
                "device": None,
                "event_date": date(2025, 7, 14),
                "val": 1,
                condition_column: _gap_violation_message("2025-07-14 00:00:00", "2025-07-16 00:00:00"),
            },
            {"device": None, "event_date": date(2025, 7, 16), "val": 2, condition_column: None},
            {
                "device": "A",
                "event_date": date(2025, 7, 20),
                "val": 3,
                condition_column: _gap_violation_message("2025-07-20 00:00:00", "2025-07-22 00:00:00"),
            },
            {"device": "A", "event_date": date(2025, 7, 22), "val": 4, condition_column: None},
            {"device": "B", "event_date": date(2025, 7, 14), "val": 5, condition_column: None},
            {"device": "B", "event_date": date(2025, 7, 15), "val": 6, condition_column: None},
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_group_by_column_expression(spark: SparkSession, set_utc_timezone):
    schema = "device string, event_date date, val int"
    data = [
        ("A", date(2025, 7, 14), 1),  # device A: 2025-07-15 missing -> gap on this boundary row
        ("A", date(2025, 7, 16), 2),
        ("B", date(2025, 7, 14), 3),  # device B: consecutive, no gaps
        ("B", date(2025, 7, 15), 4),
        ("B", date(2025, 7, 16), 5),
    ]
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(
        column="event_date", window_minutes=1440, group_by=[F.col("device")]
    )
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("device", "event_date", "val", condition)

    expected_schema = f"device string, event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {
                "device": "A",
                "event_date": date(2025, 7, 14),
                "val": 1,
                condition_column: _gap_violation_message("2025-07-14 00:00:00", "2025-07-16 00:00:00"),
            },
            {"device": "A", "event_date": date(2025, 7, 16), "val": 2, condition_column: None},
            {"device": "B", "event_date": date(2025, 7, 14), "val": 3, condition_column: None},
            {"device": "B", "event_date": date(2025, 7, 15), "val": 4, condition_column: None},
            {"device": "B", "event_date": date(2025, 7, 16), "val": 5, condition_column: None},
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_trailing_gap_flagged(spark: SparkSession, set_utc_timezone):
    schema = "event_date date, val int"
    data = [
        (date(2025, 7, 14), 1),  # 2025-07-15 missing -> interior gap to 2025-07-16
        (date(2025, 7, 16), 2),  # last present window, 6 days before curr_timestamp -> trailing gap
    ]
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(
        column="event_date",
        window_minutes=1440,
        trailing_gap=True,
        curr_timestamp=F.lit("2025-07-22 10:00:00").cast("timestamp"),
    )
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("event_date", "val", condition)

    expected_schema = f"event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {
                "event_date": date(2025, 7, 14),
                "val": 1,
                condition_column: _gap_violation_message("2025-07-14 00:00:00", "2025-07-16 00:00:00"),
            },
            {
                "event_date": date(2025, 7, 16),
                "val": 2,
                condition_column: _trailing_gap_violation_message("2025-07-16 00:00:00", "2025-07-22 00:00:00"),
            },
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_trailing_gap_within_one_window_not_flagged(spark: SparkSession, set_utc_timezone):
    schema = "event_date date, val int"
    data = [(date(2025, 7, 14), 1)]  # only row; curr_timestamp is exactly one window later -> no trailing gap
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(
        column="event_date",
        window_minutes=1440,
        trailing_gap=True,
        curr_timestamp=F.lit("2025-07-15 10:00:00").cast("timestamp"),
    )
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("event_date", "val", condition)

    expected = spark.createDataFrame(
        [{"event_date": date(2025, 7, 14), "val": 1, condition_column: None}],
        f"event_date date, val int, {condition_column} string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_trailing_gap_disabled_by_default(spark: SparkSession, set_utc_timezone):
    schema = "event_date date, val int"
    data = [(date(2025, 7, 14), 1)]  # stale last window, but trailing_gap defaults to False -> not reported
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(column="event_date", window_minutes=1440)
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("event_date", "val", condition)

    expected = spark.createDataFrame(
        [{"event_date": date(2025, 7, 14), "val": 1, condition_column: None}],
        f"event_date date, val int, {condition_column} string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_no_gaps_per_time_window_trailing_gap_group_by(spark: SparkSession, set_utc_timezone):
    schema = "device string, event_date date, val int"
    data = [
        ("A", date(2025, 7, 14), 1),  # device A: stale, last window is 6 days before curr_timestamp -> trailing gap
        ("B", date(2025, 7, 20), 2),  # device B: last window matches the current window -> no trailing gap
    ]
    df = spark.createDataFrame(data, schema)

    condition, apply_method = has_no_gaps_per_time_window(
        column="event_date",
        window_minutes=1440,
        group_by=["device"],
        trailing_gap=True,
        curr_timestamp=F.lit("2025-07-20 10:00:00").cast("timestamp"),
    )
    condition_column = get_column_name_or_alias(condition)
    actual = apply_method(df).select("device", "event_date", "val", condition)

    expected_schema = f"device string, event_date date, val int, {condition_column} string"
    expected = spark.createDataFrame(
        [
            {
                "device": "A",
                "event_date": date(2025, 7, 14),
                "val": 1,
                condition_column: _trailing_gap_violation_message("2025-07-14 00:00:00", "2025-07-20 00:00:00"),
            },
            {"device": "B", "event_date": date(2025, 7, 20), "val": 2, condition_column: None},
        ],
        expected_schema,
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_has_valid_schema_invalid_schema_exceptions():
    expected_schema = "INVALID_SCHEMA"
    with pytest.raises(InvalidParameterError, match=f"Invalid schema string '{expected_schema}'.*"):
        has_valid_schema(expected_schema=expected_schema)


def test_has_valid_schema_permissive_mode_extra_column(spark):
    test_df = spark.createDataFrame(
        [
            ["str1", 1, 100.0],
            ["str2", 2, 200.0],
            ["str3", 3, 300.0],
        ],
        "a string, b int, c double",
    )

    expected_schema = "a string, b int"  # Expected schema without extra column
    condition, apply_method = has_valid_schema(expected_schema)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", "c", condition)

    expected_condition_df = spark.createDataFrame(
        [
            ["str1", 1, 100.0, None],
            ["str2", 2, 200.0, None],
            ["str3", 3, 300.0, None],
        ],
        "a string, b int, c double, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_with_column_names_containing_dots(spark):
    # Without explicit columns every column is selected; a dot in a name used to be read as a field path.
    test_df = spark.createDataFrame([["str1", 1], ["str2", 2]], "a string, `x.y z.` int")

    condition, apply_method = has_valid_schema("a string")
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "`x.y z.`", condition)

    expected_condition_df = spark.createDataFrame(
        [["str1", 1, None], ["str2", 2, None]],
        "a string, `x.y z.` int, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_reports_type_mismatch_for_column_names_containing_dots(spark):
    test_df = spark.createDataFrame([["str1", 1]], "a string, `x.y z.` int")

    condition, apply_method = has_valid_schema("a string, `x.y z.` string", columns=["x.y z."])
    actual_apply_df = apply_method(test_df, spark, {})
    message = actual_apply_df.select(condition).first()[0]

    assert message is not None
    assert "x.y z." in message


def test_has_valid_schema_permissive_mode_type_widening(spark):
    test_df = spark.createDataFrame(
        [
            [
                "str1",
                1,
                100.0,
                1.375,
                date(2025, 1, 1),
                datetime(2025, 1, 1, 0, 0, 0),
                True,
                b"hello world!",
                ["a", "b"],
                {"key1": 1, "key2": 1},
                {"field1": "val1", "field2": 1, "field3": date(2025, 1, 1)},
                '{"key1": 1.0}',
                "invalid_str1",
            ],
            [
                "str2",
                2,
                200.0,
                2.5,
                date(2025, 2, 1),
                datetime(2025, 2, 1, 0, 0, 0),
                True,
                b"hello world!",
                ["c", "d"],
                {"key1": 2, "key2": 2},
                {"field1": "val2", "field2": 2, "field3": date(2025, 2, 1)},
                '{"key2": 1}',
                "invalid_str2",
            ],
            [
                "str3",
                3,
                300.0,
                3.875,
                date(2025, 3, 1),
                datetime(2025, 3, 1, 0, 0, 0),
                True,
                b"hello world!",
                ["e", "f"],
                {"key1": 3, "key2": 3},
                {"field1": "val3", "field2": 3, "field3": date(2025, 3, 1)},
                '{"key3": "val3"}',
                "invalid_str3",
            ],
        ],
        schema="a string, b int, c float, d double, e date, f timestamp_ntz, g boolean, h binary, i array<string>, j map<string, short>, k struct<field1: string, field2: int, field3: date>, l string, invalid_col string",
    )
    test_df = test_df.withColumn("l", F.parse_json("l"))

    expected_schema = "a varchar(10), b long, c decimal(5, 1), d float, e timestamp, f timestamp, g boolean, h binary, i array<char(1)>, j map<varchar(10), int>, k struct<field1: varchar(5), field2: byte, field3: timestamp>, l map<string, string>, invalid_col int"
    condition, apply_method = has_valid_schema(expected_schema)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select(
        "a", "b", "c", "d", "e", "f", "g", "h", "i", "j", "k", "l", "invalid_col", condition
    )

    expected_condition_df = spark.createDataFrame(
        [
            [
                "str1",
                1,
                100.0,
                1.375,
                date(2025, 1, 1),
                datetime(2025, 1, 1, 0, 0, 0),
                True,
                b"hello world!",
                ["a", "b"],
                {"key1": 1, "key2": 1},
                {"field1": "val1", "field2": 1, "field3": date(2025, 1, 1)},
                '{"key1": 1.0}',
                "invalid_str1",
                "Schema validation failed: Column 'invalid_col' has incompatible type, expected 'integer', got 'string'",
            ],
            [
                "str2",
                2,
                200.0,
                2.5,
                date(2025, 2, 1),
                datetime(2025, 2, 1, 0, 0, 0),
                True,
                b"hello world!",
                ["c", "d"],
                {"key1": 2, "key2": 2},
                {"field1": "val2", "field2": 2, "field3": date(2025, 2, 1)},
                '{"key2": 1}',
                "invalid_str2",
                "Schema validation failed: Column 'invalid_col' has incompatible type, expected 'integer', got 'string'",
            ],
            [
                "str3",
                3,
                300.0,
                3.875,
                date(2025, 3, 1),
                datetime(2025, 3, 1, 0, 0, 0),
                True,
                b"hello world!",
                ["e", "f"],
                {"key1": 3, "key2": 3},
                {"field1": "val3", "field2": 3, "field3": date(2025, 3, 1)},
                '{"key3": "val3"}',
                "invalid_str3",
                "Schema validation failed: Column 'invalid_col' has incompatible type, expected 'integer', got 'string'",
            ],
        ],
        schema="a string, b int, c float, d double, e date, f timestamp_ntz, g boolean, h binary, i array<string>, j map<string, short>, k struct<field1: string, field2: int, field3: date>, l string, invalid_col string, has_invalid_schema string",
    )
    expected_condition_df = expected_condition_df.withColumn("l", F.parse_json("l"))

    # NOTE: As of Databricks Connect version 15.4, we cannot compare `VariantType` columns using `assertDataFrameEqual`;
    # We cast variants to `MapType` to safely compare the columns
    expected_condition_df = expected_condition_df.withColumn("l", F.col("l").cast("map<string, string>"))
    actual_condition_df = actual_condition_df.withColumn("l", F.col("l").cast("map<string, string>"))
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_permissive_mode_missing_column(spark):
    test_df = spark.createDataFrame(
        [
            ["str1", 1],
            ["str2", 2],
        ],
        "a string, b int",
    )

    expected_schema = StructType(
        [
            StructField("a", StringType(), True),
            StructField("b", IntegerType(), True),
            StructField("c", DoubleType(), True),
        ]
    )
    condition, apply_method = has_valid_schema(expected_schema)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [
                "str1",
                1,
                "Schema validation failed: Column 'c' in expected schema not present in checked data",
            ],
            [
                "str2",
                2,
                "Schema validation failed: Column 'c' in expected schema not present in checked data",
            ],
        ],
        "a string, b int, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_permissive_mode_incompatible_column_type(spark):
    test_df = spark.createDataFrame(
        [
            ["str1", "not_an_int"],
            ["str2", "also_not_int"],
        ],
        "a string, b string",
    )

    expected_schema = "a string, b int"
    condition, apply_method = has_valid_schema(expected_schema)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [
                "str1",
                "not_an_int",
                "Schema validation failed: Column 'b' has incompatible type, expected 'integer', got 'string'",
            ],
            [
                "str2",
                "also_not_int",
                "Schema validation failed: Column 'b' has incompatible type, expected 'integer', got 'string'",
            ],
        ],
        "a string, b string, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_strict_mode_missing_column(spark):
    test_df = spark.createDataFrame(
        [
            ["str1", 1],
            ["str2", 2],
        ],
        "a string, b int",
    )

    expected_schema = "a string, b int, c double"
    condition, apply_method = has_valid_schema(expected_schema, strict=True)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [
                "str1",
                1,
                "Schema validation failed: Column 'c' in expected schema not present in checked data",
            ],
            [
                "str2",
                2,
                "Schema validation failed: Column 'c' in expected schema not present in checked data",
            ],
        ],
        "a string, b int, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_strict_mode_extra_column(spark):
    test_df = spark.createDataFrame(
        [
            ["str1", 1, 100.0],
            ["str2", 2, 200.0],
        ],
        "a string, b int, c double",
    )

    expected_schema = "a string, b int"
    condition, apply_method = has_valid_schema(expected_schema, strict=True)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", "c", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [
                "str1",
                1,
                100.0,
                "Schema validation failed: Column 'c' in checked data not present in expected schema",
            ],
            [
                "str2",
                2,
                200.0,
                "Schema validation failed: Column 'c' in checked data not present in expected schema",
            ],
        ],
        "a string, b int, c double, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_strict_mode_wrong_column_order(spark):
    test_df = spark.createDataFrame(
        [
            [1, "str1"],
            [2, "str2"],
        ],
        "b int, a string",
    )

    expected_schema = "a string, b int"
    condition, apply_method = has_valid_schema(expected_schema, strict=True)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("b", "a", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [
                1,
                "str1",
                "Schema validation failed: Column with index 0 has incorrect name, expected 'a', got 'b'; Column 'b' has incorrect type, expected 'string', got 'integer'; Column with index 1 has incorrect name, expected 'b', got 'a'; Column 'a' has incorrect type, expected 'integer', got 'string'",
            ],
            [
                2,
                "str2",
                "Schema validation failed: Column with index 0 has incorrect name, expected 'a', got 'b'; Column 'b' has incorrect type, expected 'string', got 'integer'; Column with index 1 has incorrect name, expected 'b', got 'a'; Column 'a' has incorrect type, expected 'integer', got 'string'",
            ],
        ],
        "b int, a string, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_with_specified_columns(spark):
    test_df = spark.createDataFrame(
        [
            ["str1", 1, 100.0, "extra"],
            ["str2", 2, 200.0, "data"],
        ],
        "a string, b int, c double, d string",
    )

    expected_schema = "a string, b int, c string, e int"
    condition, apply_method = has_valid_schema(expected_schema, columns=["a", "b"], strict=False)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", "c", "d", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [
                "str1",
                1,
                100.0,
                "extra",
                "Schema validation failed: Column 'c' in expected schema not present in checked data; Column 'e' in expected schema not present in checked data",
            ],
            [
                "str2",
                2,
                200.0,
                "data",
                "Schema validation failed: Column 'c' in expected schema not present in checked data; Column 'e' in expected schema not present in checked data",
            ],
        ],
        "a string, b int, c double, d string, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_with_specific_columns_mismatch(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["str1", "not_int", 100.0],
            ["str2", "also_not_int", 200.0],
        ],
        "a string, b string, c double",
    )

    expected_schema = "a string, b int, c string"
    condition, apply_method = has_valid_schema(expected_schema, columns=["a", "b"], strict=True)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", "c", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [
                "str1",
                "not_int",
                100.0,
                "Schema validation failed: Column 'b' has incorrect type, expected 'integer', got 'string'; Column 'c' in expected schema not present in checked data",
            ],
            [
                "str2",
                "also_not_int",
                200.0,
                "Schema validation failed: Column 'b' has incorrect type, expected 'integer', got 'string'; Column 'c' in expected schema not present in checked data",
            ],
        ],
        "a string, b string, c double, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_with_ref_table(spark, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema = make_schema(catalog_name=catalog_name)
    ref_table_name = f"{catalog_name}.{schema.name}.t{make_random(8).lower()}"

    ref_df = spark.createDataFrame(
        [
            ["ref1", 100],
            ["ref2", 200],
        ],
        "a string, b int",
    )
    ref_df.write.mode("overwrite").saveAsTable(ref_table_name)

    test_df = spark.createDataFrame(
        [
            ["str1", "not_an_int"],
            ["str2", "also_not_int"],
        ],
        "a string, b string",
    )

    condition, apply_method = has_valid_schema(ref_table=ref_table_name)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [
                "str1",
                "not_an_int",
                "Schema validation failed: Column 'b' has incompatible type, expected 'integer', got 'string'",
            ],
            [
                "str2",
                "also_not_int",
                "Schema validation failed: Column 'b' has incompatible type, expected 'integer', got 'string'",
            ],
        ],
        "a string, b string, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_with_ref_df_name(spark: SparkSession):
    ref_df = spark.createDataFrame(
        [
            ["ref1", 100],
            ["ref2", 200],
        ],
        "a string, b int",
    )

    test_df = spark.createDataFrame(
        [
            ["str1", "not_an_int"],
            ["str2", "also_not_int"],
        ],
        "a string, b string",
    )

    condition, apply_method = has_valid_schema(ref_df_name="my_ref_df")
    actual_apply_df = apply_method(test_df, spark, {"my_ref_df": ref_df})
    actual_condition_df = actual_apply_df.select("a", "b", condition)

    expected_condition_df = spark.createDataFrame(
        [
            [
                "str1",
                "not_an_int",
                "Schema validation failed: Column 'b' has incompatible type, expected 'integer', got 'string'",
            ],
            [
                "str2",
                "also_not_int",
                "Schema validation failed: Column 'b' has incompatible type, expected 'integer', got 'string'",
            ],
        ],
        "a string, b string, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_with_exclude_columns(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["str1", 1, 100.0, "extra"],
            ["str2", 2, 200.0, "data"],
        ],
        "a string, b int, c double, d string",
    )

    expected_schema = "a string, b int, c double"
    condition, apply_method = has_valid_schema(expected_schema, exclude_columns=["d"], strict=True)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", "c", "d", condition)

    expected_condition_df = spark.createDataFrame(
        [
            ["str1", 1, 100.0, "extra", None],
            ["str2", 2, 200.0, "data", None],
        ],
        "a string, b int, c double, d string, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


def test_has_valid_schema_with_exclude_columns_as_expression(spark: SparkSession):
    test_df = spark.createDataFrame(
        [
            ["str1", 1, 100.0, "extra"],
            ["str2", 2, 200.0, "data"],
        ],
        "a string, b int, c double, d string",
    )

    expected_schema = "a string, b int, c double"
    condition, apply_method = has_valid_schema(expected_schema, exclude_columns=[F.col("d")], strict=True)
    actual_apply_df = apply_method(test_df, spark, {})
    actual_condition_df = actual_apply_df.select("a", "b", "c", "d", condition)

    expected_condition_df = spark.createDataFrame(
        [
            ["str1", 1, 100.0, "extra", None],
            ["str2", 2, 200.0, "data", None],
        ],
        "a string, b int, c double, d string, has_invalid_schema string",
    )
    assertDataFrameEqual(actual_condition_df, expected_condition_df)


# ---------------------------------------------------------------------------
# is_in_distribution — Total Variation Distance dataset check
# ---------------------------------------------------------------------------


def _apply_and_collect_violations(condition: Column, apply_method: Callable, df: DataFrame) -> list[Any]:
    """Run the dataset-level check and return the violation message per row."""
    return [row["violation"] for row in apply_method(df).select(condition.alias("violation")).collect()]


def test_is_in_distribution_matches_within_distance(spark: SparkSession):
    """Case 1: A:7 B:2 C:1 (10 rows) vs expected {A:0.75, B:0.15, C:0.10}, distance 0.05 → pass.

    Actual proportions A=0.7, B=0.2, C=0.1 differ from expected by TVD=0.05 which is not greater
    than the allowed 0.05, so no rows are flagged."""
    df = spark.createDataFrame([(v,) for v in ["A"] * 7 + ["B"] * 2 + ["C"]], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.75, "B": 0.15, "C": 0.10}, distance=0.05)
    assert all(v is None for v in _apply_and_collect_violations(condition, apply_method, df))


def test_is_in_distribution_expected_omits_key_falls_into_residual_bucket(spark: SparkSession):
    """Case 2: same 10 rows, expected {A:0.75, B:0.15} — implicit residual mass 0.10 absorbs C."""
    values = ["A"] * 7 + ["B"] * 2 + ["C"]
    df = spark.createDataFrame([(v,) for v in values], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.75, "B": 0.15}, distance=0.05)
    actual = apply_method(df).select("value", condition)
    expected = spark.createDataFrame(
        [(v, None) for v in values],
        "value: string, value_is_not_in_distribution: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_in_distribution_fails_when_distance_too_small(spark: SparkSession):
    """Case 3: same 10 rows and exact expected, but distance=0 → TVD=0.05 flags every row."""
    df = spark.createDataFrame([(v,) for v in ["A"] * 7 + ["B"] * 2 + ["C"]], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.75, "B": 0.15, "C": 0.10}, distance=0.0)
    violations = _apply_and_collect_violations(condition, apply_method, df)
    expected_message = (
        "Column 'value' actual distribution deviates from expected by TVD=0.050000, "
        "which exceeds the allowed distance=0.0."
    )
    assert violations == [expected_message] * len(violations)


def test_is_in_distribution_fails_for_residual_bucket_when_distance_too_small(spark: SparkSession):
    """Case 4: same 10 rows, expected {A:0.75, B:0.15} (residual 0.10 vs actual 0.10) but distance=0.001
    → violation is driven by A/B deviations (0.05 each), not the residual."""
    df = spark.createDataFrame([(v,) for v in ["A"] * 7 + ["B"] * 2 + ["C"]], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.75, "B": 0.15}, distance=0.001)
    violations = _apply_and_collect_violations(condition, apply_method, df)
    expected_message = (
        "Column 'value' actual distribution deviates from expected by TVD=0.050000, "
        "which exceeds the allowed distance=0.001."
    )
    assert violations == [expected_message] * len(violations)


def test_is_in_distribution_exact_match_passes_at_distance_zero(spark: SparkSession):
    """Exact match: actual distribution equals expected → TVD=0, passes even at distance=0."""
    values = ["A", "A", "B", "B"]
    df = spark.createDataFrame([(v,) for v in values], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.5, "B": 0.5}, distance=0.0)
    actual = apply_method(df).select("value", condition)
    expected = spark.createDataFrame(
        [(v, None) for v in values],
        "value: string, value_is_not_in_distribution: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_in_distribution_extra_value_aggregated_into_residual(spark: SparkSession):
    """Case 5: A:6 B:2 C:1 D:1 (10 rows) with expected {A:0.7, B:0.2, C:0.1} (sum=1, residual=0).
    Actual: A=0.6, B=0.2, C=0.1, residual=0.1 → TVD = 0.5*(0.1+0+0+0.1) = 0.1 → passes at distance=0.15."""
    values = ["A"] * 6 + ["B"] * 2 + ["C"] + ["D"]
    df = spark.createDataFrame([(v,) for v in values], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.7, "B": 0.2, "C": 0.1}, distance=0.15)
    actual = apply_method(df).select("value", condition)
    expected = spark.createDataFrame(
        [(v, None) for v in values],
        "value: string, value_is_not_in_distribution: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_in_distribution_skips_null_values(spark: SparkSession):
    """Case 6: null values in the target column are excluded from the actual distribution."""
    values = ["A", "A", "A", "B", None, None]
    df = spark.createDataFrame([(v,) for v in values], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.75, "B": 0.25}, distance=0.001)
    actual = apply_method(df).select("value", condition)
    expected = spark.createDataFrame(
        [(v, None) for v in values],
        "value: string, value_is_not_in_distribution: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_in_distribution_case_insensitive_normalisation(spark: SparkSession):
    """Case 7: case_sensitive=False lowercases both the column and expected keys before comparing."""
    values = ["a", "A", "A", "B", "b"]
    df = spark.createDataFrame([(v,) for v in values], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.6, "B": 0.4}, distance=0.001, case_sensitive=False)
    actual = apply_method(df).select("value", condition)
    expected = spark.createDataFrame(
        [(v, None) for v in values],
        "value: string, value_is_not_in_distribution: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


@pytest.mark.parametrize(
    "spark_type, arrow_type, values, distribution",
    [
        ("boolean", "boolean", [True, True, True, False], {True: 0.75, False: 0.25}),
        ("string", "string", ["x", "x", "x", "y"], {"x": 0.75, "y": 0.25}),
        ("char(3)", "string", ["abc", "abc", "abc", "xyz"], {"abc": 0.75, "xyz": 0.25}),
        ("byte", "byte", [1, 1, 1, 2], {1: 0.75, 2: 0.25}),
        ("short", "short", [1, 1, 1, 2], {1: 0.75, 2: 0.25}),
        ("int", "int", [1, 1, 1, 2], {1: 0.75, 2: 0.25}),
        ("long", "long", [1, 1, 1, 2], {1: 0.75, 2: 0.25}),
        (
            "date",
            "date",
            [date(2024, 1, 1)] * 3 + [date(2024, 2, 1)],
            {date(2024, 1, 1): 0.75, date(2024, 2, 1): 0.25},
        ),
    ],
)
def test_is_in_distribution_supported_column_types(
    spark: SparkSession,
    spark_type: str,
    arrow_type: str,
    values: list,
    distribution: dict,
):
    """Case 8: every supported Spark type must be accepted and evaluated correctly."""
    df = spark.createDataFrame([(v,) for v in values], f"value: {arrow_type}")
    df = df.withColumn("value", F.col("value").cast(spark_type))
    condition, apply_method = is_in_distribution("value", distribution, distance=0.001)
    actual = apply_method(df).select("value", condition)
    expected = spark.createDataFrame(
        [(v, None) for v in values],
        f"value: {arrow_type}, value_is_not_in_distribution: string",
    ).withColumn("value", F.col("value").cast(spark_type))
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


@pytest.mark.parametrize(
    "spark_type, values, spark_type_display",
    [
        ("float", [1.0, 1.0, 2.0, 2.0], "float"),
        ("double", [1.0, 1.0, 2.0, 2.0], "double"),
        ("array<int>", [[1], [2]], "array<int>"),
        ("binary", [bytes([1]), bytes([2])], "binary"),
        (
            "timestamp",
            [datetime(2024, 1, 1), datetime(2024, 2, 1)],
            "timestamp",
        ),
        ("decimal(10,2)", [Decimal("1.00"), Decimal("2.00")], "decimal(10,2)"),
    ],
)
def test_is_in_distribution_unsupported_column_types(
    spark: SparkSession,
    spark_type: str,
    values: list,
    spark_type_display: str,
):
    """Case 9: unsupported column types must be rejected at apply time with a clear error."""
    df = spark.createDataFrame([(v,) for v in values], f"value: {spark_type}")
    _, apply_method = is_in_distribution("value", {"A": 0.5, "B": 0.5}, distance=0.5)
    with pytest.raises(InvalidParameterError) as exc_info:
        apply_method(df)
    assert str(exc_info.value) == (
        f"Column 'value' has unsupported type '{spark_type_display}' for 'is_in_distribution'; "
        "expected one of: boolean, string, char, byte, short, integer, long, date."
    )


@pytest.mark.parametrize(
    "spark_type, values, distribution, expected_key_type_display, expected_python_type_display",
    [
        # str keys against a non-string column
        ("int", [1, 2, 3], {"A": 0.5, "B": 0.5}, "str", "int"),
        ("boolean", [True, False], {"A": 0.5, "B": 0.5}, "str", "bool"),
        ("date", [date(2024, 1, 1), date(2024, 2, 1)], {"A": 0.5, "B": 0.5}, "str", "date"),
        # int keys against a non-integer column
        ("string", ["x", "y"], {1: 0.5, 2: 0.5}, "int", "str"),
        ("boolean", [True, False], {1: 0.5, 2: 0.5}, "int", "bool"),
        ("date", [date(2024, 1, 1), date(2024, 2, 1)], {1: 0.5, 2: 0.5}, "int", "date"),
        # bool keys against non-boolean column (bool must not silently match integer columns)
        ("int", [1, 0], {True: 0.5, False: 0.5}, "bool", "int"),
        ("string", ["x", "y"], {True: 0.5, False: 0.5}, "bool", "str"),
        # date keys against a non-date column
        ("int", [1, 2], {date(2024, 1, 1): 0.5, date(2024, 2, 1): 0.5}, "date", "int"),
        ("string", ["x", "y"], {date(2024, 1, 1): 0.5, date(2024, 2, 1): 0.5}, "date", "str"),
    ],
)
def test_is_in_distribution_column_key_type_mismatch(
    spark: SparkSession,
    spark_type: str,
    values: list,
    distribution: dict,
    expected_key_type_display: str,
    expected_python_type_display: str,
):
    """Column type must be compatible with the distribution key type; a mismatch must fail loudly
    at apply time rather than silently producing zero matches via cast-driven type coercion."""
    df = spark.createDataFrame([(v,) for v in values], f"value: {spark_type}")
    _, apply_method = is_in_distribution("value", distribution, distance=0.5)
    with pytest.raises(InvalidParameterError) as exc_info:
        apply_method(df)
    assert str(exc_info.value) == (
        f"Column 'value' type '{spark_type}' is not compatible with 'distribution' key type "
        f"'{expected_key_type_display}'; expected '{expected_python_type_display}'."
    )


def test_is_in_distribution_treats_missing_expected_key_as_zero(spark: SparkSession):
    """A key present in the expected distribution but absent from the actual data is treated as a
    zero-probability observation and folded into the TVD calculation."""
    values = ["A", "A", "A", "B"]
    df = spark.createDataFrame([(v,) for v in values], "value: string")
    # actual A=0.75, B=0.25, C=0 → TVD = 0.5*(|0.5-0.75|+|0.4-0.25|+|0.1-0|) = 0.25
    condition, apply_method = is_in_distribution("value", {"A": 0.5, "B": 0.4, "C": 0.1}, distance=0.3)
    actual = apply_method(df).select("value", condition)
    expected = spark.createDataFrame(
        [(v, None) for v in values],
        "value: string, value_is_not_in_distribution: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_in_distribution_row_filter_applied_before_distribution(spark: SparkSession):
    """row_filter narrows the dataset before the actual distribution is computed."""
    rows = [("A", 1), ("A", 1), ("A", 1), ("B", 1), ("X", 2), ("Y", 2)]
    df = spark.createDataFrame(rows, "value: string, keep: int")
    condition, apply_method = is_in_distribution("value", {"A": 0.75, "B": 0.25}, distance=0.001, row_filter="keep = 1")
    actual = apply_method(df).select("value", "keep", condition)
    expected = spark.createDataFrame(
        [(v, k, None) for v, k in rows],
        "value: string, keep: int, value_is_not_in_distribution: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_in_distribution_empty_dataframe(spark: SparkSession):
    """An empty dataset (no rows at all) produces no violations."""
    df = spark.createDataFrame([], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.5, "B": 0.5}, distance=0.01)
    assert _apply_and_collect_violations(condition, apply_method, df) == []


def test_is_in_distribution_all_nulls_dataframe(spark: SparkSession):
    """A dataset where every row is NULL yields no actual distribution and therefore no violation."""
    df = spark.createDataFrame([(None,), (None,), (None,)], "value: string")
    condition, apply_method = is_in_distribution("value", {"A": 0.5, "B": 0.5}, distance=0.01)
    actual = apply_method(df).select("value", condition)
    expected = spark.createDataFrame(
        [(None, None), (None, None), (None, None)],
        "value: string, value_is_not_in_distribution: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_in_distribution_accepts_column_expression(spark: SparkSession):
    """The check accepts a Spark Column expression in addition to a plain column name."""
    values = ["A"] * 7 + ["B"] * 2 + ["C"]
    df = spark.createDataFrame([(v,) for v in values], "value: string")
    condition, apply_method = is_in_distribution(F.col("value"), {"A": 0.75, "B": 0.15, "C": 0.10}, distance=0.05)
    actual = apply_method(df).select("value", condition)
    expected = spark.createDataFrame(
        [(v, None) for v in values],
        "value: string, value_is_not_in_distribution: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_in_distribution_accepts_wrapped_column_expression(spark: SparkSession):
    """A wrapped Column expression like F.upper(F.col('v')) is supported — the check must resolve
    the type off the expression itself, not by looking up the rendered expression string in the
    input schema (which would KeyError since 'upper(v)' is not a field name).
    """
    values = ["a", "A", "a", "b"]
    df = spark.createDataFrame([(v,) for v in values], "v: string")
    # After UPPER, 'a' → 'A' (3 rows) and 'b' → 'B' (1 row) → matches {A: 0.75, B: 0.25} exactly.
    condition, apply_method = is_in_distribution(F.upper(F.col("v")), {"A": 0.75, "B": 0.25}, distance=0.0)
    actual = apply_method(df).select("v", condition.alias("violation"))
    expected = spark.createDataFrame(
        [(v, None) for v in values],
        "v: string, violation: string",
    )
    assertDataFrameEqual(actual, expected, checkRowOrder=False)


def test_is_in_distribution_flags_via_metadata_api(ws, spark):
    """End-to-end dict/metadata → apply_checks_by_metadata path must catch a real distribution
    mismatch, not just verify the check runs (the shared 'apply every check' YAML fixture uses
    distance=1.0 which cannot fail).
    """
    df = spark.createDataFrame([("A",), ("A",), ("A",), ("A",), ("B",)], "value: string")
    # actual A=0.8, B=0.2 vs expected A=0.5, B=0.5 → TVD = 0.5*(0.3+0.3) = 0.3 > distance=0.1.
    checks = [
        {
            "criticality": "error",
            "check": {
                "function": "is_in_distribution",
                "arguments": {
                    "column": "value",
                    "distribution": {"A": 0.5, "B": 0.5},
                    "distance": 0.1,
                },
            },
        }
    ]
    checked = DQEngine(ws).apply_checks_by_metadata(df, checks)
    errors = checked.select(F.col("_errors")).collect()
    assert all(row["_errors"] is not None for row in errors)


def _issue_names(df: DataFrame) -> dict[int, tuple[list[str], list[str]]]:
    return {
        row["id"]: (
            [issue["name"] for issue in (row["_errors"] or [])],
            [issue["name"] for issue in (row["_warnings"] or [])],
        )
        for row in df.select("id", "_errors", "_warnings").collect()
    }


def test_grouped_aggregates_applied_together_match_separate_checks_with_filters_and_nulls(ws, spark: SparkSession):
    df = spark.createDataFrame(
        [
            (1, "a", 1, True),
            (2, "a", 3, True),
            (3, "a", None, True),
            (4, "b", 2, True),
            (5, "b", 10, False),
            (6, None, 5, True),
            (7, None, None, True),
        ],
        "id int, group_name string, value int, include boolean",
    )
    error_check = DQDatasetRule(
        name="too_many_values",
        criticality="error",
        check_func=check_funcs.is_aggr_not_greater_than,
        column="value",
        filter="include = true",
        check_func_kwargs={"limit": 1, "aggr_type": "count", "group_by": ["group_name"]},
    )
    warning_check = DQDatasetRule(
        name="maximum_too_small",
        criticality="warn",
        check_func=check_funcs.is_aggr_not_less_than,
        column="value",
        filter="include = true",
        check_func_kwargs={"limit": 3, "aggr_type": "max", "group_by": [F.col("group_name")]},
    )
    engine = DQEngine(ws)

    combined = _issue_names(engine.apply_checks(df, [error_check, warning_check]))
    error_only = _issue_names(engine.apply_checks(df, [error_check]))
    warning_only = _issue_names(engine.apply_checks(df, [warning_check]))

    assert {row_id: issues[0] for row_id, issues in combined.items()} == {
        row_id: issues[0] for row_id, issues in error_only.items()
    }
    assert {row_id: issues[1] for row_id, issues in combined.items()} == {
        row_id: issues[1] for row_id, issues in warning_only.items()
    }
    assert {row_id for row_id, (errors, _) in combined.items() if errors} == {1, 2, 3}
    assert {row_id for row_id, (_, warnings) in combined.items() if warnings} == {4}


@pytest.mark.parametrize(
    "nulls_distinct,row_filter,expected_error_ids",
    [
        (True, None, {1, 2, 6, 7}),
        (False, None, {1, 2, 3, 4, 6, 7}),
        (True, "include = true", {1, 2}),
        (False, "include = true", {1, 2, 3, 4}),
    ],
)
def test_is_unique_parity_with_nulls_and_filter(
    ws,
    spark: SparkSession,
    nulls_distinct: bool,
    row_filter: str | None,
    expected_error_ids: set[int],
):
    df = spark.createDataFrame(
        [
            (1, "x", True),
            (2, "x", True),
            (3, None, True),
            (4, None, True),
            (5, "y", True),
            (6, "z", False),
            (7, "z", False),
        ],
        "id int, key string, include boolean",
    )
    check = DQDatasetRule(
        name="unique_key",
        criticality="error",
        check_func=check_funcs.is_unique,
        columns=["key"],
        filter=row_filter,
        check_func_kwargs={"nulls_distinct": nulls_distinct},
    )

    issues = _issue_names(DQEngine(ws).apply_checks(df, [check]))

    assert {row_id for row_id, (errors, _) in issues.items() if errors} == expected_error_ids
    assert all(errors in ([], ["unique_key"]) and not warnings for errors, warnings in issues.values())


def test_lazy_mad_outliers_match_eager_bounds(ws, spark: SparkSession):
    values = [(1, 10), (2, 12), (3, 14), (4, 13), (5, 11), (6, 20), (7, 9), (8, 15), (9, 14), (10, 13)]
    df = spark.createDataFrame(values, "id int, value int")
    bounds = calculate_median_absolute_deviation_bounds(df, "value", None)
    assert bounds is not None
    lower_bound, upper_bound = bounds
    expected_error_ids = {row_id for row_id, value in values if value < lower_bound or value > upper_bound}
    check = DQDatasetRule(
        name="mad_outlier",
        criticality="error",
        check_func=check_funcs.has_no_outliers,
        column="value",
    )

    issues = _issue_names(DQEngine(ws).apply_checks(df, [check]))

    assert {row_id for row_id, (errors, _) in issues.items() if errors} == expected_error_ids
    assert expected_error_ids == {6, 7}


def test_gap_check_preserves_output_columns_and_results(ws, spark: SparkSession, set_utc_timezone):
    df = spark.createDataFrame(
        [
            (1, datetime(2025, 7, 14)),
            (2, datetime(2025, 7, 16)),
            (3, datetime(2025, 7, 17)),
            (4, None),
        ],
        "id int, event_ts timestamp",
    )
    _, apply_gap = check_funcs.has_no_gaps_per_time_window("event_ts", window_minutes=1440)

    applied = apply_gap(df)
    added_columns = applied.columns[len(df.columns) :]
    window_prefix = "__gap_window_start_event_ts_"
    assert added_columns[0].startswith(window_prefix)
    suffix = added_columns[0][len(window_prefix) :]
    assert applied.columns == [
        *df.columns,
        f"{window_prefix}{suffix}",
        f"__gap_next_window_start_event_ts_{suffix}",
        f"__gap_condition_event_ts_{suffix}",
    ]

    check = DQDatasetRule(
        name="daily_gap",
        criticality="error",
        check_func=check_funcs.has_no_gaps_per_time_window,
        column="event_ts",
        check_func_kwargs={"window_minutes": 1440},
    )
    issues = _issue_names(DQEngine(ws).apply_checks(df, [check]))
    assert {row_id for row_id, (errors, _) in issues.items() if errors} == {1}


def test_freshness_check_preserves_results(ws, spark: SparkSession, set_utc_timezone):
    current_time = datetime(2025, 1, 1, 4, 30)
    df = spark.createDataFrame(
        [
            (1, datetime(2025, 1, 1, 3, 10), True),
            (2, datetime(2025, 1, 1, 4, 10), True),
            (3, datetime(2025, 1, 1, 4, 20), True),
            (4, datetime(2025, 1, 1, 3, 20), False),
            (5, datetime(2025, 1, 1, 1, 10), True),
            (6, None, True),
        ],
        "id int, event_ts timestamp, include boolean",
    )
    check = DQDatasetRule(
        name="hourly_freshness",
        criticality="error",
        check_func=check_funcs.is_data_fresh_per_time_window,
        column="event_ts",
        filter="include = true",
        check_func_kwargs={
            "window_minutes": 60,
            "min_records_per_window": 2,
            "lookback_windows": 3,
            "curr_timestamp": F.lit(current_time).cast("timestamp"),
        },
    )

    issues = _issue_names(DQEngine(ws).apply_checks(df, [check]))

    assert {row_id for row_id, (errors, _) in issues.items() if errors} == {1}


def test_warning_dataset_checks_filtered_on_error_results(ws, spark: SparkSession):
    df = spark.createDataFrame([(1, 1), (2, None), (3, 3), (4, 3)], "id int, value int")
    checks = [
        DQRowRule(criticality="error", check_func=check_funcs.is_not_null, column="value"),
        DQDatasetRule(
            name="too_many_valid_rows",
            criticality="warn",
            check_func=check_funcs.is_aggr_not_greater_than,
            column="value",
            filter="_errors IS NULL",
            check_func_kwargs={"limit": 2, "aggr_type": "count"},
        ),
        DQDatasetRule(
            name="valid_value_not_unique",
            criticality="warn",
            check_func=check_funcs.is_unique,
            columns=["value"],
            filter="_errors IS NULL",
        ),
    ]

    issues = _issue_names(DQEngine(ws).apply_checks(df, checks))

    assert issues == {
        1: ([], ["too_many_valid_rows"]),
        2: (["value_is_null"], []),
        3: ([], ["too_many_valid_rows", "valid_value_not_unique"]),
        4: ([], ["too_many_valid_rows", "valid_value_not_unique"]),
    }


def test_aggregate_checks_after_compare_datasets_include_missing_records(ws, spark: SparkSession):
    df = spark.createDataFrame([(1, "a"), (2, "a")], "id int, group_name string")
    ref_df = spark.createDataFrame([(1, "a"), (2, "a"), (3, "b")], "id int, group_name string")
    checks = [
        DQDatasetRule(
            criticality="error",
            check_func=check_funcs.compare_datasets,
            columns=["id"],
            check_func_kwargs={"ref_columns": ["id"], "ref_df_name": "ref", "check_missing_records": True},
        ),
        DQDatasetRule(
            name="too_many_rows",
            criticality="warn",
            check_func=check_funcs.is_aggr_not_greater_than,
            column="*",
            check_func_kwargs={"limit": 2, "aggr_type": "count"},
        ),
    ]

    checked = DQEngine(ws).apply_checks(df, checks, ref_dfs={"ref": ref_df})

    # the record missing from df is added by compare_datasets and counted by the aggregate check after it
    assert checked.count() == 3
    assert checked.filter(F.col("_warnings").isNotNull()).count() == 3


def test_warning_sql_query_refers_to_error_results(ws, spark: SparkSession):
    df = spark.createDataFrame([(1, 1), (2, None), (3, 3)], "id int, value int")
    checks = [
        DQRowRule(criticality="error", check_func=check_funcs.is_not_null, column="value"),
        DQDatasetRule(
            name="valid_rows_with_large_value",
            criticality="warn",
            check_func=check_funcs.sql_query,
            check_func_kwargs={
                "query": "SELECT id, _errors IS NULL AND value > 2 AS condition FROM {{ input_view }}",
                "merge_columns": ["id"],
                "condition_column": "condition",
            },
        ),
        DQDatasetRule(
            name="any_error",
            criticality="warn",
            check_func=check_funcs.sql_query,
            check_func_kwargs={
                "query": "SELECT count_if(_errors IS NOT NULL) > 0 AS condition FROM {{ input_view }}",
                "condition_column": "condition",
            },
        ),
    ]

    issues = _issue_names(DQEngine(ws).apply_checks(df, checks))

    assert issues == {
        1: ([], ["any_error"]),
        2: (["value_is_null"], ["any_error"]),
        3: ([], ["valid_rows_with_large_value", "any_error"]),
    }


@pytest.mark.parametrize(
    "check_func_kwargs",
    [
        {"query": "SELECT count(*) < 1 AS condition FROM {{ input_view }}"},
        {"query": "SELECT id, id < 0 AS condition FROM {{ input_view }}", "merge_columns": ["id"]},
    ],
)
def test_independent_sql_queries_grow_plan_linearly(ws, spark: SparkSession, capsys, check_func_kwargs: dict):
    check_count = 8
    checks = [
        DQDatasetRule(
            name=f"query_{index}",
            criticality="error",
            check_func=check_funcs.sql_query,
            check_func_kwargs=check_func_kwargs,
        )
        for index in range(check_count)
    ]

    checked = DQEngine(ws).apply_checks(spark.range(10), checks)
    capsys.readouterr()
    checked.explain(extended=True)
    analyzed_plan = (
        capsys.readouterr().out.split("== Analyzed Logical Plan ==")[1].split("== Optimized Logical Plan ==")[0]
    )

    assert analyzed_plan.count("Range (") <= check_count + 1
    assert checked.filter(F.col("_errors").isNull()).count() == 10


def test_sql_queries_with_filters_on_input_and_on_previous_results(ws, spark: SparkSession):
    df = spark.createDataFrame([(i,) for i in range(10)], "id int")
    checks = [
        # The first check adds a column, so the next checks read the untouched input rather than df.
        DQDatasetRule(
            name="id_is_9",
            criticality="error",
            check_func=check_funcs.sql_query,
            check_func_kwargs={
                "query": "SELECT id, id = 9 AS condition FROM {{ input_view }}",
                "merge_columns": ["id"],
            },
        ),
        DQDatasetRule(
            name="even_id_below_5",
            criticality="error",
            filter="id % 2 = 0",
            check_func=check_funcs.sql_query,
            check_func_kwargs={
                "query": "SELECT id, id < 5 AS condition FROM {{ input_view }}",
                "merge_columns": ["id"],
            },
        ),
        DQDatasetRule(
            name="even_rows",
            criticality="error",
            filter="id % 2 = 0",
            check_func=check_funcs.sql_query,
            check_func_kwargs={"query": "SELECT count(*) = 5 AS condition FROM {{ input_view }}"},
        ),
        # Refers to _errors, so it reads the result of the error checks.
        DQDatasetRule(
            name="error_above_5",
            criticality="warn",
            filter="id > 5",
            check_func=check_funcs.sql_query,
            check_func_kwargs={
                "query": "SELECT id, _errors IS NOT NULL AS condition FROM {{ input_view }}",
                "merge_columns": ["id"],
            },
        ),
    ]

    issues = _issue_names(DQEngine(ws).apply_checks(df, checks))

    expected: dict[int, tuple[list[str], list[str]]] = {i: ([], []) for i in range(10)}
    for i in (0, 2, 4):
        expected[i] = (["even_id_below_5", "even_rows"], [])
    for i in (6, 8):
        expected[i] = (["even_rows"], ["error_above_5"])
    expected[9] = (["id_is_9"], ["error_above_5"])
    assert issues == expected


@pytest.mark.parametrize("limit, expected_count_errors", [(3, []), (2, ["row_count_at_most_limit"])])
def test_sql_query_with_non_unique_merge_columns_preserves_rows_for_later_aggregate(
    ws, spark: SparkSession, limit: int, expected_count_errors: list[str]
):
    # "key" is not unique in the input, and the query returns several rows per key (UNION ALL)
    df = spark.createDataFrame([(1, "a"), (2, "a"), (3, "b")], "id int, key string")
    checks = [
        DQDatasetRule(
            name="key_is_a",
            criticality="error",
            check_func=check_funcs.sql_query,
            check_func_kwargs={
                "query": "SELECT key, key = 'a' AS condition FROM {{ input_view }} "
                "UNION ALL SELECT key, false AS condition FROM {{ input_view }}",
                "merge_columns": ["key"],
                "condition_column": "condition",
            },
        ),
        DQDatasetRule(
            name="row_count_at_most_limit",
            criticality="error",
            check_func=check_funcs.is_aggr_not_greater_than,
            column="*",
            check_func_kwargs={"aggr_type": "count", "limit": limit},
        ),
    ]

    checked_df = DQEngine(ws).apply_checks(df, checks)

    assert sorted(row["id"] for row in checked_df.select("id").collect()) == [1, 2, 3]
    assert _issue_names(checked_df) == {
        1: (["key_is_a", *expected_count_errors], []),
        2: (["key_is_a", *expected_count_errors], []),
        3: (expected_count_errors, []),
    }


@pytest.mark.parametrize("trim_strings", [False, True])
@pytest.mark.parametrize("nulls_distinct", [False, True])
@pytest.mark.parametrize("composite", [False, True])
@pytest.mark.parametrize("use_expressions", [False, True])
def test_is_unique_trim_strings_combinations(
    spark: SparkSession,
    trim_strings: bool,
    nulls_distinct: bool,
    composite: bool,
    use_expressions: bool,
):
    rows = [
        (0, "123", 1),
        (1, " 123 ", 1),
        (2, "", 2),
        (3, "   ", 2),
        (4, None, 3),
        (5, None, 3),
        (6, "other", None),
        (7, "other", None),
        (8, "123", 9),
    ]
    df = spark.createDataFrame(rows, "id: int, a: string, b: int")
    names = ["a", "b"] if composite else ["a"]
    columns = [F.col(name) for name in names] if use_expressions else names
    condition, apply_method = is_unique(
        columns,
        nulls_distinct=nulls_distinct,
        trim_strings=trim_strings,
    )

    actual = apply_method(df).select("id", "a", "b", condition.alias("violation"))
    collected = actual.collect()
    violations = {row.id for row in collected if row.violation is not None}

    expected = {6, 7} if not composite or not nulls_distinct else set()
    if trim_strings:
        expected.update({0, 1, 2, 3})
    if not composite:
        expected.update({0, 8})
    if not nulls_distinct:
        expected.update({4, 5})

    assert violations == expected
    assert sorted((row.id, row.a, row.b) for row in collected) == rows


def test_is_unique_trim_strings_default_preserves_spaces(spark: SparkSession):
    df = spark.createDataFrame(
        [("123",), (" 123 ",), ("",), ("   ",)],
        "a: string",
    )
    condition, apply_method = is_unique(["a"])
    actual = apply_method(df).select(condition.alias("violation"))
    assert all(row.violation is None for row in actual.collect())


def test_is_unique_trim_strings_with_row_filter(spark: SparkSession):
    df = spark.createDataFrame(
        [(0, "123", 1), (1, " 123 ", 1), (2, "123 ", 0), (3, "single", 1)],
        "id: int, a: string, b: int",
    )
    condition, apply_method = is_unique(
        ["a"],
        row_filter="b = 1",
        trim_strings=True,
    )
    actual = apply_method(df).select("id", condition.alias("violation"))
    violations = {row.id: row.violation for row in actual.collect() if row.violation is not None}
    assert set(violations) == {0, 1}
    assert all("found 2 duplicates" in message for message in violations.values())


@pytest.mark.parametrize("trim_strings", [False, True])
def test_is_unique_trim_strings_with_lower_expression(
    spark: SparkSession,
    trim_strings: bool,
):
    df = spark.createDataFrame(
        [(0, "ABC"), (1, " abc "), (2, "different")],
        "id: int, a: string",
    )
    condition, apply_method = is_unique(
        [F.lower(F.col("a"))],
        trim_strings=trim_strings,
    )
    collected = apply_method(df).select("id", "a", condition.alias("violation")).collect()

    violations = {row.id for row in collected if row.violation is not None}
    assert violations == ({0, 1} if trim_strings else set())
    assert sorted((row.id, row.a) for row in collected) == [
        (0, "ABC"),
        (1, " abc "),
        (2, "different"),
    ]


def test_compare_datasets_with_fuzzy_row_matching(spark: SparkSession):
    df = spark.createDataFrame([("john", 1), ("jane", 2), ("zed", 3), (None, 4)], "id string, value int")
    ref_df = spark.createDataFrame([("jon", 1), ("jane", 5)], "id string, value int")
    condition, apply = compare_datasets(
        columns=["id"], ref_columns=["id"], ref_df_name="ref_df", fuzzy_matching_options={"max_distance": 1}
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("id", "value", condition.alias("violation")).collect()
    actual = {row["value"]: row["violation"] for row in rows}

    assert len(rows) == 4
    assert actual[1] is None
    assert json.loads(actual[2]) == {
        "row_missing": False,
        "row_extra": False,
        "changed": {"value": {"df": "2", "ref": "5"}},
    }
    assert json.loads(actual[3]) == {"row_missing": False, "row_extra": True, "changed": {"value": {"df": "3"}}}
    assert json.loads(actual[4]) == {"row_missing": False, "row_extra": True, "changed": {"value": {"df": "4"}}}


def test_compare_datasets_fuzzy_row_matching_breaks_ties_by_reference_values(spark: SparkSession):
    df = spark.createDataFrame([("john", 1), ("john", 1)], "id string, value int")
    ref_df = spark.createDataFrame([("jon", 7), ("jon", 1), ("joh", 9)], "id string, value int")
    condition, apply = compare_datasets(
        columns=["id"], ref_columns=["id"], ref_df_name="ref_df", fuzzy_matching_options={"max_distance": 1}
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select(condition.alias("violation")).collect()

    assert len(rows) == 2
    assert [json.loads(row["violation"]) for row in rows] == [
        {"row_missing": False, "row_extra": False, "changed": {"value": {"df": "1", "ref": "9"}}}
    ] * 2


def test_compare_datasets_fuzzy_row_matching_respects_row_filter(spark: SparkSession):
    df = spark.createDataFrame([("john", 1), ("zed", 3)], "id string, value int")
    ref_df = spark.createDataFrame([("JON", 1)], "id string, value int")
    condition, apply = compare_datasets(
        columns=["id"],
        ref_columns=["id"],
        ref_df_name="ref_df",
        row_filter="value = 1",
        fuzzy_matching_options={"min_similarity": 0.75, "case_sensitive": False},
    )

    rows = apply(df, spark, {"ref_df": ref_df}).select("id", condition.alias("violation")).collect()

    assert len(rows) == 2
    assert all(row["violation"] is None for row in rows)


@pytest.mark.parametrize("check_func", [check_funcs.has_fuzzy_match, check_funcs.compare_datasets])
def test_fuzzy_matching_checks_grow_plan_linearly(ws, spark: SparkSession, capsys, check_func: Callable):
    check_count = 8
    ref_df = spark.createDataFrame([[i] for i in range(10)], "id long")
    checks = [
        DQDatasetRule(
            name=f"fuzzy_{index}",
            criticality="error",
            check_func=check_func,
            columns=["id"],
            check_func_kwargs={
                "ref_columns": ["id"],
                "ref_df_name": "ref_df",
                "fuzzy_matching_options": {"max_distance": 0},
            },
        )
        for index in range(check_count)
    ]

    checked = DQEngine(ws).apply_checks(spark.range(10), checks, ref_dfs={"ref_df": ref_df})
    capsys.readouterr()
    checked.explain(extended=True)
    analyzed_plan = (
        capsys.readouterr().out.split("== Analyzed Logical Plan ==")[1].split("== Optimized Logical Plan ==")[0]
    )

    assert analyzed_plan.count("Range (") <= check_count + 1
    assert checked.filter(F.col("_errors").isNull()).count() == 10


def _fuzzy_test_df(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(
        [["apple", 1], ["aple", 2], ["APPLE", 3], ["banana", 4], ["cherry", 3], [None, 5]],
        SCHEMA,
    )
