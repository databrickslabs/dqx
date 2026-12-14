from decimal import Decimal
from typing import NamedTuple

import pyspark.sql.functions as F
import pytest

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.incremental.expressions import verdict_error_probability_column
from databricks.labs.dqx.incremental.operators import get_dataset_check_state
from databricks.labs.dqx.incremental.probability import verdict_error_probability
from databricks.labs.dqx.incremental.state import SIGN_COLUMN
from databricks.labs.dqx.rule import DQDatasetRule

SCHEMA = "id INT, k STRING, g STRING, cat STRING, qty INT, amount DECIMAL(10,2), flag BOOLEAN"


class Row(NamedTuple):
    key: str | None
    grp: str
    cat: str | None
    qty: int
    amount: Decimal | None
    flag: bool


BASE = {
    1: Row("x", "A", "a", 1, Decimal("1.10"), True),
    2: Row("y", "A", "b", 3, Decimal("2.25"), False),
    3: Row(None, "B", "a", 5, Decimal("3.00"), True),
    4: Row("z ", "B", "A", 2, None, True),
    5: Row(None, "B", None, 4, Decimal("0.50"), False),
}

STEPS: list[dict[int, Row | None]] = [
    {6: Row("x", "C", "b", 2, Decimal("4.00"), True), 2: Row("z", "A", "b", 7, Decimal("2.25"), False), 5: None},
    {
        1: None,
        3: Row("y", "A", "a", 5, Decimal("3.00"), True),
        7: Row(None, "C", "c", 0, Decimal("1.00"), False),
        8: Row("w", "A", "B", 3, Decimal("2.50"), True),
    },
    {6: Row("x", "C", "a", 2, Decimal("-1.25"), True), 4: None},
]


def _aggr(check_func, column, limit, aggr_type, **kwargs) -> DQDatasetRule:
    row_filter = kwargs.pop("filter", None)
    arguments = {"limit": limit, "aggr_type": aggr_type, **kwargs}
    return DQDatasetRule(check_func=check_func, column=column, filter=row_filter, check_func_kwargs=arguments)


CASES = [
    (DQDatasetRule(check_func=check_funcs.is_unique, columns=["k"]), "k IS NOT NULL", "found {} duplicates"),
    (
        DQDatasetRule(
            check_func=check_funcs.is_unique, columns=["k", "g"], check_func_kwargs={"nulls_distinct": False}
        ),
        "true",
        "found {} duplicates",
    ),
    (
        DQDatasetRule(check_func=check_funcs.is_unique, columns=["k"], filter="qty > 0"),
        "k IS NOT NULL AND qty > 0",
        "found {} duplicates",
    ),
    (
        DQDatasetRule(check_func=check_funcs.is_unique, columns=["k"], check_func_kwargs={"trim_strings": True}),
        "k IS NOT NULL",
        "found {} duplicates",
    ),
    (_aggr(check_funcs.is_aggr_not_greater_than, "*", 5, "count"), "true", "value {} in column"),
    (_aggr(check_funcs.is_aggr_not_greater_than, "id", 1, "count", group_by=["g"]), "true", "value {} in column"),
    (
        _aggr(check_funcs.is_aggr_not_less_than, "qty > 2", 1, "count_if", group_by=["g"], filter="flag"),
        "flag",
        "value {} in column",
    ),
    (
        _aggr(check_funcs.is_aggr_equal, "amount", "5", "sum", group_by=["g", "flag"], abs_tolerance=0.5),
        "true",
        "value {} in column",
    ),
    (_aggr(check_funcs.is_aggr_not_equal, "qty", 15, "sum"), "true", "value {} in column"),
    (_aggr(check_funcs.is_aggr_not_less_than, "amount", 6, "sum", filter="qty > 1"), "qty > 1", "value {} in column"),
    (_aggr(check_funcs.is_aggr_not_greater_than, "qty", 3, "avg", group_by=["g"]), "true", "value {} in column"),
    (_aggr(check_funcs.is_aggr_not_less_than, "qty", 3, "avg", filter="flag"), "flag", "value {} in column"),
    (
        DQDatasetRule(
            check_func=check_funcs.is_in_distribution,
            column="cat",
            check_func_kwargs={"distribution": {"a": 0.5, "b": 0.3}, "distance": 0.2},
        ),
        "true",
        "TVD={}",
    ),
    (
        DQDatasetRule(
            check_func=check_funcs.is_in_distribution,
            column="cat",
            filter="qty > 1",
            check_func_kwargs={"distribution": {"a": 0.4, "b": 0.4}, "distance": 0.1, "case_sensitive": False},
        ),
        "qty > 1",
        "TVD={}",
    ),
]


def _rows(snapshot: dict[int, Row]) -> list[tuple]:
    return [(row_id, *values) for row_id, values in sorted(snapshot.items())]


def _changes(before: dict[int, Row], step: dict[int, Row | None]) -> list[tuple]:
    removed = [(row_id, *before[row_id], -1) for row_id in step if row_id in before]
    added = [(row_id, *values, 1) for row_id, values in step.items() if values is not None]
    return removed + added


def _apply(before: dict[int, Row], step: dict[int, Row | None]) -> dict[int, Row]:
    after = {**before, **{row_id: values for row_id, values in step.items() if values is not None}}
    return {row_id: values for row_id, values in after.items() if step.get(row_id, values) is not None}


def _expected_metric(message_format: str, metric: str) -> str:
    return message_format.format(f"{float(metric):.6f}" if message_format.startswith("TVD") else metric)


@pytest.mark.parametrize("rule, flaggable, message_format", CASES)
def test_merged_state_matches_full_evaluation(ws, spark, rule, flaggable, message_format):
    engine = DQEngine(workspace_client=ws, spark=spark)
    snapshot = dict(BASE)
    df = spark.createDataFrame(_rows(snapshot), SCHEMA)
    state_check = get_dataset_check_state(rule, df.schema)
    assert state_check is not None
    state = state_check.initialize(df)
    outcomes = set()

    for step in ({}, *STEPS):
        changes = spark.createDataFrame(_changes(snapshot, step) or [], f"{SCHEMA}, {SIGN_COLUMN} INT")
        state = state_check.merge(state, state_check.delta(changes)).localCheckpoint()
        snapshot = _apply(snapshot, step)
        df = spark.createDataFrame(_rows(snapshot), SCHEMA)

        full = engine.apply_checks(df, [rule]).select(
            "id",
            F.expr(f"coalesce({flaggable}, false)").alias("flaggable"),
            state_check.group_key().alias("gk"),
            "_errors",
        )
        verdicts = state_check.evaluate(state)
        joined = full.join(verdicts, full.gk == verdicts.group_key, "left").collect()
        for row in joined:
            predicted = bool(row["flaggable"]) and bool(row["failed"])
            assert predicted == (row["_errors"] is not None), f"row {row['id']} after step {step}"
            outcomes.add(predicted)
            if predicted:
                assert _expected_metric(message_format, row["metric"]) in row["_errors"][0]["message"]
    assert outcomes == {True, False}


def _sketch(check_func, column, limit, aggr_type, **kwargs) -> DQDatasetRule:
    row_filter = kwargs.pop("filter", None)
    arguments = {"limit": limit, "aggr_type": aggr_type, **kwargs}
    return DQDatasetRule(check_func=check_func, column=column, filter=row_filter, check_func_kwargs=arguments)


SKETCH_CASES = [
    (_sketch(check_funcs.is_aggr_not_greater_than, "qty", 3, "median", group_by=["g"]), "true"),
    (_sketch(check_funcs.is_aggr_not_less_than, "qty", 4, "percentile", aggr_params={"percentile": 0.9}), "true"),
    (
        _sketch(
            check_funcs.is_aggr_not_greater_than,
            "amount",
            2,
            "approx_percentile",
            aggr_params={"percentile": 0.5},
            group_by=["flag"],
        ),
        "true",
    ),
    (_sketch(check_funcs.is_aggr_not_less_than, "cat", 3, "count_distinct"), "true"),
    (
        _sketch(
            check_funcs.is_aggr_not_greater_than, "k", 1, "approx_count_distinct", group_by=["g"], filter="qty > 1"
        ),
        "qty > 1",
    ),
]


@pytest.mark.parametrize("rule, flaggable", SKETCH_CASES)
def test_certain_sketch_verdicts_match_full_evaluation(ws, spark, skip_if_classic_compute, rule, flaggable):
    engine = DQEngine(workspace_client=ws, spark=spark)
    snapshot = dict(BASE)
    df = spark.createDataFrame(_rows(snapshot), SCHEMA)
    state_check = get_dataset_check_state(rule, df.schema, sketches=True)
    assert state_check is not None and state_check.is_approximate
    state = state_check.initialize(df)
    certain = 0
    deleted_seen = False

    for step in ({}, *STEPS):
        changes = spark.createDataFrame(_changes(snapshot, step) or [], f"{SCHEMA}, {SIGN_COLUMN} INT")
        state = state_check.merge(state, state_check.delta(changes)).localCheckpoint()
        snapshot = _apply(snapshot, step)
        df = spark.createDataFrame(_rows(snapshot), SCHEMA)
        deleted_seen = deleted_seen or bool(state.where(F.col("item") == "deleted").count())

        full = engine.apply_checks(df, [rule]).select(
            "id",
            F.expr(f"coalesce({flaggable}, false)").alias("flaggable"),
            state_check.group_key().alias("gk"),
            "_errors",
        )
        verdicts = state_check.evaluate(state)
        for row in full.join(verdicts, full.gk == verdicts.group_key, "left").collect():
            assert row["p_wrong"] is not None and 0 <= row["p_wrong"] <= 1
            if row["p_wrong"] == 0:
                certain += 1
                predicted = bool(row["flaggable"]) and bool(row["failed"])
                assert predicted == (row["_errors"] is not None), f"row {row['id']} after step {step}"
    assert certain > 0
    assert deleted_seen


def test_deletes_make_a_distinct_count_verdict_uncertain_until_the_state_is_rebuilt(spark, skip_if_classic_compute):
    rule = _sketch(check_funcs.is_aggr_not_less_than, "v", 8, "count_distinct")
    df = spark.range(10).select(F.col("id").cast("int").alias("v"))
    check = get_dataset_check_state(rule, df.schema, sketches=True)
    assert check is not None
    state = check.initialize(df)
    assert check.evaluate(state).collect()[0]["p_wrong"] == 0
    deleted = spark.range(3).select(F.col("id").cast("int").alias("v"), F.lit(-1).alias(SIGN_COLUMN))
    state = check.merge(state, check.delta(deleted))
    verdict = check.evaluate(state).collect()[0]
    assert (verdict["metric"], verdict["p_wrong"]) == ("10", 1.0)
    rebuilt = check.evaluate(check.initialize(df.where("v >= 3"))).collect()[0]
    assert (rebuilt["metric"], rebuilt["failed"], rebuilt["p_wrong"]) == ("7", True, 0.0)


def test_estimated_quantile_verdicts_have_a_small_probability_of_being_wrong(spark, skip_if_classic_compute):
    rule = _sketch(check_funcs.is_aggr_not_greater_than, "v", 540, "median")
    df = spark.range(1000).select(F.col("id").alias("v"))
    check = get_dataset_check_state(rule, df.schema, sketches=True)
    assert check is not None
    verdict = check.evaluate(check.initialize(df)).collect()[0]
    assert not verdict["failed"]
    assert 0 < verdict["p_wrong"] < 1e-6
    assert 480 <= float(verdict["metric"]) <= 520


GRID = [(d, b, s) for d in (0.0, 0.5, 1.0, 2.0, 5.0) for b in (0.0, 0.5, 1.0) for s in (0.0, 0.25, 1.0)]


def test_error_probability_column_matches_the_python_math(spark):
    grid = spark.createDataFrame(GRID, "distance DOUBLE, band DOUBLE, sigma DOUBLE")
    rows = grid.select(
        "*", verdict_error_probability_column(F.col("distance"), F.col("band"), F.col("sigma")).alias("p")
    ).collect()
    for row in rows:
        expected = verdict_error_probability(row["distance"], row["band"], row["sigma"])
        assert row["p"] == pytest.approx(expected, abs=1e-7), row
