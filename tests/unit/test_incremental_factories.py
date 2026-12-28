"""Tests fallback decisions and supported value types in incremental state factories."""

import operator

import pyspark.sql.functions as F
import pytest
from pyspark.sql import types

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.incremental.factories import aggregate_state, distribution_state, sketch_state, unique_state
from databricks.labs.dqx.incremental.sketches import DistinctCountSketchState, QuantileSketchState
from databricks.labs.dqx.incremental.state import AggregateState, DistributionState, UniqueState
from databricks.labs.dqx.rule import DQDatasetRule


@pytest.fixture
def aggregate_rule() -> DQDatasetRule:
    """Returns an aggregate rule for factory tests."""
    return DQDatasetRule(
        check_func=check_funcs.is_aggr_not_greater_than,
        column="value",
        check_func_kwargs={"limit": 10},
    )


@pytest.mark.parametrize("columns", [None, [], "value", [F.col("value")], ["missing"]])
def test_unique_state_rejects_keys_without_plain_schema_columns(aggregate_rule, columns):
    """Falls back when uniqueness keys cannot be represented exactly."""
    schema = types.StructType([types.StructField("value", types.LongType())])
    assert unique_state(aggregate_rule, {"columns": columns}, schema) is None


@pytest.mark.parametrize(
    "arguments, column_type",
    [
        ({"column": "missing", "distribution": {1: 1.0}, "distance": 0.1}, types.LongType()),
        ({"distribution": None}, types.LongType()),
        ({"distribution": []}, types.LongType()),
        ({"distribution": {}}, types.LongType()),
        ({"distance": True}, types.LongType()),
        ({"distance": "0.1"}, types.LongType()),
        ({}, types.ArrayType(types.LongType())),
        ({}, types.FloatType()),
        ({"distribution": {True: 1.0}}, types.LongType()),
        ({"distribution": {1: 1.0}}, types.BooleanType()),
    ],
)
def test_distribution_state_rejects_unsupported_arguments(aggregate_rule, arguments, column_type):
    """Falls back for unsupported distributions, distances and column types."""
    schema = types.StructType([types.StructField("value", column_type)])
    args = {"column": "value", "distribution": {1: 1.0}, "distance": 0.1, **arguments}
    assert distribution_state(aggregate_rule, args, schema) is None


@pytest.mark.parametrize(
    "arguments",
    [
        {"aggr_type": "sum", "column": "*"},
        {"aggr_type": "avg", "column": "*"},
        {"aggr_type": "count_if", "column": "*"},
        {"aggr_type": "sum", "column": F.col("value")},
        {"limit": True},
        {"limit": None},
        {"column": None},
    ],
)
def test_aggregate_state_rejects_unsupported_arguments(aggregate_rule, arguments):
    """Falls back when an aggregate cannot retain exact incremental state."""
    schema = types.StructType([types.StructField("value", types.LongType())])
    args = {"column": "value", "limit": 10, **arguments}
    assert aggregate_state(aggregate_rule, args, schema, compare_op=operator.gt) is None


@pytest.mark.parametrize(
    "params",
    [None, {}, {"percentile": True}, {"percentile": "0.5"}, {"percentile": -0.1}, {"percentile": 1.1}],
)
def test_sketch_state_rejects_invalid_percentile_ranks(aggregate_rule, params):
    """Falls back for missing or invalid scalar percentile ranks."""
    schema = types.StructType([types.StructField("value", types.LongType())])
    args = {"column": "value", "limit": 10, "aggr_type": "percentile", "aggr_params": params}
    assert sketch_state(aggregate_rule, args, schema, compare_op=operator.gt) is None


@pytest.mark.parametrize("rank", [0, 1])
def test_sketch_state_accepts_percentile_endpoints(aggregate_rule, rank):
    """Builds quantile states for the minimum and maximum ranks."""
    schema = types.StructType([types.StructField("value", types.LongType())])
    args = {"column": "value", "limit": 10, "aggr_type": "percentile", "aggr_params": {"percentile": rank}}
    assert isinstance(sketch_state(aggregate_rule, args, schema, compare_op=operator.gt), QuantileSketchState)


@pytest.mark.parametrize(
    "column_type",
    [
        types.DateType(),
        types.TimestampType(),
        types.DecimalType(10, 2),
        types.StringType(),
        types.FloatType(),
        types.DoubleType(),
        types.BooleanType(),
        types.LongType(),
    ],
)
def test_distinct_sketch_supports_value_types(aggregate_rule, column_type):
    """Builds distinct-count states for supported scalar Spark types."""
    schema = types.StructType([types.StructField("value", column_type)])
    args = {"column": "value", "limit": 10, "aggr_type": "count_distinct"}
    state = sketch_state(aggregate_rule, args, schema, compare_op=operator.gt)
    assert isinstance(state, DistinctCountSketchState)
    assert state.rule is aggregate_rule


def test_unique_state_supports_plain_schema_columns():
    """Builds uniqueness state for a supported top-level key."""
    schema = types.StructType([types.StructField("value", types.LongType())])
    rule = DQDatasetRule(check_func=check_funcs.is_unique, columns=["value"])
    state = unique_state(rule, {"columns": ["value"]}, schema)
    assert isinstance(state, UniqueState)
    assert state.rule is rule


def test_distribution_state_supports_compatible_distribution_keys():
    """Builds distribution state when keys match the column type."""
    schema = types.StructType([types.StructField("value", types.LongType())])
    args = {"column": "value", "distribution": {1: 1.0}, "distance": 0.1}
    rule = DQDatasetRule(
        check_func=check_funcs.is_in_distribution,
        column="value",
        check_func_kwargs={"distribution": {1: 1.0}, "distance": 0.1},
    )
    state = distribution_state(rule, args, schema)
    assert isinstance(state, DistributionState)
    assert state.rule is rule


def test_aggregate_state_supports_integral_sums():
    """Builds exact sum state with Spark's widened integral sum type."""
    schema = types.StructType([types.StructField("value", types.IntegerType())])
    args = {"column": "value", "limit": 10, "aggr_type": "sum"}
    rule = DQDatasetRule(
        check_func=check_funcs.is_aggr_not_greater_than,
        column="value",
        check_func_kwargs={"limit": 10, "aggr_type": "sum"},
    )
    state = aggregate_state(rule, args, schema, compare_op=operator.gt)
    assert isinstance(state, AggregateState)
    assert state.rule is rule
    assert state.sum_type == types.LongType()
