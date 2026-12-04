from unittest.mock import create_autospec

import pytest
from pyspark.errors import AnalysisException
from pyspark.sql import SparkSession, types

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.incremental.operators import get_dataset_check_state, sketch_functions_available
from databricks.labs.dqx.incremental.probability import (
    distinct_count_error_probability,
    normal_tail,
    quantile_error_probability,
    verdict_error_probability,
)
from databricks.labs.dqx.incremental.registry import DATASET_CHECK_STATES, SKETCH_CHECK_STATES
from databricks.labs.dqx.incremental.sketches import (
    KLL_RANK_ERROR,
    THETA_NOMINAL_ENTRIES,
    Z_99,
    DistinctCountSketchState,
    QuantileSketchState,
)
from databricks.labs.dqx.incremental.state import AggregateState, DistributionState, UniqueState
from databricks.labs.dqx.rule import DQDatasetRule, DQRowRule

SCHEMA = types.StructType(
    [
        types.StructField("id", types.LongType()),
        types.StructField("name", types.StringType()),
        types.StructField("amount", types.DecimalType(10, 2)),
        types.StructField("qty", types.IntegerType()),
        types.StructField("ratio", types.DoubleType()),
        types.StructField("region", types.StringType()),
        types.StructField("active", types.BooleanType()),
        types.StructField("day", types.DateType()),
        types.StructField("tags", types.ArrayType(types.StringType())),
    ]
)


def _rule(check_func, **kwargs) -> DQDatasetRule:
    return DQDatasetRule(check_func=check_func, **kwargs)


def _aggr(aggr_type: str = "count", **kwargs) -> DQDatasetRule:
    column = kwargs.pop("column", "qty")
    row_filter = kwargs.pop("filter", None)
    arguments = {"limit": 10, "aggr_type": aggr_type, **kwargs}
    return _rule(check_funcs.is_aggr_not_greater_than, column=column, filter=row_filter, check_func_kwargs=arguments)


def test_registry_covers_the_supported_checks():
    assert set(DATASET_CHECK_STATES) == {
        check_funcs.is_unique,
        check_funcs.is_in_distribution,
        check_funcs.is_aggr_not_greater_than,
        check_funcs.is_aggr_not_less_than,
        check_funcs.is_aggr_equal,
        check_funcs.is_aggr_not_equal,
    }


@pytest.mark.parametrize(
    "rule, expected_type, is_global",
    [
        (_rule(check_funcs.is_unique, columns=["id"]), UniqueState, False),
        (_rule(check_funcs.is_unique, columns=["id", "name"], filter="qty > 0"), UniqueState, False),
        (
            _rule(
                check_funcs.is_in_distribution,
                column="region",
                check_func_kwargs={"distribution": {"eu": 0.5}, "distance": 0.1},
            ),
            DistributionState,
            True,
        ),
        (_aggr("count"), AggregateState, True),
        (_aggr("count", column="*"), AggregateState, True),
        (_aggr("count_if", column="qty > 5", group_by=["region"]), AggregateState, False),
        (_aggr("sum", column="amount", group_by=["region", "active"]), AggregateState, False),
        (_aggr("avg", column="qty", limit="100"), AggregateState, True),
        (
            _rule(
                check_funcs.is_aggr_equal,
                column="qty",
                check_func_kwargs={"limit": 3, "aggr_type": "sum", "abs_tolerance": 0.5},
            ),
            AggregateState,
            True,
        ),
    ],
)
def test_supported_checks_have_a_state(rule, expected_type, is_global):
    state = get_dataset_check_state(rule, SCHEMA)
    assert isinstance(state, expected_type)
    assert state.is_global is is_global
    assert state.rule is rule


def test_sum_state_keeps_the_type_spark_sums_into():
    decimal_sum = get_dataset_check_state(_aggr("sum", column="amount"), SCHEMA)
    integer_sum = get_dataset_check_state(_aggr("sum", column="qty"), SCHEMA)
    count = get_dataset_check_state(_aggr("count"), SCHEMA)
    assert decimal_sum is not None and decimal_sum.sum_type == types.DecimalType(20, 2)
    assert integer_sum is not None and integer_sum.sum_type == types.LongType()
    assert count is not None and count.sum_type is None


@pytest.mark.parametrize(
    "rule",
    [
        _aggr("min"),
        _aggr("count_distinct"),
        _aggr("percentile", aggr_params={"percentile": 0.5}),
        _aggr("count", aggr_params={"ignorenulls": True}),
        _aggr("count", limit="other_column"),
        _aggr("sum", column="ratio"),
        _aggr("avg", column="amount"),
        _aggr("sum", column="qty + 1"),
        _aggr("count", group_by=["ratio"]),
        _aggr("count", group_by=["missing"]),
        _aggr("count", filter="id IN (SELECT id FROM other)"),
        _rule(check_funcs.is_unique, columns=["ratio"]),
        _rule(check_funcs.is_unique, columns=["missing"]),
        _rule(
            check_funcs.is_in_distribution,
            column="region",
            check_func_kwargs={"distribution": {1: 0.5}, "distance": 0.1},
        ),
        _rule(check_funcs.has_valid_schema, check_func_kwargs={"expected_schema": SCHEMA}),
        DQRowRule(check_func=check_funcs.is_not_null, column="id"),
    ],
)
def test_other_checks_and_arguments_are_evaluated_in_full(rule):
    assert get_dataset_check_state(rule, SCHEMA) is None


def test_sketch_registry_covers_the_upper_and_lower_bound_checks():
    assert set(SKETCH_CHECK_STATES) == {check_funcs.is_aggr_not_greater_than, check_funcs.is_aggr_not_less_than}


def _lower(aggr_type: str, **kwargs) -> DQDatasetRule:
    column = kwargs.pop("column", "qty")
    arguments = {"limit": 10, "aggr_type": aggr_type, **kwargs}
    return _rule(check_funcs.is_aggr_not_less_than, column=column, check_func_kwargs=arguments)


@pytest.mark.parametrize(
    "rule, expected_type, is_global",
    [
        (_aggr("median"), QuantileSketchState, True),
        (_aggr("median", column="ratio", group_by=["region"]), QuantileSketchState, False),
        (_aggr("percentile", column="amount", aggr_params={"percentile": 0.9}), QuantileSketchState, True),
        (_lower("approx_percentile", aggr_params={"percentile": 0.1}, group_by=["region"]), QuantileSketchState, False),
        (_aggr("count_distinct", column="name"), DistinctCountSketchState, True),
        (_lower("approx_count_distinct", column="day", group_by=["active"]), DistinctCountSketchState, False),
        (_aggr("count_distinct", column="amount", filter="qty > 0"), DistinctCountSketchState, True),
    ],
)
def test_quantile_and_distinct_checks_have_a_sketch_state_when_the_runtime_has_sketches(rule, expected_type, is_global):
    assert get_dataset_check_state(rule, SCHEMA) is None
    state = get_dataset_check_state(rule, SCHEMA, sketches=True)
    assert isinstance(state, expected_type)
    assert state.is_approximate
    assert state.is_global is is_global
    assert state.rule is rule


def test_exact_states_win_over_sketches():
    state = get_dataset_check_state(_aggr("count"), SCHEMA, sketches=True)
    assert isinstance(state, AggregateState)
    assert not state.is_approximate


@pytest.mark.parametrize(
    "rule",
    [
        _rule(
            check_funcs.is_aggr_equal,
            column="qty",
            check_func_kwargs={"limit": 3, "aggr_type": "median"},
        ),
        _rule(
            check_funcs.is_aggr_not_equal,
            column="qty",
            check_func_kwargs={"limit": 3, "aggr_type": "count_distinct"},
        ),
        _aggr("median", column="name"),
        _aggr("median", aggr_params={"percentile": 0.5}),
        _aggr("percentile"),
        _aggr("percentile", aggr_params={"percentile": 1.5}),
        _aggr("percentile", aggr_params={"percentile": [0.1, 0.9]}),
        _aggr("approx_percentile", aggr_params={"percentile": 0.5, "accuracy": 100}),
        _aggr("approx_count_distinct", aggr_params={"rsd": 0.01}),
        _aggr("count_distinct", column="tags"),
        _aggr("count_distinct", column="qty + 1"),
        _aggr("median", limit="other_column"),
        _aggr("median", group_by=["ratio"]),
        _aggr("min"),
    ],
)
def test_other_sketch_arguments_are_evaluated_in_full(rule):
    assert get_dataset_check_state(rule, SCHEMA, sketches=True) is None


def test_normal_tail():
    assert normal_tail(0) == pytest.approx(0.5)
    assert normal_tail(1.96) == pytest.approx(0.025, abs=1e-4)
    assert normal_tail(Z_99) == pytest.approx(0.005, abs=1e-6)


@pytest.mark.parametrize(
    "distance, band, sigma, expected",
    [
        (5.0, 0.0, 0.0, 0.0),
        (0.0, 0.0, 0.0, 0.0),
        (2.0, 3.0, 0.0, 1.0),
        (3.0, 3.0, 1.0, 1.0),
        (4.0, 3.0, 0.0, 0.0),
        (0.0, 0.0, 1.0, 0.5),
        (5.0, 3.0, 1.0, normal_tail(2.0)),
        (1.96, 0.0, 1.0, normal_tail(1.96)),
    ],
)
def test_verdict_error_probability(distance, band, sigma, expected):
    assert verdict_error_probability(distance, band, sigma) == pytest.approx(expected)


def test_exact_distinct_count_verdicts_are_certain_until_rows_are_deleted():
    assert distinct_count_error_probability(100, 95, 0) == 0.0
    assert distinct_count_error_probability(100, 100, 0) == 0.0
    assert distinct_count_error_probability(100, 95, 10) == 1.0
    assert distinct_count_error_probability(100, 90, 10) == 1.0
    assert distinct_count_error_probability(100, 89, 10) == 0.0
    assert distinct_count_error_probability(100, 101, 10) == 0.0


def test_estimated_distinct_count_verdicts_use_the_relative_standard_error_and_the_delete_bound():
    sigma = 10_000 / THETA_NOMINAL_ENTRIES**0.5
    assert distinct_count_error_probability(10_000, 10_500, 0) == pytest.approx(normal_tail(500 / sigma))
    assert distinct_count_error_probability(10_000, 9_400, 100) == pytest.approx(normal_tail(500 / sigma))
    assert distinct_count_error_probability(10_000, 9_950, 100) == 1.0
    assert distinct_count_error_probability(10_000, 10_050, 0) > 0.3


def test_exact_quantile_verdicts_allow_for_interpolation_and_deletes():
    assert quantile_error_probability(0.2, 0.5, 10, 0, interpolated=True, exact=True) == 0.0
    assert quantile_error_probability(0.4, 0.5, 10, 0, interpolated=True, exact=True) == 0.0
    assert quantile_error_probability(0.5, 0.5, 10, 0, interpolated=True, exact=True) == 1.0
    assert quantile_error_probability(0.6, 0.5, 10, 0, interpolated=True, exact=True) == 0.0
    assert quantile_error_probability(0.5, 0.5, 9, 0, interpolated=True, exact=True) == 0.0
    assert quantile_error_probability(2 / 3, 0.5, 3, 0, interpolated=True, exact=True) == 0.0
    assert quantile_error_probability(0.4, 0.5, 10, 0, interpolated=False, exact=True) == 0.0
    assert quantile_error_probability(0.4, 0.5, 10, 1, interpolated=False, exact=True) == 1.0
    assert quantile_error_probability(0.3, 0.5, 10, 1, interpolated=True, exact=True) == 1.0
    assert quantile_error_probability(0.1, 0.5, 10, 1, interpolated=True, exact=True) == 0.0


def test_estimated_quantile_verdicts_use_the_rank_error_and_the_delete_bound():
    sigma = KLL_RANK_ERROR / Z_99
    assert KLL_RANK_ERROR == pytest.approx(0.0133, abs=1e-4)
    assert quantile_error_probability(0.49, 0.5, 100_000, 0, False, False) == pytest.approx(normal_tail(0.01 / sigma))
    assert quantile_error_probability(0.40, 0.5, 100_000, 0, False, False) < 1e-6
    assert quantile_error_probability(0.48, 0.5, 100_000, 1_000, False, False) == pytest.approx(
        normal_tail(0.01 / sigma)
    )
    assert quantile_error_probability(0.48, 0.5, 100_000, 2_500, False, False) == 1.0


def test_sketch_functions_are_probed_at_runtime():
    spark = create_autospec(SparkSession)
    assert sketch_functions_available(spark)
    spark.sql.side_effect = AnalysisException("[UNRESOLVED_ROUTINE] kll_sketch_agg_bigint")
    assert not sketch_functions_available(spark)
