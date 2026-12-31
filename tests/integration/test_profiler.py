import dataclasses
from datetime import date, datetime, timezone
from decimal import Decimal
import logging

import pytest
import pyspark.sql.types as T
from pyspark.sql import functions as F
from databricks.sdk.errors import NotFound

from databricks.labs.dqx.config import InputConfig, LLMModelConfig
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.errors import InvalidConfigError, InvalidParameterError
from databricks.labs.dqx.profiler.generator import DQGenerator
from databricks.labs.dqx.profiler.profiler import DQProfiler, DQProfile
from databricks.labs.dqx.profiler.profiler_column_metrics import (
    PROFILE_COLUMN_METRIC_REGISTRY,
    RESERVED_PROFILE_COLUMN_METRIC_KEYS,
    register_profile_column_metric,
)
from databricks.labs.dqx.profiler.common import is_geospatial
from databricks.labs.dqx.profiler.profile_builder import (
    GEOSPATIAL_PROFILE_NAMES,
    PROFILE_BUILDER_REGISTRY,
    register_profile_builder,
)
from databricks.labs.dqx import telemetry

from tests.constants import TEST_CATALOG


@pytest.fixture
def snapshot_profile_column_metric_registry():
    original_registry = dict(PROFILE_COLUMN_METRIC_REGISTRY)
    try:
        yield
    finally:
        PROFILE_COLUMN_METRIC_REGISTRY.clear()
        PROFILE_COLUMN_METRIC_REGISTRY.update(original_registry)


@pytest.fixture
def snapshot_profile_builder_registry():
    original_registry = dict(PROFILE_BUILDER_REGISTRY)
    try:
        yield
    finally:
        PROFILE_BUILDER_REGISTRY.clear()
        PROFILE_BUILDER_REGISTRY.update(original_registry)


def test_profiler_profiles_column_names_containing_dots(spark, ws):
    # A raw column name is parsed as a field path, so "X.Y Z." used to fail with INVALID_ATTRIBUTE_NAME_SYNTAX
    # and "a.b" with UNRESOLVED_COLUMN, even when no check used those columns.
    inp_df = spark.createDataFrame(
        [[1, "x", 10], [2, "y", 20], [3, None, 30]],
        schema="id int, `X.Y Z.` string, `a.b` int",
    )

    stats, profiles = DQProfiler(ws).profile(
        inp_df, options={"sample_fraction": None, "llm_primary_key_detection": False, "has_no_outliers": True}
    )

    assert {"id", "X.Y Z.", "a.b"} <= set(stats)
    assert DQProfile(name="is_not_null", column="`a.b`", description=None, parameters=None) in profiles
    assert (
        DQProfile(
            name="min_max",
            column="`a.b`",
            description="Real min/max values were used",
            parameters={"min": 10, "max": 30},
        )
        in profiles
    )
    # The trailing-dot name also goes through the profile builders; it has a null, so is_not_null is not proposed.
    trailing_dot_profiles = [profile for profile in profiles if profile.column == "`X.Y Z.`"]
    assert trailing_dot_profiles
    assert all(profile.name != "is_not_null" for profile in trailing_dot_profiles)

    sampled_stats, _ = DQProfiler(ws).profile(
        inp_df,
        options={"sample_by_column": "a.b", "sample_fraction": 1.0, "llm_primary_key_detection": False},
    )
    assert {"id", "X.Y Z.", "a.b"} <= set(sampled_stats)


def test_profiler(spark, ws):
    inp_schema = T.StructType(
        [
            T.StructField("t1", T.IntegerType()),
            T.StructField("d1", T.DecimalType(10, 2)),
            T.StructField("t2", T.StringType()),
            T.StructField(
                "s1",
                T.StructType(
                    [
                        T.StructField("ns1", T.TimestampType()),
                        T.StructField(
                            "s2",
                            T.StructType([T.StructField("ns2", T.StringType()), T.StructField("ns3", T.DateType())]),
                        ),
                    ]
                ),
            ),
            T.StructField("b1", T.ByteType()),
        ]
    )
    inp_df = spark.createDataFrame(
        [
            [
                1,
                Decimal("1.23"),
                " test ",
                {
                    "ns1": datetime.fromisoformat("2023-01-08T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("2023-01-08")},
                },
                0,
            ],
            [
                2,
                Decimal("2.41"),
                "test2",
                {
                    "ns1": datetime.fromisoformat("2023-01-07T10:00:11+00:00"),
                    "s2": {"ns2": "test2", "ns3": date.fromisoformat("2023-01-07")},
                },
                1,
            ],
            [
                3,
                Decimal("333323.0"),
                None,
                {
                    "ns1": datetime.fromisoformat("2023-01-06T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("2023-01-06")},
                },
                0,
            ],
        ],
        schema=inp_schema,
    )

    profiler = DQProfiler(ws)
    stats, profiles = profiler.profile(
        inp_df, options={"sample_fraction": None, "llm_primary_key_detection": False, "has_no_outliers": True}
    )

    expected_profiles = [
        DQProfile(name="is_not_null", column="t1", description=None, parameters=None),
        DQProfile(
            name="min_max", column="t1", description="Real min/max values were used", parameters={"min": 1, "max": 3}
        ),
        DQProfile(
            name="has_no_outliers",
            column="t1",
            description="Column t1 has 0.0% of outliers (allowed: 1.0%). Lower boundary - -1.5, upper boundary - 5.5.",
            parameters=None,
            filter=None,
        ),
        DQProfile(name="is_not_null", column="d1", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="d1",
            description="Real min/max values were used",
            parameters={"max": Decimal("333323.00"), "min": Decimal("1.23")},
        ),
        DQProfile(
            name="is_not_empty",
            column="t2",
            description=None,
            parameters={"trim_strings": True},
        ),
        DQProfile(name="is_not_null", column="s1.ns1", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="s1.ns1",
            description="Real min/max values were used",
            parameters={
                "min": datetime(2023, 1, 6, 0, 0, tzinfo=timezone.utc),
                "max": datetime(2023, 1, 9, 0, 0, tzinfo=timezone.utc),
            },
        ),
        DQProfile(name="is_not_null_or_empty", column="s1.s2.ns2", description=None, parameters={"trim_strings": True}),
        DQProfile(name="is_not_null", column="s1.s2.ns3", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="s1.s2.ns3",
            description="Real min/max values were used",
            parameters={"min": date(2023, 1, 6), "max": date(2023, 1, 8)},
        ),
        DQProfile(name="is_not_null", column="b1", description=None, parameters=None),
    ]

    assert len(stats.keys()) > 0
    assert profiles == expected_profiles


def test_profiler_is_in_large_table_few_distinct_values(spark, ws):
    # Regression: is_in was previously gated on total_count <= max_in_count instead of distinct_count.
    # A table with 100 rows but only 3 distinct status values should still produce an is_in profile.
    schema = T.StructType([T.StructField("status", T.StringType())])
    rows = [["active"], ["inactive"], ["pending"]] * 34  # 102 rows, 3 distinct values
    input_df = spark.createDataFrame(rows, schema=schema)

    profiler = DQProfiler(ws)
    _, profiles = profiler.profile(input_df, options={"sample_fraction": None, "llm_primary_key_detection": False})

    is_in_profiles = [p for p in profiles if p.name == "is_in" and p.column == "status"]
    assert len(is_in_profiles) == 1
    assert set(is_in_profiles[0].parameters["in"]) == {"active", "inactive", "pending"}


@pytest.mark.parametrize(
    "timestamp_type",
    [T.TimestampType(), T.TimestampNTZType()],
    ids=["timestamp", "timestamp_ntz"],
)
@pytest.mark.parametrize(
    ("rounding", "expected_parameters"),
    [
        (
            False,
            {
                "min": datetime(2024, 1, 1, 0, 0, 0, 123456, tzinfo=timezone.utc),
                "max": datetime(2024, 12, 31, 23, 59, 59, 654321, tzinfo=timezone.utc),
            },
        ),
        (
            True,
            {
                "min": datetime(2024, 1, 1, tzinfo=timezone.utc),
                "max": datetime(2025, 1, 1, tzinfo=timezone.utc),
            },
        ),
    ],
    ids=["rounding_disabled", "rounding_enabled"],
)
def test_profiler_timestamp_precision_and_rounding(
    spark, ws, set_utc_timezone, timestamp_type, rounding, expected_parameters
):
    schema = T.StructType([T.StructField("created_at", timestamp_type)])
    input_df = spark.createDataFrame(
        [
            [datetime(2024, 1, 1, 0, 0, 0, 123456)],
            # An interior value between the min and max, so the assertion checks min/max actually
            # select the extremes rather than just echoing a two-row dataset.
            [datetime(2024, 6, 15, 12, 30, 30, 500000)],
            [datetime(2024, 12, 31, 23, 59, 59, 654321)],
        ],
        schema=schema,
    )

    profiler = DQProfiler(ws)
    _, profiles = profiler.profile(
        input_df, options={"sample_fraction": None, "llm_primary_key_detection": False, "round": rounding}
    )

    min_max_profiles = [p for p in profiles if p.name == "min_max" and p.column == "created_at"]
    assert len(min_max_profiles) == 1
    assert min_max_profiles[0].parameters == expected_parameters


def test_profiler_column_metrics_flow_into_generated_profiles(spark, ws):
    # Exercises the _build_column_metrics → _build_profiles_for_column flow through the public profile() API.
    # The generated is_not_null + min_max profiles depend on count_non_null, count_null, min and max being
    # correctly aggregated and merged for the column.
    schema = T.StructType([T.StructField("amount", T.IntegerType())])
    input_df = spark.createDataFrame([[10], [20], [30], [40], [50]], schema=schema)

    profiler = DQProfiler(ws)
    _, profiles = profiler.profile(
        input_df,
        options={"sample_fraction": None, "llm_primary_key_detection": False, "remove_outliers": False},
    )

    assert DQProfile(name="is_not_null", column="amount", description=None, parameters=None) in profiles
    min_max = next(p for p in profiles if p.name == "min_max" and p.column == "amount")
    assert min_max.parameters == {"min": 10, "max": 50}


def test_profiler_high_null_ratio_column_skips_is_not_null(spark, ws):
    # Exercises the count_null derivation in _build_column_metrics (total_count - count_non_null): with
    # null_ratio above max_null_ratio the null_or_empty builder must skip is_not_null generation for the column.
    schema = T.StructType([T.StructField("sparse", T.IntegerType())])
    input_df = spark.createDataFrame([[None], [None], [None], [None], [1]], schema=schema)

    profiler = DQProfiler(ws)
    _, profiles = profiler.profile(
        input_df,
        options={"sample_fraction": None, "llm_primary_key_detection": False, "max_null_ratio": 0.1},
    )

    assert not [p for p in profiles if p.name == "is_not_null" and p.column == "sparse"]


def test_profiler_uses_registered_custom_column_metric(spark, ws, snapshot_profile_column_metric_registry):
    # Verifies the register_profile_column_metric extension point end-to-end:
    # a user-registered metric is executed against each column during profiling and its
    # aggregated value is exposed under the registered key in the returned summary_stats.
    metric_key = "p50"

    @register_profile_column_metric(metric_key)
    def _p50(_field, column_label):
        return F.percentile_approx(F.col(column_label), 0.5)

    schema = T.StructType([T.StructField("amount", T.IntegerType())])
    input_df = spark.createDataFrame([[10], [20], [30], [40], [50]], schema=schema)

    profiler = DQProfiler(ws)
    summary_stats, _ = profiler.profile(
        input_df,
        options={"sample_fraction": None, "llm_primary_key_detection": False, "remove_outliers": False},
    )

    assert summary_stats["amount"][metric_key] == 30


def test_profiler_drops_registered_custom_column_metric_that_evaluates_to_null(
    spark, ws, snapshot_profile_column_metric_registry
):
    # A user-registered metric whose aggregation evaluates to SQL NULL must not surface in
    # summary_stats — otherwise downstream consumers (profile builders, count_null derivation)
    # would need to defensively handle None for every metric key.
    metric_key = "always_null"

    @register_profile_column_metric(metric_key)
    def _always_null(_field, _column_label):
        return F.max(F.lit(None).cast(T.LongType()))

    schema = T.StructType([T.StructField("amount", T.IntegerType())])
    input_df = spark.createDataFrame([[10], [20], [30], [40], [50]], schema=schema)

    profiler = DQProfiler(ws)
    summary_stats, _ = profiler.profile(
        input_df,
        options={"sample_fraction": None, "llm_primary_key_detection": False, "remove_outliers": False},
    )

    assert metric_key not in summary_stats["amount"]


def test_profiler_rejects_reserved_metric_key_and_keeps_count_derivation_intact(
    spark, ws, snapshot_profile_column_metric_registry
):
    # Guards against overwriting builtin metric: a user metric registered under the reserved
    # key "count_non_null" (or "count" / "count_null") must be refused at registration time so it
    # cannot collide with the inline aggregation and corrupt count_null (which is derived as
    # total_count - count_non_null).
    with pytest.raises(InvalidParameterError):
        register_profile_column_metric("count_non_null")(lambda _field, _column_label: F.count("*"))

    for reserved_key in RESERVED_PROFILE_COLUMN_METRIC_KEYS:
        assert PROFILE_COLUMN_METRIC_REGISTRY.get(reserved_key) is None

    schema = T.StructType([T.StructField("amount", T.IntegerType())])
    input_df = spark.createDataFrame([[10], [20], [None], [40], [None]], schema=schema)

    profiler = DQProfiler(ws)
    summary_stats, _ = profiler.profile(
        input_df,
        options={"sample_fraction": None, "llm_primary_key_detection": False, "remove_outliers": False},
    )

    amount_stats = summary_stats["amount"]
    assert amount_stats["count"] == 5
    assert amount_stats["count_non_null"] == 3
    assert amount_stats["count_null"] == 2
    assert amount_stats["count_non_null"] + amount_stats["count_null"] == amount_stats["count"]


def test_profiler_registered_custom_builder_consumes_custom_metric(
    spark, ws, snapshot_profile_column_metric_registry, snapshot_profile_builder_registry
):
    # Verifies the full extension path end-to-end (register_profile_column_metric +
    # register_profile_builder together): a custom column metric is computed during profiling and
    # exposed under its key in profiler_metrics, and a custom builder reads that value to emit a
    # DQProfile through the public profile() API. This is the workflow documented in the profiling
    # guide, and the composition of the two registries is not covered by any other test.
    metric_key = "p10"

    @register_profile_column_metric(metric_key)
    def _p10(_field, column_label):
        return F.percentile_approx(F.col(column_label), 0.1)

    @register_profile_builder("p10_lower_bound")
    def _p10_lower_bound(_df, column_name, _column_type, profiler_metrics, _profiler_options):
        p10 = profiler_metrics.get(metric_key)
        if p10 is None:
            return None
        return DQProfile(
            name="min_max",
            column=column_name,
            description=f"Lower bound set to 10th percentile ({p10})",
            parameters={"min": p10},
        )

    schema = T.StructType([T.StructField("amount", T.IntegerType())])
    input_df = spark.createDataFrame([[10], [20], [30], [40], [50]], schema=schema)

    profiler = DQProfiler(ws)
    summary_stats, profiles = profiler.profile(
        input_df,
        options={"sample_fraction": None, "llm_primary_key_detection": False, "remove_outliers": False},
    )

    # The custom metric reached summary_stats, and the built-in count_distinct metric is present too.
    expected_p10 = summary_stats["amount"][metric_key]
    assert summary_stats["amount"]["count_distinct"] == 5

    # The custom builder consumed that metric and emitted a profile with the metric's value.
    custom_profiles = [
        p for p in profiles if p.description and p.description.startswith("Lower bound set to 10th percentile")
    ]
    assert len(custom_profiles) == 1
    assert custom_profiles[0].column == "amount"
    assert custom_profiles[0].parameters == {"min": expected_p10}


def test_profiler_rounding_midnight_behavior(spark, ws, set_utc_timezone):
    inp_schema = T.StructType(
        [
            T.StructField("t1", T.IntegerType()),
            T.StructField("d1", T.DecimalType(10, 2)),
            T.StructField("t2", T.StringType()),
            T.StructField(
                "s1",
                T.StructType(
                    [
                        T.StructField("ns1", T.TimestampType()),
                        T.StructField(
                            "s2",
                            T.StructType([T.StructField("ns2", T.StringType()), T.StructField("ns3", T.DateType())]),
                        ),
                    ]
                ),
            ),
            T.StructField("b1", T.ByteType()),
        ]
    )
    inp_df = spark.createDataFrame(
        [
            [
                1,
                Decimal("1.23"),
                " test ",
                {
                    "ns1": datetime.fromisoformat("2023-01-08T00:00:00+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("2023-01-08")},
                },
                0,
            ],
            [
                2,
                Decimal("2.41"),
                "test2",
                {
                    "ns1": datetime.fromisoformat("2023-01-07T10:00:11+00:00"),
                    "s2": {"ns2": "test2", "ns3": date.fromisoformat("2023-01-07")},
                },
                1,
            ],
            [
                3,
                Decimal("333323.0"),
                None,
                {
                    "ns1": datetime.fromisoformat("2023-01-06T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("2023-01-06")},
                },
                0,
            ],
        ],
        schema=inp_schema,
    )

    profiler = DQProfiler(ws)
    stats, profiles = profiler.profile(
        inp_df, options={"sample_fraction": None, "llm_primary_key_detection": False, "has_no_outliers": True}
    )

    expected_profiles = [
        DQProfile(name="is_not_null", column="t1", description=None, parameters=None),
        DQProfile(
            name="min_max", column="t1", description="Real min/max values were used", parameters={"min": 1, "max": 3}
        ),
        DQProfile(
            name="has_no_outliers",
            column="t1",
            description="Column t1 has 0.0% of outliers (allowed: 1.0%). Lower boundary - -1.5, upper boundary - 5.5.",
            parameters=None,
            filter=None,
        ),
        DQProfile(name="is_not_null", column="d1", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="d1",
            description="Real min/max values were used",
            parameters={"max": Decimal("333323.00"), "min": Decimal("1.23")},
        ),
        DQProfile(
            name="is_not_empty", column="t2", description=None, parameters={"trim_strings": True}
        ),  # t2 contains null values
        DQProfile(name="is_not_null", column="s1.ns1", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="s1.ns1",
            description="Real min/max values were used",
            parameters={
                "min": datetime(2023, 1, 6, 0, 0, tzinfo=timezone.utc),
                "max": datetime(2023, 1, 8, 0, 0, tzinfo=timezone.utc),
            },
        ),
        DQProfile(
            name="is_not_null_or_empty", column="s1.s2.ns2", description=None, parameters={"trim_strings": True}
        ),  # s1.s2.ns2 contains non-null and non-empty values
        DQProfile(name="is_not_null", column="s1.s2.ns3", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="s1.s2.ns3",
            description="Real min/max values were used",
            parameters={"min": date(2023, 1, 6), "max": date(2023, 1, 8)},
        ),
        DQProfile(name="is_not_null", column="b1", description=None, parameters=None),
    ]
    assert len(stats.keys()) > 0
    assert profiles == expected_profiles


def test_profiler_non_default_profile_options(spark, ws):
    input_schema = T.StructType(
        [
            T.StructField("t1", T.IntegerType()),
            T.StructField("t2", T.StringType()),
            T.StructField(
                "s1",
                T.StructType(
                    [
                        T.StructField("ns1", T.TimestampType()),
                        T.StructField(
                            "s2",
                            T.StructType([T.StructField("ns2", T.StringType()), T.StructField("ns3", T.DateType())]),
                        ),
                    ]
                ),
            ),
        ]
    )
    input_df = spark.createDataFrame(
        [
            [
                0,
                " test ",
                {
                    "ns1": datetime.fromisoformat("2023-01-08T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("2023-01-08")},
                },
            ],
            [
                1,
                " test ",
                {
                    "ns1": datetime.fromisoformat("2023-01-08T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("2023-01-08")},
                },
            ],
            [
                2,
                " ",
                {
                    "ns1": datetime.fromisoformat("2023-01-07T10:00:11+00:00"),
                    "s2": {"ns2": "test2", "ns3": date.fromisoformat("2023-01-07")},
                },
            ],
            [
                3,
                None,
                {
                    "ns1": datetime.fromisoformat("2023-01-06T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("2023-01-06")},
                },
            ],
        ],
        schema=input_schema,
    )

    profiler = DQProfiler(ws)

    profile_options = {
        "round": False,  # do not round the min/max values
        "max_in_count": 1,  # generate is_in if we have less than 1 percent of distinct values
        "distinct_ratio": 0.01,  # generate is_in if we have less than 1 percent of distinct values
        "remove_outliers": False,  # do not remove outliers
        "outlier_columns": ["t1", "s1"],  # remove outliers in all columns of appropriate type
        "num_sigmas": 1,  # number of sigmas to use when remove_outliers is True
        "trim_strings": False,  # trim whitespace from strings
        "max_empty_ratio": 0.01,  # generate is_not_null_or_empty profile if we have less than 1 percent of empty strings
        "sample_fraction": 1.0,  # fraction of data to sample
        "sample_seed": None,  # seed for sampling
        "limit": 1000,  # limit the number of samples
        "filter": "t1 > 0",  # filter out the first row
        "llm_primary_key_detection": False,  # disable pk detection
        "has_no_outliers": True,  # generate has_no_outliers profile
    }

    stats, profiles = profiler.profile(input_df, columns=input_df.columns, options=profile_options)

    expected_profiles = [
        DQProfile(name="is_not_null", column="t1", description=None, parameters=None, filter="t1 > 0"),
        DQProfile(
            name="min_max",
            column="t1",
            description="Real min/max values were used",
            parameters={"min": 1, "max": 3},
            filter="t1 > 0",
        ),
        DQProfile(
            name="has_no_outliers",
            column="t1",
            description="Column t1 has 0.0% of outliers (allowed: 1.0%). Lower boundary - -1.5, upper boundary - 5.5.",
            parameters=None,
            filter="t1 > 0",
        ),
        DQProfile(
            name="is_not_empty",  # Column t2 contains null values
            column="t2",
            description=None,
            parameters={"trim_strings": False},
            filter="t1 > 0",
        ),
        DQProfile(name="is_not_null", column="s1.ns1", description=None, parameters=None, filter="t1 > 0"),
        DQProfile(
            name="min_max",
            column="s1.ns1",
            description="Real min/max values were used",
            parameters={
                "max": datetime(2023, 1, 8, 10, 0, 11, tzinfo=timezone.utc),
                "min": datetime(2023, 1, 6, 10, 0, 11, tzinfo=timezone.utc),
            },
            filter="t1 > 0",
        ),
        DQProfile(
            name="is_not_null_or_empty",
            column="s1.s2.ns2",
            description=None,
            parameters={"trim_strings": False},
            filter="t1 > 0",
        ),
        DQProfile(name="is_not_null", column="s1.s2.ns3", description=None, parameters=None, filter="t1 > 0"),
        DQProfile(
            name="min_max",
            column="s1.s2.ns3",
            description="Real min/max values were used",
            parameters={"min": date(2023, 1, 6), "max": date(2023, 1, 8)},
            filter="t1 > 0",
        ),
    ]

    assert len(stats.keys()) > 0
    assert profiles == expected_profiles


def test_profiler_non_default_profile_options_remove_outliers_no_outlier_columns(spark, ws):
    inp_schema = T.StructType(
        [
            T.StructField("t1", T.IntegerType()),
            T.StructField("t2", T.StringType()),
            T.StructField(
                "s1",
                T.StructType(
                    [
                        T.StructField("ns1", T.TimestampType()),
                        T.StructField(
                            "s2",
                            T.StructType([T.StructField("ns2", T.StringType()), T.StructField("ns3", T.DateType())]),
                        ),
                    ]
                ),
            ),
        ]
    )
    inp_df = spark.createDataFrame(
        [
            [
                1,
                " test ",
                {
                    "ns1": datetime.fromisoformat("9999-12-31T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("9999-12-31")},
                },
            ],
            [
                2,
                " ",
                {
                    "ns1": datetime.fromisoformat("2023-01-07T10:00:11+00:00"),
                    "s2": {"ns2": "test2", "ns3": date.fromisoformat("2023-01-07")},
                },
            ],
            [
                3,
                None,
                {
                    "ns1": datetime.fromisoformat("2023-01-06T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("2023-01-06")},
                },
            ],
        ],
        schema=inp_schema,
    )

    profiler = DQProfiler(ws)

    profile_options = {
        "round": False,  # do not round the min/max values
        "max_in_count": 1,  # generate is_in if we have less than 1 percent of distinct values
        "distinct_ratio": 0.01,  # generate is_in if we have less than 1 percent of distinct values
        "remove_outliers": True,  # remove outliers
        "num_sigmas": 1,  # number of sigmas to use when remove_outliers is True
        "trim_strings": False,  # trim whitespace from strings
        "max_empty_ratio": 0.01,  # generate is_not_null_or_empty profile if we have less than 1 percent of empty strings
        "sample_fraction": 1.0,  # fraction of data to sample
        "sample_seed": None,  # seed for sampling
        "limit": 1000,  # limit the number of samples
        "llm_primary_key_detection": False,  # disable pk detection
        "has_no_outliers": True,  # generate has_no_outliers profile
    }

    stats, profiles = profiler.profile(inp_df, columns=inp_df.columns, options=profile_options)

    expected_profiles = [
        DQProfile(name="is_not_null", column="t1", description=None, parameters=None),
        DQProfile(
            name="min_max", column="t1", description="Real min/max values were used", parameters={"min": 1, "max": 3}
        ),
        DQProfile(
            name="has_no_outliers",
            column="t1",
            description="Column t1 has 0.0% of outliers (allowed: 1.0%). Lower boundary - -1.5, upper boundary - 5.5.",
            parameters=None,
            filter=None,
        ),
        DQProfile(
            name="is_not_empty", column="t2", description=None, parameters={"trim_strings": False}
        ),  # t2 contains null values
        DQProfile(name="is_not_null", column="s1.ns1", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="s1.ns1",
            # 9999-12-31 is an outlier; with num_sigmas=1 max is capped at avg+1σ (real min kept).
            # Timestamps now flow through a double epoch (sub-second precision preserved), so the
            # aggregates read as floats (max=...411.0) and the capped max carries fractional seconds.
            description="Real min value was used. Max was capped by 1 sigmas. avg=85582778411.0, stddev=145335926001.69772, max=253402250411.0",
            parameters={
                "min": datetime(2023, 1, 6, 10, 0, 11, tzinfo=timezone.utc),
                "max": datetime(9287, 7, 10, 4, 33, 32, 697723, tzinfo=timezone.utc),
            },
        ),
        DQProfile(
            name="is_not_null_or_empty", column="s1.s2.ns2", description=None, parameters={"trim_strings": False}
        ),
        DQProfile(name="is_not_null", column="s1.s2.ns3", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="s1.s2.ns3",
            # 9999-12-31 is an outlier; with num_sigmas=1 max is capped at avg+1σ (real min kept).
            description="Real min value was used. Max was capped by 1 sigmas. avg=85582742400.0, stddev=145335926001.69772, max=253402214400",
            parameters={"min": date(2023, 1, 6), "max": date(9287, 7, 9)},
        ),
    ]
    assert len(stats.keys()) > 0
    assert profiles == expected_profiles


def test_profiler_non_default_profile_options_with_rounding_enabled(spark, ws):
    inp_schema = T.StructType(
        [
            T.StructField("t1", T.IntegerType()),
            T.StructField("t2", T.StringType()),
            T.StructField(
                "s1",
                T.StructType(
                    [
                        T.StructField("ns1", T.TimestampType()),
                        T.StructField(
                            "s2",
                            T.StructType([T.StructField("ns2", T.StringType()), T.StructField("ns3", T.DateType())]),
                        ),
                    ]
                ),
            ),
        ]
    )
    inp_df = spark.createDataFrame(
        [
            [
                1,
                " test ",
                {
                    "ns1": datetime.fromisoformat("9999-12-31T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("9999-12-31")},
                },
            ],
            [
                2,
                " ",
                {
                    "ns1": datetime.fromisoformat("2023-01-07T10:00:11+00:00"),
                    "s2": {"ns2": "test2", "ns3": date.fromisoformat("2023-01-07")},
                },
            ],
            [
                3,
                None,
                {
                    "ns1": datetime.fromisoformat("2023-01-06T10:00:11+00:00"),
                    "s2": {"ns2": "test", "ns3": date.fromisoformat("2023-01-06")},
                },
            ],
        ],
        schema=inp_schema,
    )

    profiler = DQProfiler(ws)

    profile_options = {
        "round": True,  # round the min/max values
        "max_in_count": 1,  # generate is_in if we have less than 1 percent of distinct values
        "distinct_ratio": 0.01,  # generate is_in if we have less than 1 percent of distinct values
        "remove_outliers": False,  # do not remove outliers
        "outlier_columns": ["t1", "s1"],  # remove outliers in all columns of appropriate type
        "num_sigmas": 1,  # number of sigmas to use when remove_outliers is True
        "trim_strings": False,  # trim whitespace from strings
        "max_empty_ratio": 0.01,  # generate is_not_null_or_empty profile if we have less than 1 percent of empty strings
        "sample_fraction": 1.0,  # fraction of data to sample
        "sample_seed": None,  # seed for sampling
        "limit": 1000,  # limit the number of samples
        "llm_primary_key_detection": False,  # disable pk detection
        "has_no_outliers": True,  # generate has_no_outliers profile
    }

    stats, profiles = profiler.profile(inp_df, columns=inp_df.columns, options=profile_options)

    expected_profiles = [
        DQProfile(name="is_not_null", column="t1", description=None, parameters=None),
        DQProfile(
            name="min_max", column="t1", description="Real min/max values were used", parameters={"min": 1, "max": 3}
        ),
        DQProfile(
            name="has_no_outliers",
            column="t1",
            description="Column t1 has 0.0% of outliers (allowed: 1.0%). Lower boundary - -1.5, upper boundary - 5.5.",
            parameters=None,
            filter=None,
        ),
        DQProfile(name="is_not_empty", column="t2", description=None, parameters={"trim_strings": False}),
        DQProfile(name="is_not_null", column="s1.ns1", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="s1.ns1",
            description="Real min/max values were used",
            parameters={"max": datetime.max, "min": datetime(2023, 1, 6).replace(tzinfo=timezone.utc)},
        ),
        DQProfile(
            name="is_not_null_or_empty", column="s1.s2.ns2", description=None, parameters={"trim_strings": False}
        ),
        DQProfile(name="is_not_null", column="s1.s2.ns3", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="s1.s2.ns3",
            description="Real min/max values were used",
            parameters={"min": date(2023, 1, 6), "max": date(9999, 12, 31)},
        ),
    ]
    assert len(stats.keys()) > 0
    assert profiles == expected_profiles


def test_profiler_empty_df(spark, ws):
    test_df = spark.createDataFrame([], "data: string")

    profiler = DQProfiler(ws)
    actual_summary_stats, actual_dq_profiles = profiler.profile(test_df)

    assert len(actual_summary_stats.keys()) > 0
    assert len(actual_dq_profiles) == 0


def test_profiler_when_numeric_field_is_empty(spark, ws):
    schema = "col1: int, col2: int, col3: int, col4 int"
    input_df = spark.createDataFrame([[1, 3, 3, 1], [2, None, 4, 1], [1, 2, 3, 4]], schema)

    profiler = DQProfiler(ws)
    stats, profiles = profiler.profile(input_df, options={"sample_fraction": None, "llm_primary_key_detection": False})

    expected_profiles = [
        DQProfile(name="is_not_null", column="col1", description=None, parameters=None),
        DQProfile(
            name="min_max", column="col1", description="Real min/max values were used", parameters={"max": 2, "min": 1}
        ),
        DQProfile(
            name="min_max", column="col2", description="Real min/max values were used", parameters={"max": 3, "min": 2}
        ),
        DQProfile(name="is_not_null", column="col3", description=None, parameters=None),
        DQProfile(
            name="min_max", column="col3", description="Real min/max values were used", parameters={"max": 4, "min": 3}
        ),
        DQProfile(name="is_not_null", column="col4", description=None, parameters=None),
        DQProfile(
            name="min_max", column="col4", description="Real min/max values were used", parameters={"max": 4, "min": 1}
        ),
    ]

    profiles = [
        (
            dataclasses.replace(profile, parameters={"nulls_distinct": profile.parameters.get("nulls_distinct")})
            if profile.name == "is_unique"
            else profile
        )
        for profile in profiles
    ]

    assert len(stats.keys()) > 0
    assert profiles == expected_profiles


def test_profiler_sampling(spark, ws):
    schema = "col1: int, col2: int, col3: int, col4 int"
    input_df = spark.createDataFrame(
        [
            [1, 3, 3, 1],
            [2, None, 4, 1],
            [10, 67, 3, 51],
            [100, 14, 3, 13],
            [-1, 45, None, 42],
            [3, 22, 3, 4],
            [63, 2, 3, 4],
            [15, None, 3, 41],
            [2, 62, 3, 85],
            [1, 24, 31, None],
        ],
        schema,
    )

    profiler = DQProfiler(ws)
    profiler_opts = {
        "sample_seed": 44,
        "limit": 7,
        "llm_primary_key_detection": False,
    }  # default sample_fraction is 0.3
    cols = ["col1", "col2", "col4"]
    stats, profiles = profiler.profile(input_df, columns=cols, options=profiler_opts)
    stats2, profiles2 = profiler.profile(input_df, columns=cols, options=profiler_opts)

    assert len(stats.keys()) == 3
    assert len(profiles) > 0
    assert stats == stats2
    assert profiles == profiles2


def test_profiler_sample_by_column_with_uniform_fraction(spark, ws):
    schema = "region: string, value: int"
    rows = [["us", value] for value in range(20)] + [["eu", value] for value in range(20)]
    input_df = spark.createDataFrame(rows, schema)

    profiler = DQProfiler(ws)
    profiler_opts = {
        "sample_by_column": "region",
        "sample_fraction": 0.5,
        "sample_seed": 7,
        "limit": None,
        "llm_primary_key_detection": False,
    }
    stats, profiles = profiler.profile(input_df, options=profiler_opts)
    stats2, profiles2 = profiler.profile(input_df, options=profiler_opts)

    assert "region" in stats
    assert "value" in stats
    assert profiles == profiles2
    assert _round_stats(stats) == _round_stats(stats2)


def test_profiler_sample_by_column_with_explicit_fractions(spark, ws):
    schema = "region: string, value: int"
    rows = [["us", value] for value in range(50)] + [["eu", value] for value in range(50)]
    input_df = spark.createDataFrame(rows, schema)

    profiler = DQProfiler(ws)
    profiler_opts = {
        "sample_by_column": "region",
        "sample_fraction": {"us": 1.0, "eu": 0.0},
        "sample_seed": 7,
        "limit": None,
        "llm_primary_key_detection": False,
    }
    stats, _ = profiler.profile(input_df, options=profiler_opts)

    assert stats["region"]["count"] == 50
    assert stats["region"]["count_distinct"] == 1


def test_profiler_dict_sample_fraction_without_sample_by_column_raises(spark, ws):
    input_df = spark.createDataFrame([["us", 1]], "region: string, value: int")

    profiler = DQProfiler(ws)
    with pytest.raises(
        InvalidConfigError,
        match="sample_fraction must be of type float when sample_by_column is not set",
    ):
        profiler.profile(
            input_df,
            options={
                "sample_fraction": {"us": 1.0},
                "sample_by_column": None,
                "llm_primary_key_detection": False,
            },
        )


def test_profiler_sample_by_column_missing_column_raises(spark, ws):
    input_df = spark.createDataFrame([["us", 1]], "region: string, value: int")

    profiler = DQProfiler(ws)
    with pytest.raises(InvalidConfigError, match="sample_by_column 'missing' is not a column"):
        profiler.profile(
            input_df,
            options={
                "sample_by_column": "missing",
                "sample_fraction": 0.5,
                "llm_primary_key_detection": False,
            },
        )


def test_profiler_sample_by_column_requires_fractions(spark, ws):
    input_df = spark.createDataFrame([["us", 1]], "region: string, value: int")

    profiler = DQProfiler(ws)
    with pytest.raises(
        InvalidConfigError,
        match="sample_fraction must be provided when sample_by_column is set",
    ):
        profiler.profile(
            input_df,
            options={
                "sample_by_column": "region",
                "sample_fraction": None,
                "llm_primary_key_detection": False,
            },
        )


def test_profiler_sample_by_values_limit_bounds_high_cardinality(spark, ws):
    schema = "id: string, value: int"
    rows = [[f"id_{i}", i] for i in range(200)]
    input_df = spark.createDataFrame(rows, schema)

    profiler = DQProfiler(ws)
    stats, _ = profiler.profile(
        input_df,
        options={
            "sample_by_column": "id",
            "sample_fraction": 1.0,
            "sample_by_values_limit": 10,
            "sample_seed": 7,
            "limit": None,
            "llm_primary_key_detection": False,
        },
    )

    assert stats["id"]["count_distinct"] == 10


def test_profiler_sample_by_values_limit_above_cardinality_keeps_all_strata(spark, ws):
    schema = "id: string, value: int"
    rows = [[f"id_{i}", i] for i in range(200)]
    input_df = spark.createDataFrame(rows, schema)

    profiler = DQProfiler(ws)
    stats, _ = profiler.profile(
        input_df,
        options={
            "sample_by_column": "id",
            "sample_fraction": 1.0,
            "sample_by_values_limit": 1000,
            "sample_seed": 7,
            "limit": None,
            "llm_primary_key_detection": False,
        },
    )

    assert stats["id"]["count_distinct"] == 200


def test_profile_table(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema = T.StructType(
        [
            T.StructField("id", T.IntegerType()),
            T.StructField("name", T.StringType()),
            T.StructField("amount", T.DecimalType(10, 2)),
            T.StructField("created_date", T.DateType()),
            T.StructField("is_active", T.BooleanType()),
        ]
    )
    input_df = spark.createDataFrame(
        [
            [1, "Alice", Decimal("100.50"), date(2023, 1, 1), True],
            [2, "Bob", Decimal("250.75"), date(2023, 1, 2), False],
            [3, "Charlie", Decimal("175.25"), date(2023, 1, 3), True],
            [4, None, Decimal("300.00"), date(2023, 1, 4), True],
        ],
        schema=input_schema,
    )
    input_df.write.format("delta").saveAsTable(table_name)

    profiler = DQProfiler(ws)
    stats, profiles = profiler.profile_table(
        input_config=InputConfig(location=table_name),
        options={"sample_fraction": None, "llm_primary_key_detection": False},
    )
    expected_profiles = [
        DQProfile(name="is_not_null", column="id", description=None, parameters=None),
        DQProfile(
            name="min_max", column="id", description="Real min/max values were used", parameters={"min": 1, "max": 4}
        ),
        DQProfile(name="is_not_empty", column="name", description=None, parameters={"trim_strings": True}),
        DQProfile(name="is_not_null", column="amount", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="amount",
            description="Real min/max values were used",
            parameters={"min": Decimal("100.50"), "max": Decimal("300.00")},
        ),
        DQProfile(name="is_not_null", column="created_date", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="created_date",
            description="Real min/max values were used",
            parameters={"min": date(2023, 1, 1), "max": date(2023, 1, 4)},
        ),
        DQProfile(name="is_not_null", column="is_active", description=None, parameters=None),
    ]

    assert len(stats.keys()) > 0
    assert stats["id"]["count"] == 4  # Verify we got all records
    assert profiles == expected_profiles


def test_profile_table_emits_nested_profile_telemetry(spark, ws, make_schema, make_random, caplog):
    """*profile_table* must fire both the outer *profile_table* and the nested *profile* signals.

    Downstream dashboards key on the *profile* event for per-DataFrame counts; if
    *profile_table* were to bypass the decorated *profile* entry point, those counts
    would silently drop. Observed at the SDK boundary via the debug log
    *"Added User-Agent extra <key>=<value>"* that *log_telemetry* emits immediately
    before stamping the header on the workspace call — a legitimate external observation
    that does not patch any DQX symbol.
    """
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema = T.StructType([T.StructField("id", T.IntegerType())])
    spark.createDataFrame([[1], [2], [3]], schema=input_schema).write.format("delta").saveAsTable(table_name)

    # Reset the per-process dedup cache so previously-sent signals do not suppress the ones
    # this test asserts on.
    telemetry.reset_telemetry_cache()
    try:
        with caplog.at_level(logging.DEBUG, logger="databricks.labs.dqx.telemetry"):
            profiler = DQProfiler(ws)
            profiler.profile_table(
                input_config=InputConfig(location=table_name),
                options={"sample_fraction": None, "llm_primary_key_detection": False},
            )

        prefix = "Added User-Agent extra "
        emitted = {
            record.getMessage()[len(prefix) :] for record in caplog.records if record.getMessage().startswith(prefix)
        }
        assert (
            "profiler=profile_table" in emitted
        ), f"expected 'profiler=profile_table' User-Agent extra, got: {emitted}"
        assert "profiler=profile" in emitted, f"expected nested 'profiler=profile' User-Agent extra, got: {emitted}"
    finally:
        telemetry.reset_telemetry_cache()


def test_profile_table_non_default_opts(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema = "category: string, value: int"
    input_df = spark.createDataFrame(
        [
            [None, 1],
            ["B", 2],
            ["C", 3],
            [None, 4],
            ["E", 5],
            ["F", 6],
            ["G", 7],
            ["H", 8],
            ["I", 9],
            ["J", 100],
        ],
        input_schema,
    )
    input_df.write.format("delta").saveAsTable(table_name)

    profiler = DQProfiler(ws)
    custom_opts = {
        "sample_fraction": 1.0,
        "max_null_ratio": 0.5,
        "remove_outliers": False,
        "trim_strings": False,
        "llm_primary_key_detection": False,
    }
    stats, profiles = profiler.profile_table(InputConfig(location=table_name), options=custom_opts)
    expected_profiles = [
        # category: 20% nulls <= 50% threshold, 0% empties <= 1% default threshold → is_not_null_or_empty
        DQProfile(
            name="is_not_null_or_empty",
            column="category",
            description="Column category has 20.0% of null values and has 0.0% of empty values (allowed 50.0% of nulls and 1.0% of empty values)",
            parameters={"trim_strings": False},
        ),
        DQProfile(name="is_not_null", column="value", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="value",
            description="Real min/max values were used",
            parameters={"min": 1, "max": 100},
        ),
    ]

    assert len(stats.keys()) > 0
    assert stats["category"]["count"] == 10
    assert profiles == expected_profiles


def test_profile_table_with_column_selection(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema = "col1: int, col2: string, col3: double, col4: boolean"
    input_df = spark.createDataFrame(
        [
            [1, "test1", 10.5, True],
            [2, "test2", 20.5, False],
            [3, "test3", 30.5, True],
        ],
        input_schema,
    )
    input_df.write.format("delta").saveAsTable(table_name)

    profiler = DQProfiler(ws)
    selected_cols = ["col1", "col3"]  # Only profile these columns
    stats, profiles = profiler.profile_table(
        input_config=InputConfig(location=table_name),
        columns=selected_cols,
        options={"sample_fraction": None, "llm_primary_key_detection": False},
    )
    expected_profiles = [
        DQProfile(name="is_not_null", column="col1", description=None, parameters=None),
        DQProfile(
            name="min_max", column="col1", description="Real min/max values were used", parameters={"min": 1, "max": 3}
        ),
        DQProfile(name="is_not_null", column="col3", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="col3",
            description="Real min/max values were used",
            parameters={"min": 10.5, "max": 30.5},
        ),
    ]

    assert len(stats.keys()) == 2  # Only selected columns should be in stats
    assert "col1" in stats
    assert "col3" in stats
    assert "col2" not in stats  # Should not be included
    assert "col4" not in stats  # Should not be included
    assert profiles == expected_profiles


def test_profile_tables_for_patterns(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table1_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"
    table2_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema1 = "col1: int, col2: int, col3: int, col4 int"
    input_df1 = spark.createDataFrame([[1, 3, 3, 1], [2, None, 4, 1], [1, 2, 3, 4]], input_schema1)
    input_df1.write.format("delta").saveAsTable(table1_name)

    input_schema2 = "col1: string, col2: string, col3: int"
    input_df2 = spark.createDataFrame([["a", "b", 1], ["b", "c", 2], ["c", "d", 3]], input_schema2)
    input_df2.write.format("delta").saveAsTable(table2_name)

    profiler = DQProfiler(ws)
    options = [
        {"table": table1_name, "options": {"sample_fraction": None, "llm_primary_key_detection": False}},
        {"table": table2_name, "options": {"sample_fraction": None, "llm_primary_key_detection": False}},
    ]
    profiles = profiler.profile_tables_for_patterns(patterns=[table1_name, table2_name], options=options)
    expected_profiles = {
        table1_name: [
            DQProfile(name="is_not_null", column="col1", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col1",
                description="Real min/max values were used",
                parameters={"max": 2, "min": 1},
            ),
            DQProfile(
                name="min_max",
                column="col2",
                description="Real min/max values were used",
                parameters={"max": 3, "min": 2},
            ),
            DQProfile(name="is_not_null", column="col3", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col3",
                description="Real min/max values were used",
                parameters={"max": 4, "min": 3},
            ),
            DQProfile(name="is_not_null", column="col4", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col4",
                description="Real min/max values were used",
                parameters={"max": 4, "min": 1},
            ),
        ],
        table2_name: [
            # col1 and col2 are StringType with no nulls or empties → is_not_null_or_empty
            DQProfile(name="is_not_null_or_empty", column="col1", description=None, parameters={"trim_strings": True}),
            DQProfile(name="is_not_null_or_empty", column="col2", description=None, parameters={"trim_strings": True}),
            DQProfile(name="is_not_null", column="col3", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col3",
                description="Real min/max values were used",
                parameters={"min": 1, "max": 3},
            ),
        ],
    }
    for table_name, (stats, profiles) in profiles.items():
        assert len(stats.keys()) > 0, f"Stats did not match expected for {table_name}"
        assert profiles == expected_profiles[table_name], f"Profiles did not match expected for {table_name}"


def test_profile_tables_for_patterns_with_exclude_patterns(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema = "col1: int, col2: int, col3: int, col4 int"
    input_df = spark.createDataFrame([[1, 3, 3, 1], [2, None, 4, 1], [1, 2, 3, 4]], input_schema)
    input_df.write.format("delta").saveAsTable(table_name)

    output_table_suffix = "_output"
    existing_output_table = f"{table_name}{output_table_suffix}"
    input_df.write.format("delta").saveAsTable(existing_output_table)

    quarantine_table_suffix = "_quarantine"
    existing_quarantine_table = f"{table_name}{quarantine_table_suffix}"
    input_df.write.format("delta").saveAsTable(existing_quarantine_table)

    profiler = DQProfiler(ws)
    options = [
        {"table": table_name, "options": {"sample_fraction": None, "llm_primary_key_detection": False}},
    ]
    profiles = profiler.profile_tables_for_patterns(
        patterns=[table_name],
        options=options,
        exclude_patterns=[f"*{output_table_suffix}", f"*{quarantine_table_suffix}"],
    )

    expected_profiles = {
        table_name: [
            DQProfile(name="is_not_null", column="col1", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col1",
                description="Real min/max values were used",
                parameters={"max": 2, "min": 1},
            ),
            DQProfile(
                name="min_max",
                column="col2",
                description="Real min/max values were used",
                parameters={"max": 3, "min": 2},
            ),
            DQProfile(name="is_not_null", column="col3", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col3",
                description="Real min/max values were used",
                parameters={"max": 4, "min": 3},
            ),
            DQProfile(name="is_not_null", column="col4", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col4",
                description="Real min/max values were used",
                parameters={"max": 4, "min": 1},
            ),
        ],
    }
    for table_name, (stats, profiles) in profiles.items():
        assert len(stats.keys()) > 0, f"Stats did not match expected for {table_name}"
        assert profiles == expected_profiles[table_name], f"Profiles did not match expected for {table_name}"


def test_profile_tables_include_patterns(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    known_random = f"_data_{make_random(10).lower()}"
    table1_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}" + known_random
    table2_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema1 = "col1: int, col2: int, col3: int, col4 int"
    input_df1 = spark.createDataFrame([[1, 3, 3, 1], [2, None, 4, 1], [1, 2, 3, 4]], input_schema1)
    input_df1.write.format("delta").saveAsTable(table1_name)

    input_schema2 = "col1: string, col2: string, col3: int"
    input_df2 = spark.createDataFrame([["a", "b", 1], ["b", "c", 2], ["c", "d", 3]], input_schema2)
    input_df2.write.format("delta").saveAsTable(table2_name)

    options = [
        {"table": f"*{known_random}", "options": {"sample_fraction": None, "llm_primary_key_detection": False}},
        {"table": table2_name, "options": {"sample_fraction": None, "llm_primary_key_detection": False}},
    ]
    profiles = DQProfiler(ws).profile_tables_for_patterns(
        patterns=[f"{catalog_name}.{schema_name}.*{known_random}"], options=options
    )
    expected_profiles = {
        table1_name: [
            DQProfile(name="is_not_null", column="col1", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col1",
                description="Real min/max values were used",
                parameters={"max": 2, "min": 1},
            ),
            DQProfile(
                name="min_max",
                column="col2",
                description="Real min/max values were used",
                parameters={"max": 3, "min": 2},
            ),
            DQProfile(name="is_not_null", column="col3", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col3",
                description="Real min/max values were used",
                parameters={"max": 4, "min": 3},
            ),
            DQProfile(name="is_not_null", column="col4", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col4",
                description="Real min/max values were used",
                parameters={"max": 4, "min": 1},
            ),
        ],
    }

    for table_name, (stats, profiles) in profiles.items():
        assert len(stats.keys()) > 0, f"Stats did not match expected for {table_name}"
        assert profiles == expected_profiles[table_name], f"Profiles did not match expected for {table_name}"


def test_profile_tables_no_pattern_match(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table1_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema = "col1: int, col2: string"
    input_df = spark.createDataFrame([[1, "test"], [2, "data"]], input_schema)
    input_df.write.format("delta").saveAsTable(table1_name)

    no_match_pattern = "nonexistent_catalog.*"
    profiler = DQProfiler(ws)
    options = [{"table": table1_name, "options": {"sample_fraction": None, "llm_primary_key_detection": False}}]
    with pytest.raises(NotFound, match="No tables found matching include or exclude criteria"):
        profiler.profile_tables_for_patterns(patterns=[no_match_pattern], options=options)


def test_profile_tables_for_patterns_with_no_options(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table1_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"
    table2_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema1 = "col1: int, col2: int, col3: int, col4 int"
    input_df1 = spark.createDataFrame([[1, 3, 3, 1], [2, None, 4, 1], [1, 2, 3, 4]], input_schema1)
    input_df1.write.format("delta").saveAsTable(table1_name)

    input_schema2 = "col1: string, col2: string, col3: int"
    input_df2 = spark.createDataFrame([["a", "b", 1], ["b", "c", 2], ["c", "d", 3]], input_schema2)
    input_df2.write.format("delta").saveAsTable(table2_name)

    profiler = DQProfiler(ws)
    options = [
        {"table": table1_name, "options": {}},
        {"table": table2_name, "options": None},
    ]
    profiles = profiler.profile_tables_for_patterns(patterns=[table1_name, table2_name], options=options)

    for table_name, (stats, _) in profiles.items():
        assert len(stats.keys()) > 0, f"Stats did not match expected for {table_name}"
        # not asserting profiles here because of default sampling which creates non-deterministic results


def test_profile_tables_for_patterns_with_no_matched_options(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table1_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"
    table2_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema1 = "col1: string, col2: string, col3: string"
    input_df1 = spark.createDataFrame([["1", None, "3"], ["2", None, "4"], ["1", None, "3"]], input_schema1)
    input_df1.write.format("delta").saveAsTable(table1_name)

    input_schema2 = "col1: string, col2: string, col3: string"
    input_df2 = spark.createDataFrame([["a", "b", "c"], ["b", "c", "d"], ["c", "d", "e"]], input_schema2)
    input_df2.write.format("delta").saveAsTable(table2_name)

    profiler = DQProfiler(ws)
    options = [
        {"table": "unmatched_catalog.*", "options": {"max_null_ratio": 1.0, "llm_primary_key_detection": False}},
        {
            "table": f"{catalog_name}.unmatched_schema.*",
            "options": {"max_null_ratio": 1.0, "llm_primary_key_detection": False},
        },
        {"table": table1_name, "options": {"sample_fraction": 1.0, "llm_primary_key_detection": False}},
        {"table": table2_name, "options": {"sample_fraction": 1.0, "llm_primary_key_detection": False}},
    ]
    profiles = profiler.profile_tables_for_patterns(patterns=[table1_name, table2_name], options=options)
    expected_profiles = {
        table1_name: [
            # col1 and col3 have no nulls or empties → is_not_null_or_empty
            DQProfile(name="is_not_null_or_empty", column="col1", description=None, parameters={"trim_strings": True}),
            # col2 is all null → null_ratio exceeds threshold, empty_ratio is 0 → is_not_empty
            DQProfile(name="is_not_empty", column="col2", description=None, parameters={"trim_strings": True}),
            DQProfile(name="is_not_null_or_empty", column="col3", description=None, parameters={"trim_strings": True}),
        ],
        table2_name: [
            # all cols have no nulls or empties → is_not_null_or_empty
            DQProfile(name="is_not_null_or_empty", column="col1", description=None, parameters={"trim_strings": True}),
            DQProfile(name="is_not_null_or_empty", column="col2", description=None, parameters={"trim_strings": True}),
            DQProfile(name="is_not_null_or_empty", column="col3", description=None, parameters={"trim_strings": True}),
        ],
    }
    for table_name, (stats, profiles) in profiles.items():
        assert len(stats.keys()) > 0, f"Stats did not match expected for {table_name}"
        assert profiles == expected_profiles[table_name], f"Profiles did not match expected for {table_name}"


def test_profile_tables_for_patterns_with_common_opts(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table1_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"
    table2_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema = "category: string, value: int"
    input_df = spark.createDataFrame(
        [
            [None, 1],
            ["B", 2],
            ["C", 3],
            [None, 4],
            ["E", 5],
            ["F", 6],
            ["G", 7],
            ["H", 8],
            ["I", 9],
            ["J", 100],
        ],
        input_schema,
    )
    input_df.write.format("delta").saveAsTable(table1_name)
    input_df.write.format("delta").saveAsTable(table2_name)

    profiler = DQProfiler(ws)
    options = [
        {
            "table": "*",  # Matches all tables
            "options": {
                "max_null_ratio": 0.5,
                "remove_outliers": False,
                "sample_fraction": 1.0,
                "trim_strings": False,
                "llm_primary_key_detection": False,
            },
        }
    ]
    profiles = profiler.profile_tables_for_patterns(patterns=[table1_name, table2_name], options=options)
    expected_profiles = {
        table1_name: [
            # category: 20% nulls <= 50% threshold, 0% empties <= 1% default threshold → is_not_null_or_empty
            DQProfile(
                name="is_not_null_or_empty",
                column="category",
                description="Column category has 20.0% of null values and has 0.0% of empty values (allowed 50.0% of nulls and 1.0% of empty values)",
                parameters={"trim_strings": False},
            ),
            DQProfile(
                name="is_not_null",
                column="value",
                description=None,
                parameters=None,
            ),
            DQProfile(
                name="min_max",
                column="value",
                description="Real min/max values were used",
                parameters={"min": 1, "max": 100},
            ),
        ],
        table2_name: [
            DQProfile(
                name="is_not_null_or_empty",
                column="category",
                description="Column category has 20.0% of null values and has 0.0% of empty values (allowed 50.0% of nulls and 1.0% of empty values)",
                parameters={"trim_strings": False},
            ),
            DQProfile(name="is_not_null", column="value", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="value",
                description="Real min/max values were used",
                parameters={"min": 1, "max": 100},
            ),
        ],
    }

    for table_name, (stats, profiles) in profiles.items():
        assert len(stats.keys()) > 0, f"Stats did not match expected for {table_name}"
        assert profiles == expected_profiles[table_name], f"Profiles did not match expected for {table_name}"


def test_profile_tables_for_patterns_with_different_opts(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table_prefix = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"
    table1_name = f"{table_prefix}_001"
    table2_name = f"{table_prefix}_002"

    input_schema = "category: string, value: int"
    input_df = spark.createDataFrame(
        [
            [None, 1],
            ["B", 2],
            ["C", 3],
            [None, 4],
            ["E", 5],
            ["F", 6],
            ["G", 7],
            ["H", 8],
            ["I", 9],
            ["J", 100],
        ],
        input_schema,
    )
    input_df.write.format("delta").saveAsTable(table1_name)
    input_df.write.format("delta").saveAsTable(table2_name)

    profiler = DQProfiler(ws)
    table_opts = [
        {
            "table": table1_name,
            "options": {
                "remove_outliers": False,
                "max_null_ratio": 0.5,
                "sample_fraction": 1.0,
                "trim_strings": False,
                "llm_primary_key_detection": False,
            },
        },
        {
            "table": f"{table_prefix}*",
            "options": {
                "remove_outliers": False,
                "sample_fraction": 1.0,
                "llm_primary_key_detection": False,
            },
        },
    ]

    profiles = profiler.profile_tables_for_patterns(
        patterns=[f"{table_prefix}*"],  # we can use patterns or provide table names (does not matter for the test)
        options=table_opts,
    )

    expected_profiles = {
        table1_name: [
            # category: 20% nulls <= 50% threshold, 0% empties <= 1% default → is_not_null_or_empty, trim_strings=False
            DQProfile(
                name="is_not_null_or_empty",
                column="category",
                description="Column category has 20.0% of null values and has 0.0% of empty values (allowed 50.0% of nulls and 1.0% of empty values)",
                parameters={"trim_strings": False},
            ),
            DQProfile(name="is_not_null", column="value", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="value",
                description="Real min/max values were used",
                parameters={"min": 1, "max": 100},
            ),
        ],
        table2_name: [
            # category: 20% nulls > 1% default threshold, 0% empties <= 1% default → is_not_empty
            DQProfile(
                name="is_not_empty",
                column="category",
                description=None,
                parameters={"trim_strings": True},
            ),
            DQProfile(name="is_not_null", column="value", description=None),
            DQProfile(
                name="min_max",
                column="value",
                description="Real min/max values were used",
                parameters={"min": 1, "max": 100},
            ),
        ],
    }

    for table_name, (stats, profiles) in profiles.items():
        assert len(stats.keys()) > 0, f"Stats did not match expected for {table_name}"
        assert profiles == expected_profiles[table_name], f"Profiles did not match expected for {table_name}"


def test_profile_tables_for_patterns_with_partial_opts_match(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table1_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}_001"
    table2_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}_002"

    input_schema = "category: string, value: int"
    input_df = spark.createDataFrame(
        [
            [None, 1],
            ["B", 2],
            ["C", 3],
            [None, 4],
            ["E", 5],
            ["F", 6],
            ["G", 7],
            ["H", 8],
            ["I", 9],
            ["J", 100],
        ],
        input_schema,
    )
    input_df.write.format("delta").saveAsTable(table1_name)
    input_df.write.format("delta").saveAsTable(table2_name)

    profiler = DQProfiler(ws)
    table_opts = [
        {
            "table": table1_name,
            "options": {
                "remove_outliers": False,
                "max_null_ratio": 0.5,
                "sample_fraction": 1.0,
                "trim_strings": False,
                "llm_primary_key_detection": False,
            },
        },
        {
            "table": f"{catalog_name}.{schema_name}.*",
            "options": {
                "remove_outliers": False,
                "sample_fraction": 1.0,
                "trim_strings": True,
                "llm_primary_key_detection": False,
            },
        },
    ]
    profiles = profiler.profile_tables_for_patterns(patterns=[table1_name, table2_name], options=table_opts)
    expected_profiles = {
        table1_name: [
            # category: 20% nulls <= 50% threshold, 0% empties <= 1% default → is_not_null_or_empty, trim_strings=False
            DQProfile(
                name="is_not_null_or_empty",
                column="category",
                description="Column category has 20.0% of null values and has 0.0% of empty values (allowed 50.0% of nulls and 1.0% of empty values)",
                parameters={"trim_strings": False},
            ),
            DQProfile(name="is_not_null", column="value", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="value",
                description="Real min/max values were used",
                parameters={"min": 1, "max": 100},
            ),
        ],
        table2_name: [
            # category: 20% nulls > 1% default threshold, 0% empties <= 1% default → is_not_empty
            DQProfile(name="is_not_empty", column="category", description=None, parameters={"trim_strings": True}),
            DQProfile(name="is_not_null", column="value", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="value",
                description="Real min/max values were used",
                parameters={"min": 1, "max": 100},
            ),
        ],
    }

    for table_name, (stats, profiles) in profiles.items():
        assert len(stats.keys()) > 0, f"Stats did not match expected for {table_name}"
        assert profiles == expected_profiles[table_name], f"Profiles did not match expected for {table_name}"


def test_profile_tables_for_patterns_with_selected_columns(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table1_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}_tbl1"
    table2_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}_tbl2"

    input_schema1 = "col1: int, col2: string, col3: double, col4: boolean"
    input_df1 = spark.createDataFrame(
        [
            [1, "test1", 10.5, True],
            [2, "test2", 20.5, False],
            [3, "test3", 30.5, True],
        ],
        input_schema1,
    )
    input_df1.write.format("delta").saveAsTable(table1_name)

    input_schema2 = "id: int, name: string, value: int, active: boolean"
    input_df2 = spark.createDataFrame(
        [
            [100, "Alice", 500, True],
            [200, "Bob", 600, False],
            [300, "Charlie", 700, True],
        ],
        input_schema2,
    )
    input_df2.write.format("delta").saveAsTable(table2_name)

    profiler = DQProfiler(ws)
    table_columns = {
        table1_name: ["col1", "col3"],  # Only profile numeric columns
        table2_name: ["id", "value"],  # Only profile numeric columns
    }
    table_options = [
        {"table": table1_name, "options": {"sample_fraction": None, "llm_primary_key_detection": False}},
        {"table": table2_name, "options": {"sample_fraction": None, "llm_primary_key_detection": False}},
    ]

    profiles = profiler.profile_tables_for_patterns(
        patterns=[table1_name, table2_name], columns=table_columns, options=table_options
    )
    expected_profiles = {
        table1_name: [
            DQProfile(name="is_not_null", column="col1", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col1",
                description="Real min/max values were used",
                parameters={"min": 1, "max": 3},
            ),
            DQProfile(name="is_not_null", column="col3", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="col3",
                description="Real min/max values were used",
                parameters={"min": 10.5, "max": 30.5},
            ),
        ],
        table2_name: [
            DQProfile(name="is_not_null", column="id", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="id",
                description="Real min/max values were used",
                parameters={"min": 100, "max": 300},
            ),
            DQProfile(name="is_not_null", column="value", description=None, parameters=None),
            DQProfile(
                name="min_max",
                column="value",
                description="Real min/max values were used",
                parameters={"min": 500, "max": 700},
            ),
        ],
    }

    for table_name, (stats, profiles) in profiles.items():
        if table_name == table1_name:
            assert len(stats.keys()) == 2
            assert "col1" in stats
            assert "col3" in stats
            assert "col2" not in stats
            assert "col4" not in stats
        elif table_name == table2_name:
            assert len(stats.keys()) == 2
            assert "id" in stats
            assert "value" in stats
            assert "name" not in stats
            assert "active" not in stats

        assert profiles == expected_profiles[table_name], f"Profiles did not match expected for {table_name}"


def test_profile_with_dataset_filter(spark, ws):
    schema = T.StructType(
        [
            T.StructField("machine_id", T.StringType(), False),
            T.StructField("maintenance_type", T.StringType(), True),
            T.StructField("maintenance_date", T.DateType(), True),
            T.StructField("cost", T.DecimalType(10, 2), True),
            T.StructField("next_scheduled_date", T.DateType(), True),
            T.StructField("safety_check_passed", T.BooleanType(), True),
        ]
    )
    maintenance_data = [
        (
            "MCH-001",
            "preventive",
            date(2025, 4, 1),
            Decimal("450.00"),
            date(2025, 7, 1),
            True,
        ),
        (
            "MCH-002",
            "corrective",
            date(2025, 4, 15),
            Decimal("1200.50"),
            date(2026, 4, 1),
            False,
        ),
        (
            "MCH-003",
            None,
            date(2025, 4, 20),
            Decimal("-500.00"),
            date(2024, 4, 20),
            None,
        ),
        (
            "MCH-001",
            "predictive",
            date(2025, 4, 25),
            Decimal("800.00"),
            date(2025, 10, 1),
            True,
        ),
        (
            "MCH-002",
            "preventive",
            date(2025, 4, 29),
            Decimal("300.50"),
            date(2025, 7, 15),
            True,
        ),
        (
            "MCH-003",
            "corrective",
            date(2025, 4, 30),
            Decimal("150.00"),
            date(2025, 8, 1),
            False,
        ),
        (
            "MCH-002",
            "preventive",
            date(2025, 5, 30),
            Decimal("150.00"),
            date(2025, 9, 1),
            True,
        ),
        (
            "MCH-002",
            "preventive",
            date(2025, 7, 30),
            Decimal("100.00"),
            date(2025, 12, 1),
            True,
        ),
    ]

    input_df = spark.createDataFrame(maintenance_data, schema=schema)

    custom_options = {
        "sample_fraction": None,
        "round": False,
        "limit": None,
        "filter": "machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        "llm_primary_key_detection": False,
        "has_no_outliers": True,
    }

    profiler = DQProfiler(ws)

    stats, profiles = profiler.profile(input_df, options=custom_options)

    expected_profiles = [
        DQProfile(
            name="is_not_null_or_empty",
            column="machine_id",
            description=None,
            parameters={"trim_strings": True},
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        ),
        DQProfile(
            name="is_not_null_or_empty",  # maintenance_type is guaranteed to be not null or empty with the filter
            column="maintenance_type",
            description=None,
            parameters={"trim_strings": True},
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        ),
        DQProfile(
            name="is_not_null",
            column="maintenance_date",
            description=None,
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        ),
        DQProfile(
            name="min_max",
            column="maintenance_date",
            description="Real min/max values were used",
            parameters={"min": date(2025, 4, 29), "max": date(2025, 7, 30)},
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        ),
        DQProfile(
            name="is_not_null",
            column="cost",
            description=None,
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        ),
        DQProfile(
            name="min_max",
            column="cost",
            parameters={
                "min": Decimal("100.00"),
                "max": Decimal("300.50"),
            },
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
            description="Real min/max values were used",
        ),
        DQProfile(
            name="has_no_outliers",
            column="cost",
            description="Column cost has 0.0% of outliers (allowed: 1.0%). Lower boundary - -25.0, upper boundary - 325.0.",
            parameters=None,
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        ),
        DQProfile(
            name="is_not_null",
            column="next_scheduled_date",
            description=None,
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        ),
        DQProfile(
            name="min_max",
            column="next_scheduled_date",
            description="Real min/max values were used",
            parameters={"min": date(2025, 7, 15), "max": date(2025, 12, 1)},
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        ),
        DQProfile(
            name="is_not_null",
            column="safety_check_passed",
            description=None,
            filter="machine_id IN ('MCH-002', 'MCH-003') AND maintenance_type = 'preventive'",
        ),
    ]

    assert len(stats.keys()) > 0
    assert profiles == expected_profiles


def test_profile_with_no_filter(spark, ws):
    schema = T.StructType(
        [
            T.StructField("machine_id", T.StringType(), False),
            T.StructField("maintenance_type", T.StringType(), True),
            T.StructField("maintenance_date", T.DateType(), True),
            T.StructField("cost", T.DecimalType(10, 2), True),
            T.StructField("next_scheduled_date", T.DateType(), True),
            T.StructField("safety_check_passed", T.BooleanType(), True),
        ]
    )
    maintenance_data = [
        (
            "MCH-001",
            "preventive",
            date(2025, 4, 1),
            Decimal("450.00"),
            date(2025, 7, 1),
            True,
        ),
        (
            "MCH-002",
            "corrective",
            date(2025, 4, 15),
            Decimal("1200.50"),
            date(2026, 4, 1),
            False,
        ),
        (
            "MCH-003",
            None,
            date(2025, 4, 20),
            Decimal("-500.00"),
            date(2024, 4, 20),
            False,
        ),
        (
            "MCH-001",
            "predictive",
            date(2025, 4, 25),
            Decimal("800.00"),
            date(2025, 10, 1),
            True,
        ),
        (
            "MCH-002",
            "preventive",
            date(2025, 4, 29),
            Decimal("300.50"),
            date(2025, 7, 15),
            True,
        ),
        (
            "MCH-003",
            "corrective",
            date(2025, 4, 30),
            Decimal("150.00"),
            date(2025, 8, 1),
            False,
        ),
        (
            "MCH-002",
            "preventive",
            date(2025, 5, 30),
            Decimal("150.00"),
            date(2025, 9, 1),
            True,
        ),
        (
            "MCH-002",
            "preventive",
            date(2025, 7, 30),
            Decimal("100.00"),
            date(2025, 12, 1),
            True,
        ),
    ]

    input_df = spark.createDataFrame(maintenance_data, schema=schema)

    profiler = DQProfiler(ws)
    custom_options = {
        "sample_fraction": None,
        "round": True,
        "limit": None,
        "filter": None,
        "llm_primary_key_detection": False,
    }
    stats, profiles = profiler.profile(input_df, options=custom_options)

    expected_profiles = [
        DQProfile(
            name="is_not_null_or_empty",  # machine_id contains no null or empty values
            column="machine_id",
            description=None,
            parameters={"trim_strings": True},
            filter=None,
        ),
        DQProfile(
            name="is_not_empty",  # maintenance_type contains a null value
            column="maintenance_type",
            description=None,
            parameters={"trim_strings": True},
            filter=None,
        ),
        DQProfile(
            name="is_not_null",
            column="maintenance_date",
            description=None,
            filter=None,
        ),
        DQProfile(
            name="min_max",
            column="maintenance_date",
            description="Real min/max values were used",
            parameters={"min": date(2025, 4, 1), "max": date(2025, 7, 30)},
            filter=None,
        ),
        DQProfile(
            name="is_not_null",
            column="cost",
            description=None,
            filter=None,
        ),
        DQProfile(
            name="min_max",
            column="cost",
            parameters={
                "min": Decimal("-500.00"),
                "max": Decimal("1200.50"),
            },
            filter=None,
            description="Real min/max values were used",
        ),
        DQProfile(
            name="is_not_null",
            column="next_scheduled_date",
            description=None,
            filter=None,
        ),
        DQProfile(
            name="min_max",
            column="next_scheduled_date",
            description="Real min/max values were used",
            parameters={"min": date(2024, 4, 20), "max": date(2026, 4, 1)},
            filter=None,
        ),
        DQProfile(
            name="is_not_null",
            column="safety_check_passed",
            description=None,
            filter=None,
        ),
    ]

    assert len(stats.keys()) > 0
    assert profiles == expected_profiles


def test_profiler_with_pk_detection(spark, ws):
    # Use meaningful column names and data patterns for stable LLM predictions
    schema = "order_id: int, customer_id: int, amount: int, status: string"
    input_df = spark.createDataFrame(
        [
            [1, 100, 50, "pending"],
            [2, 100, 75, "pending"],
            [3, 101, 60, "completed"],
            [4, 101, 90, "pending"],
            [5, 102, 45, "completed"],
        ],
        schema,
    )

    llm_model_config = LLMModelConfig()
    profiler = DQProfiler(ws, llm_model_config=llm_model_config)
    stats, profiles = profiler.profile(input_df, options={"sample_fraction": None, "has_no_outliers": True})

    expected_profiles = [
        DQProfile(name="is_not_null", column="order_id", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="order_id",
            description="Real min/max values were used",
            parameters={"max": 5, "min": 1},
        ),
        DQProfile(
            name="has_no_outliers",
            column="order_id",
            description="Column order_id has 0.0% of outliers (allowed: 1.0%). Lower boundary - -0.5, upper boundary - 6.5.",
            parameters=None,
            filter=None,
        ),
        DQProfile(name="is_not_null", column="customer_id", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="customer_id",
            description="Real min/max values were used",
            parameters={"max": 102, "min": 100},
        ),
        DQProfile(
            name="has_no_outliers",
            column="customer_id",
            description="Column customer_id has 0.0% of outliers (allowed: 1.0%). Lower boundary - 97.5, upper boundary - 104.5.",
            parameters=None,
            filter=None,
        ),
        DQProfile(name="is_not_null", column="amount", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="amount",
            description="Real min/max values were used",
            parameters={"max": 90, "min": 45},
        ),
        DQProfile(
            name="has_no_outliers",
            column="amount",
            description="Column amount has 0.0% of outliers (allowed: 1.0%). Lower boundary - 7.5, upper boundary - 112.5.",
            parameters=None,
            filter=None,
        ),
        DQProfile(name="is_not_null_or_empty", column="status", description=None, parameters={"trim_strings": True}),
        DQProfile(
            name="is_unique",
            column="order_id",
            description="LLM-detected primary key columns: order_id",
            parameters={"nulls_distinct": False},
        ),
    ]

    profiles = [
        (
            dataclasses.replace(profile, parameters={"nulls_distinct": profile.parameters.get("nulls_distinct")})
            if profile.name == "is_unique"
            else profile
        )
        for profile in profiles
    ]

    assert len(stats.keys()) > 0
    assert profiles == expected_profiles


def test_profile_table_with_pk_detection(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    # Use the same stable data pattern as test_profiler_with_pk_detection
    input_schema = T.StructType(
        [
            T.StructField("order_id", T.IntegerType()),
            T.StructField("customer_id", T.IntegerType()),
            T.StructField("amount", T.IntegerType()),
            T.StructField("status", T.StringType()),
        ]
    )
    input_df = spark.createDataFrame(
        [
            [1, 100, 50, "pending"],
            [2, 100, 75, "pending"],
            [3, 101, 60, "completed"],
            [4, 101, 90, "pending"],
            [5, 102, 45, "completed"],
        ],
        schema=input_schema,
    )
    input_df.write.format("delta").saveAsTable(table_name)

    profiler = DQProfiler(ws)
    stats, profiles = profiler.profile_table(
        input_config=InputConfig(location=table_name), options={"sample_fraction": None}
    )
    expected_profiles = [
        DQProfile(name="is_not_null", column="order_id", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="order_id",
            description="Real min/max values were used",
            parameters={"min": 1, "max": 5},
        ),
        DQProfile(name="is_not_null", column="customer_id", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="customer_id",
            description="Real min/max values were used",
            parameters={"min": 100, "max": 102},
        ),
        DQProfile(name="is_not_null", column="amount", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="amount",
            description="Real min/max values were used",
            parameters={"min": 45, "max": 90},
        ),
        DQProfile(name="is_not_null_or_empty", column="status", description=None, parameters={"trim_strings": True}),
        DQProfile(
            name="is_unique",
            column="order_id",
            description="LLM-detected primary key columns: order_id",
            parameters={"nulls_distinct": False},
        ),
    ]

    profiles = [
        (
            dataclasses.replace(profile, parameters={"nulls_distinct": profile.parameters.get("nulls_distinct")})
            if profile.name == "is_unique"
            else profile
        )
        for profile in profiles
    ]

    assert len(stats.keys()) > 0
    assert stats["order_id"]["count"] == 5  # Verify we got all records
    assert profiles == expected_profiles


def test_profile_tables_for_patterns_with_pk_detection(spark, ws, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    # Use meaningful column names and data patterns for stable LLM predictions
    input_schema = "order_id: int, customer_id: int, amount: int, status: string"
    input_df = spark.createDataFrame(
        [
            [1, 100, 50, "pending"],
            [2, 100, 75, "pending"],
            [3, 101, 60, "completed"],
            [4, 101, 90, "pending"],
            [5, 102, 45, "completed"],
        ],
        input_schema,
    )
    input_df.write.format("delta").saveAsTable(table_name)

    profiler = DQProfiler(ws)
    options = [
        {"table": table_name, "options": {"sample_fraction": None}},
    ]
    profiles = profiler.profile_tables_for_patterns(patterns=[table_name], options=options)
    expected_profiles = [
        DQProfile(name="is_not_null", column="order_id", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="order_id",
            description="Real min/max values were used",
            parameters={"max": 5, "min": 1},
        ),
        DQProfile(name="is_not_null", column="customer_id", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="customer_id",
            description="Real min/max values were used",
            parameters={"max": 102, "min": 100},
        ),
        DQProfile(name="is_not_null", column="amount", description=None, parameters=None),
        DQProfile(
            name="min_max",
            column="amount",
            description="Real min/max values were used",
            parameters={"max": 90, "min": 45},
        ),
        DQProfile(name="is_not_null_or_empty", column="status", description=None, parameters={"trim_strings": True}),
        DQProfile(
            name="is_unique",
            column="order_id",
            description="LLM-detected primary key columns: order_id",
            parameters={"nulls_distinct": False},
        ),
    ]

    for table_name, (stats, profiles) in profiles.items():
        assert len(stats.keys()) > 0, "Stats did not match expected"

        profiles = [
            (
                dataclasses.replace(profile, parameters={"nulls_distinct": profile.parameters.get("nulls_distinct")})
                if profile.name == "is_unique"
                else profile
            )
            for profile in profiles
        ]

        assert profiles == expected_profiles, "Profiles did not match expected"


def test_profiler_with_pk_detection_no_pk_found(spark, ws):
    schema = "col1: int, col2: int, col3: int, col4 int"
    input_df = spark.createDataFrame(
        [[1, 1, 1, 1], [2, 2, 2, 2], [None, None, None, None], [None, None, None, None]], schema
    )

    profiler = DQProfiler(ws)
    stats, profiles = profiler.profile(input_df, options={"sample_fraction": None, "llm_primary_key_detection": True})

    assert len(stats.keys()) > 0
    for profile in profiles:
        if profile.name == "is_unique":
            assert False, "No primary key profiles should be detected"


def test_profiler_with_pk_detection_null_distinct(spark, ws):
    # Use meaningful column names and data patterns for stable LLM predictions
    # Testing null handling: user_id is unique (with one null row)
    schema = "user_id: int, status: int, category: int, region: int"
    input_df = spark.createDataFrame(
        [[1, 1, 1, 1], [2, 1, 1, 1], [3, 1, 1, 1], [4, 1, 1, 1], [None, None, None, None]], schema
    )

    profiler = DQProfiler(ws)
    stats, profiles = profiler.profile(input_df, options={"sample_fraction": None, "llm_primary_key_detection": True})

    actual_pk_profile = None
    for profile in profiles:
        if profile.name == "is_unique":
            actual_pk_profile = dataclasses.replace(
                profile, parameters={"nulls_distinct": profile.parameters.get("nulls_distinct")}
            )

    expected_pk_profile = DQProfile(
        name="is_unique",
        column="user_id",
        description="LLM-detected primary key columns: user_id",
        parameters={"nulls_distinct": False},
    )

    assert len(stats.keys()) > 0
    assert actual_pk_profile == expected_pk_profile


def test_profiler_detect_pk_from_table_with_llm(ws, spark, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    table_name = f"{catalog_name}.{schema_name}.t{make_random(10).lower()}"

    input_schema = T.StructType(
        [
            T.StructField("id", T.IntegerType()),
            T.StructField("name", T.StringType()),
        ]
    )
    input_df = spark.createDataFrame(
        [
            [1, "Alice"],
            [2, "Charlie"],
            [3, "Charlie"],
            [4, None],
        ],
        schema=input_schema,
    )
    input_df.write.format("delta").saveAsTable(table_name)

    profiler = DQProfiler(ws, spark)
    result = profiler.detect_primary_keys_with_llm(input_config=InputConfig(location=table_name))

    assert result["success"]
    assert result["table"] == table_name
    assert result["primary_key_columns"] == ["id"]
    assert result["confidence"]
    assert result["reasoning"]


def test_profiler_detect_pk_from_path_with_llm(ws, spark, make_schema, make_random, make_volume):
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    volume_name = make_volume(catalog_name=catalog_name, schema_name=schema_name).name
    volume_path = f"/Volumes/{catalog_name}/{schema_name}/{volume_name}/"

    input_schema = T.StructType(
        [
            T.StructField("id", T.IntegerType()),
            T.StructField("name", T.StringType()),
        ]
    )
    input_df = spark.createDataFrame(
        [
            [1, "Alice"],
            [2, "Bob"],
            [3, "Charlie"],
            [4, None],
        ],
        schema=input_schema,
    )
    input_df.write.format("delta").save(volume_path)

    profiler = DQProfiler(ws, spark)
    result = profiler.detect_primary_keys_with_llm(input_config=InputConfig(location=volume_path))

    assert result["success"]
    assert result["table"]
    assert result["primary_key_columns"] == ["id"]
    assert result["confidence"]
    assert result["reasoning"]


def test_profiler_string_columns_have_null_min_max(spark, ws):
    schema = T.StructType(
        [
            T.StructField("name", T.StringType()),
            T.StructField("age", T.IntegerType()),
        ]
    )
    input_df = spark.createDataFrame(
        [["Alice", 30], ["Bob", 25], ["Charlie", 35]],
        schema=schema,
    )

    profiler = DQProfiler(ws)
    stats, _ = profiler.profile(input_df, options={"sample_fraction": None, "llm_primary_key_detection": False})

    assert stats["name"]["min"] is None
    assert stats["name"]["max"] is None
    assert stats["age"]["min"] is not None
    assert stats["age"]["max"] is not None


def test_profiler_count_distinct_computed(spark, ws):
    schema = T.StructType(
        [
            T.StructField("color", T.StringType()),
            T.StructField("value", T.IntegerType()),
        ]
    )
    input_df = spark.createDataFrame(
        [["red", 1], ["blue", 2], ["red", 3], ["blue", 1]],
        schema=schema,
    )

    profiler = DQProfiler(ws)
    stats, _ = profiler.profile(input_df, options={"sample_fraction": None, "llm_primary_key_detection": False})

    assert stats["color"]["count_distinct"] == 2
    assert stats["value"]["count_distinct"] == 3


def test_profiler_empty_count_computed(spark, ws):
    schema = T.StructType(
        [
            T.StructField("label", T.StringType()),
            T.StructField("value", T.IntegerType()),
        ]
    )
    input_df = spark.createDataFrame(
        [["a", 1], ["", 2], ["", 3], ["b", 4]],
        schema=schema,
    )

    profiler = DQProfiler(ws)
    stats, _ = profiler.profile(input_df, options={"sample_fraction": None, "llm_primary_key_detection": False})

    assert stats["label"]["empty_count"] == 2
    assert stats["value"]["empty_count"] == 0


def test_profiler_generates_has_no_outliers_for_clean_numeric_data(spark, ws):
    """End-to-end: has_no_outliers profile is emitted when the outlier fraction is below the threshold.

    20 clean integer values → 0 outliers → 0 % < 1 % threshold → profile generated.
    MAD bounds for [1..20]: median=10.5, MAD=5.0, bounds=(-7.0, 28.0) → no values outside.
    """
    schema = T.StructType([T.StructField("value", T.IntegerType())])
    data = [(i,) for i in range(1, 21)]
    input_df = spark.createDataFrame(data, schema)

    profiler = DQProfiler(ws)
    _, profiles = profiler.profile(
        input_df,
        options={
            "sample_fraction": None,
            "llm_primary_key_detection": False,
            "remove_outliers": False,
            "outliers_ratio": 0.01,
            "has_no_outliers": True,
        },
    )

    has_no_outliers_profiles = [p for p in profiles if p.name == "has_no_outliers"]
    assert len(has_no_outliers_profiles) == 1
    assert has_no_outliers_profiles[0].column == "value"
    assert has_no_outliers_profiles[0].filter is None


def test_profiler_no_has_no_outliers_when_outliers_exceed_threshold(spark, ws):
    """End-to-end: has_no_outliers profile is suppressed when the outlier fraction exceeds the threshold.

    7 values — 4 normal + 3 extreme → 3/7 ≈ 43 % > 10 % threshold → no profile.
    MAD bounds: median=4, MAD=3, bounds=(-6.5, 14.5) → 100, 200, 300 are outliers.
    """
    schema = T.StructType([T.StructField("value", T.IntegerType())])
    data = [(1,), (2,), (3,), (4,), (100,), (200,), (300,)]
    input_df = spark.createDataFrame(data, schema)

    profiler = DQProfiler(ws)
    _, profiles = profiler.profile(
        input_df,
        options={
            "sample_fraction": None,
            "llm_primary_key_detection": False,
            "outliers_ratio": 0.1,
            "has_no_outliers": True,
        },
    )

    has_no_outliers_profiles = [p for p in profiles if p.name == "has_no_outliers"]
    assert len(has_no_outliers_profiles) == 0


def test_profiler_geospatial_generates_profiles_and_checks(skip_if_runtime_not_geo_compatible, spark, ws):
    geom_df = _geometry_dataframe(spark)
    assert is_geospatial(geom_df.schema["geom"].dataType)

    profiler = DQProfiler(ws)
    options = {
        "profile_geospatial": True,
        "sample_fraction": None,
        "limit": None,
        "llm_primary_key_detection": False,
    }
    stats, profiles = profiler.profile(geom_df, options=options)

    geo_profile_names = {profile.name for profile in profiles if profile.column == "geom"}
    # Polygons do not support null island checks
    assert geo_profile_names == set(GEOSPATIAL_PROFILE_NAMES) - {"is_not_null_island"}

    geometry_type_profile = next(p for p in profiles if p.name == "geometry_type")
    assert geometry_type_profile.parameters == {"type": "ST_Polygon"}

    # Area profiles carry a concrete SRID so the profiled bound and the generated check use the same units.
    area_profiles = [p for p in profiles if p.name in {"is_area_not_less_than", "is_area_not_greater_than"}]
    assert area_profiles and all(p.parameters["srid"] == 3857 for p in area_profiles)

    geom_stats = stats["geom"]
    for key in ("min_x_coordinate", "max_x_coordinate", "min_area", "max_area", "min_num_points", "max_num_points"):
        assert key in geom_stats
    assert geom_stats["geometry_types"] == ["ST_Polygon"]
    assert geom_stats["min_x_coordinate"] <= 0 <= geom_stats["max_x_coordinate"]

    checks = DQGenerator(ws).generate_dq_rules(profiles)
    checked_df = DQEngine(ws).apply_checks_by_metadata(geom_df, checks)
    assert checked_df.filter(F.col("_errors").isNotNull()).count() == 0
    assert checked_df.filter(F.col("_warnings").isNotNull()).count() == 0


def test_profiler_geospatial_geography_uses_geodesic_area(skip_if_runtime_not_geo_compatible, spark, ws):
    geog_df = spark.createDataFrame(
        [["POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))"], ["POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))"]],
        schema=T.StructType([T.StructField("wkt", T.StringType())]),
    ).selectExpr("try_to_geography(wkt) AS geog")
    assert is_geospatial(geog_df.schema["geog"].dataType)

    profiler = DQProfiler(ws)
    options = {"profile_geospatial": True, "sample_fraction": None, "limit": None, "llm_primary_key_detection": False}
    _, profiles = profiler.profile(geog_df, options=options)

    geo_profile_names = {
        profile.name for profile in profiles if profile.column == "geog" and profile.name in GEOSPATIAL_PROFILE_NAMES
    }
    # st_xmin/xmax/ymin/ymax, st_isvalid and st_x/st_y accept GEOMETRY only
    assert geo_profile_names == {
        "geometry_type",
        "is_area_not_less_than",
        "is_area_not_greater_than",
        "is_num_points_not_less_than",
        "is_num_points_not_greater_than",
        "is_non_empty_geometry",
    }

    area_profiles = [p for p in profiles if p.name in {"is_area_not_less_than", "is_area_not_greater_than"}]
    assert area_profiles
    assert all(p.parameters.get("geodesic") is True and "srid" not in p.parameters for p in area_profiles)

    checks = DQGenerator(ws).generate_dq_rules(profiles)
    checked_df = DQEngine(ws).apply_checks_by_metadata(geog_df, checks)
    assert checked_df.filter(F.col("_errors").isNotNull()).count() == 0
    assert checked_df.filter(F.col("_warnings").isNotNull()).count() == 0


def test_profiler_geospatial_disabled_by_default(skip_if_runtime_not_geo_compatible, spark, ws):
    geom_df = _geometry_dataframe(spark)
    profiler = DQProfiler(ws)
    stats, profiles = profiler.profile(
        geom_df, options={"sample_fraction": None, "limit": None, "llm_primary_key_detection": False}
    )

    assert not any(p.name in GEOSPATIAL_PROFILE_NAMES for p in profiles)

    assert stats["geom"]["count"] == 3
    assert stats["geom"]["count_null"] == 1
    assert "min_x_coordinate" not in stats["geom"]


def test_profiler_geospatial_skips_all_null_column(skip_if_runtime_not_geo_compatible, spark, ws):
    null_geom_df = spark.createDataFrame(
        [[None], [None]], schema=T.StructType([T.StructField("wkt", T.StringType())])
    ).selectExpr("try_to_geometry(wkt) AS geom")

    profiler = DQProfiler(ws)
    options = {
        "profile_geospatial": True,
        "sample_fraction": None,
        "limit": None,
        "llm_primary_key_detection": False,
    }
    stats, profiles = profiler.profile(null_geom_df, options=options)

    assert not any(p.name in GEOSPATIAL_PROFILE_NAMES for p in profiles)
    assert stats["geom"]["count_non_null"] == 0
    assert "min_x_coordinate" not in stats["geom"]


def test_profiler_geospatial_point_column_skips_area_and_num_points(skip_if_runtime_not_geo_compatible, spark, ws):
    point_df = spark.createDataFrame(
        [["POINT(1 2)"], ["POINT(3 4)"]], schema=T.StructType([T.StructField("wkt", T.StringType())])
    ).selectExpr("try_to_geometry(wkt) AS geom")

    profiler = DQProfiler(ws)
    options = {"profile_geospatial": True, "sample_fraction": None, "limit": None, "llm_primary_key_detection": False}
    _, profiles = profiler.profile(point_df, options=options)

    geo_profile_names = {profile.name for profile in profiles if profile.column == "geom"}
    # Points have zero area and always exactly one coordinate, so neither range profile is emitted.
    assert not geo_profile_names & {
        "is_area_not_less_than",
        "is_area_not_greater_than",
        "is_num_points_not_less_than",
        "is_num_points_not_greater_than",
    }
    # Points are the only geometry type that supports the null-island check
    assert {
        "geometry_type",
        "has_x_coordinate_between",
        "has_y_coordinate_between",
        "is_not_null_island",
    } <= geo_profile_names


def test_profiler_geospatial_linestring_column_keeps_num_points_skips_area(
    skip_if_runtime_not_geo_compatible, spark, ws
):
    line_df = spark.createDataFrame(
        [["LINESTRING(0 0, 1 1)"], ["LINESTRING(0 0, 1 1, 2 2)"]],
        schema=T.StructType([T.StructField("wkt", T.StringType())]),
    ).selectExpr("try_to_geometry(wkt) AS geom")

    profiler = DQProfiler(ws)
    options = {"profile_geospatial": True, "sample_fraction": None, "limit": None, "llm_primary_key_detection": False}
    _, profiles = profiler.profile(line_df, options=options)

    geo_profile_names = {profile.name for profile in profiles if profile.column == "geom"}
    # Linestrings have a meaningful coordinate count but do not support area or null island checks
    assert {"is_num_points_not_less_than", "is_num_points_not_greater_than"} <= geo_profile_names
    assert not geo_profile_names & {"is_area_not_less_than", "is_area_not_greater_than", "is_not_null_island"}


def test_profiler_geospatial_excludes_empty_geometries_from_bounds(skip_if_runtime_not_geo_compatible, spark, ws):
    geom_df = spark.createDataFrame(
        [["POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))"], ["POLYGON((0 0, 0 3, 3 3, 3 0, 0 0))"], ["POLYGON EMPTY"]],
        schema=T.StructType([T.StructField("wkt", T.StringType())]),
    ).selectExpr("try_to_geometry(wkt) AS geom")

    profiler = DQProfiler(ws)
    options = {"profile_geospatial": True, "sample_fraction": None, "limit": None, "llm_primary_key_detection": False}
    stats, profiles = profiler.profile(geom_df, options=options)

    geom_stats = stats["geom"]
    assert geom_stats["min_area"] > 0
    assert geom_stats["min_num_points"] > 0

    geo_profile_names = {profile.name for profile in profiles if profile.column == "geom"}
    assert {"is_area_not_less_than", "is_num_points_not_less_than"} <= geo_profile_names


def test_profiler_geospatial_null_island_respects_z_coordinate(skip_if_runtime_not_geo_compatible, spark, ws):
    point_df = spark.createDataFrame(
        [["POINTZ(0 0 5)"], ["POINTZ(0 0 7)"]],
        schema=T.StructType([T.StructField("wkt", T.StringType())]),
    ).selectExpr("try_to_geometry(wkt) AS geom")

    profiler = DQProfiler(ws)
    options = {"profile_geospatial": True, "sample_fraction": None, "limit": None, "llm_primary_key_detection": False}
    _, profiles = profiler.profile(point_df, options=options)

    geo_profile_names = {profile.name for profile in profiles if profile.column == "geom"}
    # Points at (0, 0) with a non-zero Z are not null islands.
    assert "is_not_null_island" in geo_profile_names

    checks = DQGenerator(ws).generate_dq_rules(profiles)
    checked_df = DQEngine(ws).apply_checks_by_metadata(point_df, checks)
    assert checked_df.filter(F.col("_errors").isNotNull()).count() == 0
    assert checked_df.filter(F.col("_warnings").isNotNull()).count() == 0


def _round_stats(
    stats: dict[str, dict[str, int | float | None]], precision: int = 10
) -> dict[str, dict[str, int | float | None]]:
    """Rounds profiler stats to a specified precision (default 10 decimal places)."""
    return {
        column_name: {
            metric_name: round(metric_val, precision) if isinstance(metric_val, float) else metric_val
            for metric_name, metric_val in column_stats.items()
        }
        for column_name, column_stats in stats.items()
    }


def _geometry_dataframe(spark):
    wkts = [
        ["POLYGON((0 0, 0 1, 1 1, 1 0, 0 0))"],
        ["POLYGON((0 0, 0 2, 2 2, 2 0, 0 0))"],
        [None],
    ]
    string_df = spark.createDataFrame(wkts, schema=T.StructType([T.StructField("wkt", T.StringType())]))
    return string_df.selectExpr("try_to_geometry(wkt) AS geom")
