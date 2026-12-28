"""Spark and NumPy must agree at repeated calibration knots and their boundaries."""

import math
from collections import Counter
from itertools import product

import numpy as np
import pytest
from pyspark.sql import functions as F

from databricks.labs.dqx.anomaly.explainability import AttributionGate, severity_from_scores
from databricks.labs.dqx.anomaly.scoring_utils import (
    add_baseline_severity_percentile_column,
    add_severity_percentile_column,
    displayed_severity_expr,
)
from databricks.labs.dqx.anomaly.segment_utils import baseline_key_column


@pytest.mark.parametrize(
    "points",
    [
        [(0.0, 0.0), (90.0, 1.0), (95.0, 1.0), (99.0, 2.0), (100.0, 3.0)],
        [(0.0, 1.0), (95.0, 1.0), (99.0, 1.0), (100.0, 1.0)],
        [(0.0, 0.0), (90.0, 1.0), (95.0, 1.0)],
        [(0.0, 0.0), (95.0, 1.0), (99.0, 1.0), (100.0, 2.0)],
    ],
)
def test_numpy_severity_matches_spark_at_tied_and_adjacent_knots(spark, points):
    values = [0.0, float(np.nextafter(1.0, 0.0)), 1.0, float(np.nextafter(1.0, 2.0)), 1.5, 2.0, 3.0]
    df = spark.createDataFrame(list(enumerate(values)), "row_id int, score double")
    actual = add_severity_percentile_column(df, score_col="score", severity_col="severity", quantile_points=points)
    observed = [row.severity for row in actual.orderBy("row_id").collect()]
    np.testing.assert_allclose(observed, severity_from_scores(np.array(values), points), atol=1e-10)


@pytest.mark.parametrize("threshold", [0.0, 1e-10, 0.9, 90.01, 95.123456789123, 99.01, 99.995])
@pytest.mark.anomaly_core
def test_published_severity_matches_flag_at_adjacent_threshold_values(spark, threshold: float) -> None:
    """Execute the actual published Spark expression at boundaries that binary scaling gets wrong."""
    values = [
        max(0.0, math.nextafter(threshold, -math.inf)),
        threshold,
        min(100.0, math.nextafter(threshold, math.inf)),
        100.0,
    ]
    source = spark.createDataFrame([*enumerate(values), (len(values), None)], "row_id int, severity double")
    observed = (
        source.select("row_id", "severity", displayed_severity_expr(F.col("severity"), threshold).alias("published"))
        .orderBy("row_id")
        .collect()
    )
    assert len(observed) == len(values) + 1
    assert observed[-1].published is None
    for row in observed[:-1]:
        assert row.published <= row.severity
        assert (row.published >= threshold) is (row.severity >= threshold)
    if threshold > 0.0:
        assert observed[0].published < threshold
    assert observed[-2].published == 100.0


def test_group_severity_reuses_existing_identity_and_preserves_duplicates(spark):
    # The source group column is deliberately absent: calibration already has its identity.
    source = spark.createDataFrame(
        [(1, "known", 0.5), (1, "known", 0.5), (2, "pooled", 0.5)],
        "row_id int, saved_key string, score double",
    )
    result = add_baseline_severity_percentile_column(
        source,
        score_col="score",
        severity_col="severity",
        baseline_by=["region"],
        group_quantile_points={"known": [(0.0, 0.0), (100.0, 1.0)]},
        fallback_quantile_points=[(0.0, 0.0), (100.0, 2.0)],
        group_key_col="saved_key",
    )
    assert set(result.columns) == {"saved_key", "row_id", "score", "severity"}
    assert Counter(
        tuple(row[name] for name in ("row_id", "saved_key", "score", "severity")) for row in result.collect()
    ) == Counter([(1, "known", 0.5, 50.0), (1, "known", 0.5, 50.0), (2, "pooled", 0.5, 25.0)])


GATE_FALLBACK = [(0.0, 0.0), (95.0, 20.0), (99.0, 21.0), (100.0, 30.0)]


def test_attribution_gate_matches_spark_severity_for_every_kind_of_group(spark):
    """The gate and the published severity must resolve each row's curve identically, or a flagged row would
    lose its contributions. Covers calibrated groups (one with a flat tail), a partial curve, a known group
    without a curve, a null group value, and a group absent from the lookup altogether."""
    regions = ["wide", "narrow", "flat_tail", "partial", "small", None, "brand_new"]
    scores = [-1.0, 0.0, 0.5, 1.0, 2.0, 2.5, 8.5, 9.0, 9.45, 10.0, 12.0, 15.0, 20.0, 20.5, 21.0, 25.0, 30.0, 40.0]
    rows = [(i, region, score) for i, (region, score) in enumerate(product(regions, scores))]
    df = spark.createDataFrame(rows, "row_id int, region string, score double").withColumn(
        "key", baseline_key_column(["region"])
    )
    key_of = {row.region: row.key for row in df.select("region", "key").distinct().collect()}
    groups = {
        key_of["wide"]: [(0.0, 0.0), (95.0, 1.0), (99.0, 10.0), (100.0, 12.0)],
        key_of["narrow"]: [(0.0, 0.0), (95.0, 8.0), (99.0, 9.0), (100.0, 12.0)],
        key_of["flat_tail"]: [(0.0, 0.0), (95.0, 2.0), (99.0, 2.0), (100.0, 4.0)],
        key_of["partial"]: [(95.0, 1.0)],
        key_of[None]: [(0.0, 0.0), (95.0, 0.5), (99.0, 1.0), (100.0, 2.0)],
    }
    result = (
        add_baseline_severity_percentile_column(
            df,
            score_col="score",
            severity_col="severity",
            baseline_by=["region"],
            group_quantile_points=groups,
            fallback_quantile_points=GATE_FALLBACK,
            group_key_col="key",
        )
        .orderBy("row_id")
        .collect()
    )

    # No known-group list, so no row is unseen and an absent group takes the global curve, as in Spark.
    gate = AttributionGate.from_calibrations(groups, GATE_FALLBACK)
    gated = gate.severity(np.array([row.score for row in result]), np.array([row.key for row in result], dtype=object))
    np.testing.assert_allclose(gated, [row.severity for row in result], rtol=0, atol=1e-9)
