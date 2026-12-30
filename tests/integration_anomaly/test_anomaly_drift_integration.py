"""Integration tests for drift detection.
"""

import warnings
from collections.abc import Callable
from statistics import mean, stdev

import pytest
import pyspark.sql.functions as F
from pyspark.sql import SparkSession
from pyspark.sql.types import DoubleType, StructField, StructType

from databricks.labs.dqx.anomaly.drift import compute_drift_score
from databricks.labs.dqx.anomaly.model_registry import AnomalyModelRegistry
from databricks.labs.dqx.engine import DQEngine
from tests.integration_anomaly.constants import (
    DEFAULT_SCORE_THRESHOLD,
    DRIFT_THRESHOLD,
    DRIFT_TRAIN_SIZE,
    OUTLIER_AMOUNT,
    OUTLIER_QUANTITY,
)
from tests.integration_anomaly.conftest import (
    create_anomaly_check_rule,
    train_simple_2d_model,
)


@pytest.mark.parametrize("name", ["net.amount", "net`amount"])
def test_drift_resolves_literal_schema_names(spark: SparkSession, name: str) -> None:
    values = [float(i % 11) for i in range(1000)]
    frame = spark.createDataFrame([(value,) for value in values], StructType([StructField(name, DoubleType())]))

    result = compute_drift_score(frame, [name], {name: {"mean": mean(values), "std": stdev(values)}})

    assert result.sample_size == len(values)
    assert result.column_scores[name] == pytest.approx(0.0, abs=1e-12)
    assert result.drift_detected is False


def test_drift_detection_warns_on_distribution_shift(
    ws,
    spark: SparkSession,
    make_random: Callable[[int], str],
    anomaly_engine,
    anomaly_registry_prefix,
):
    """Test that drift warning is issued when data distribution shifts."""
    # Create unique table names for test isolation
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_drift_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # Train on distribution centered at 100 - use helper (need >= 1000 rows for drift check)
    train_simple_2d_model(spark, anomaly_engine, model_name, registry_table, train_size=DRIFT_TRAIN_SIZE)

    # Test on distribution centered at 2000 (significant shift) - need >= 1000 rows
    test_df = spark.createDataFrame(
        [(i, 2000.0 + i, 10.0) for i in range(1200)],
        "transaction_id int, amount double, quantity double",
    )

    dq_engine = DQEngine(ws, spark)
    checks = [
        create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            columns=["amount", "quantity"],
            threshold=DEFAULT_SCORE_THRESHOLD,
            drift_threshold=DRIFT_THRESHOLD,
        )
    ]

    # Capture warnings
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        result_df = dq_engine.apply_checks(test_df, checks)
        result_df.collect()  # Force evaluation

        # Check that drift warning was issued (case-insensitive check)
        drift_warnings = [warning for warning in w if "drift detected" in str(warning.message).lower()]
        assert len(drift_warnings) > 0

        # Check that warning mentions drifted columns and sample size
        warning_message = str(drift_warnings[0].message)
        assert "amount" in warning_message.lower() or "quantity" in warning_message.lower()
        assert "sample size" in warning_message.lower()
        assert "1200" in warning_message or "1,200" in warning_message


def test_no_drift_warning_on_similar_distribution(
    ws,
    spark: SparkSession,
    make_random: Callable[[int], str],
    anomaly_engine,
    anomaly_registry_prefix,
):
    """Test that no drift warning is issued when distributions are similar."""
    # Create unique table names for test isolation
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_no_drift_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # Train on distribution - use helper (need >= 1000 rows)
    train_simple_2d_model(spark, anomaly_engine, model_name, registry_table, train_size=DRIFT_TRAIN_SIZE)

    # Test on similar distribution (need >= 1000 rows for drift check to run)
    test_df = spark.createDataFrame(
        [(i, 100.0 + i, 2.0) for i in range(1200)],
        "transaction_id int, amount double, quantity double",
    )

    dq_engine = DQEngine(ws, spark)
    checks = [
        create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            columns=["amount", "quantity"],
            threshold=DEFAULT_SCORE_THRESHOLD,
            drift_threshold=DRIFT_THRESHOLD,
        )
    ]

    # Capture warnings
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        result_df = dq_engine.apply_checks(test_df, checks)
        result_df.collect()

        # Check that NO drift warning was issued (case-insensitive check)
        drift_warnings = [warning for warning in w if "drift detected" in str(warning.message).lower()]
        assert len(drift_warnings) == 0


@pytest.mark.parametrize(
    "quantity",
    [
        pytest.param(lambda i: 1.0 if i % 2 else 3.0, id="constant_gains_variance"),
        pytest.param(lambda i: 3.0, id="constant_moves_to_another_constant"),
    ],
)
def test_drift_detected_when_feature_constant_in_training_changes(
    ws,
    spark: SparkSession,
    make_random: Callable[[int], str],
    anomaly_engine,
    anomaly_registry_prefix,
    quantity: Callable[[int], float],
):
    """A feature that was constant in training and changes at check time is reported as drift."""
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_constant_feature_drift_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # quantity is 2.0 on every training row, so its baseline standard deviation is 0
    train_simple_2d_model(spark, anomaly_engine, model_name, registry_table, train_size=DRIFT_TRAIN_SIZE)

    # amount stays close to training, so quantity is the only column that can drift
    test_df = spark.createDataFrame(
        [(i, 100.0 + i, quantity(i)) for i in range(1200)],
        "transaction_id int, amount double, quantity double",
    )

    dq_engine = DQEngine(ws, spark)
    checks = [
        create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            columns=["amount", "quantity"],
            threshold=DEFAULT_SCORE_THRESHOLD,
            drift_threshold=DRIFT_THRESHOLD,
        )
    ]

    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        dq_engine.apply_checks(test_df, checks).collect()
        drift_warnings = [str(warning.message) for warning in w if "drift detected" in str(warning.message).lower()]

    assert len(drift_warnings) == 1
    assert "DISTRIBUTION DRIFT DETECTED in columns: quantity (drift score: 3.00" in drift_warnings[0]

    record = AnomalyModelRegistry(spark).get_active_model(registry_table, model_name)
    assert record is not None
    assert record.training.baseline_stats is not None
    assert record.training.baseline_stats["quantity"]["std"] == 0.0
    drift_result = compute_drift_score(test_df, ["amount", "quantity"], record.training.baseline_stats, DRIFT_THRESHOLD)
    assert drift_result.drifted_columns == ["quantity"]
    assert drift_result.column_scores["quantity"] == DRIFT_THRESHOLD


def test_drift_detection_disabled_when_threshold_none(
    ws,
    spark: SparkSession,
    make_random: Callable[[int], str],
    anomaly_engine,
    anomaly_registry_prefix,
):
    """Test that drift detection is disabled when drift_threshold=None."""
    # Create unique table names for test isolation
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_drift_disabled_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # Train model - use helper
    train_simple_2d_model(spark, anomaly_engine, model_name, registry_table, train_size=DRIFT_TRAIN_SIZE)

    # Test on very different distribution (large enough batch)
    test_df = spark.createDataFrame(
        [(i, OUTLIER_AMOUNT, OUTLIER_QUANTITY) for i in range(1200)],
        "transaction_id int, amount double, quantity double",
    )

    dq_engine = DQEngine(ws, spark)
    checks = [
        create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            columns=["amount", "quantity"],
            threshold=DEFAULT_SCORE_THRESHOLD,
            drift_threshold=None,  # Disable drift detection
        )
    ]

    # Capture warnings
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        result_df = dq_engine.apply_checks(test_df, checks)
        result_df.collect()

        # Check that NO drift warning was issued (case-insensitive check)
        drift_warnings = [warning for warning in w if "drift detected" in str(warning.message).lower()]
        assert len(drift_warnings) == 0


def test_drift_detection_skipped_on_small_batch(
    ws,
    spark: SparkSession,
    make_random: Callable[[int], str],
    anomaly_engine,
    anomaly_registry_prefix,
):
    """Test that drift detection is skipped when batch size < 1000 rows."""
    # Create unique table names for test isolation
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_small_batch_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # Train model - use helper
    train_simple_2d_model(spark, anomaly_engine, model_name, registry_table, train_size=DRIFT_TRAIN_SIZE)

    # Test on very different distribution BUT with small batch (< 1000 rows)
    test_df = spark.createDataFrame(
        [(i, OUTLIER_AMOUNT, OUTLIER_QUANTITY) for i in range(500)],  # Only 500 rows
        "transaction_id int, amount double, quantity double",
    )

    dq_engine = DQEngine(ws, spark)
    checks = [
        create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            columns=["amount", "quantity"],
            threshold=DEFAULT_SCORE_THRESHOLD,
            drift_threshold=DRIFT_THRESHOLD,  # Drift detection enabled, but batch too small
        )
    ]

    # Capture warnings
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        result_df = dq_engine.apply_checks(test_df, checks)
        result_df.collect()

        # Check that NO drift warning was issued (skipped due to small batch)
        drift_warnings = [warning for warning in w if "drift detected" in str(warning.message).lower()]
        assert len(drift_warnings) == 0


def test_drift_detector_no_columns_in_baseline_returns_ok(spark):
    """When no requested columns are in baseline_stats, returns DriftResult with recommendation='ok'."""
    df = spark.createDataFrame(
        [(100.0 + i, 2.0) for i in range(1200)],
        "amount double, quantity double",
    )
    result = compute_drift_score(df, ["amount", "quantity"], baseline_stats={}, threshold=3.0)
    assert not result.drift_detected
    assert result.drift_score == 0.0
    assert not result.drifted_columns
    assert not result.column_scores
    assert result.recommendation == "ok"
    assert result.sample_size == 1200


def test_drift_detector_no_drift_when_distributions_match(spark):
    """Test that drift is not detected when distributions are identical."""
    # Need >= 1000 rows for drift check to run
    df = spark.createDataFrame(
        [(100.0 + (i % 10) * 0.1,) for i in range(1200)],
        "value double",
    )

    baseline_stats = {
        "value": {
            "mean": 100.5,
            "std": 1.12,
            "min": 99.0,
            "max": 102.0,
            "p25": 99.5,
            "p50": 100.5,
            "p75": 101.5,
        }
    }

    result = compute_drift_score(df, ["value"], baseline_stats, threshold=3.0)

    assert not result.drift_detected
    assert result.drift_score < 3.0
    assert len(result.drifted_columns) == 0
    assert result.sample_size == 1200


def test_drift_detector_drift_detected_when_mean_shifts(spark):
    """Test that drift is detected when mean shifts significantly."""
    # Need >= 1000 rows for drift check to run
    df = spark.createDataFrame(
        [(500.0 + (i % 10) * 0.1,) for i in range(1200)],
        "value double",
    )

    baseline_stats = {
        "value": {
            "mean": 100.0,
            "std": 1.0,
            "min": 99.0,
            "max": 102.0,
            "p25": 99.5,
            "p50": 100.0,
            "p75": 101.0,
        }
    }

    result = compute_drift_score(df, ["value"], baseline_stats, threshold=3.0)

    assert result.drift_detected
    assert result.drift_score > 3.0
    assert "value" in result.drifted_columns
    assert result.recommendation == "retrain"
    assert result.sample_size == 1200


def test_drift_detector_with_multiple_columns(spark):
    """Test drift detection with multiple columns."""
    # Need >= 1000 rows for drift check to run
    df = spark.createDataFrame(
        [(100.0 + (i % 10) * 0.1, 500.0 + (i % 10) * 0.1) for i in range(1200)],
        "col1 double, col2 double",
    )

    baseline_stats = {
        "col1": {"mean": 100.0, "std": 1.0, "min": 99.0, "max": 102.0, "p25": 99.5, "p50": 100.0, "p75": 101.0},
        "col2": {"mean": 100.0, "std": 1.0, "min": 99.0, "max": 102.0, "p25": 99.5, "p50": 100.0, "p75": 101.0},
    }

    result = compute_drift_score(df, ["col1", "col2"], baseline_stats, threshold=3.0)

    assert result.drift_detected
    assert "col2" in result.drifted_columns
    assert "col1" not in result.drifted_columns
    assert result.sample_size == 1200


def test_drift_detector_small_batch_skipped(spark):
    """Test that drift check is skipped for batches < 1000 rows."""
    df = spark.createDataFrame(
        [(500.0 + i,) for i in range(500)],  # Only 500 rows
        "value double",
    )

    baseline_stats = {
        "value": {
            "mean": 100.0,
            "std": 1.0,
            "min": 99.0,
            "max": 102.0,
            "p25": 99.5,
            "p50": 100.0,
            "p75": 101.0,
        }
    }

    result = compute_drift_score(df, ["value"], baseline_stats, threshold=3.0)

    # Even with massive drift, should be skipped due to small batch
    assert not result.drift_detected
    assert result.recommendation == "skipped_small_batch"
    assert result.sample_size == 500
    assert result.drift_score == 0.0
    assert len(result.drifted_columns) == 0


def test_drift_detection_handles_constant_columns_in_scoring(
    ws, spark: SparkSession, make_random, anomaly_engine, anomaly_registry_prefix
):
    """Test drift detection with constant column values (tests None handling lines 79-82)."""
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_constant_drift_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # Train on data with normal variance
    train_df = spark.createDataFrame(
        [(i, 100.0 + i * 0.1, 5.0 + i * 0.01) for i in range(1200)],
        "transaction_id int, amount double, quantity double",
    )

    anomaly_engine.train(
        df=train_df,
        columns=["amount", "quantity"],
        model_name=model_name,
        registry_table=registry_table,
    )

    # Score with data where ONE column has all identical values (std=0)
    # This triggers lines 81-82 in drift.py where current_std may be None
    test_df = spark.createDataFrame(
        [(i, 100.0, 5.0) for i in range(1200)],  # amount is constant
        "transaction_id int, amount double, quantity double",
    )

    dq_engine = DQEngine(ws, spark)
    checks = [
        create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            columns=["amount", "quantity"],
            threshold=DEFAULT_SCORE_THRESHOLD,
            drift_threshold=DRIFT_THRESHOLD,
        )
    ]

    # System should handle constant columns gracefully (no crash)
    with warnings.catch_warnings(record=True) as w:
        warnings.simplefilter("always")
        result_df = dq_engine.apply_checks(test_df, checks)
        result_df.collect()

        # Verify no crash occurred and drift detection ran
        # With constant column, drift score should be low (only std_change component)
        # No drift warning expected since score < threshold
        drift_warnings = [warning for warning in w if "drift detected" in str(warning.message).lower()]
        assert len(drift_warnings) == 0  # No drift above threshold

    # Verify we can also call drift detection directly to check the exact behavior
    registry = AnomalyModelRegistry(spark)
    model_metadata = registry.get_active_model(registry_table, model_name)
    assert model_metadata is not None
    assert model_metadata.training.baseline_stats is not None
    baseline_stats = model_metadata.training.baseline_stats

    # Direct call to verify lines 79-82 execute correctly
    drift_result = compute_drift_score(test_df, ["amount", "quantity"], baseline_stats, threshold=3.0)
    assert not drift_result.drift_detected
    assert drift_result.sample_size == 1200
    # Verify the constant column was processed (lines 81-82 executed)
    assert "amount" in drift_result.column_scores


def test_drift_detection_handles_columns_with_all_nulls(
    ws, spark: SparkSession, make_random, anomaly_engine, anomaly_registry_prefix
):
    """Test drift detection with NULL-only columns (tests None handling lines 79-80)."""
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_null_drift_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # Train on data with valid values
    train_df = spark.createDataFrame(
        [(i, 100.0 + i * 0.1, 5.0 + i * 0.01) for i in range(1200)],
        "transaction_id int, amount double, quantity double",
    )

    anomaly_engine.train(
        df=train_df,
        columns=["amount", "quantity"],
        model_name=model_name,
        registry_table=registry_table,
    )

    # Create test data where ONE column has all NULL values
    # This triggers lines 79-80 in drift.py where current_mean is None
    test_df = spark.range(1200).select(
        F.col("id").cast("int").alias("transaction_id"),
        F.lit(None).cast("double").alias("amount"),  # All NULL
        (F.col("id") * 0.01 + 5.0).alias("quantity"),  # Valid values
    )

    dq_engine = DQEngine(ws, spark)
    checks = [
        create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            columns=["amount", "quantity"],
            threshold=DEFAULT_SCORE_THRESHOLD,
            drift_threshold=DRIFT_THRESHOLD,
        )
    ]

    # System should handle NULL columns gracefully (no crash)
    result_df = dq_engine.apply_checks(test_df, checks)
    result_df.collect()

    # Verify no crash occurred - system handled NULL column gracefully

    # Verify we can also call drift detection directly to check the exact behavior
    registry = AnomalyModelRegistry(spark)
    model_metadata = registry.get_active_model(registry_table, model_name)
    assert model_metadata is not None
    assert model_metadata.training.baseline_stats is not None
    baseline_stats = model_metadata.training.baseline_stats

    # Direct call to verify lines 79-80 execute correctly (NULL handling)
    drift_result = compute_drift_score(test_df, ["amount", "quantity"], baseline_stats, threshold=3.0)

    # System should handle NULLs gracefully
    assert drift_result.sample_size == 1200
    # Verify the NULL column was processed without crashing (lines 79-80 executed)
    assert "amount" in drift_result.column_scores or "quantity" in drift_result.column_scores
    # No assertion on drift_detected since behavior may vary
