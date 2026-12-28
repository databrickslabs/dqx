"""Integration tests for ensemble anomaly detection."""

import pytest
from pyspark.sql import SparkSession

from databricks.labs.dqx.config import AnomalyParams
from databricks.labs.dqx.engine import DQEngine
from tests.integration_anomaly.constants import DEFAULT_SCORE_THRESHOLD
from tests.integration_anomaly.conftest import (
    create_anomaly_check_rule,
    score_3d_with_contributions,
    train_simple_2d_model,
    train_simple_3d_model,
)


@pytest.mark.anomaly_core
def test_ensemble_training(spark: SparkSession, make_random, anomaly_engine, anomaly_registry_prefix):
    """Test training an ensemble of models."""
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_ensemble_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # Train ensemble with 3 models - use helper
    params = AnomalyParams(
        sample_fraction=1.0,
        max_rows=100,
        ensemble_size=3,
    )
    train_simple_2d_model(spark, anomaly_engine, model_name, registry_table, train_size=100, params=params)

    # Get model_uri from registry
    record = spark.table(registry_table).filter(f"identity.model_name = '{model_name}'").first()
    assert record is not None
    model_uri = record["identity"]["model_uri"]

    # Check that multiple URIs are returned
    assert "," in model_uri
    uris = model_uri.split(",")
    assert len(uris) == 3


def test_ensemble_scoring_with_confidence(
    spark: SparkSession,
    make_random,
    anomaly_engine,
    test_df_factory,
    anomaly_scorer,
    anomaly_registry_prefix,
):
    """Test scoring with ensemble model returns confidence scores."""
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_ensemble_scoring_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # Train ensemble - use helper
    params = AnomalyParams(
        sample_fraction=1.0,
        max_rows=50,
        ensemble_size=2,
    )
    train_simple_2d_model(spark, anomaly_engine, model_name, registry_table, train_size=50, params=params)

    # Test data - use factory
    test_df = test_df_factory(
        spark,
        normal_rows=[(100.0, 2.0)],
        anomaly_rows=[(500.0, 1.0)],
        columns_schema="amount double, quantity double",
    )

    # Apply check with confidence - use anomaly_scorer
    result_df = anomaly_scorer(
        test_df,
        model_name=model_name,
        registry_table=registry_table,
        threshold=DEFAULT_SCORE_THRESHOLD,
        enable_confidence_std=True,
        extract_score=False,
    )

    # Check that confidence column exists in _dq_info (array of structs; anomaly is first element)
    row = result_df.collect()[0]
    assert row["_dq_info"][0]["anomaly"]["confidence_std"] is not None

    # Check that scores vary (std > 0 for some rows)
    std_values = [r["_dq_info"][0]["anomaly"]["confidence_std"] for r in result_df.collect()]
    assert any(std is not None and std > 0 for std in std_values)


@pytest.mark.anomaly_core
def test_ensemble_scoring_distributed_path(
    ws,
    spark: SparkSession,
    make_random,
    anomaly_engine,
    anomaly_registry_prefix,
):
    """Score an ensemble on the distributed and driver_only paths; both serve the same members, so they agree."""
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_ensemble_distributed_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    params = AnomalyParams(sample_fraction=1.0, max_rows=50, ensemble_size=2)
    train_simple_2d_model(spark, anomaly_engine, model_name, registry_table, train_size=50, params=params)

    df = spark.createDataFrame([(1, 100.0, 2.0)], "transaction_id int, amount double, quantity double")

    dq_engine = DQEngine(ws, spark)
    infos = {}
    for driver_only in (False, True):
        check = create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            enable_confidence_std=True,
            enable_contributions=False,
            driver_only=driver_only,
        )
        infos[driver_only] = dq_engine.apply_checks(df, [check]).collect()[0]["_dq_info"][0]["anomaly"]

    assert infos[False]["confidence_std"] is not None
    assert infos[True]["score"] == pytest.approx(infos[False]["score"])
    assert infos[True]["confidence_std"] == pytest.approx(infos[False]["confidence_std"])


def test_ensemble_with_feature_contributions(
    spark: SparkSession,
    make_random,
    anomaly_engine,
    test_df_factory,
    anomaly_scorer,
    anomaly_registry_prefix,
):
    """The ensemble's contributions describe the aggregate it scored with, and honour the public contract.

    Previously this asserted only that the map was not null, which passed while the map came from one
    arbitrary member -- the member that happened to train first. The contract is asserted here instead:
    keys are the columns the caller passed, values are non-negative, and they total 100. That has to hold
    after model reload and the driver scoring result's Spark map round-trip. The explicit scorer
    contract matrix separately checks the distributed pandas UDF path.
    """
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_ensemble_contributions_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    # Train ensemble with 3D model - use helper
    params = AnomalyParams(
        sample_fraction=1.0,
        max_rows=30,
        ensemble_size=2,
    )
    train_simple_3d_model(spark, anomaly_engine, model_name, registry_table, train_size=30, params=params)

    # Apply check with confidence and contributions - use helper
    result_df = score_3d_with_contributions(
        spark,
        test_df_factory,
        anomaly_scorer,
        model_name,
        registry_table,
        normal_rows=[(100.0, 2.0, 0.1)],
        enable_confidence_std=True,
    )

    # Check both confidence and contributions exist in _dq_info (array of structs; anomaly is first element).
    # Select the injected outlier (transaction_id=2) explicitly instead of collect()[0]: collect() order is
    # not guaranteed, and contributions are gated to anomalous rows (see compute_gated_shap_contributions),
    # so a non-anomalous row is intentionally None. The outlier is populated in both the gated and the
    # small-sample fallback paths, which makes the assertion deterministic.
    rows_by_id = {row["transaction_id"]: row for row in result_df.collect()}
    row = rows_by_id[2]
    assert row["_dq_info"][0]["anomaly"]["confidence_std"] is not None

    contributions = row["_dq_info"][0]["anomaly"]["contributions"]
    assert contributions is not None

    # Keyed by the caller's own columns, not by engineered feature names: one column reports once
    # however many features were derived from it.
    unknown = sorted(set(contributions) - {"amount", "quantity", "discount"})
    assert not unknown, f"contribution keys {unknown} are not columns the caller passed"

    values = [v for v in contributions.values() if v is not None]
    assert values, "the flagged row's contributions map held only nulls"
    assert min(values) >= 0.0, f"contributions must be non-negative, got {min(values)}"
    assert abs(sum(values) - 100.0) < 0.5, f"contributions should be normalised to 100, summed to {sum(values)}"
