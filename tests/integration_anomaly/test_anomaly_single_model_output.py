"""Output contracts of a single-model score that do not depend on an ensemble."""

import pytest

from databricks.labs.dqx.config import AnomalyParams, IsolationForestConfig
from databricks.labs.dqx.engine import DQEngine
from tests.integration_anomaly.conftest import create_anomaly_check_rule


@pytest.mark.parametrize("profile", [pytest.param("distribution", marks=pytest.mark.anomaly_core), "correlation"])
def test_a_single_model_reports_no_confidence_spread(ws, spark, quick_model_factory, profile):
    """With no ensemble there are no members to disagree: the spread is null, not a reassuring 0.0."""
    model, registry, _ = quick_model_factory(
        spark,
        columns=["amount", "quantity"],
        train_data=[(100.0 + (i % 7), 2.0 + (i % 3)) for i in range(200)],
        profile=profile,
        params=AnomalyParams(
            sample_fraction=1.0,
            train_ratio=1.0,
            ensemble_size=None,
            algorithm_config=IsolationForestConfig(random_seed=42),
        ),
    )
    source = spark.createDataFrame([(101.0, 2.0), (900.0, 9.0)], "amount double, quantity double")
    rule = create_anomaly_check_rule(model, registry, enable_confidence_std=True)

    for row in DQEngine(ws, spark).apply_checks(source, [rule]).collect():
        assert row["_dq_info"][0]["anomaly"]["confidence_std"] is None


@pytest.mark.parametrize("driver_only", [True, False])
def test_scoring_an_empty_frame_returns_an_empty_frame(ws, spark, quick_model_factory, driver_only):
    """An empty batch, or a row_filter matching nothing, must not fail the run."""
    model, registry, _ = quick_model_factory(
        spark,
        columns=["amount", "quantity"],
        train_data=[(100.0 + (i % 7), 2.0 + (i % 3)) for i in range(200)],
        params=AnomalyParams(sample_fraction=1.0, train_ratio=1.0),
    )
    empty = spark.createDataFrame([], "amount double, quantity double")
    rule = create_anomaly_check_rule(model, registry, driver_only=driver_only, enable_contributions=True)

    assert DQEngine(ws, spark).apply_checks(empty, [rule]).count() == 0
