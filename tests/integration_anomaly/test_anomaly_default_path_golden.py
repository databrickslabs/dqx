"""Golden tests for the default path: no profile, no baseline_by, no baseline_over_time.

The isolation-forest inertness suite pins raw scores on numeric frames only, so a change to feature
engineering or calibration on the default path passed it unnoticed. These pin what a default model is built
from and how its output is derived, so any future change to them is a deliberate fixture update.
"""

import datetime
import math

import pytest

from databricks.labs.dqx.anomaly.feature_naming import source_column
from databricks.labs.dqx.anomaly.model_registry import AnomalyModelRegistry
from databricks.labs.dqx.anomaly.scoring_config import SEVERITY_QUANTILE_KEYS
from databricks.labs.dqx.anomaly.transformers import SparkFeatureMetadata
from databricks.labs.dqx.config import AnomalyParams, IsolationForestConfig
from databricks.labs.dqx.engine import DQEngine
from tests.integration_anomaly.conftest import create_anomaly_check_rule

START = datetime.datetime(2025, 1, 6)
SCHEMA = "amount double, channel string, country string, is_member boolean, order_ts timestamp"


def _training_rows() -> list[tuple]:
    """240 rows: a numeric with one null, a two-valued and a three-valued category, a flag and a timestamp."""
    rows = []
    for i in range(240):
        amount = None if i == 17 else 100.0 + (i % 11)
        rows.append(
            (
                amount,
                ("web", "store")[i % 2],
                ("DE", "FR", "IT")[i % 3],
                i % 4 == 0,
                START + datetime.timedelta(hours=i),
            )
        )
    return rows


@pytest.fixture(name="default_model")
def default_model_fixture(spark, quick_model_factory):
    model, registry, _ = quick_model_factory(
        spark,
        columns=["amount", "channel", "country", "is_member", "order_ts"],
        train_data=_training_rows(),
        train_schema=SCHEMA,
        params=AnomalyParams(
            sample_fraction=1.0,
            train_ratio=1.0,
            algorithm_config=IsolationForestConfig(num_trees=50, random_seed=42),
        ),
    )
    record = AnomalyModelRegistry(spark).get_active_model(registry, model)
    assert record is not None and record.features.feature_metadata is not None
    return model, registry, record, SparkFeatureMetadata.from_json(record.features.feature_metadata)


@pytest.mark.anomaly_core
def test_the_default_engineered_feature_list(default_model):
    _, _, _, metadata = default_model
    named = [
        (source_column(name, metadata), name)
        for name in metadata.engineered_feature_names
        if source_column(name, metadata) not in metadata.onehot_categories
    ]
    one_hot = {source: sorted(aliases) for source, aliases in metadata.onehot_categories.items()}

    # A two-valued category keeps both indicators, and every category is kept, sorted.
    assert one_hot == {"channel": ["store", "web"], "country": ["DE", "FR", "IT"]}
    assert named == GOLDEN_NAMED_FEATURES


@pytest.mark.anomaly_core
def test_the_default_calibration_knots(default_model):
    _, _, record, _ = default_model
    quantiles = record.training.score_quantiles
    knots = [quantiles[key] for _, key in SEVERITY_QUANTILE_KEYS]
    assert all(math.isfinite(value) for value in knots)
    assert knots == sorted(knots), "knots must not decrease from p00 to p100"


@pytest.mark.parametrize("threshold", [90.0, 95.0, 99.0])
@pytest.mark.anomaly_core
def test_default_flags_and_displayed_severity_follow_the_threshold(ws, spark, default_model, threshold):
    model, registry, _, _ = default_model
    source = spark.createDataFrame(
        [
            (105.0, "web", "DE", False, START + datetime.timedelta(hours=5)),
            # A missing amount: its null indicator was set on one training row in 240, so the row is isolated
            # almost at once and must be flagged at every threshold.
            (None, "store", "IT", True, START + datetime.timedelta(hours=7)),
        ],
        SCHEMA,
    )
    rule = create_anomaly_check_rule(model, registry, threshold=threshold)
    infos = {
        row.amount: row["_dq_info"][0]["anomaly"] for row in DQEngine(ws, spark).apply_checks(source, [rule]).collect()
    }
    for info in infos.values():
        severity = info["severity_percentile"]
        # A row is flagged exactly when its displayed severity reaches the threshold, and the displayed
        # value carries the threshold's single decimal, so it never reads above its verdict.
        assert info["is_anomaly"] is (severity >= threshold)
        assert abs(severity * 10 - round(severity * 10)) < 1e-6
    assert infos[None]["is_anomaly"] is True


# The default path's engineered features other than one-hot indicators, in model order, as (source, name).
# Captured from the current default path; update deliberately if feature engineering changes.
GOLDEN_NAMED_FEATURES: list[tuple[str | None, str]] = [
    ("order_ts", "order_ts_hour_sin"),
    ("order_ts", "order_ts_hour_cos"),
    ("order_ts", "order_ts_dow_sin"),
    ("order_ts", "order_ts_dow_cos"),
    ("order_ts", "order_ts_month_sin"),
    ("order_ts", "order_ts_month_cos"),
    ("order_ts", "order_ts_is_weekend"),
    ("is_member", "is_member_bool"),
    # A NaN or a null in amount gets an indicator, placed before the value itself.
    ("amount", "amount_is_null"),
    ("amount", "amount"),
]
