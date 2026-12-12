"""NaN and +/-inf in a numeric column are treated as missing values, never as a reason to drop the column."""

import numpy as np
import pyspark.sql.functions as F
import pytest

from databricks.labs.dqx.config import AnomalyParams
from databricks.labs.dqx.engine import DQEngine
from tests.integration_anomaly.conftest import create_anomaly_check_rule


def _training_frame(spark, bad_value: float):
    """400 rows of three independent normal metrics, with one *bad_value* written into x of row 7."""
    rng = np.random.default_rng(11)
    rows = [(i, *(float(value) for value in rng.normal(size=3))) for i in range(400)]
    df = spark.createDataFrame(rows, "id long, x double, y double, z double")
    return df.withColumn("x", F.when(F.col("id") == 7, F.lit(bad_value)).otherwise(F.col("x"))).drop("id")


@pytest.mark.parametrize("bad_value", [float("nan"), float("inf")])
@pytest.mark.parametrize("profile", ["correlation", "distribution"])
def test_a_non_finite_training_value_does_not_remove_its_column(
    ws, spark, anomaly_engine, anomaly_registry_prefix, make_random, bad_value, profile
):
    train_df = _training_frame(spark, bad_value)
    # The value must really be NaN / infinite, not a null: that is the case that used to drop the column.
    assert train_df.filter(F.isnan("x") | (F.abs("x") == float("inf"))).count() == 1

    suffix = make_random(6).lower()
    model = anomaly_engine.train(
        df=train_df,
        columns=["x", "y", "z"],
        model_name=f"{anomaly_registry_prefix}.non_finite_{suffix}",
        registry_table=f"{anomaly_registry_prefix}.non_finite_{suffix}_registry",
        profile=profile,
        params=AnomalyParams(sample_fraction=1.0, train_ratio=1.0),
    )

    # A row typical on every metric, a 50-sigma excursion on x only, and a row whose x is NaN.
    source = spark.createDataFrame([(0.0, 0.0, 0.0), (50.0, 0.0, 0.0)], "x double, y double, z double").union(
        spark.createDataFrame([(0.0, 0.0, 0.0)], "x double, y double, z double").withColumn("x", F.lit(float("nan")))
    )
    rule = create_anomaly_check_rule(
        model,
        f"{anomaly_registry_prefix}.non_finite_{suffix}_registry",
        enable_contributions=True,
        enable_ai_explanation=False,
    )
    rows = DQEngine(ws, spark).apply_checks(source, [rule]).collect()
    by_x = {("nan" if row.x != row.x else row.x): row["_dq_info"][0]["anomaly"] for row in rows}

    assert by_x[50.0]["is_anomaly"] is True
    assert max(by_x[50.0]["contributions"], key=by_x[50.0]["contributions"].get) == "x"
    assert by_x[0.0]["is_anomaly"] is False
    # A missing x is scored as missing: a finite score, not a NaN one.
    assert by_x["nan"]["score"] is not None and np.isfinite(by_x["nan"]["score"])
