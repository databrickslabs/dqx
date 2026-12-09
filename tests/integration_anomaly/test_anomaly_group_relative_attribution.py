"""A row flagged against its own group's baseline is flagged, explained, and credits the group comparison."""

import numpy as np

from databricks.labs.dqx.config import AnomalyParams, IsolationForestConfig
from databricks.labs.dqx.engine import DQEngine
from tests.integration_anomaly.conftest import create_anomaly_check_rule


def test_a_row_unusual_only_for_its_group_is_attributed_to_that_comparison(ws, spark, quick_model_factory):
    # "tight" rows sit at 100 +/- 0.1, "wide" rows anywhere from 60 to 140. An amount of 103 is ordinary
    # for the table as a whole but thirty standard deviations from the tight group's baseline.
    rng = np.random.default_rng(3)
    train = [("tight", float(value)) for value in rng.normal(100.0, 0.1, 300)] + [
        ("wide", float(value)) for value in rng.normal(100.0, 20.0, 300)
    ]
    model, registry, _ = quick_model_factory(
        spark,
        columns=["amount"],
        baseline_by=["region"],
        train_data=train,
        train_schema="region string, amount double",
        params=AnomalyParams(
            sample_fraction=1.0, train_ratio=1.0, algorithm_config=IsolationForestConfig(random_seed=42)
        ),
    )

    source = spark.createDataFrame([("tight", 103.0), ("tight", 100.0)], "region string, amount double")
    rule = create_anomaly_check_rule(
        model, registry, threshold=95.0, enable_contributions=True, enable_ai_explanation=False
    )
    info = {
        row.amount: row["_dq_info"][0]["anomaly"] for row in DQEngine(ws, spark).apply_checks(source, [rule]).collect()
    }

    # Flagged and explained: never the all-null map, whether the pooled model or the group comparison
    # supplies the evidence (the unit tests pin the case where only the group comparison can).
    assert info[103.0]["is_anomaly"] is True
    assert info[103.0]["contributions"] == {"amount": 100.0}
    basis = info[103.0]["basis_contributions"]
    assert basis is not None and basis["amount vs its group baseline"] > 0
    assert info[100.0]["is_anomaly"] is False
