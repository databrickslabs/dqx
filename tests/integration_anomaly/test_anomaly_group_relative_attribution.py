"""A row flagged against its own group's baseline is flagged, explained, and credits the group comparison.

Attribution is also gated on each row's own group curve, the one its published severity uses. If the gate
resolved a row's group differently from the published severity, a flagged row would lose its contributions.

These run the driver-only scorer: the distributed scorer computes contributions on the workers, which need the
DQX package installed, so its parity with the driver-only scorer for a grouped model is pinned by the
packaged e2e test (tests/e2e/notebooks/anomaly_distributed_scoring_notebook.py).
"""

import numpy as np

from databricks.labs.dqx.config import AnomalyParams, IsolationForestConfig
from databricks.labs.dqx.engine import DQEngine
from tests.integration_anomaly.conftest import create_anomaly_check_rule


def _train_region_model(spark, quick_model_factory, train: list[tuple[str | None, float]]) -> tuple[str, str]:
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
    return model, registry


def _anomaly_info(ws, spark, model: str, registry: str, rows: list[tuple], schema: str) -> dict:
    rule = create_anomaly_check_rule(
        model, registry, threshold=95.0, enable_contributions=True, enable_ai_explanation=False
    )
    scored = DQEngine(ws, spark).apply_checks(spark.createDataFrame(rows, schema), [rule]).collect()
    return {row[0]: row["_dq_info"][0]["anomaly"].asDict(recursive=True) for row in scored}


def test_a_row_unusual_only_for_its_group_is_attributed_to_that_comparison(ws, spark, quick_model_factory):
    # "tight" rows sit at 100 +/- 0.1, "wide" rows anywhere from 60 to 140. An amount of 103 is ordinary
    # for the table as a whole but thirty standard deviations from the tight group's baseline.
    rng = np.random.default_rng(3)
    train = [("tight", float(value)) for value in rng.normal(100.0, 0.1, 300)] + [
        ("wide", float(value)) for value in rng.normal(100.0, 20.0, 300)
    ]
    model, registry = _train_region_model(spark, quick_model_factory, train)

    info = _anomaly_info(
        ws, spark, model, registry, [(103.0, "tight"), (100.0, "tight")], "amount double, region string"
    )

    # Flagged and explained: never the all-null map, whether the pooled model or the group comparison
    # supplies the evidence (the unit tests pin the case where only the group comparison can).
    assert info[103.0]["is_anomaly"] is True
    assert info[103.0]["contributions"] == {"amount": 100.0}
    basis = info[103.0]["basis_contributions"]
    assert basis is not None and basis["amount vs its group baseline"] > 0
    assert info[100.0]["is_anomaly"] is False


GATE_SCORE_ROWS = [
    (1, "tight", 103.0),  # thirty deviations from its own group: flagged on its own curve
    (2, "wide", 103.0),  # the same amount is ordinary for the wide group
    (3, "tight", 100.0),
    (4, "small", 103.0),  # a known group too small for its own curve: the global curve applies
    (5, None, 103.0),  # a null group value is a group of its own, and a tight one
    (6, "brand_new", 103.0),  # never seen in training: reported, never scored or explained
    (7, "wide", 175.0),
    (8, "tight", 99.7),
]


def test_contributions_are_published_on_exactly_the_flagged_rows_of_known_groups(ws, spark, quick_model_factory):
    rng = np.random.default_rng(11)
    train = (
        [("tight", float(value)) for value in rng.normal(100.0, 0.1, 300)]
        + [("wide", float(value)) for value in rng.normal(100.0, 20.0, 300)]
        + [(None, float(value)) for value in rng.normal(100.0, 0.1, 120)]
        + [("small", float(value)) for value in rng.normal(100.0, 20.0, 12)]
    )
    model, registry = _train_region_model(spark, quick_model_factory, train)
    info = _anomaly_info(ws, spark, model, registry, GATE_SCORE_ROWS, "id int, region string, amount double")

    for row_id, anomaly in info.items():
        explained = anomaly["contributions"] is not None
        assert explained is (bool(anomaly["is_anomaly"]) and not anomaly["is_new_baseline"]), (row_id, anomaly)
    assert info[1]["is_anomaly"] is True
    assert info[1]["contributions"] == {"amount": 100.0}
    assert info[2]["is_anomaly"] is False
    assert info[3]["is_anomaly"] is False
    assert info[5]["is_anomaly"] is True
    assert info[5]["contributions"] == {"amount": 100.0}
    assert info[6]["is_new_baseline"] is True
