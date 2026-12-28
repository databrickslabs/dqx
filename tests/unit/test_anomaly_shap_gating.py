"""Unit tests for severity-gated SHAP contribution computation (no Spark required)."""

import numpy as np
import pandas as pd
import pytest
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline

from databricks.labs.dqx.anomaly.correlation_detector import MahalanobisDetector
from databricks.labs.dqx.anomaly.feature_naming import AttributionKeys
from databricks.labs.dqx.anomaly.explainability import (
    AttributionGate,
    compute_gated_shap_contributions,
    severity_from_scores,
)
from databricks.labs.dqx.errors import InvalidParameterError

QUANTILE_POINTS = [(10.0, 1.0), (50.0, 2.0), (90.0, 4.0)]


CROSSING_FALLBACK = [(0.0, 0.0), (95.0, 20.0), (99.0, 21.0), (100.0, 30.0)]
WIDE_CURVE = [(0.0, 0.0), (95.0, 1.0), (99.0, 10.0), (100.0, 12.0)]
NARROW_CURVE = [(0.0, 0.0), (95.0, 8.0), (99.0, 9.0), (100.0, 12.0)]
CROSSING_GROUPS = {"wide": WIDE_CURVE, "narrow": NARROW_CURVE}


def test_contributions_go_to_exactly_the_rows_their_own_curve_flags(fitted_model_and_features):
    """Score 9.45 is flagged for the narrow group only; the same score in the wide group is not attributed."""
    model, features = fitted_model_and_features
    gate = AttributionGate.from_calibrations(CROSSING_GROUPS, CROSSING_FALLBACK, known_keys=CROSSING_GROUPS)
    scores = np.array([0.0, 9.45, 0.2, 9.45])
    baseline_keys = np.array(["narrow", "wide", "wide", "narrow"], dtype=object)
    contributions = compute_gated_shap_contributions(
        [model],
        features,
        ["amount", "quantity"],
        scores,
        CROSSING_FALLBACK,
        99.5,
        gate=gate,
        baseline_keys=baseline_keys,
    )
    flagged = [
        bool(severity_from_scores(scores[i : i + 1], CROSSING_GROUPS[key])[0] >= 99.5)
        for i, key in enumerate(baseline_keys)
    ]
    assert flagged == [False, False, False, True]
    assert [shares is not None for shares in contributions.by_column] == flagged


def test_an_unseen_groups_rows_are_not_attributed(fitted_model_and_features):
    """Their contributions are always nulled downstream, so attributing them would be wasted work."""
    model, features = fitted_model_and_features
    gate = AttributionGate.from_calibrations(CROSSING_GROUPS, CROSSING_FALLBACK, known_keys=CROSSING_GROUPS)
    contributions = compute_gated_shap_contributions(
        [model],
        features,
        ["amount", "quantity"],
        np.full(4, 50.0),
        CROSSING_FALLBACK,
        95.0,
        gate=gate,
        baseline_keys=np.array(["narrow", "new", "new", "wide"], dtype=object),
    )
    assert [shares is not None for shares in contributions.by_column] == [True, False, False, True]


def test_a_grouped_gate_without_row_keys_is_rejected(fitted_model_and_features):
    model, features = fitted_model_and_features
    gate = AttributionGate.from_calibrations(CROSSING_GROUPS, CROSSING_FALLBACK, known_keys=CROSSING_GROUPS)
    with pytest.raises(InvalidParameterError):
        compute_gated_shap_contributions(
            [model], features, ["amount", "quantity"], np.full(4, 9.45), CROSSING_FALLBACK, 99.5, gate=gate
        )


def test_severity_from_scores_interpolates_between_points():
    severity = severity_from_scores(np.array([1.5, 3.0]), QUANTILE_POINTS)
    assert severity[0] == pytest.approx(30.0)
    assert severity[1] == pytest.approx(70.0)


def test_severity_from_scores_clamps_at_both_ends():
    severity = severity_from_scores(np.array([0.1, 99.0]), QUANTILE_POINTS)
    assert severity[0] == pytest.approx(10.0)
    assert severity[1] == pytest.approx(90.0)


@pytest.fixture(name="fitted_model_and_features")
def fitted_model_and_features_fixture():
    rng = np.random.default_rng(42)
    train = pd.DataFrame({"amount": rng.normal(100, 5, 200), "quantity": rng.normal(2, 0.5, 200)})
    model = IsolationForest(random_state=42).fit(train)
    features = pd.DataFrame({"amount": [100.0, 101.0, 99.0, 9999.0], "quantity": [2.0, 2.1, 1.9, 1.0]})
    return model, features


@pytest.mark.parametrize("threshold", [0.0, 85.0])
def test_gated_contributions_computed_only_for_anomalous_rows(fitted_model_and_features, threshold):
    model, features = fitted_model_and_features
    # Only the last row reaches severity 85; threshold zero admits every row.
    scores = np.array([1.0, 1.2, 1.1, 10.0])
    contributions = compute_gated_shap_contributions(
        [model], features, ["amount", "quantity"], scores, QUANTILE_POINTS, threshold=threshold
    ).by_column
    if threshold == 0.0:
        assert all(isinstance(contribution, dict) for contribution in contributions)
    else:
        assert contributions[:3] == [None, None, None]
    assert isinstance(contributions[3], dict)
    assert set(contributions[3]) == {"amount", "quantity"}
    total = sum(v for v in contributions[3].values() if v is not None)
    assert total == pytest.approx(100.0, abs=0.5)


def test_gated_contributions_fall_back_to_all_rows_without_quantile_points(fitted_model_and_features):
    model, features = fitted_model_and_features
    scores = np.array([1.0, 1.2, 1.1, 10.0])
    contributions = compute_gated_shap_contributions(
        [model], features, ["amount", "quantity"], scores, quantile_points=None, threshold=85.0
    ).by_column
    assert all(isinstance(c, dict) for c in contributions)


def test_gated_contributions_epsilon_includes_threshold_boundary(fitted_model_and_features):
    model, features = fitted_model_and_features
    # Severity of score 4.0 is exactly 90; with threshold 90 the boundary row must be included.
    scores = np.array([1.0, 1.0, 1.0, 4.0])
    contributions = compute_gated_shap_contributions(
        [model], features, ["amount", "quantity"], scores, QUANTILE_POINTS, threshold=90.0
    ).by_column
    assert contributions[:3] == [None, None, None]
    assert isinstance(contributions[3], dict)


# ---------------------------------------------------------------------------
# Dispatch: an estimator that supplies its own attribution instead of SHAP
# ---------------------------------------------------------------------------


@pytest.fixture(name="fitted_mahalanobis_and_features")
def fitted_mahalanobis_and_features_fixture():
    """The Mahalanobis detector wrapped exactly as DQX wraps it: a single-step pipeline."""
    rng = np.random.default_rng(42)
    train = pd.DataFrame({"amount": rng.normal(100, 5, 400), "quantity": rng.normal(2, 0.5, 400)})
    model = Pipeline([("model", MahalanobisDetector())]).fit(train)
    features = pd.DataFrame({"amount": [100.0, 101.0, 99.0, 9999.0], "quantity": [2.0, 2.1, 1.9, 1.0]})
    return model, features


def test_gating_behaves_identically_for_a_non_shap_estimator(fitted_mahalanobis_and_features):
    """The gate is estimator-agnostic: rows below the threshold get None either way.

    This is the assertion the AI-explanation feature depends on. ``_resolve_ai_explanation_flag``
    silently disables explanations when contributions are unavailable, so a null map here would turn
    off explanations for every model using this algorithm without raising anything.
    """
    model, features = fitted_mahalanobis_and_features
    scores = np.array([1.0, 1.2, 1.1, 10.0])

    contributions = compute_gated_shap_contributions(
        [model], features, ["amount", "quantity"], scores, QUANTILE_POINTS, threshold=85.0
    ).by_column

    assert contributions[:3] == [None, None, None]
    assert isinstance(contributions[3], dict)


def test_non_shap_contributions_are_map_compatible_with_the_shap_path(fitted_mahalanobis_and_features):
    """Same keys, same 0-100 scaling, same total. Everything downstream -- redaction, human labels,
    the LLM prompt, the ``_dq_info`` schema -- reads this map, so it has to be indistinguishable in
    shape from the SHAP path's."""
    model, features = fitted_mahalanobis_and_features
    scores = np.array([1.0, 1.2, 1.1, 10.0])

    contributions = compute_gated_shap_contributions(
        [model], features, ["amount", "quantity"], scores, QUANTILE_POINTS, threshold=85.0
    ).by_column
    anomalous = contributions[3]

    assert set(anomalous) == {"amount", "quantity"}
    assert sum(v for v in anomalous.values() if v is not None) == pytest.approx(100.0, abs=0.5)


def test_non_shap_contributions_are_never_negative(fitted_mahalanobis_and_features):
    """The reason the leave-one-out decomposition was chosen over the exactly-additive signed one:
    a negative term would be rendered by ``abs()`` downstream as a positive driver of the anomaly."""
    model, features = fitted_mahalanobis_and_features

    contributions = compute_gated_shap_contributions(
        [model], features, ["amount", "quantity"], np.array([9.0, 9.0, 9.0, 10.0]), QUANTILE_POINTS, threshold=10.0
    ).by_column

    for row in contributions:
        assert row is not None
        assert all(value >= 0.0 for value in row.values() if value is not None)


def test_the_deviating_feature_dominates_the_attribution(fitted_mahalanobis_and_features):
    """A useful explanation has to name the right feature: `amount` is the column pushed to 9999."""
    model, features = fitted_mahalanobis_and_features

    contributions = compute_gated_shap_contributions(
        [model], features, ["amount", "quantity"], np.array([1.0, 1.2, 1.1, 10.0]), QUANTILE_POINTS, threshold=85.0
    ).by_column

    assert contributions[3]["amount"] > contributions[3]["quantity"]


def test_rows_with_nulls_get_an_all_none_map(fitted_mahalanobis_and_features):
    """NaN handling is shared with the SHAP path, and must survive the new branch."""
    model, _ = fitted_mahalanobis_and_features
    features = pd.DataFrame({"amount": [9999.0, np.nan], "quantity": [1.0, 2.0]})

    contributions = compute_gated_shap_contributions(
        [model], features, ["amount", "quantity"], np.array([10.0, 10.0]), QUANTILE_POINTS, threshold=10.0
    ).by_column

    assert all(value is None for value in contributions[1].values())


GROUPED_FEATURES = ["amount", "amount_rel_baseline", "quantity", "quantity_rel_baseline"]
GROUPED_KEYS = AttributionKeys(
    blocks={"amount": [0, 1], "quantity": [2, 3]},
    labels=["amount", "amount vs its group baseline", "quantity", "quantity vs its group baseline"],
)


@pytest.fixture(name="grouped_model")
def grouped_model_fixture():
    rng = np.random.default_rng(42)
    train = pd.DataFrame(
        {
            "amount": rng.normal(100, 5, 400),
            "amount_rel_baseline": rng.normal(0, 0.5, 400),
            "quantity": rng.normal(2, 0.5, 400),
            "quantity_rel_baseline": rng.normal(0, 0.5, 400),
        }
    )
    return IsolationForest(random_state=42).fit(train)


# A score of 0.5 sits at severity ~5 on the global curve but past p100 on the group's own curve.
GLOBAL_CURVE = [(0.0, 0.0), (95.0, 10.0), (100.0, 20.0)]
GROUP_CURVE = [(0.0, 0.0), (95.0, 0.1), (100.0, 0.2)]
TIGHT_GATE = AttributionGate.from_calibrations({"tight": GROUP_CURVE}, GLOBAL_CURVE, known_keys=["tight"])
TIGHT_KEY = np.array(["tight"], dtype=object)


def _attribute(model, features: list[str], rows: list[list[float]]):
    matrix = pd.DataFrame(rows, columns=features)
    return compute_gated_shap_contributions(
        [model],
        matrix,
        features,
        np.full(len(rows), 0.5),
        GLOBAL_CURVE,
        95.0,
        keys=GROUPED_KEYS,
        gate=TIGHT_GATE,
        baseline_keys=np.full(len(rows), "tight", dtype=object),
    )


def test_a_row_the_pooled_model_cannot_explain_is_explained_by_its_group_comparison(grouped_model):
    """Ordinary for the pooled model, so SHAP finds nothing; but 0.3 and 0.1 from its group's baseline."""
    row = [100.0, 0.3, 2.0, 0.1]
    # Precondition: without derived group features, the same row has nothing to report.
    unnamed = _attribute(grouped_model, ["amount", "amount_x", "quantity", "quantity_x"], [row])
    assert unnamed.by_column == [{"amount": None, "quantity": None}]

    explained = _attribute(grouped_model, GROUPED_FEATURES, [row])
    assert explained.by_column == [{"amount": 75.0, "quantity": 25.0}]
    assert explained.by_basis == [
        {
            "amount": 0.0,
            "amount vs its group baseline": 100.0,
            "quantity": 0.0,
            "quantity vs its group baseline": 100.0,
        }
    ]


def test_a_row_with_no_group_deviation_either_stays_unexplained(grouped_model):
    """Neither the model nor the group comparison points at a column, so nothing is invented."""
    explained = _attribute(grouped_model, GROUPED_FEATURES, [[100.0, 0.0, 2.0, 0.0]])
    assert explained.by_column == [{"amount": None, "quantity": None}]
    assert explained.by_basis == [None]


def test_a_row_the_global_curve_flags_is_not_given_an_invented_group_explanation(grouped_model):
    """Only a row a group curve admitted while the global curve did not may be explained by the group
    comparison. Here the global curve admits the row itself (score 30 is past its p100), so an all-None
    pooled map must stand rather than be credited to a group comparison that did not fire."""
    matrix = pd.DataFrame([[100.0, 0.3, 2.0, 0.1]], columns=GROUPED_FEATURES)
    flagged_globally = compute_gated_shap_contributions(
        [grouped_model],
        matrix,
        GROUPED_FEATURES,
        np.array([30.0]),
        GLOBAL_CURVE,
        95.0,
        keys=GROUPED_KEYS,
        gate=TIGHT_GATE,
        baseline_keys=TIGHT_KEY,
    )
    assert flagged_globally.by_column == [{"amount": None, "quantity": None}]


def test_a_row_below_its_group_baseline_is_explained_as_much_as_one_above(grouped_model):
    """Deviation counts in either direction: -0.3 and -0.1 attribute exactly as +0.3 and +0.1 do."""
    explained = _attribute(grouped_model, GROUPED_FEATURES, [[100.0, -0.3, 2.0, -0.1]])
    assert explained.by_column == [{"amount": 75.0, "quantity": 25.0}]


def test_a_real_column_ending_in_the_suffix_is_not_taken_for_a_group_comparison(grouped_model):
    """Here *amount_rel_baseline* is a source column of its own, not a derived feature, so it is no evidence."""
    keys = AttributionKeys(
        blocks={"amount": [0], "amount_rel_baseline": [1], "quantity": [2, 3]},
        labels=["amount", "amount_rel_baseline", "quantity", "quantity vs its group baseline"],
    )
    matrix = pd.DataFrame([[100.0, 0.3, 2.0, 0.0]], columns=GROUPED_FEATURES)
    explained = compute_gated_shap_contributions(
        [grouped_model],
        matrix,
        GROUPED_FEATURES,
        np.array([0.5]),
        GLOBAL_CURVE,
        95.0,
        keys=keys,
        gate=TIGHT_GATE,
        baseline_keys=TIGHT_KEY,
    )
    assert explained.by_column == [{"amount": None, "amount_rel_baseline": None, "quantity": None}]


def test_a_row_the_pooled_model_explains_keeps_its_own_explanation(grouped_model):
    """The fallback fills only an empty map; a row with pooled evidence is never re-attributed."""
    row = [140.0, 0.3, 2.0, 0.1]  # amount far from the population: the pooled model has its own evidence
    without_group_features = _attribute(grouped_model, ["amount", "amount_x", "quantity", "quantity_x"], [row])
    with_group_features = _attribute(grouped_model, GROUPED_FEATURES, [row])
    assert any(share for share in without_group_features.by_column[0].values())
    assert with_group_features.by_column == without_group_features.by_column
