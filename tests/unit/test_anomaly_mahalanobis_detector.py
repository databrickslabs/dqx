"""Unit tests for the correlation-aware detector and its attribution (no Spark, no workspace).

The attribution tests are the most valuable ones here. A distance decomposition that is merely
*additive* would pass a naive "sums to the total" check and still feed a false claim into an LLM
narrative, so the rejected alternative is asserted explicitly rather than described in a comment.
"""

import tempfile

import mlflow
import numpy as np
import pytest
from sklearn.base import clone
from sklearn.ensemble import IsolationForest
from sklearn.pipeline import Pipeline

from databricks.labs.dqx.anomaly.mlflow_registry import SKLEARN_SERIALIZATION_FORMAT
from databricks.labs.dqx.anomaly.correlation_detector import MahalanobisDetector

# The correlated 2x2 case used throughout: rho = 0.9, so the off-diagonal precision terms are large
# enough that the signed decomposition goes negative.
_CORRELATED = np.array([[1.0, 0.9], [0.9, 1.0]])


def _sample_from(covariance: np.ndarray, n_samples: int = 4000, seed: int = 0) -> np.ndarray:
    rng = np.random.default_rng(seed)
    return rng.multivariate_normal(np.zeros(len(covariance)), covariance, size=n_samples)


@pytest.fixture
def fitted() -> MahalanobisDetector:
    """Fitted on a well-conditioned correlated sample, so the empirical covariance path is used."""
    return MahalanobisDetector(ridge=0.0).fit(_sample_from(_CORRELATED))


# ---------------------------------------------------------------------------
# The sklearn outlier contract, which DQX depends on in full
# ---------------------------------------------------------------------------


def test_score_samples_is_higher_for_more_normal_rows(fitted: MahalanobisDetector):
    """The sign convention is load-bearing: DQX computes ``-model.score_samples(X)``, so this must
    match IsolationForest's orientation or every score downstream is inverted."""
    normal, extreme = np.array([[0.0, 0.0]]), np.array([[6.0, -6.0]])

    assert fitted.score_samples(normal)[0] > fitted.score_samples(extreme)[0]
    assert fitted.score_samples(normal)[0] <= 0.0  # negated distance, so never positive


def test_predict_returns_the_sklearn_outlier_labels(fitted: MahalanobisDetector):
    """``core.score_with_model`` maps -1 to a flag, so any other encoding silently mislabels rows."""
    labels = fitted.predict(np.array([[0.0, 0.0], [6.0, -6.0]]))

    assert set(np.unique(labels)).issubset({-1, 1})
    assert labels[0] == 1 and labels[1] == -1


def test_decision_function_is_negative_exactly_for_outliers(fitted: MahalanobisDetector):
    points = np.array([[0.0, 0.0], [6.0, -6.0]])

    decisions = fitted.decision_function(points)
    assert np.array_equal(np.where(decisions < 0, -1, 1), fitted.predict(points))


def test_get_params_round_trips_so_clone_and_pipeline_work(fitted: MahalanobisDetector):
    """Needed by sklearn ``Pipeline`` and by ``mlflow.sklearn``."""
    detector = MahalanobisDetector(contamination=0.07, ridge=1e-5)

    assert clone(detector).get_params() == {"contamination": 0.07, "ridge": 1e-5}


def test_works_as_the_model_step_of_a_single_step_pipeline():
    """DQX wraps the estimator as ``Pipeline([('model', ...)])`` and reaches it via
    ``named_steps['model']``; keeping the shape single-step is what makes this detector a drop-in."""
    pipeline = Pipeline([("model", MahalanobisDetector())]).fit(_sample_from(_CORRELATED))

    assert list(pipeline.named_steps) == ["model"]
    assert pipeline.score_samples(np.array([[0.0, 0.0]])).shape == (1,)


# ---------------------------------------------------------------------------
# Attribution
# ---------------------------------------------------------------------------


def test_contributions_are_never_negative(fitted: MahalanobisDetector):
    """The property the whole choice of formula rests on: every consumer downstream takes abs() and
    renders the result as a percentage driver, so a negative term would become a false claim."""
    rng = np.random.default_rng(7)
    points = rng.normal(size=(500, 2)) * 3.0

    assert (fitted.feature_contributions(points) >= 0.0).all()


def test_contribution_equals_the_drop_from_marginalising_that_feature_out():
    """Pins the leave-one-out identity ``aᵢ = d²(all) − d²(all but i)`` against a hand-built covariance.

    Computed directly from the 2x2 case rather than through the estimator's internals, so the test
    would still fail if the implementation and the intended identity drifted apart.
    """
    detector = MahalanobisDetector(ridge=0.0).fit(_sample_from(_CORRELATED, n_samples=20000, seed=3))
    delta = np.array([[1.0, 0.5]])
    standardised = (delta - detector.location_) / detector.scale_

    contributions = detector.feature_contributions(delta)[0]

    covariance = detector.cholesky_ @ detector.cholesky_.T
    full = float(standardised @ np.linalg.inv(covariance) @ standardised.T)
    for index in (0, 1):
        kept = [j for j in range(2) if j != index]
        sub = covariance[np.ix_(kept, kept)]
        without = float(standardised[:, kept] @ np.linalg.inv(sub) @ standardised[:, kept].T)
        assert contributions[index] == pytest.approx(full - without, rel=1e-6)


def test_the_signed_additive_decomposition_would_go_negative():
    """The rejected alternative, asserted so the rejection is executable rather than a comment.

    ``cᵢ = (x−μ)ᵢ·zᵢ`` sums exactly to ``d²`` and is therefore tempting. On correlated features one
    term is negative — the feature *reduced* the distance — and since every downstream consumer takes
    ``abs()`` and renormalises, it would be reported as a substantial positive driver of the anomaly.
    """
    precision = np.linalg.inv(_CORRELATED)
    delta = np.array([1.0, 0.5])
    signed = delta * (precision @ delta)

    assert signed.sum() == pytest.approx(delta @ precision @ delta)  # exactly additive...
    assert signed.min() < 0.0  # ...and still unusable
    # The leave-one-out form on the same input is strictly positive.
    leave_one_out = (precision @ delta) ** 2 / np.diag(precision)
    assert (leave_one_out > 0.0).all()


def test_the_deviating_feature_is_ranked_first(fitted: MahalanobisDetector):
    """A single feature pushed far from its correlated partner must dominate the attribution."""
    contributions = fitted.feature_contributions(np.array([[5.0, 0.0]]))[0]

    assert contributions.argmax() == 0


def test_constant_features_are_excluded_but_still_reported():
    """Null indicators for columns that had no nulls, and single-category one-hots, are constant.

    They must not be divided by a ~zero spread, and they must still appear in the output so the width
    keeps matching ``engineered_feature_names`` — the persisted scoring contract.
    """
    varying = _sample_from(_CORRELATED)
    train = np.hstack([varying, np.full((len(varying), 1), 3.0)])

    detector = MahalanobisDetector().fit(train)
    contributions = detector.feature_contributions(np.array([[1.0, 0.5, 3.0]]))

    assert contributions.shape == (1, 3)
    assert contributions[0, 2] == 0.0
    assert np.isfinite(detector.score_samples(np.array([[1.0, 0.5, 999.0]]))).all()


def test_all_constant_training_data_is_refused():
    with pytest.raises(ValueError, match="every feature is constant"):
        MahalanobisDetector().fit(np.ones((50, 3)))


def test_more_features_than_rows_is_refused_with_an_actionable_message():
    """Silent failure here would produce a model that scores everything as wildly anomalous."""
    rng = np.random.default_rng(0)

    with pytest.raises(ValueError, match="covariance is singular"):
        MahalanobisDetector().fit(rng.normal(size=(8, 20)))


def test_small_samples_fall_back_to_shrinkage(caplog):
    """A plain ridge floor measured better on SMD, but SMD is well conditioned. Shrinkage is what
    keeps a near-square sample usable, so the fallback must actually engage and say so."""
    rng = np.random.default_rng(1)

    with caplog.at_level("WARNING"):
        detector = MahalanobisDetector().fit(rng.normal(size=(40, 8)))

    assert "Ledoit-Wolf" in caplog.text
    assert np.isfinite(detector.score_samples(rng.normal(size=(5, 8)))).all()


# ── contamination reaches predict, and nothing DQX scores with ──────────────────────────────────────


def test_contamination_moves_the_predict_boundary_but_not_the_scores():
    """Pinned because the docstrings now promise exactly this, and a plausible "fix" would break it.

    ``contamination`` places ``offset_`` for both shipping detectors, and therefore only ``predict`` /
    ``decision_function``. Every DQX scoring path reads ``-score_samples`` and ranks it against the
    training score quantiles, so it cannot change which rows are flagged -- the check's ``threshold``
    does that. This is why the user-facing training parameter that used to set it was removed: its name
    promised a detection knob that the scoring path never consults.

    Asserting both halves matters. Dropping the parameter would break someone who loads the registered
    model and calls ``predict``; treating it as a detection knob is what the documentation used to imply.
    """
    rng = np.random.default_rng(7)
    data = np.vstack([rng.normal(0, 1, (200, 3)), rng.normal(6, 1, (10, 3))])

    timid = MahalanobisDetector(contamination=0.01).fit(data)
    liberal = MahalanobisDetector(contamination=0.20).fit(data)

    np.testing.assert_allclose(timid.score_samples(data), liberal.score_samples(data))
    assert timid.offset_ != liberal.offset_
    assert (liberal.predict(data) == -1).sum() > (timid.predict(data) == -1).sum()


def test_isolation_forest_scores_are_also_independent_of_contamination():
    """The default profile, for the same reason. sklearn documents it; DQX's docs now rely on it."""
    rng = np.random.default_rng(8)
    data = np.vstack([rng.normal(0, 1, (200, 3)), rng.normal(6, 1, (10, 3))])

    timid = IsolationForest(contamination=0.01, random_state=0, n_estimators=50).fit(data)
    liberal = IsolationForest(contamination=0.20, random_state=0, n_estimators=50).fit(data)

    np.testing.assert_allclose(timid.score_samples(data), liberal.score_samples(data))


# ── retaining every one-hot category, and what that means for a singular direction ───────────────────


def test_a_redundant_dummy_costs_nothing_and_an_unseen_category_scores_high():
    """Retaining every one-hot category induces an exactly collinear pair. Both halves are checked.

    A binary column encoded as both indicators satisfies ``d_a + d_b == 1`` on every trained row, so the
    covariance is singular along that direction. Two things follow, and only one of them is obvious:

    - for rows that *do* satisfy the constraint, the redundant dummy changes nothing: the score is
      identical to the same data encoded with one dummy. The mechanism is the **ridge floor**, which is
      added as a fraction of the average variance and is what leaves the singular covariance factorable
      by Cholesky at all; it is not a pseudo-inverse, and the detector never forms one. Both dummies vary,
      so neither is dropped by the constant-feature mask, which keys on per-feature spread rather than on
      directions in feature space.
    - a row that violates it -- an unseen category, encoded all-zeros -- sits off the surface every
      training row lay on, and scores enormously

    The second is deliberate rather than accidental, and it is not new: columns with three or more
    categories always retained all of them, so an unseen value has always scored this way *for this
    detector*. Truncating the binary case was the inconsistency, and it is what made an unexpected value
    in a binary column invisible instead.

    The scoping matters. Retaining the categories puts the distinction in the encoding, but acting on it
    needs a model that can test a constraint across columns, which IsolationForest cannot -- see
    :func:`test_isolation_forest_does_not_detect_an_unseen_category_from_the_same_encoding`.
    """
    rng = np.random.default_rng(3)
    metric = rng.normal(10.0, 1.0, 400)
    indicator = (rng.random(400) < 0.5).astype(float)

    both = MahalanobisDetector().fit(np.column_stack([metric, indicator, 1.0 - indicator]))
    one = MahalanobisDetector().fit(np.column_stack([metric, indicator]))

    on_surface = np.array([[40.0, 1.0, 0.0], [10.0, 1.0, 0.0]])
    scores_both = -both.score_samples(on_surface)
    scores_one = -one.score_samples(np.array([[40.0, 1.0], [10.0, 1.0]]))

    assert np.all(np.isfinite(scores_both))
    np.testing.assert_allclose(scores_both, scores_one, rtol=1e-6)
    assert scores_both[0] > scores_both[1]  # the extreme metric still ranks above the ordinary one

    unseen = -both.score_samples(np.array([[10.0, 0.0, 0.0]]))[0]
    known = -both.score_samples(np.array([[10.0, 1.0, 0.0]]))[0]
    assert np.isfinite(unseen)
    assert unseen > known


# ── the serialization format DQX's own estimator needs ───────────────────────────────────────────────


def test_the_detector_round_trips_through_mlflow_in_the_format_dqx_declares():
    """MLflow 3 refuses to save an sklearn model referencing types skops does not trust.

    ``IsolationForest`` is trusted; :class:`MahalanobisDetector` is DQX's own class, so raising the
    mlflow floor to 3.x broke ``profile="correlation"`` at registration with "The saved sklearn model
    references untrusted types", after every unit test still passed. Naming cloudpickle restores what
    MLflow 2 did by default.

    Round-tripping rather than only saving, because scoring loads the model back: a format that writes
    but does not read would move the failure from training to the first scored batch. Scores must be
    identical, not merely finite -- a persisted model that scores differently from the fitted one is
    the same defect wearing a different hat.
    """
    rng = np.random.default_rng(0)
    train = rng.normal(0, 1, (300, 4))
    probe = np.vstack([rng.normal(0, 1, (3, 4)), rng.normal(8, 1, (1, 4))])

    detector = MahalanobisDetector().fit(train)

    with tempfile.TemporaryDirectory() as directory:
        path = f"{directory}/model"
        mlflow.sklearn.save_model(sk_model=detector, path=path, serialization_format=SKLEARN_SERIALIZATION_FORMAT)
        reloaded = mlflow.sklearn.load_model(path)

    np.testing.assert_allclose(reloaded.score_samples(probe), detector.score_samples(probe), rtol=1e-12)
    # Attribution is the reason this detector exists in DQX rather than raw scipy, so it has to survive
    # the round trip too.
    np.testing.assert_allclose(reloaded.feature_contributions(probe), detector.feature_contributions(probe))


# ── source-block attribution: several views of one metric must not dilute each other ─────────────────


def test_a_single_feature_block_reduces_to_the_per_feature_formula():
    """The block form generalises the leave-one-out identity; it must not redefine it.

    Asserted rather than argued, because if these two disagreed then every model without derived features
    would silently change its explanations.
    """
    detector = MahalanobisDetector(ridge=0.0).fit(_sample_from(_CORRELATED, n_samples=20000, seed=3))
    probe = np.array([[1.0, 0.5], [3.0, -2.0]])

    per_feature = detector.feature_contributions(probe)
    singletons = detector.block_contributions(probe, [[0], [1]])

    np.testing.assert_allclose(singletons, per_feature, rtol=1e-12)


def test_an_affine_duplicate_of_a_metric_does_not_make_another_metric_the_cause():
    """The defect this exists for, as the review's own probe.

    Feature engineering gives one metric several views -- itself, its deviation from its group's baseline,
    its deviation from its expected level. A constant temporal expectation makes ``driver_rel_time`` an
    affine duplicate of *driver*. Explaining views one at a time then measures almost nothing for either
    copy, because dropping one leaves the other, and normalising those small numbers hands the blame to an
    innocent metric: measured, 99.8% *driver* became 99.9% *bystander* while the score did not move.

    Blocking by source must reproduce the undisturbed explanation.
    """
    rng = np.random.default_rng(0)
    driver, bystander = rng.normal(0, 1, 4000), rng.normal(0, 1, 4000)

    undisturbed = MahalanobisDetector().fit(np.column_stack([driver, bystander]))
    base = undisturbed.feature_contributions(np.array([[8.0, 0.5]]))[0]
    base_share = 100.0 * base / base.sum()

    expanded = MahalanobisDetector().fit(np.column_stack([driver, driver - 3.0, bystander]))
    probe = np.array([[8.0, 5.0, 0.5]])

    per_feature = expanded.feature_contributions(probe)[0]
    per_feature_share = 100.0 * per_feature / per_feature.sum()
    # The bug, pinned so its absence is not mistaken for the test being vacuous.
    assert per_feature_share[2] > 90.0, "expected the per-feature form to blame the bystander"

    blocked = expanded.block_contributions(probe, [[0, 1], [2]])[0]
    blocked_share = 100.0 * blocked / blocked.sum()

    assert blocked_share[0] > 90.0, f"the driver's block should dominate, got {blocked_share.round(1)}"
    np.testing.assert_allclose(blocked_share, base_share, atol=0.5)


def test_a_block_of_only_constant_features_scores_zero():
    """Constant-in-training features are excluded from the distance, so a block of nothing but those has
    no drop to report -- and must not raise on an empty solve."""
    varying = _sample_from(_CORRELATED)
    train = np.hstack([varying, np.full((len(varying), 1), 3.0)])
    detector = MahalanobisDetector().fit(train)

    drops = detector.block_contributions(np.array([[1.0, 0.5, 3.0]]), [[0, 1], [2]])

    assert drops[0, 1] == 0.0
    assert drops[0, 0] > 0.0


def test_block_drops_are_not_additive():
    """Overlapping information belongs to no single block, so blocks do not sum to the distance.

    Pinned because a reader who assumes additivity would 'fix' the normalisation into something wrong.
    """
    detector = MahalanobisDetector(ridge=0.0).fit(_sample_from(_CORRELATED, n_samples=20000, seed=5))
    probe = np.array([[1.0, 0.5]])

    total = float(detector.mahalanobis_squared(probe)[0])
    blocked_sum = float(detector.block_contributions(probe, [[0], [1]]).sum())

    assert not np.isclose(blocked_sum, total)


def test_one_hot_categories_of_one_column_form_a_single_block():
    """A categorical column becomes several indicators, and they are one source for explanation purposes.

    Without blocking, an unseen value's evidence is spread across every indicator of that column.
    """
    rng = np.random.default_rng(11)
    metric = rng.normal(0, 1, 600)
    indicator = (rng.random(600) < 0.5).astype(float)
    detector = MahalanobisDetector().fit(np.column_stack([metric, indicator, 1.0 - indicator]))

    drops = detector.block_contributions(np.array([[0.2, 0.0, 0.0]]), [[0], [1, 2]])

    # An unseen category violates the one-hot sum, which is a property of the pair, not of either column.
    assert drops[0, 1] > drops[0, 0]


def test_a_row_and_its_mirror_are_indistinguishable_in_score_and_attribution():
    """Why the prompt may not say a metric was high or low: the evidence does not contain it.

    Attribution is a squared quantity, so a row displaced one way and a row displaced equally the other
    way produce the identical score and the identical contribution map. Any narrative asserting a
    direction from that input is right by luck half the time -- which is what the LLM exemplars used to
    teach. Pinned here, at the source of the numbers, rather than only as a prompt assertion, because
    this is the fact that makes the prompt rule necessary.
    """
    train = _sample_from(_CORRELATED, n_samples=20000, seed=7)
    detector = MahalanobisDetector().fit(train)

    centre = train.mean(axis=0)
    displacement = np.array([4.0, 1.5])
    above = (centre + displacement).reshape(1, -1)
    below = (centre - displacement).reshape(1, -1)

    np.testing.assert_allclose(detector.mahalanobis_squared(above), detector.mahalanobis_squared(below), rtol=1e-10)
    np.testing.assert_allclose(detector.feature_contributions(above), detector.feature_contributions(below), rtol=1e-10)
    np.testing.assert_allclose(
        detector.block_contributions(above, [[0], [1]]),
        detector.block_contributions(below, [[0], [1]]),
        rtol=1e-10,
    )


def test_pruning_the_redundant_dummy_destroys_the_unseen_category_signal():
    """Why correlated features must not be pruned here: the redundancy *is* the constraint.

    An exactly collinear dummy pair looks like the textbook case for a correlation-threshold filter to
    drop one of. But the pair's sum-to-one is the only thing making an unseen category detectable, so
    dropping either one removes the signal entirely while leaving every score on ordinary rows intact --
    a change that no in-sample metric would notice.
    """
    rng = np.random.default_rng(3)
    metric = rng.normal(10.0, 1.0, 400)
    indicator = (rng.random(400) < 0.5).astype(float)
    train = np.column_stack([metric, indicator, 1.0 - indicator])

    unseen, known = np.array([[10.0, 0.0, 0.0]]), np.array([[10.0, 1.0, 0.0]])

    retained = MahalanobisDetector().fit(train)
    pruned = MahalanobisDetector().fit(train[:, :2])

    retained_ratio = -retained.score_samples(unseen)[0] / -retained.score_samples(known)[0]
    pruned_ratio = -pruned.score_samples(unseen[:, :2])[0] / -pruned.score_samples(known[:, :2])[0]

    assert retained_ratio > 1000.0, f"retained pair should separate sharply, got {retained_ratio:.1f}x"
    assert pruned_ratio < 2.0, f"pruning should collapse the separation, got {pruned_ratio:.1f}x"


def test_isolation_forest_does_not_detect_an_unseen_category_from_the_same_encoding():
    """The limitation this encoding does *not* fix, pinned so the comment cannot drift back.

    Retaining every category puts the distinction in the features, but acting on it needs a model that
    can test a constraint *across* columns. IsolationForest splits one feature at a time, so no tree can
    represent "these indicators sum to zero", and an all-zeros row sits inside every single indicator's
    observed range. It therefore scores as ordinary -- here, between the two known encodings rather than
    above both.

    Asserted as a known limitation rather than a bug: catching an unrecognised category needs a
    vocabulary check outside the learned ranking, which is tracked separately.
    """
    rng = np.random.default_rng(3)
    metric = rng.normal(10.0, 1.0, 400)
    indicator = (rng.random(400) < 0.5).astype(float)
    train = np.column_stack([metric, indicator, 1.0 - indicator])

    forest = IsolationForest(n_estimators=100, random_state=42).fit(train)
    unseen = -forest.score_samples(np.array([[10.0, 0.0, 0.0]]))[0]
    known = [
        -forest.score_samples(np.array([[10.0, 1.0, 0.0]]))[0],
        -forest.score_samples(np.array([[10.0, 0.0, 1.0]]))[0],
    ]

    assert unseen < max(known), "IsolationForest is not expected to rank an unseen category highest"

    # The contrast that makes the asymmetry the point rather than an incidental measurement.
    detector = MahalanobisDetector().fit(train)
    maha_unseen = -detector.score_samples(np.array([[10.0, 0.0, 0.0]]))[0]
    maha_known = -detector.score_samples(np.array([[10.0, 1.0, 0.0]]))[0]
    assert maha_unseen > 1000.0 * maha_known


def test_non_finite_training_values_are_refused_rather_than_dropping_the_column():
    """A NaN made the column's spread NaN, so it was silently treated as constant and never modelled.
    Feature engineering now imputes NaN and +/-inf before the detector; reaching it with one is a bug."""
    data = np.random.default_rng(0).normal(size=(200, 3))
    data[7, 1] = np.nan
    with pytest.raises(ValueError, match="NaN or infinite"):
        MahalanobisDetector().fit(data)


def test_a_small_scale_metric_is_modelled_not_treated_as_constant():
    """The constant test is relative to the column's own magnitude: a spread of 1e-13 on values of that
    order is a real metric, and an excursion on it must score as anomalous."""
    rng = np.random.default_rng(1)
    data = np.column_stack([rng.normal(size=500), rng.normal(scale=1e-13, size=500)])
    detector = MahalanobisDetector().fit(data)
    assert detector.active_.tolist() == [True, True]
    normal, excursion = np.array([[0.0, 0.0]]), np.array([[0.0, 50e-13]])
    assert detector.score_samples(excursion)[0] < detector.score_samples(normal)[0] - 100


def test_rounding_noise_on_a_constant_is_still_treated_as_constant():
    rng = np.random.default_rng(2)
    data = np.column_stack([rng.normal(size=500), 1e6 + rng.normal(scale=1e-10, size=500)])
    assert MahalanobisDetector().fit(data).active_.tolist() == [True, False]
