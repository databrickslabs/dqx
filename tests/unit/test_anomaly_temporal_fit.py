"""The temporal baseline fit: what it does, and the measurements that chose how it does it.

Every design rule in :mod:`databricks.labs.dqx.anomaly.temporal` was picked from a measurement rather
than from taste, so each test here reproduces the measurement rather than merely asserting the rule. A
future reader who wants to change one of these defaults will find the number that argued against them.

No Spark and no workspace: the module is pure numpy, which is what makes it unit-testable at all.
"""

import logging

import numpy as np
import pytest
from sklearn.ensemble import IsolationForest
from sklearn.linear_model import Ridge

from databricks.labs.dqx.anomaly.temporal import (
    CANDIDATE_PERIODS_SECONDS,
    MAD_TO_SIGMA,
    MIN_SEASONAL_CYCLES,
    SEASONAL_HARMONICS,
    TemporalBasis,
    candidate_periods,
    design_matrix,
    expected,
    fit_temporal,
    select_basis,
    trend_strength,
)
from databricks.labs.dqx.anomaly.correlation_detector import MahalanobisDetector

HOUR = 3600.0
DAY = 86400.0
WEEK = 604800.0
TRUE_SLOPE_PER_SECOND = 0.05 / HOUR  # 0.05 per hourly step, the slope the contamination tests recover


def _hourly_axis(count: int) -> np.ndarray:
    return np.arange(count, dtype=float) * HOUR


def _linear_metric(seconds: np.ndarray, rng: np.random.Generator, noise: float = 3.0) -> np.ndarray:
    return 100.0 + TRUE_SLOPE_PER_SECOND * seconds + rng.normal(0, noise, seconds.size)


def _recovered_slope_per_hour(basis: TemporalBasis, coefficients: list[float]) -> float:
    """Convert the fitted trend coefficient back into units of "per hourly step".

    The design scales the trend column by the span, so the raw coefficient is per span rather than per
    second. Reading it back through :func:`expected` avoids duplicating that convention here.
    """
    probe = np.array([0.0, HOUR])
    values = expected(probe, basis, coefficients)
    return float(values[1] - values[0])


# ── the cycle guard ────────────────────────────────────────────────────────────────────────────────


def test_a_period_with_too_few_cycles_is_rejected():
    """Measured on the Server Machine Dataset: a daily period over 2.8 days of history cost Isolation
    Forest 15 points of event coverage, 94.7% down to 79.4%. Over 5.6 cycles it cost nothing."""
    # 2.8 days of hourly data. Enough resolution for a daily shape, nowhere near enough repetitions.
    seconds = _hourly_axis(int(2.8 * 24))

    admitted, rejected = candidate_periods(seconds)

    assert DAY not in admitted
    assert "2.8 cycles" in rejected[DAY]
    assert str(MIN_SEASONAL_CYCLES) in rejected[DAY]


def test_a_period_with_enough_cycles_is_admitted():
    """Six complete cycles is the threshold, and the first safe integer above the measured harm at 2.8."""
    seconds = _hourly_axis(MIN_SEASONAL_CYCLES * 24 + 24)

    admitted, rejected = candidate_periods(seconds)

    assert DAY in admitted
    assert DAY not in rejected


def test_a_period_the_cadence_cannot_resolve_is_rejected():
    """Daily samples cannot carry an hourly cycle however long the window is.

    The cycle guard alone would admit an hourly period here, because a long window trivially contains
    thousands of hours. Resolution is a separate question from repetition and needs its own guard.
    """
    seconds = np.arange(400, dtype=float) * DAY  # 400 days, sampled once a day

    admitted, rejected = candidate_periods(seconds)

    assert HOUR not in admitted
    assert "samples per cycle" in rejected[HOUR]
    assert WEEK in admitted  # 400 days is ~57 weeks, comfortably resolvable


def test_rejected_periods_are_reported_so_a_user_can_be_told():
    """Silence is the defect. A caller who expected a daily cycle must learn their window held 2.8 days."""
    admitted, rejected = candidate_periods(_hourly_axis(48))

    assert not admitted
    assert set(rejected) == set(CANDIDATE_PERIODS_SECONDS)
    assert all(reason for reason in rejected.values())


def test_a_single_row_admits_nothing_rather_than_dividing_by_zero():
    admitted, rejected = candidate_periods(np.array([0.0]))

    assert not admitted
    assert set(rejected) == set(CANDIDATE_PERIODS_SECONDS)


# ── robustness of the fit ──────────────────────────────────────────────────────────────────────────


def test_huber_recovers_the_slope_through_contaminated_training_data():
    """The measurement that rules out least squares.

    DQX fits a sample of the user's table with anomalies still in it, deliberately. With 5% of rows at six
    times normal, a ridge fit recovered a slope of 0.0694 against a true 0.0500, a 39% overestimate, while
    Huber recovered 0.0502. A biased slope tilts every residual downstream.
    """
    rng = np.random.default_rng(5)
    seconds = _hourly_axis(2000)
    values = _linear_metric(seconds, rng)
    contaminated = values.copy()
    contaminated[rng.choice(seconds.size, size=int(0.05 * seconds.size), replace=False)] *= 6.0

    basis = TemporalBasis(trend=True, span=float(seconds[-1]))
    coefficients = fit_temporal(seconds, {"m": contaminated}, basis)["m"]

    # Within 5% of the true slope despite one row in twenty being six times too large.
    assert _recovered_slope_per_hour(basis, coefficients) == pytest.approx(0.05, rel=0.05)


def test_least_squares_on_the_same_data_would_be_badly_biased():
    """Executable evidence for the previous test's choice, so the reasoning cannot be lost.

    Without this, a later contributor swapping Huber for the faster Ridge sees only a passing suite.
    """
    rng = np.random.default_rng(5)
    seconds = _hourly_axis(2000)
    values = _linear_metric(seconds, rng)
    values[rng.choice(seconds.size, size=int(0.05 * seconds.size), replace=False)] *= 6.0

    basis = TemporalBasis(trend=True, span=float(seconds[-1]))
    design = design_matrix(seconds, basis)
    ridge = Ridge(alpha=1e-3).fit(design[:, 1:], values)
    ridge_slope = _recovered_slope_per_hour(basis, [float(ridge.intercept_), *ridge.coef_])

    # Overestimates by more than a third, which is what the Huber test above avoids.
    assert ridge_slope > 0.05 * 1.25


def test_a_constant_metric_is_fitted_as_its_own_level():
    """No expectation to learn, and no division by a zero standard deviation either."""
    seconds = _hourly_axis(500)
    coefficients = fit_temporal(seconds, {"flat": np.full(seconds.size, 7.0)}, TemporalBasis(span=float(seconds[-1])))

    assert expected(seconds, TemporalBasis(span=float(seconds[-1])), coefficients["flat"]) == pytest.approx(7.0)


def test_a_metric_with_too_few_rows_is_omitted_rather_than_guessed():
    """Omitted, not zeroed, so the caller can distinguish "flat expectation" from "none learned"."""
    seconds = _hourly_axis(3)

    assert not fit_temporal(seconds, {"m": np.array([1.0, 2.0, 3.0])}, TemporalBasis(span=float(seconds[-1])))


# ── changepoints ───────────────────────────────────────────────────────────────────────────────────


def test_a_straight_series_earns_no_changepoints():
    """Flexibility has to be earned. In-sample fit is identical from 0 to 25 changepoints (R-squared
    0.9913 to 0.9914) while false flags one window out range 1.2% to 100%, so a tie must leave the
    simpler basis in place."""
    rng = np.random.default_rng(11)
    seconds = _hourly_axis(2000)

    basis, _ = select_basis(seconds, {"metric": _linear_metric(seconds, rng)})

    assert not basis.changepoints


def test_a_series_whose_slope_doubles_earns_changepoints():
    """The case changepoints exist for. A straight line through a bent trend leaves a residual that is
    not stationary, and everything downstream inherits it."""
    rng = np.random.default_rng(11)
    seconds = _hourly_axis(2000)
    knee = seconds[seconds.size // 2]
    values = 100.0 + TRUE_SLOPE_PER_SECOND * np.minimum(seconds, knee)
    values = values + 3.0 * TRUE_SLOPE_PER_SECOND * np.maximum(0.0, seconds - knee) + rng.normal(0, 3.0, seconds.size)

    basis, _ = select_basis(seconds, {"metric": values})

    assert basis.changepoints


def test_changepoints_are_never_placed_in_the_recent_tail():
    """The extrapolating segment needs data behind it.

    A changepoint near the end of history leaves the final slope estimated from a handful of rows, which
    is precisely the mechanism that took out-of-window false flags to 100%.
    """
    rng = np.random.default_rng(3)
    seconds = _hourly_axis(2000)
    knee = seconds[seconds.size // 2]
    values = 100.0 + TRUE_SLOPE_PER_SECOND * np.minimum(seconds, knee)
    values = values + 4.0 * TRUE_SLOPE_PER_SECOND * np.maximum(0.0, seconds - knee) + rng.normal(0, 2.0, seconds.size)

    basis, _ = select_basis(seconds, {"metric": values})

    assert all(changepoint <= 0.8 for changepoint in basis.changepoints)


# ── extrapolation, which is the property the design rests on ───────────────────────────────────────


def test_the_expectation_extrapolates_past_the_training_window():
    """A lookup table cannot serve a future timestamp; a function of seconds can.

    This is why the temporal baseline is a fitted function rather than a per-time-bucket median, and it
    is the difference between this approach and the time-bucket grouping that was measured and rejected.
    """
    rng = np.random.default_rng(1)
    seconds = _hourly_axis(1000)
    values = _linear_metric(seconds, rng, noise=0.5)
    basis = TemporalBasis(trend=True, span=float(seconds[-1]))
    coefficients = fit_temporal(seconds, {"m": values}, basis)["m"]

    # One full window beyond training, where no row was ever seen.
    future = seconds + float(seconds[-1])
    predicted = expected(future, basis, coefficients)

    assert np.all(np.isfinite(predicted))
    assert predicted[-1] == pytest.approx(100.0 + TRUE_SLOPE_PER_SECOND * future[-1], rel=0.02)


def test_coefficients_that_do_not_match_the_basis_raise():
    """A model and its basis drifting apart must fail loudly, not silently score a different feature."""
    basis = TemporalBasis(trend=True, periods=(DAY,), span=DAY * 10)

    with pytest.raises(ValueError, match="out of step"):
        expected(_hourly_axis(10), basis, [1.0, 2.0])


def test_the_design_column_count_matches_the_declared_basis():
    """Column order is a persisted contract between training and scoring."""
    basis = TemporalBasis(trend=True, periods=(DAY, WEEK), harmonics=2, changepoints=(0.3, 0.6), span=WEEK * 8)

    assert design_matrix(_hourly_axis(50), basis).shape[1] == basis.n_terms
    # intercept + trend + 2 changepoints + 2 periods x 2 harmonics x sin/cos
    assert basis.n_terms == 1 + 1 + 2 + 8


# ── the advisory statistic ─────────────────────────────────────────────────────────────────────────


def test_trend_strength_separates_a_trending_table_from_a_stationary_one():
    """The statistic behind the advisory, and the reason it is worth warning on.

    Measured, the Server Machine Dataset sits at a median 0.016 while synthetic trending data reaches
    0.999. That separation is what lets DQX tell a caller the parameter will not help them, instead of
    silently costing them 20 points of event coverage.
    """
    rng = np.random.default_rng(7)
    seconds = _hourly_axis(1500)
    basis = TemporalBasis(trend=True, span=float(seconds[-1]))

    trending = trend_strength(seconds, {"m": _linear_metric(seconds, rng, noise=1.0)}, basis)
    stationary = trend_strength(seconds, {"m": 100.0 + rng.normal(0, 3.0, seconds.size)}, basis)

    assert trending > 0.8
    assert stationary < 0.1


def test_trend_strength_ignores_constant_metrics_rather_than_scoring_them_zero():
    """A constant column has no variance to explain, so including it would drag the median down and
    advise against the parameter on a table that genuinely trends."""
    rng = np.random.default_rng(2)
    seconds = _hourly_axis(1000)
    basis = TemporalBasis(trend=True, span=float(seconds[-1]))
    metrics = {"trending": _linear_metric(seconds, rng, noise=1.0), "flat": np.full(seconds.size, 4.0)}

    assert trend_strength(seconds, metrics, basis) > 0.8


def test_trend_strength_keeps_each_metrics_values_aligned_with_its_timestamps():
    seconds = np.arange(1000, dtype=float)
    first = np.full(1000, np.nan)
    second = np.full(1000, np.nan)
    first_positions = np.array([0, 1, 2, 997, 998, 999])
    second_positions = np.array([0, 200, 400, 600, 800, 999])
    first[first_positions] = 10.0 + 2.0 * seconds[first_positions]
    second[second_positions] = 100.0 - 0.5 * seconds[second_positions]
    metrics = {"first": first, "second": second, "absent": np.full(1000, np.nan)}

    strength = trend_strength(seconds, metrics, TemporalBasis(trend=True, span=999.0))

    # Both observed series are exactly linear in their actual observation times.
    assert strength == pytest.approx(1.0, abs=1e-8)


def test_trend_strength_without_usable_observations_has_no_evidence():
    seconds = np.arange(8, dtype=float)
    metrics = {"absent": np.full(8, np.nan), "one_value": np.array([1.0] + [np.nan] * 7)}

    assert trend_strength(seconds, metrics, TemporalBasis(trend=True, span=7.0)) == 0.0


# ── persistence ────────────────────────────────────────────────────────────────────────────────────


def test_the_basis_round_trips_through_a_dict():
    """It is persisted in the model's feature metadata, so it has to survive JSON."""
    basis = TemporalBasis(trend=True, periods=(DAY, WEEK), harmonics=3, changepoints=(0.2, 0.5), span=12345.0)

    assert TemporalBasis.from_dict(basis.to_dict()) == basis


def test_an_empty_dict_deserializes_to_a_usable_default():
    """Models trained before the temporal fields existed carry an empty dict here."""
    basis = TemporalBasis.from_dict({})

    assert not basis.periods
    assert not basis.changepoints
    assert basis.trend is True


def test_the_basis_describes_itself_for_logs_and_the_registry():
    basis = TemporalBasis(trend=True, periods=(DAY,), changepoints=(0.4,), span=DAY * 20)

    described = basis.describe()

    assert "trend" in described
    assert "daily" in described
    assert "1 changepoints" in described


def test_select_basis_reports_what_it_skipped(caplog):
    """The reasons travel with the basis so the caller can warn; they are not logged and forgotten."""
    rng = np.random.default_rng(4)
    seconds = _hourly_axis(48)  # two days: nothing is admissible

    with caplog.at_level(logging.DEBUG):
        basis, rejected = select_basis(seconds, {"metric": _linear_metric(seconds, rng)})

    assert not basis.periods
    assert set(rejected) == set(CANDIDATE_PERIODS_SECONDS)


# ── the basis is a property of the table, not of whichever column came first ────────────────────────


def _bent_metric(seconds: np.ndarray, rng: np.random.Generator, bend: float = 3.0) -> np.ndarray:
    """A metric whose slope changes partway through: the shape changepoints exist for."""
    knee = seconds[seconds.size // 2]
    values = 100.0 + TRUE_SLOPE_PER_SECOND * np.minimum(seconds, knee)
    return values + bend * TRUE_SLOPE_PER_SECOND * np.maximum(0.0, seconds - knee) + rng.normal(0, 3.0, seconds.size)


def test_the_basis_does_not_depend_on_metric_order():
    """One basis is shared by every metric, so column order must not decide it.

    The defect this pins: the basis was scored on the *first* usable metric alone, and the period search
    read that metric's time axis too, so reordering a schema changed every fitted residual for every
    column. A straight metric first chose one changepoint count where a bent metric chose another.
    """
    rng = np.random.default_rng(11)
    seconds = _hourly_axis(2000)
    straight = _linear_metric(seconds, rng)
    bent = _bent_metric(seconds, np.random.default_rng(12))

    straight_first, _ = select_basis(seconds, {"straight": straight, "bent": bent})
    bent_first, _ = select_basis(seconds, {"bent": bent, "straight": straight})

    assert straight_first == bent_first


def test_a_metric_with_gaps_is_scored_on_the_buckets_it_has():
    """Each metric carries NaN where it had no observation, and is masked on its own gaps.

    A shared axis with per-metric masking is what lets one sparse column take part at all: before, a
    sparse metric either decided the basis alone or was ignored entirely, depending on its position.
    """
    rng = np.random.default_rng(5)
    seconds = _hourly_axis(2000)
    dense = _linear_metric(seconds, rng)
    sparse = _linear_metric(seconds, np.random.default_rng(6))
    sparse[::3] = np.nan  # a third of its buckets never saw a value

    basis, _ = select_basis(seconds, {"dense": dense, "sparse": sparse})

    assert not basis.changepoints  # both metrics are straight, so flexibility is still unearned


def test_a_metric_that_needs_flexibility_can_win_it_for_the_table():
    """The aggregate must still be able to select changepoints, or the invariance would be worthless."""
    seconds = _hourly_axis(2000)
    first = _bent_metric(seconds, np.random.default_rng(21), bend=4.0)
    second = _bent_metric(seconds, np.random.default_rng(22), bend=4.0)

    basis, _ = select_basis(seconds, {"a": first, "b": second})

    assert basis.changepoints


def test_a_metric_measured_in_large_units_does_not_outvote_the_others():
    """Why the aggregate is a ratio rather than a sum of residual scales.

    Residual scale carries the metric's own units, so a column measured in millions would dominate any
    raw sum and choose the basis for every other column. Here one straight metric is rescaled by 1e6:
    the selected basis must not move, because a per-metric ratio is unitless.
    """
    seconds = _hourly_axis(2000)
    bent = _bent_metric(seconds, np.random.default_rng(31), bend=4.0)
    straight = _linear_metric(seconds, np.random.default_rng(32))

    modest, _ = select_basis(seconds, {"bent": bent, "straight": straight})
    inflated, _ = select_basis(seconds, {"bent": bent, "straight": straight * 1e6})

    assert modest == inflated


# ── the response is standardised before fitting, and it matters at scale ─────────────────────────────


@pytest.mark.parametrize("magnitude", [1.0, 1e3, 1e5, 1e7])
def test_the_slope_is_recovered_whatever_units_the_metric_is_in(magnitude: float):
    """A metric measured in millions must not get a worse trend than one measured in tens.

    The design columns were already scaled, but the response was not, and HuberRegressor solves for the
    coefficients and a scale parameter jointly. Measured before the fix across 20 seeds: a metric in
    billions had its slope **99.89% wrong (sd 0.00%)** against 0.13% once the response is standardised,
    winning 20 of 20, and a contaminated sample went from 1.32% to 0.14%, also 20 of 20. Negatives,
    integer counts, rates near 1e-6 and zero-crossing metrics are a wash. The demo logged
    `ConvergenceWarning: lbfgs failed to converge ... max_iter=400` from the same cause.

    Parametrised across four orders of magnitude rather than asserted at one, because the failure is
    invisible at the magnitudes a test would naturally pick.
    """
    seconds = _hourly_axis(2000)
    span = float(seconds.max() - seconds.min())
    basis = TemporalBasis(trend=True, periods=(DAY, WEEK), harmonics=SEASONAL_HARMONICS, span=span)

    slope = TRUE_SLOPE_PER_SECOND * magnitude
    rng = np.random.default_rng(11)
    values = 100.0 * magnitude + slope * seconds + rng.normal(0, 2.0 * magnitude, seconds.size)

    fitted = fit_temporal(seconds, {"metric": values}, basis)

    # Column 1 is the trend, expressed against seconds / span.
    recovered = fitted["metric"][1] / span
    assert recovered == pytest.approx(
        slope, rel=0.05
    ), f"slope at magnitude {magnitude:g} recovered as {recovered:.4g} against a true {slope:.4g}"


def test_standardising_the_response_leaves_a_small_metric_unchanged():
    """The transform is exactly invertible, so it must not move a fit that was already fine.

    Same 2,000-point axis as the parametrised test above rather than a shorter one: at 600 points the
    noise alone moves the recovered slope by about 2%, which says nothing about the transform.
    """
    seconds = _hourly_axis(2000)
    span = float(seconds.max() - seconds.min())
    basis = TemporalBasis(trend=True, periods=(DAY,), harmonics=SEASONAL_HARMONICS, span=span)
    values = _linear_metric(seconds, np.random.default_rng(3))

    fitted = fit_temporal(seconds, {"metric": values}, basis)
    recovered = fitted["metric"][1] / span

    assert recovered == pytest.approx(TRUE_SLOPE_PER_SECOND, rel=0.02)


def test_a_metric_with_more_than_half_identical_values_still_fits():
    """The MAD is zero there, so the fallback to the standard deviation is what keeps it fittable."""
    seconds = _hourly_axis(400)
    span = float(seconds.max() - seconds.min())
    basis = TemporalBasis(trend=True, periods=(), harmonics=SEASONAL_HARMONICS, span=span)
    values = np.full(seconds.size, 50.0)
    values[:120] = 50.0 + TRUE_SLOPE_PER_SECOND * seconds[:120]  # a minority that moves

    fitted = fit_temporal(seconds, {"metric": values}, basis)

    assert "metric" in fitted
    assert all(np.isfinite(fitted["metric"]))


def test_translating_a_metric_and_refitting_leaves_the_scores_unchanged():
    """Translation invariance *of refitting* -- which is the property selection actually relies on.

    Named for what it measures, after an earlier version of this test was used to support a stronger claim
    it does not establish. It shifts the training data *and* the scored data and refits, so it shows that a
    level error shared by a candidate basis and its reference cancels from the ratio they are judged on.
    That is why ``_holdout_residual_scale`` may measure spread alone: the *choice* between bases is
    unaffected by a shared translation.

    It is **not** evidence that forecast bias is harmless. A bias present only in future residuals, with
    the detector already fitted, does reach the score -- see
    :func:`test_a_bias_appearing_only_after_the_fit_window_does_reach_the_score`.

    The cancellation is algebraic, so what survives is floating-point residue from centring a shifted
    column: 1.7e-14 relative at an offset of 5 and 1.9e-12 at 500, twelve orders of magnitude below the
    quantile spacing that decides a severity percentile. IsolationForest is bit-identical, because shifting
    a column shifts its candidate split thresholds with it. Asserted at a tolerance, since bit equality is
    false for the correlation-aware detector and asserting it would make this a statement about float
    arithmetic.
    """
    rng = np.random.default_rng(0)
    base = rng.normal(0.0, 1.0, (2000, 3))
    probe_base = rng.normal(0.0, 1.0, (50, 3))

    def scores_with_offset(offset: float) -> tuple[np.ndarray, np.ndarray]:
        shift = np.array([0.0, 0.0, offset])  # only the derived, time-relative column moves
        detector = MahalanobisDetector().fit(base + shift)
        forest = IsolationForest(n_estimators=50, random_state=0).fit(base + shift)
        probe = probe_base + shift
        return detector.score_samples(probe), forest.score_samples(probe)

    reference_maha, reference_forest = scores_with_offset(0.0)
    for offset in (5.0, 500.0):
        maha, forest = scores_with_offset(offset)
        np.testing.assert_allclose(maha, reference_maha, rtol=1e-10)
        assert np.array_equal(forest, reference_forest), f"IsolationForest scores moved at offset {offset}"


def test_the_basis_choice_is_unchanged_by_translating_the_metric():
    """The criterion-level statement, which is what the docstring is really about.

    The test above measures the *detector*; this one measures the selector. ``select_basis`` compares
    candidates all refitted on the same data, and standardisation centres by median, so adding a constant to
    a metric must not change which basis wins. Asserted through the public function rather than through
    ``_holdout_residual_scale``, so it survives a change of internal statistic.
    """
    seconds = np.arange(0.0, 60 * DAY, HOUR)
    values = 100.0 + 0.002 * seconds + np.sin(seconds * 2 * np.pi / DAY) * 5.0

    chosen, _ = select_basis(seconds, {"m": values})
    shifted, _ = select_basis(seconds, {"m": values + 5.0})

    assert chosen.to_dict() == shifted.to_dict()


def test_a_bias_appearing_only_after_the_fit_window_does_reach_the_score():
    """The counterexample, recorded so the limitation is executable rather than merely described.

    An earlier docstring here claimed a constant forecast bias "cannot matter" because centring cancels it.
    That holds only when the bias is present while the model is fitted. A bias that appears *after* the fit
    window meets a detector centred on training residuals that never saw it, so nothing cancels.

    Both halves are asserted, because together they are the finding: the selection criterion is blind to it
    (the residual spread is unchanged, so no basis choice would differ) *and* it dominates the score. That
    is why drift detection and the staleness horizon exist and why this criterion is not the mechanism for
    it -- not an argument for making the criterion bias-sensitive, which a refit already handles.
    """
    rng = np.random.default_rng(0)
    train_residuals = rng.normal(0.0, 1.0, (4000, 2))
    detector = MahalanobisDetector().fit(train_residuals)
    alert_threshold = np.percentile(-detector.score_samples(train_residuals), 99)

    holdout = rng.normal(0.0, 1.0, (2000, 2))
    shifted = holdout + np.array([0.0, 5.0])

    def robust_spread(residuals: np.ndarray) -> float:
        column = residuals[:, 1]
        return float(np.median(np.abs(column - np.median(column))) * MAD_TO_SIGMA)

    def alert_fraction(residuals: np.ndarray) -> float:
        return float((-detector.score_samples(residuals) >= alert_threshold).mean())

    # The criterion cannot see it: a median-centred spread is translation-invariant by construction.
    assert robust_spread(shifted) == pytest.approx(robust_spread(holdout), rel=1e-12)

    # The score can: measured 1.3% against 98.4% on this fixture.
    assert alert_fraction(holdout) < 0.05
    assert alert_fraction(shifted) > 0.90


@pytest.mark.parametrize("bad", [np.inf, -np.inf, np.nan])
def test_a_non_finite_observation_is_dropped_rather_than_losing_the_expectation(bad):
    """One infinite reading used to make the Huber fit raise, and the metric silently lost its time baseline."""
    rng = np.random.default_rng(5)
    seconds = _hourly_axis(500)
    values = _linear_metric(seconds, rng)
    values[123] = bad

    basis = TemporalBasis(trend=True, span=float(seconds[-1]))
    coefficients = fit_temporal(seconds, {"m": values}, basis)

    assert "m" in coefficients
    assert _recovered_slope_per_hour(basis, coefficients["m"]) == pytest.approx(0.05, rel=0.1)


def test_a_metric_without_an_expectation_is_reported_at_warning(caplog):
    seconds = np.arange(3, dtype=float) * 3600.0
    with caplog.at_level(logging.WARNING, logger="databricks.labs.dqx.anomaly.temporal"):
        fitted = fit_temporal(seconds, {"orders": np.array([1.0, 2.0, 3.0])}, TemporalBasis(span=float(seconds[-1])))
    assert not fitted
    assert "No temporal expectation fitted for metric 'orders'" in caplog.text


@pytest.mark.parametrize("seed", range(20))
def test_a_noisy_straight_line_never_earns_changepoints(seed):
    """Before the improvement margin, noise alone gave a straight 30-day hourly line changepoints in
    about 80% of seeds, and every changepoint bends the extrapolation past the window."""
    rng = np.random.default_rng(seed)
    seconds = np.arange(720, dtype=float) * 3600.0
    values = 0.05 * np.arange(720) + rng.normal(scale=1.0, size=720)
    basis, _ = select_basis(seconds, {"m": values})
    assert not basis.changepoints


@pytest.mark.parametrize("seed", range(20))
def test_a_short_history_cannot_afford_many_changepoints(seed):
    """Two days hourly leaves about ten held-out buckets: never enough to justify three or six changepoints."""
    rng = np.random.default_rng(seed)
    seconds = np.arange(48, dtype=float) * 3600.0
    values = 0.05 * np.arange(48) + rng.normal(scale=1.0, size=48)
    basis, _ = select_basis(seconds, {"m": values})
    assert len(basis.changepoints) <= 1
