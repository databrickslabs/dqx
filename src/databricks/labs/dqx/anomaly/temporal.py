"""Fit an expected level over time, so a metric can be judged against its own history.

This is the third basis a metric can be compared against, beside the whole table and its own group. The
shape is deliberately the same as the group-relative feature in *transformers*: observed value minus
an expected value. Only the source of the expectation changes, from a per-group median to a function of
time, which is what lets it extrapolate to rows the training window never saw.

**Nothing here touches Spark.** These are pure functions over numpy arrays, called once per metric at
training time and evaluated per row at scoring time. Scoring runs inside a scalar pandas UDF that sees an
arbitrary chunk of rows with no ordering and no access to neighbours, so an expectation that is a *function
of time* is evaluable per row while anything needing the previous row is not. That is what keeps
"train on batch, score on streaming" working.

The time axis is **seconds relative to the start of the training window**. Callers subtract ``t_min``
before calling in, which keeps the numbers small and makes the period arithmetic below read in real units.

Three rules are measured rather than chosen, and each has a test that cites its number:

**A seasonal period needs enough complete cycles to be identifiable.** Fitting a daily cycle to 2.8 days of
history does not recover a daily shape; the Fourier terms absorb slow drift instead, and subtracting them
removes signal that was informative. Measured on the Server Machine Dataset, a period with 2.8 cycles in
the window cost Isolation Forest 15 points of event coverage (94.7% to 79.4%), 5.6 cycles cost nothing
(94.3%), and 66.7 cycles helped (96.1%). Note also that *variance explained is the wrong gate*: the
apparent seasonal strength rose from 0.00 to 0.39 as the cycle count fell, so a high figure on a short
window is overfitting rather than signal.

**The fit must be robust.** DQX trains on a sample that still contains anomalies, deliberately. Least
squares is not robust to them: with 5% of rows at six times their normal value, a ridge fit recovered a
slope of 0.0694 against a true 0.0500, a 39% overestimate, while Huber recovered 0.0502.

**Changepoints must be selected on held-out data, never on fit.** A piecewise-linear trend extrapolates the
*last* segment's slope, which with many changepoints is estimated from a short tail and is therefore noisy.
In-sample R-squared cannot see this at all: across 0 to 25 changepoints it stayed at 0.9913 to 0.9914 while
false flags one window past training ranged from 1.2% to 100%. So the count is chosen by measuring the fit
on a tail the fit never saw.
"""

import logging
import math
import warnings
from dataclasses import dataclass
from typing import Any

import numpy as np
from sklearn.linear_model import HuberRegressor
from sklearn.exceptions import ConvergenceWarning

from databricks.labs.dqx.utils import sanitize_for_logging

logger = logging.getLogger(__name__)

# Measured: harm at 2.8 cycles, no cost at 5.6. Six is the first safe integer.
MIN_SEASONAL_CYCLES = 6
# A period cannot be resolved from samples spaced comparably to it. Four samples per cycle is the
# coarsest that can carry a sine at all, and this guard is what stops a daily period being offered for
# daily data.
MIN_SAMPLES_PER_CYCLE = 4
# Two harmonics per period. Deliberately few: every extra term is another chance to fit noise, and the
# cycle-count finding above is a warning about exactly that.
SEASONAL_HARMONICS = 2
# Candidate periods in seconds. Hour, day and week are the cycles business and telemetry data actually
# carry; anything else is a domain fact DQX has no way to know.
CANDIDATE_PERIODS_SECONDS: tuple[float, ...] = (3600.0, 86400.0, 604800.0)
_PERIOD_NAMES = {3600.0: "hourly", 86400.0: "daily", 604800.0: "weekly"}

# Changepoint search. Placed only in the first 80% of history so the extrapolating segment has data
# behind it, which is the same reason Prophet defaults to a changepoint range rather than the full span.
CHANGEPOINT_RANGE = 0.8
CHANGEPOINT_CANDIDATES: tuple[int, ...] = (0, 1, 3, 6)
HOLDOUT_FRACTION = 0.2
# A changepoint candidate must cut the held-out residual scale of the best basis so far by at least this
# factor. "Strictly better" let noise pick changepoints on straight lines in most seeds, and every
# changepoint bends the extrapolation past the window.
CHANGEPOINT_MIN_IMPROVEMENT = 0.9
# Held-out buckets a candidate needs per changepoint before its score is trusted: on a 48-bucket history
# the holdout is ten buckets, too few to tell six changepoints from noise.
CHANGEPOINT_MIN_HOLDOUT_PER_CHANGEPOINT = 8

# Huber's transition point between squared and linear loss, in units of the residual scale it estimates.
HUBER_EPSILON = 1.35
HUBER_ALPHA = 1e-4
HUBER_MAX_ITER = 400
HUBER_RETRY_MAX_ITER = 1600

# Scales a median absolute deviation to a standard deviation for Gaussian data. Used for the robust
# residual scale that changepoint selection is judged on.
MAD_TO_SIGMA = 1.4826


@dataclass(frozen=True)
class TemporalBasis:
    """The design a metric's expected level is fitted against.

    Persisted with the model, because scoring has to rebuild exactly the same columns in exactly the same
    order. A basis plus a coefficient vector is the whole expectation.
    """

    trend: bool = True
    periods: tuple[float, ...] = ()
    harmonics: int = SEASONAL_HARMONICS
    changepoints: tuple[float, ...] = ()  # fractions of the span, in (0, 1)
    span: float = 1.0  # seconds covered by the training window, for scaling the trend term

    @property
    def n_terms(self) -> int:
        """Columns in the design matrix, intercept included."""
        return 1 + int(self.trend) + len(self.changepoints) + 2 * self.harmonics * len(self.periods)

    def describe(self) -> str:
        """Human-readable summary, for logs and the registry's queryable temporal_config column."""
        parts = ["trend"] if self.trend else []
        parts += [_PERIOD_NAMES.get(p, f"{p:g}s") for p in self.periods]
        if self.changepoints:
            parts.append(f"{len(self.changepoints)} changepoints")
        return "+".join(parts) if parts else "none"

    def to_dict(self) -> dict[str, Any]:
        return {
            "trend": self.trend,
            "periods": list(self.periods),
            "harmonics": self.harmonics,
            "changepoints": list(self.changepoints),
            "span": self.span,
        }

    @classmethod
    def from_dict(cls, data: dict[str, Any]) -> "TemporalBasis":
        return cls(
            trend=bool(data.get("trend", True)),
            periods=tuple(float(p) for p in data.get("periods", ())),
            harmonics=int(data.get("harmonics", SEASONAL_HARMONICS)),
            changepoints=tuple(float(c) for c in data.get("changepoints", ())),
            span=float(data.get("span", 1.0)),
        )


def candidate_periods(seconds: np.ndarray) -> tuple[tuple[float, ...], dict[float, str]]:
    """Which seasonal periods the training window can actually support.

    Returns the admitted periods and, for every rejected one, the reason. The reasons are surfaced to the
    caller rather than swallowed: a user who expected a daily cycle and did not get one needs to be told
    that their window held 2.8 days, not left to wonder.

    Args:
        seconds: Time axis in seconds, relative to the window start. Need not be sorted.

    Returns:
        ``(admitted, rejected)`` where *rejected* maps a period in seconds to a human-readable reason.
    """
    admitted: list[float] = []
    rejected: dict[float, str] = {}
    if seconds.size < 2:
        return (), {p: "fewer than two rows" for p in CANDIDATE_PERIODS_SECONDS}

    span = float(np.max(seconds) - np.min(seconds))
    # Median gap rather than mean: a single large hole in the data should not make the cadence look coarse.
    gaps = np.diff(np.sort(seconds))
    positive = gaps[gaps > 0]
    cadence = float(np.median(positive)) if positive.size else 0.0

    for period in CANDIDATE_PERIODS_SECONDS:
        cycles = span / period if period > 0 else 0.0
        if cycles < MIN_SEASONAL_CYCLES:
            rejected[period] = f"window covers {cycles:.1f} cycles, needs {MIN_SEASONAL_CYCLES}"
            continue
        if cadence > 0 and period / cadence < MIN_SAMPLES_PER_CYCLE:
            rejected[period] = (
                f"sampled every {cadence:.0f}s, which is {period / cadence:.1f} samples per cycle "
                f"and cannot resolve the shape"
            )
            continue
        admitted.append(period)
    return tuple(admitted), rejected


def design_matrix(seconds: np.ndarray, basis: TemporalBasis) -> np.ndarray:
    """Build the design columns for *seconds* under *basis*.

    Column order is fixed by the basis and must not change between training and scoring, which is why the
    basis is persisted rather than recomputed.
    """
    scaled = seconds / basis.span if basis.span > 0 else np.zeros_like(seconds, dtype=float)
    columns: list[np.ndarray] = [np.ones_like(scaled, dtype=float)]
    if basis.trend:
        columns.append(scaled)
    for changepoint in basis.changepoints:
        # max(0, seconds - cp): lets the slope change at the changepoint without fitting separate segments.
        columns.append(np.maximum(0.0, scaled - changepoint))
    for period in basis.periods:
        for k in range(1, basis.harmonics + 1):
            angle = 2.0 * math.pi * k * seconds / period
            columns.append(np.sin(angle))
            columns.append(np.cos(angle))
    return np.column_stack(columns)


def _fit_one(design: np.ndarray, values: np.ndarray) -> list[float] | None:
    """Huber-fit one metric, returning ``[intercept, *coefficients]`` or None if it could not be fitted.

    The intercept is folded into the returned vector and the design's own constant column is dropped for
    the fit, so that scoring can evaluate a plain dot product without needing to know which convention
    was used.
    """
    # A NaN or infinite observation is a missing one: dropped here with its design row, so it cannot make
    # the fit fail and take the metric's whole expectation with it.
    finite = np.isfinite(values)
    design, values = design[finite], values[finite]
    if values.size <= design.shape[1] + 1:
        return None
    if float(np.std(values)) == 0.0:
        # A constant metric has no expectation to learn beyond its own level.
        return [float(values[0])] + [0.0] * (design.shape[1] - 1)

    # The response is standardised before fitting and the coefficients mapped straight back. The design
    # columns are already scaled (seconds / span, harmonics in [-1, 1]) but the metric is in its own
    # units, and HuberRegressor solves for the coefficients and a scale parameter jointly, so a metric
    # measured in millions is badly conditioned: lbfgs hits max_iter, and the slope it reaches is wrong.
    #
    # Measured against a known slope across the shapes a user might pass, 20 seeds each:
    #
    #   a metric in billions (bytes)   raw is 99.89% out (sd 0.00%) against 0.13%, new wins 20/20
    #   a contaminated sample, 5% at 6x  raw 1.32% against 0.14%, new wins 20/20
    #   negatives, integer counts, rates near 1e-6, a large offset with tiny variation, zero-crossing,
    #   and small magnitudes are all a wash, to within a tenth of a point
    #   heavy-tailed (lognormal) noise is 0.31% against 0.28%, new winning 10 of 20 -- a coin flip. A
    #   single seed appeared to regress here, which is why the check was repeated.
    #
    # So this is a general conditioning fix rather than a fit to one dataset: it is a large win where
    # magnitude is large, a win on exactly the contaminated case the Huber loss is here for, and neutral
    # elsewhere. The error it removes goes straight into the residual this feature exists to produce.
    #
    # Exactly invertible for the unpenalised problem, because the model is linear, so persisted
    # coefficients stay in the metric's own units and scoring needs to know nothing about this. The one
    # real change is HUBER_ALPHA: an L2 penalty on coefficients was previously magnitude-dependent and is
    # now scale-free, which is the behaviour worth having but is a change rather than a strict no-op.
    centre, spread = _response_scale(values)
    try:
        model = HuberRegressor(epsilon=HUBER_EPSILON, alpha=HUBER_ALPHA, max_iter=HUBER_MAX_ITER)
        for iteration_limit in (HUBER_MAX_ITER, HUBER_RETRY_MAX_ITER):
            model.set_params(max_iter=iteration_limit, warm_start=iteration_limit != HUBER_MAX_ITER)
            if _fit_converged(model, design[:, 1:], (values - centre) / spread):
                break
        else:
            logger.warning("Temporal fit did not converge after a bounded retry; omitting this expectation")
            return None
    except (ValueError, FloatingPointError) as exc:
        logger.warning(f"Temporal fit failed ({type(exc).__name__}); omitting this expectation")
        return None
    return [
        float(model.intercept_) * spread + centre,
        *(float(c) * spread for c in model.coef_),
    ]


def _fit_converged(model: HuberRegressor, design: np.ndarray, values: np.ndarray) -> bool:
    """Fit once, preserving unrelated warnings even when fitting raises."""
    captured: list[warnings.WarningMessage] = []
    try:
        with warnings.catch_warnings(record=True) as captured:
            warnings.simplefilter("always", ConvergenceWarning)
            model.fit(design, values)
    finally:
        for warning in captured:
            if not issubclass(warning.category, ConvergenceWarning):
                warnings.warn(warning.message, warning.category, stacklevel=2)
    return not any(issubclass(warning.category, ConvergenceWarning) for warning in captured)


def _response_scale(values: np.ndarray) -> tuple[float, float]:
    """Robust centre and spread for the fitted response.

    Median and MAD rather than mean and standard deviation, for the same reason the fit is Huber at all:
    DQX trains on a sample that still contains anomalies, and a handful of extreme rows should not set
    the scale the whole fit is conditioned on. Falls back to the standard deviation when the MAD is zero
    (more than half the values identical), and to 1.0 when that is zero too, which leaves the fit exactly
    as it was rather than dividing by nothing.
    """
    centre = float(np.median(values))
    spread = float(np.median(np.abs(values - centre)) * MAD_TO_SIGMA)
    if spread <= 0.0:
        spread = float(np.std(values))
    return centre, (spread if spread > 0.0 else 1.0)


def _holdout_residual_scale(seconds: np.ndarray, values: np.ndarray, basis: TemporalBasis) -> float:
    """Robust residual scale on a tail the fit never saw.

    This is the statistic changepoint counts are chosen by. It has to be measured *after* the fit window
    because that is where over-flexible trends go wrong: an in-sample criterion is blind to it.

    Subtracting the residual median makes this a measure of *spread*, so it cannot see a constant forecast
    bias -- a basis whose predictions are uniformly off by the same amount scores as well as one that is
    right. The blind spot is **bounded rather than harmless**, and the bound is where the fit is.

    What it legitimately need not see: selection compares candidate bases that are all refitted on the same
    data, and a level error shared by a candidate and its reference cancels from the ratio they are judged
    on. Translating a metric and refitting moves the correlation-aware score by 1.7e-14 relative and leaves
    IsolationForest bit-identical, because the detector centres on the training mean and the forest draws
    split thresholds from each feature's observed range. So the *choice* is translation-invariant, and a
    refit already cancels the part selection could have acted on.

    What it cannot cover, and what an earlier version of this docstring wrongly claimed it could: a bias
    appearing only *after* the fit window, in the residuals a fixed model produces on future rows. The
    detector is centred on training residuals that never saw the shift, so nothing cancels. Measured on a
    fitted detector with +5 added to one held-out residual dimension, the residual MAD is unchanged at
    1.0026 -- this statistic is blind to it -- while the fraction of rows above the training p99 goes from
    **1.3% to 98.4%**. Drift detection and the staleness horizon are what surface that; this criterion is
    not one of them.

    Non-constant error, a wrong slope or the wrong shape, does inflate residual spread and is penalised. So
    do not "fix" this by scoring in-window bias, and equally do not read it as a claim that forecast bias is
    harmless.
    """
    order = np.argsort(seconds)
    t_sorted, v_sorted = seconds[order], values[order]
    cut = int(len(t_sorted) * (1.0 - HOLDOUT_FRACTION))
    if cut < basis.n_terms + 2 or cut >= len(t_sorted):
        return float("inf")
    coefficients = _fit_one(design_matrix(t_sorted[:cut], basis), v_sorted[:cut])
    if coefficients is None:
        return float("inf")
    residual = v_sorted[cut:] - design_matrix(t_sorted[cut:], basis) @ np.asarray(coefficients)
    # Median absolute deviation rather than a standard deviation: one bad row in the holdout should not
    # decide the changepoint count.
    return float(np.median(np.abs(residual - np.median(residual))) * MAD_TO_SIGMA)


def _standardise(values: np.ndarray) -> np.ndarray | None:
    """Centre and scale a metric robustly, or ``None`` if it has no spread to scale by.

    Used only to compare candidate bases with each other, never to fit a coefficient. Median and MAD
    rather than mean and standard deviation for the usual reason: a handful of anomalous buckets should
    not set the scale that every basis is then judged against.
    """
    if values.size == 0:
        return None
    centre = float(np.median(values))
    spread = float(np.median(np.abs(values - centre)) * MAD_TO_SIGMA)
    if not np.isfinite(spread) or spread <= 0:
        return None  # A constant metric ranks every basis equally, so it carries no signal here.
    return (values - centre) / spread


def select_basis(seconds: np.ndarray, metrics: dict[str, np.ndarray]) -> tuple[TemporalBasis, dict[float, str]]:
    """Choose the basis for a table: which periods, and how many changepoints.

    One basis is shared by every metric, which is what keeps one column order for the whole model, so the
    choice has to be a property of the table rather than of any one metric. It reads every metric to that
    end. An earlier version scored changepoints on whichever metric happened to be first in the schema
    and took its time axis for the period search too, which made every fitted residual depend on column
    order. Reproduced on the straight-and-bent pair that
    ``tests/unit/test_anomaly_temporal_fit.py::test_the_basis_does_not_depend_on_metric_order`` uses: the
    straight metric first chose **no** changepoints where the bent metric chose **three**.

    Candidates are compared on the **mean across metrics of the ratio** between a candidate's holdout
    residual scale and the same metric's scale under the simplest basis, each metric first standardised
    to a robust unit scale. Both halves are needed and neither is cosmetic:

    - the *ratio* stops a large-magnitude column outvoting the rest, which a raw sum of residual scales
      would let it do, because a residual scale carries the metric's own units
    - the *standardisation* is what makes the ratio genuinely magnitude-free. The underlying fit is
      penalised (``HUBER_ALPHA``), and that penalty is absolute, so the same shape expressed in millions
      is effectively fitted with less regularisation than one expressed in tens. Measured: rescaling one
      straight metric by 1e6 moved the selected count from three changepoints to six until each metric
      was standardised first. Only the basis *choice* is made on standardised values; ``fit_temporal``
      fits the raw metric, so no coefficient is affected.

    Args:
        seconds: Bucket centres, the full time axis. Periods and *span* are read from all of it rather
            than from one metric's usable subset.
        metrics: metric name -> values aligned to *seconds*, ``NaN`` where that metric had no
            observation in a bucket. Each metric is scored on its own non-NaN subset.

    Returns:
        The basis and the rejected periods with their reasons.
    """
    seconds = np.asarray(seconds, dtype=float)
    span = float(np.max(seconds) - np.min(seconds)) if seconds.size > 1 else 1.0
    periods, rejected = candidate_periods(seconds)
    base = TemporalBasis(trend=True, periods=periods, harmonics=SEASONAL_HARMONICS, span=max(span, 1.0))

    scored: dict[str, tuple[np.ndarray, np.ndarray]] = {}
    for name, raw in metrics.items():
        values = np.asarray(raw, dtype=float)
        mask = np.isfinite(values)
        standardised = _standardise(values[mask])
        if standardised is not None:
            scored[name] = (seconds[mask], standardised)

    # Each metric's own yardstick, under the simplest basis. A metric the simple basis already predicts
    # perfectly (scale 0) or cannot be scored on at all (inf) says nothing about whether flexibility
    # helps, so it is left out of the comparison rather than given an arbitrary ratio.
    references = {}
    for name, (metric_seconds, values) in scored.items():
        scale = _holdout_residual_scale(metric_seconds, values, base)
        if np.isfinite(scale) and scale > 0:
            references[name] = scale
    if not references:
        return base, rejected

    # A candidate must beat the best basis so far by CHANGEPOINT_MIN_IMPROVEMENT, so a tie or a marginal
    # gain leaves the simpler basis in place. Flexibility has to earn its keep: in-sample fit was identical
    # across 0 to 25 changepoints while extrapolation ranged 1.2% to 100%.
    holdout_buckets = min(
        len(metric_seconds) - int(len(metric_seconds) * (1 - HOLDOUT_FRACTION)) for metric_seconds, _ in scored.values()
    )
    best_basis, best_ratio = base, 1.0
    for count in CHANGEPOINT_CANDIDATES:
        if count == 0 or holdout_buckets < CHANGEPOINT_MIN_HOLDOUT_PER_CHANGEPOINT * count:
            continue
        changepoints = tuple(np.linspace(CHANGEPOINT_RANGE / (count + 1), CHANGEPOINT_RANGE, count))
        candidate = TemporalBasis(
            trend=True, periods=periods, harmonics=SEASONAL_HARMONICS, changepoints=changepoints, span=base.span
        )
        # A candidate that cannot be scored on any one metric scores ``inf`` overall and is refused for
        # all of them, which is the conservative reading of a single shared basis.
        ratios = [
            _holdout_residual_scale(*scored[name], candidate) / reference for name, reference in references.items()
        ]
        mean_ratio = float(np.mean(ratios))
        if mean_ratio < best_ratio * CHANGEPOINT_MIN_IMPROVEMENT:
            best_basis, best_ratio = candidate, mean_ratio

    return best_basis, rejected


def fit_temporal(seconds: np.ndarray, metrics: dict[str, np.ndarray], basis: TemporalBasis) -> dict[str, list[float]]:
    """Fit *basis* to every metric, returning ``metric -> [intercept, *coefficients]``.

    A metric that cannot be fitted is omitted rather than given zeros, so the caller can tell the
    difference between "expected level is flat" and "no expectation was learned".
    """
    design = design_matrix(np.asarray(seconds, dtype=float), basis)
    fitted: dict[str, list[float]] = {}
    for name, values in metrics.items():
        coefficients = _fit_one(design, np.asarray(values, dtype=float))
        if coefficients is None:
            logger.warning(
                f"No temporal expectation fitted for metric {sanitize_for_logging(name)!r}: it is compared "
                "without a time baseline"
            )
            continue
        fitted[name] = coefficients
    return fitted


def expected(seconds: np.ndarray, basis: TemporalBasis, coefficients: list[float]) -> np.ndarray:
    """The expected level at each timestamp.

    A function of time, so it extrapolates to any time, including rows past the training window. That is
    the property the whole approach rests on, and also why the caller must enforce a staleness horizon:
    extrapolation stays finite but its accuracy decays with distance.
    """
    design = design_matrix(np.asarray(seconds, dtype=float), basis)
    coefficient_array = np.asarray(coefficients, dtype=float)
    if coefficient_array.size != design.shape[1]:
        raise ValueError(
            f"temporal coefficients have length {coefficient_array.size} but the persisted basis needs "
            f"{design.shape[1]}; the model and its basis are out of step"
        )
    return design @ coefficient_array


def trend_strength(seconds: np.ndarray, metrics: dict[str, np.ndarray], basis: TemporalBasis) -> float:
    """Share of variance the basis removes, as the median across metrics.

    Used to advise rather than to decide: where this is near zero the data has no temporal structure to
    subtract, and the caller is told the parameter is unlikely to help. Median rather than mean, so one
    wildly trending column in a table of forty does not carry the recommendation for the rest.
    """
    design = design_matrix(np.asarray(seconds, dtype=float), basis)
    shares: list[float] = []
    for values in metrics.values():
        values = np.asarray(values, dtype=float)
        observed = np.isfinite(values) & np.all(np.isfinite(design), axis=1)
        values = values[observed]
        metric_design = design[observed]
        if values.size < 3:
            continue
        variance = float(np.var(values))
        if variance <= 0:
            continue
        coefficients = _fit_one(metric_design, values)
        if coefficients is None:
            continue
        residual = values - metric_design @ np.asarray(coefficients)
        shares.append(max(0.0, 1.0 - float(np.var(residual)) / variance))
    return float(np.median(shares)) if shares else 0.0
