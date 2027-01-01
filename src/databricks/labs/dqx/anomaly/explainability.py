"""Feature attribution for row anomaly detection: which columns made a row look unusual.

Two detectors supply attribution by different means -- TreeSHAP for a tree model, an exact decomposition
for the correlation-aware one -- and one invariant lets everything downstream treat them alike:
**attribution is oriented so that a larger value means more responsible for the anomaly.** TreeSHAP does
not arrive that way, because it explains a path length that *shrinks* as a row becomes more isolated, so
*_oriented_towards_anomaly* flips it.

Attribution stays signed for as long as it is being combined. Averaging across ensemble members and
summing a source column's engineered views both depend on SHAP's exact additivity, and a value arguing
the row is normal has to be able to cancel one arguing it is not. *format_shap_contributions* is
the single place the sign is dropped, producing the public map: non-negative shares of the
anomaly-driving evidence, totalling 100, keyed by the columns the caller passed.

Requires the 'anomaly' extras: pip install databricks-labs-dqx[anomaly]
"""

import logging
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any

import numpy as np
import pandas as pd
import pyspark.sql.functions as F
from pyspark.sql import DataFrame
from pyspark.sql.types import StringType

from databricks.labs.dqx.anomaly.feature_naming import AttributionKeys, basis_label_mapping
from databricks.labs.dqx.anomaly.transformers import BASELINE_RELATIVE_SUFFIX
from databricks.labs.dqx.anomaly.scoring_config import (
    TAIL_ANCHOR_PERCENTILE,
    TAIL_RATE_PERCENTILE,
    ScoringOutputColumns,
    group_severity_knots,
)
from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.reporting_columns import DefaultColumnNames

try:
    import shap as _shap  # type: ignore

    SHAP = _shap
    SHAP_AVAILABLE = True
except ImportError:
    SHAP = None
    SHAP_AVAILABLE = False

logger = logging.getLogger(__name__)


def _oriented_towards_anomaly(shap_values: np.ndarray) -> np.ndarray:
    """Flip TreeSHAP's sign so that larger means *more* responsible for the anomaly.

    TreeSHAP on an isolation forest explains the ensemble's **average path length**, not a score: its
    base value is a path length (around 12 on a few thousand rows), and a row is anomalous when it is
    isolated in *few* splits. So a negative SHAP value shortens the path and drives the anomaly, while a
    positive one lengthens it and argues the row is ordinary. Negating puts this branch on the same
    footing as the correlation-aware detector's own attribution, whose values are already non-negative
    with larger meaning more responsible -- one orientation for both, which is what lets everything
    downstream average and group attributions without asking where they came from.

    The sign is easy to get backwards, and backwards is not a subtle error. Measured on 200 rows each
    carrying exactly one deliberately anomalous feature, the feature with the largest value was the true
    culprit 199 times out of 200 under this orientation, 199 out of 200 using the magnitude alone, and
    **0 out of 200** using the un-negated positive part -- which reliably names the most *ordinary*
    feature instead. Magnitude alone was the previous behaviour and was very nearly right, because on
    rows anomalous enough to be shown at all the evidence is overwhelmingly anomaly-driving: 97.8% of it
    at a severity of 95, 99.5% at 99. It was still wrong in kind, adding evidence of normality to
    evidence of anomaly and reporting the sum as one number.

    **Deliberately does not clip.** Negative values -- features arguing the row is normal -- have to
    survive until after any averaging across ensemble members or summing across a source column's
    engineered views, because those operations rely on SHAP's exact additivity and the negatives are
    what makes them cancel correctly. Clipping first would overstate: two views at +3 and -1 net to 2,
    but clipping first sums to 3, and two ensemble members at +4 and -2 average to 1 rather than 2.
    *format_shap_contributions* is the one place the clip happens, once, at the very end.

    Args:
        shap_values: Raw TreeSHAP values, shape ``(n_rows, n_features)``.

    Returns:
        Signed array of the same shape, oriented so larger means more responsible for the anomaly.
    """
    return -shap_values


def format_shap_contributions(
    attribution: np.ndarray,
    valid_indices: np.ndarray,
    num_rows: int,
    keys: list[str],
) -> list[dict[str, float | None]]:
    """Normalise an attribution matrix into per-row percentage maps.

    Takes attribution oriented so that larger means more responsible for the anomaly -- TreeSHAP via
    *_oriented_towards_anomaly*, or the correlation-aware detector's own decomposition, which is
    already oriented that way and already non-negative.

    **This is the one place the clip happens, and it has to be here rather than earlier.** Negative
    values are features arguing the row is *normal*, and a normalising feature is not a driver, so they
    earn no share. But they must survive averaging across ensemble members and summing across a source
    column's engineered views first, because both rely on SHAP's exact additivity and the negatives are
    what makes them cancel: two views at +3 and -1 net to 2, while clipping first sums to 3. Clipping
    last keeps every intermediate step an honest decomposition and still yields a non-negative public
    map. The correlation-aware branch is unaffected, since its values are non-negative to begin with.

    A row whose attribution is entirely non-positive gets the all-``None`` map. It used to be given
    ``1 / n`` for every key, which reads as "every feature contributed equally" when what is true is that
    nothing is known -- invented rather than measured, and the more misleading of the two because the
    numbers look ordinary. The all-``None`` shape is already what a row with a null feature produces, so
    every consumer already handles it: *_pattern_spark_expr* and *_format_contributions_sql* both drop
    null entries and fall back to ``'unknown'``. Rare in practice -- no such row among 200 measured at a
    severity of 95 -- but "could not judge" has to stay distinguishable from "judged".

    Args:
        attribution: Per-key attribution, shape ``(n_valid_rows, len(keys))``, oriented so larger means
            more responsible. May contain negatives; they are dropped here.
        valid_indices: Boolean mask over the original rows, marking which reached the attribution.
        num_rows: Row count of the caller's frame, so the returned list aligns with it.
        keys: Names for the columns of *attribution* -- source columns, or engineered feature names.

    Returns:
        One map per row: percentages summing to 100 where there was anomaly-driving evidence, all-``None``
        otherwise.
    """
    num_keys = len(keys)
    contributions: list[dict[str, float | None]] = [{key: None for key in keys} for _ in range(num_rows)]

    if attribution.size == 0 or num_keys == 0:
        return contributions

    # The funnel where column j acquires the name keys[j]. A mismatch here is invisible downstream: the
    # normalisation runs over every column while only the first len(keys) are emitted, so the map looks
    # ordinary and describes the wrong features. Guarded again here rather than trusting
    # compute_row_attributions, because this function is reachable with a hand-built matrix.
    if attribution.ndim != 2 or attribution.shape[1] != num_keys:
        raise InvalidParameterError(
            f"Attribution of shape {attribution.shape} cannot be reported under {num_keys} keys: the "
            "emitted map would name only the leading columns while normalising across all of them."
        )

    magnitudes = np.maximum(attribution, 0.0)
    totals = magnitudes.sum(axis=1, keepdims=True)
    normalized = np.divide(magnitudes, totals, out=np.zeros_like(magnitudes), where=totals > 0)
    has_attribution = totals.squeeze(axis=1) > 0

    valid_row_idx = 0
    for i in range(num_rows):
        if valid_indices[i]:
            if has_attribution[valid_row_idx]:
                contributions[i] = {
                    keys[j]: round(float(normalized[valid_row_idx, j] * 100.0), 1) for j in range(num_keys)
                }
            valid_row_idx += 1

    return contributions


@dataclass(frozen=True)
class RowContributions:
    """A row's column shares, and how each column's share splits across the bases it was judged on.

    *by_column* is the long-standing public map: one share per source column, summing to 100. It answers
    "which column made this row look unusual".

    *by_basis* answers the question that map structurally cannot. DQX can compare one metric three ways --
    against the whole table, against its own group's baseline (*baseline_by*), and against what its own
    history expects at that point in time (*baseline_over_time*) -- and every one of those is a separate
    engineered view of the same column. Source-column blocking sums them, which is right for the column
    share and erases which comparison actually fired. For a check on a single metric the column map is
    therefore ``{metric: 100}`` and says nothing at all.

    ``None`` for a row's *by_basis* means the split could not be measured, never that no basis
    contributed. It is ``None`` for every row under the correlation-aware detector: its attribution is a
    leave-one-out drop, and dropping one view of a column leaves a near-duplicate behind, so each view
    measures almost nothing and normalising those numbers misattributes -- the exact error
    *block_contributions*
    exists to remove. Reporting nothing is the honest answer there.
    """

    by_column: list[dict[str, float | None] | None]
    by_basis: list[dict[str, float | None] | None]

    def as_columns(self) -> dict[str, list[dict[str, float | None] | None]]:
        """Both maps under the output column names a scorer emits them as.

        Keeps the pairing of field to column name in one place: every scorer builds a result dict and both
        of them would otherwise spell out the same two assignments, which is duplication a reader has to
        check rather than read.
        """
        columns = ScoringOutputColumns()
        return {columns.contributions: self.by_column, columns.basis_contributions: self.by_basis}


def supports_basis_split(model: Any) -> bool:
    """Whether a per-view split of this model's attribution is sound.

    True only for an estimator that goes through TreeSHAP. SHAP is additive, so a column's share is the
    sum over its views and the split is those same values normalised within the block -- already computed
    today and discarded by *_sum_within_blocks*.

    False for any estimator supplying attribution of its own, tested by the presence of
    ``feature_contributions`` rather than of ``block_contributions``. That is the wider of the two tests
    and deliberately so: the correlation-aware detector has both, but an older pickled copy of it can
    arrive with only the former, because the module is registered with cloudpickle *by value* and an
    older class definition travels inside a persisted model. Testing for the block method alone would let
    that copy through and sum leave-one-out drops, which *_attribute* refuses outright as unsound.

    Unwraps a pipeline the same way *compute_row_attributions* does, and duck-types for the same
    reason: importing a concrete estimator here would drag it into every module that imports this one.
    """
    estimator = getattr(model, "named_steps", {}).get("model", model)
    return not hasattr(estimator, "feature_contributions")


def format_basis_contributions(
    per_feature: np.ndarray,
    blocks: dict[str, list[int]],
    feature_labels: list[str],
    valid_indices: np.ndarray,
    num_rows: int,
) -> list[dict[str, float | None] | None]:
    """Split each column's evidence across its own engineered views, normalised within the column.

    Normalised **within each block**, not across the whole row, and that is the point: these shares answer
    "given that this column mattered, which comparison made it matter", so they must not compete with the
    column-level shares in *by_column*. Each block's entries total 100 on their own.

    Columns with a single view are omitted. A column compared only one way has no basis to disambiguate,
    and emitting ``{col: 100}`` for it would pad the map with rows carrying no information -- the same
    emptiness that makes a single-metric ``by_column`` map useless.

    A display label shared by different source columns gains a column qualifier, so independent
    percentages never combine. Ordinary labels and shared labels within one source remain unchanged.

    Negative values are dropped here, matching *format_shap_contributions*: a view arguing the row is
    *normal* is not a driver. The clip happens after blocking there and within the block here, so in both
    places the signed values survive exactly as long as they are still being combined.

    A block qualifies for a split only when its **signed** sum is positive, which is exactly what earns the
    column a share in the map beside this one. Both maps therefore agree about whether a column mattered:
    where the column map falls back to its all-``None`` "could not judge" sentinel, this one stays silent
    rather than apportioning evidence that was never attributed.

    Positions are bounded by *both* the attribution's width and the label list's length, rather than by the
    matrix alone. The two always agree when they come from
    *from_metadata*, which derives them
    from one metadata object, but this function is public and reachable with hand-built arguments -- the same
    reason *format_shap_contributions* re-checks its own shape instead of trusting its caller. A short
    label list drops the trailing features rather than raising, which keeps a partial answer available and
    cannot mislabel one feature's share as another's.

    Args:
        per_feature: Oriented per-feature attribution, shape ``(n_valid_rows, n_features)``. Signed.
        blocks: Source column -> its feature positions, from
            *source_block_indices*.
        feature_labels: Reader-facing label per feature position, positionally matching *per_feature*.
        valid_indices: Boolean mask over the caller's rows, marking which reached the attribution.
        num_rows: Row count of the caller's frame, so the returned list aligns with it.

    Returns:
        One map per row, keyed by rendered view label, or ``None`` where nothing could be measured.
    """
    results: list[dict[str, float | None] | None] = [None] * num_rows
    multi_view = {source: positions for source, positions in blocks.items() if len(positions) > 1}
    if per_feature.size == 0 or not multi_view:
        return results

    width = min(per_feature.shape[1], len(feature_labels))
    resolved_labels = basis_label_mapping(blocks, feature_labels)
    valid_row = 0
    for row in range(num_rows):
        if not valid_indices[row]:
            continue
        accumulated: dict[str, float] = {}
        for source, positions in multi_view.items():
            usable = [p for p in positions if 0 <= p < width]
            # Qualifying is decided on the block's *signed* sum, which is the same quantity that decides
            # whether the column reaches the column map at all: blocking sums the views and only then does
            # *format_shap_contributions* clip. Gating on the positive part instead let the two maps
            # disagree -- a block whose views cancelled was dropped by the column map, which then published
            # its all-None "could not judge" sentinel, while the split confidently reported one comparison
            # as 100% of the reason. Seen on a scored batch, not in review. There is no "given that this
            # column mattered" to condition on when it did not.
            if float(per_feature[valid_row, usable].sum()) <= 0.0:
                continue
            magnitudes = np.maximum(per_feature[valid_row, usable], 0.0)
            total = float(magnitudes.sum())
            if total <= 0.0:
                continue
            for position, magnitude in zip(usable, magnitudes):
                # Accumulated, not assigned. Two features can render to one label on purpose -- a
                # sine/cosine pair *is* one idea, so ``human_label`` gives ``_hour_sin`` and ``_hour_cos``
                # the same words -- and a datetime column produces several such pairs inside one block.
                # Assigning kept only the last of each pair, which left the block's shares totalling 60
                # rather than 100 on a five-feature block and contradicted both the published contract and
                # what the prompt tells the model. Adding them is also the right arithmetic: the two terms
                # together are that column's hour evidence.
                label = resolved_labels[source, feature_labels[position]]
                accumulated[label] = accumulated.get(label, 0.0) + float(magnitude) / total * 100.0
        # Rounded once, at the end, so summing before rounding cannot drift the block off 100.
        shares: dict[str, float | None] = {label: round(value, 1) for label, value in accumulated.items()}
        results[row] = shares or None
        valid_row += 1
    return results


def compute_row_attributions(
    model_local: Any,
    feature_matrix: pd.DataFrame,
    engineered_feature_cols: list[str],
    blocks: dict[str, list[int]] | None = None,
) -> tuple[np.ndarray, np.ndarray, list[str]]:
    """Per-feature attribution for each row, from whichever estimator the model wraps.

    Two sources, one output shape. A tree model goes through ``SHAP.TreeExplainer``, which is
    approximate and the only SHAP explainer fast enough to be worth running here. An estimator that
    exposes ``feature_contributions`` supplies its own *exact* attribution instead -- the Mahalanobis
    detector's leave-one-out decomposition, which needs no SHAP at all.

    Dispatch is by duck typing rather than an ``isinstance`` check on purpose: this module is imported
    at rule-registration time and by both scorers, so importing a concrete estimator here would drag it
    into all of them and make the dependency direction harder to reason about.

    Whatever the source, the values feed the same *format_shap_contributions*, so the emitted map has
    identical scaling and null handling either way.

    *blocks* switches to **source-block** attribution, keyed by the source column rather than by engineered
    feature. That is not cosmetic: explaining engineered features one at a time is unsound when several of
    them share a source, because one view's evidence says nothing about how much the *column* mattered.
    Both detectors need it and both get it, by different arithmetic.

    For the correlation-aware detector the block value is an exact joint marginalisation, because dropping
    one view leaves another copy of the same information behind and the per-view drops are therefore
    almost nothing. Measured: adding one affine duplicate of a metric moved the reported cause from 99.8%
    that metric to 99.9% an unrelated one, while the score did not move; blocking restores 99.7%/0.3%.

    For a tree model the block value is a plain **sum** of the oriented values within the block, which is
    exact because SHAP is additive -- each value is that feature's share of the path length, so a source
    column's share is the sum over its views, with any view that argued the row was normal correctly
    cancelling part of the others. This is why the orientation must not clip before here. The failure it
    fixes is different in shape from the correlation-aware one: the evidence is *split* rather than
    misdirected, so a metric's true 100% shows up as 49.3% and 50.7% across two views. That still changes
    the answer, because DQX gives a numeric column up to three views: measured on a column whose true share
    was 74.5%, splitting it three ways left each view near 25% and handed the top spot to a *derived view*
    of it, with an unrelated single-view column tied alongside.

    Returns:
        ``(attribution, valid_indices, keys)`` where *keys* names the columns of *attribution* -- source
        columns when blocked, engineered features otherwise.
    """
    scaler = getattr(model_local, "named_steps", {}).get("scaler")
    estimator = getattr(model_local, "named_steps", {}).get("model", model_local)

    feature_values = scaler.transform(feature_matrix) if scaler else feature_matrix.values
    valid_indices = ~pd.isna(feature_values).any(axis=1)

    blocked = bool(blocks)
    keys = list(blocks) if blocked and blocks is not None else engineered_feature_cols

    attribution = np.array([])
    if valid_indices.any():
        attribution = _attribute(
            estimator,
            feature_values[valid_indices],
            len(engineered_feature_cols),
            [blocks[key] for key in keys] if blocked and blocks is not None else None,
        )
        _reject_malformed_attribution(attribution, keys, int(valid_indices.sum()), estimator)

    return attribution, valid_indices, keys


def _reject_malformed_attribution(attribution: np.ndarray, keys: list[str], expected_rows: int, estimator: Any) -> None:
    """Refuse an attribution whose shape does not match the keys it will be reported under.

    *format_shap_contributions* pairs column *j* with ``keys[j]`` and normalises across the full
    width, so a mismatch does not raise anywhere -- it emits a plausible map built from the wrong columns.
    Observed when an estimator supplied one value per engineered feature while the keys were source
    columns: three columns, two keys, and a published map of ``{'x': 0.0, 'y': 0.0}`` on a row whose score
    was identical to a correctly explained one. Nothing downstream can detect that, which is exactly why
    the check belongs here rather than in a consumer.

    Args:
        attribution: The matrix about to be returned.
        keys: The names its columns will be reported under.
        expected_rows: Number of rows that reached attribution.
        estimator: The bare estimator, named in the error so the failing model is identifiable.

    Raises:
        InvalidParameterError: If the width or row count disagrees with what was asked for.
    """
    if attribution.ndim != 2 or attribution.shape[1] != len(keys) or attribution.shape[0] != expected_rows:
        raise InvalidParameterError(
            f"{type(estimator).__name__} produced attribution of shape "
            f"{attribution.shape} for {expected_rows} rows and {len(keys)} keys "
            f"({', '.join(keys[:4])}{'...' if len(keys) > 4 else ''}). Reporting it would pair values with "
            "the wrong names. Retrain the model so its attribution matches the persisted feature contract."
        )


def _attribute(
    estimator: Any, rows: np.ndarray, num_features: int, block_indices: list[list[int]] | None
) -> np.ndarray:
    """Attribution from whichever estimator this is, already grouped into blocks if blocks were asked for.

    Dispatch order matters. An estimator offering ``block_contributions`` supplies an exact joint
    marginalisation, which is the only correct grouping for a non-additive attribution; a tree model gets
    the plain sum, which is correct because SHAP is additive. A model with a single feature has nothing to
    decompose, so that feature takes the whole share.

    An estimator whose attribution is non-additive and which cannot group it is **refused** rather than
    quietly attributed per feature. Summing leave-one-out drops would reinstate the error blocking exists to
    remove -- each view of a shared source measures almost nothing on its own -- and returning per-feature
    values under source-column keys silently pairs numbers with the wrong names. This is reachable because
    *correlation_detector* is registered with cloudpickle *by value*, so an
    older class definition travels inside a persisted model and can be restored without the method. A
    version string cannot substitute for the check: the capability is a property of the restored object.

    Args:
        estimator: The bare estimator, already unwrapped from any pipeline.
        rows: Feature values for the rows to attribute, scaled if the model carries a scaler.
        num_features: Width of the engineered feature space.
        block_indices: Feature positions per block, or ``None`` to attribute per feature.

    Returns:
        Signed attribution, oriented so larger means more responsible, one column per block when blocked.

    Raises:
        InvalidParameterError: If source blocks were asked for and this estimator's attribution can be
            neither grouped by it nor summed soundly.
    """
    if num_features == 1:
        return np.ones((len(rows), 1))
    if block_indices is not None and hasattr(estimator, "block_contributions"):
        return np.asarray(estimator.block_contributions(rows, block_indices))
    if hasattr(estimator, "feature_contributions"):
        if block_indices is not None:
            raise InvalidParameterError(
                f"{type(estimator).__name__} supplies per-feature attribution but cannot group it by source "
                "column, and its values are not additive, so they cannot be summed. This model predates "
                "source-column attribution; retrain it to get explanations."
            )
        return np.asarray(estimator.feature_contributions(rows))

    per_feature = _oriented_towards_anomaly(np.asarray(SHAP.TreeExplainer(estimator).shap_values(rows)))
    return _sum_within_blocks(per_feature, block_indices) if block_indices is not None else per_feature


def _sum_within_blocks(attribution: np.ndarray, block_indices: list[list[int]]) -> np.ndarray:
    """Collapse per-feature attribution into one column per block by summing within each.

    Correct only for an additive attribution, which TreeSHAP is: each value is that feature's signed share
    of the explained quantity, so a group's share is the plain sum over its members. An estimator whose
    attribution is *not* additive -- the correlation-aware detector's leave-one-out drops, where the views
    of one column each measure almost nothing on their own -- must not come through here; it supplies
    ``block_contributions`` instead.

    Args:
        attribution: Oriented per-feature attribution, shape ``(n_rows, n_features)``.
        block_indices: Feature positions per block, in the order the blocks' keys are reported.

    Returns:
        Array of shape ``(n_rows, len(block_indices))``. Signed, like its input: the clip belongs to
        *format_shap_contributions*, after this.
    """
    return np.column_stack([attribution[:, indices].sum(axis=1) for indices in block_indices])


def mean_row_attributions(
    models: Sequence[Any],
    feature_matrix: pd.DataFrame,
    engineered_feature_cols: list[str],
    blocks: dict[str, list[int]] | None = None,
) -> tuple[np.ndarray, np.ndarray, list[str]]:
    """Attribution for the *aggregate* an ensemble reports, rather than for one of its members.

    An ensemble's reported score is the mean over members, and so is its ``confidence_std``, but the
    explanation used to come from ``models[0]`` alone. Members differ only by random seed, which makes
    member zero an arbitrary choice, not a representative one -- and they disagree far more than that
    framing suggests: measured on 200 rows with the default three members, the pair that agreed least
    named a different top driver on 130 of them, and the closest pair still differed on 92. So the row
    was flagged by a committee and explained by whichever member happened to be trained first.

    Averaging is the aggregate that matches what the score does. SHAP is additive per member, so the mean
    of the per-feature values decomposes the mean predicted path length exactly -- which is why
    *_oriented_towards_anomaly* must not clip before this runs.

    One honest caveat. The reported score is ``mean(-score_samples)``, and ``score_samples`` is a strictly
    monotone but *nonlinear* transform of path length, so this decomposes the mean path length rather than
    the mean score. That is acceptable because nothing reads these numbers as quantities: they are
    normalised to shares and consumed only as a ranking, and since the transform is strictly decreasing, a
    feature that shortens the path in every member also raises the score in every member. Only the
    weighting would differ.

    Averaging also does not make the explanation *stable*, only unbiased between members -- with three
    members it remains noisy, and the fix for that is more members, not a different aggregate.

    Args:
        models: The models behind the reported score, in any order. A single-element sequence returns the
            single-model attribution untouched, with no averaging.
        feature_matrix: Rows to attribute, already engineered.
        engineered_feature_cols: Feature names, positionally matching *feature_matrix*.
        blocks: Optional source-column grouping, forwarded to *compute_row_attributions*.

    Returns:
        ``(attribution, valid_indices, keys)``, matching *compute_row_attributions*.

    Raises:
        InvalidParameterError: If *models* is empty, or if members disagree on the attribution's shape or
            keys. Averaging those would blend columns naming different features into a confident,
            plausible-looking, wrong explanation -- the same failure this function exists to remove, so it
            fails loudly instead of falling back to one member.
    """
    if not models:
        raise InvalidParameterError("At least one model is required to attribute a row.")

    attribution, valid_indices, keys = compute_row_attributions(
        models[0], feature_matrix, engineered_feature_cols, blocks
    )
    if len(models) == 1 or attribution.size == 0:
        return attribution, valid_indices, keys

    members = [attribution]
    for model in models[1:]:
        member, member_valid, member_keys = compute_row_attributions(
            model, feature_matrix, engineered_feature_cols, blocks
        )
        if member_keys != keys or member.shape != attribution.shape or not np.array_equal(member_valid, valid_indices):
            raise InvalidParameterError(
                f"Ensemble members produced attributions that cannot be averaged: {len(keys)} keys with "
                f"shape {attribution.shape} against {len(member_keys)} keys with shape {member.shape}. "
                "Averaging them would mix different feature layouts."
            )
        members.append(member)

    return np.mean(np.stack(members), axis=0), valid_indices, keys


# Severity-gating margin for in-UDF SHAP computation. The UDF recomputes severity from raw
# scores with numpy while the authoritative severity is a Spark expression over the same
# quantile points; the epsilon makes the UDF-side gate slightly over-inclusive so floating-point
# drift between the two implementations can never leave an anomalous row without contributions.
_SEVERITY_GATE_EPSILON = 1e-6


def severity_from_scores(scores: np.ndarray, quantile_points: list[tuple[float, float]]) -> np.ndarray:
    """Map raw anomaly scores to severity percentiles: linear up to p95, then an exponential tail.

    Numpy counterpart of *add_severity_percentile_column*, and it has to stay one: this function decides
    which rows get SHAP inside the scoring UDF, so a disagreement between the two would drop contributions
    from precisely the rows that were flagged.

    The tail matches *_tail_severity_expr* term for term, and for the reason given there: linear
    interpolation between p95, p99 and the training maximum is the wrong shape for a score quantile
    function, so a threshold between those knots fired on well under the share of rows it promised.
    """
    points = sorted(quantile_points, key=lambda p: p[0])
    values = np.asarray(scores, dtype=float)
    flat = values.reshape(-1)
    bounds = np.broadcast_to(np.array([q for _, q in points], dtype=float), (flat.size, len(points)))
    return _severity_from_knots(flat, [float(p) for p, _ in points], bounds).reshape(values.shape)


def _severity_from_knots(values: np.ndarray, percentiles: Sequence[float], bounds: np.ndarray) -> np.ndarray:
    """Severity of each score against its own calibration curve.

    *bounds* holds one curve per score: row *i* gives the score bound of each entry of *percentiles*
    (ascending) for *values[i]*. One curve broadcast to every row is the global calibration; a different
    curve per row is per-group calibration. Mirrors *_piecewise_severity_expr*, including its fallback to
    the linear chain over the knots above p95 when a curve's tail has no width, decided per row as Spark
    decides it.
    """
    anchor_at = _last_position(percentiles, TAIL_ANCHOR_PERCENTILE)
    rate_at = _last_position(percentiles, TAIL_RATE_PERCENTILE)
    if anchor_at is None or rate_at is None:
        return _linear_severity_from_knots(values, percentiles, bounds)

    head = [i for i, p in enumerate(percentiles) if p <= TAIL_ANCHOR_PERCENTILE]
    severity = _linear_severity_from_knots(values, [percentiles[i] for i in head], bounds[:, head])
    anchor = bounds[:, anchor_at]
    rate = bounds[:, rate_at]
    above = values > anchor
    degenerate = above & (rate <= anchor)
    if degenerate.any():
        tail = [i for i, p in enumerate(percentiles) if p >= TAIL_ANCHOR_PERCENTILE]
        severity[degenerate] = _linear_severity_from_knots(
            values[degenerate], [percentiles[i] for i in tail], bounds[degenerate][:, tail]
        )

    exponential = above & ~degenerate
    head_tail_probability = 100.0 - TAIL_ANCHOR_PERCENTILE
    base = head_tail_probability / (100.0 - TAIL_RATE_PERCENTILE)
    severity[exponential] = 100.0 - head_tail_probability * np.power(
        base, -(values[exponential] - anchor[exponential]) / (rate[exponential] - anchor[exponential])
    )
    return severity


def _last_position(percentiles: Sequence[float], percentile: float) -> int | None:
    """Position of the last knot at *percentile*: the one a percentile-keyed lookup resolves to."""
    positions = [i for i, p in enumerate(percentiles) if p == percentile]
    return positions[-1] if positions else None


def _linear_severity_from_knots(values: np.ndarray, percentiles: Sequence[float], bounds: np.ndarray) -> np.ndarray:
    """Match Spark's first matching upper bound, including repeated score knots, with one curve per row."""
    if not percentiles:
        return np.full(values.shape, np.nan)
    previous_p = float(percentiles[0])
    previous_q = bounds[:, 0]
    severity = np.full(values.shape, float(percentiles[-1]))
    matched = values <= previous_q
    severity[matched] = previous_p
    for position in range(1, len(percentiles)):
        percentile = float(percentiles[position])
        bound = bounds[:, position]
        selected = ~matched & (values <= bound)
        span = bound - previous_q
        # Masks rather than np.where, which would evaluate the division on a zero span too.
        flat = selected & (span == 0)
        ramp = selected & (span != 0)
        severity[flat] = percentile
        severity[ramp] = previous_p + (values[ramp] - previous_q[ramp]) * (percentile - previous_p) / span[ramp]
        matched |= selected
        previous_p, previous_q = percentile, bound
    severity[np.isnan(values)] = np.nan
    return severity


def _read_only(array: np.ndarray) -> np.ndarray:
    """Mark *array* read-only, so a gate's curves cannot drift from the Spark lookup they must match."""
    array.setflags(write=False)
    return array


@dataclass(frozen=True, eq=False)
class AttributionGate:
    """Each row's own severity calibration, evaluated only to decide which rows are attributed.

    A grouped model calibrates severity per group: the public severity, and with it the contribution mask,
    uses the curve of the row's own group, and the global curve for a group without one. The gate
    evaluates exactly that curve for each row, so attribution runs on the rows whose contributions are
    published and on no others. The curves a batch needs are gathered by key and evaluated in one
    vectorised pass, so the cost does not depend on how many groups the model has.

    A row of a group the model never saw gets no severity and is never attributed. That is safe only
    because *null_out_unseen_baseline_scores* nulls such a row's contributions under every configuration;
    both use the same list of known groups. When no known groups were recorded, scoring treats no group as
    unseen, and neither does the gate.

    *from_calibrations* builds the arrays read-only: the gate must keep matching the Spark lookup built from
    the same calibrations, so its curves are not meant to change after construction.

    Attributes:
        percentiles: Percentiles shared by every curve, ascending.
        knots: Score bounds with one curve per row; row 0 is the global curve.
        group_index: Every known or calibrated group key.
        curve_rows: For each *group_index* entry, its row in *knots*, or 0 for a group without its own curve.
        seen: For each *group_index* entry, whether scoring treats the group as known.
        enforce_known: Whether a key outside *group_index* belongs to an unseen group.
    """

    percentiles: tuple[float, ...]
    knots: np.ndarray
    group_index: pd.Index
    curve_rows: np.ndarray
    seen: np.ndarray
    enforce_known: bool

    @classmethod
    def from_calibrations(
        cls,
        groups: Mapping[str, Sequence[tuple[float, float]]],
        fallback: Sequence[tuple[float, float]],
        known_keys: Iterable[str] = (),
    ) -> "AttributionGate":
        """Build the gate from the persisted calibrations.

        Args:
            groups: Per group key, that group's (percentile, score) calibration points.
            fallback: The global (percentile, score) calibration points.
            known_keys: Every group key the model was trained on, calibrated or not.

        Returns:
            A gate that resolves curves exactly as *add_baseline_severity_percentile_column* does.
        """
        knots = group_severity_knots(groups, fallback)
        known = set(known_keys)
        keys = list(dict.fromkeys([*knots.groups, *sorted(known)]))
        curve_of = {key: row for row, key in enumerate(knots.groups, start=1)}
        return cls(
            percentiles=tuple(knots.percentiles),
            knots=_read_only(
                np.array([knots.fallback, *knots.groups.values()], dtype=float).reshape(
                    1 + len(knots.groups), len(knots.percentiles)
                )
            ),
            group_index=pd.Index(keys, dtype=object),
            curve_rows=_read_only(np.array([curve_of.get(key, 0) for key in keys], dtype=np.intp)),
            seen=_read_only(np.array([not known or key in known for key in keys], dtype=bool)),
            enforce_known=bool(known),
        )

    @property
    def has_group_keys(self) -> bool:
        """Whether rows must be looked up by group key: some group has a curve or is known."""
        return len(self.group_index) > 0

    @property
    def has_group_curves(self) -> bool:
        """Whether any group has a calibration curve of its own."""
        return len(self.knots) > 1

    def severity(self, scores: np.ndarray, baseline_keys: np.ndarray | None = None) -> np.ndarray:
        """Severity of each score on its own group's curve, or NaN for a group scoring treats as unseen.

        Args:
            scores: Raw anomaly scores.
            baseline_keys: The group key of each score, as *baseline_key_column* computes it. Required
                when *has_group_keys*.

        Returns:
            One severity per score.

        Raises:
            InvalidParameterError: When group keys are required but missing, or do not match *scores*.
        """
        values = np.asarray(scores, dtype=float).reshape(-1)
        curve_rows = np.zeros(values.size, dtype=np.intp)
        seen = np.ones(values.size, dtype=bool)
        if self.has_group_keys:
            if baseline_keys is None or len(baseline_keys) != values.size:
                raise InvalidParameterError("Per-group attribution needs one baseline key per scored row.")
            positions = self.group_index.get_indexer(np.asarray(baseline_keys, dtype=object))
            found = positions >= 0
            curve_rows[found] = self.curve_rows[positions[found]]
            seen[found] = self.seen[positions[found]]
            seen[~found] = not self.enforce_known
        severity = _severity_from_knots(values, self.percentiles, self.knots[curve_rows])
        severity[~seen] = np.nan
        return severity

    def key_column(self, baseline_key_col: str | None) -> str | None:
        """The column the scorer must hand over with each row's group key, or None when none is needed.

        Args:
            baseline_key_col: The column feature engineering filled with each row's group key, if any.

        Raises:
            InvalidParameterError: When the gate needs group keys but the frame carries none.
        """
        if not self.has_group_keys:
            return None
        if baseline_key_col is None:
            raise InvalidParameterError("Per-group attribution needs each row's baseline key column.")
        return baseline_key_col

    def global_severity(self, scores: np.ndarray) -> np.ndarray:
        """Severity of each score on the global curve."""
        values = np.asarray(scores, dtype=float).reshape(-1)
        return _severity_from_knots(
            values, self.percentiles, np.broadcast_to(self.knots[0], (values.size, len(self.percentiles)))
        )


def compute_gated_shap_contributions(
    models: Sequence[Any],
    feature_matrix: pd.DataFrame,
    engineered_feature_cols: list[str],
    scores: np.ndarray,
    quantile_points: list[tuple[float, float]] | None,
    threshold: float | None,
    keys: AttributionKeys | None = None,
    gate: AttributionGate | None = None,
    baseline_keys: np.ndarray | None = None,
) -> RowContributions:
    """Attribute only the rows whose severity reaches the anomaly threshold.

    TreeSHAP costs an order of magnitude more than scoring itself, and contributions are only
    surfaced for anomalous rows, so computing SHAP for the typically tiny anomalous subset
    instead of every row removes most of the contributions cost. Rows below the threshold get
    ``None`` (a null map). When *quantile_points* or *threshold* is unavailable, attribution runs
    for all rows (previous behaviour).

    *models* is the set of models behind the reported score, not one model: for an ensemble that is every
    member, and the attribution is their mean via *mean_row_attributions*. The parameter is a
    sequence rather than a single model precisely so the ensemble mistake this replaced -- scoring with a
    committee and explaining with whichever member trained first -- cannot be made again by omission. A
    single-element sequence behaves exactly as passing that model alone did. Note that an sklearn
    ``Pipeline`` is itself indexable, so passing one bare where a sequence is expected is not a type error;
    it fails a frame later inside the explainer rather than silently attributing a pipeline step.

    Cost of the ensemble aggregate is modest because the gate does the heavy lifting. Attribution runs on
    the rows above the threshold, typically well under 1% of them, at roughly ten times scoring cost --
    about a tenth of one scoring pass. Scoring an N-member ensemble already costs N passes, so the total
    moves from about ``N + 0.1`` to ``N + 0.1N``: near 7% more at the default three members. That is the
    reason there is no setting for how many members to attribute. Such a knob would offer a choice between
    a correct explanation and a few percent of runtime, and the honest lever for anyone who does not want
    the cost is *enable_contributions=False*, which already exists.

    Args:
        models: The models behind the reported score. See *mean_row_attributions*.
        feature_matrix: Rows to attribute, already engineered.
        engineered_feature_cols: Feature names, positionally matching *feature_matrix*.
        scores: Raw anomaly scores for the same rows, used to gate.
        quantile_points: Severity calibration knots; with *threshold*, what makes the gate possible.
        threshold: Severity the row must reach to be attributed at all.
        keys: Block positions per source column and a label per feature position, from
            *from_metadata*.
            Attribution is keyed by source column when given, and the basis split is only attempted
            then, because an unlabelled split would publish raw engineered names.
        gate: Per-group calibration for a grouped model. When given, it alone decides which rows are
            attributed, each on its own group's curve, and *quantile_points* is not used.
        baseline_keys: The group key of each row, required with a *gate* that has group keys.

    Returns:
        *RowContributions*. *by_column* is unchanged from what this function has always produced.
    """
    num_rows = len(feature_matrix)
    calibrated = gate.percentiles if gate is not None else quantile_points
    if threshold is None or not calibrated:
        return _contributions_for_frame(models, feature_matrix, engineered_feature_cols, keys)

    values = np.asarray(scores, dtype=float)
    cut = float(threshold) - _SEVERITY_GATE_EPSILON
    if gate is None:
        admitted = severity_from_scores(values, quantile_points or []) >= cut
        group_only = np.zeros(num_rows, dtype=bool)
    else:
        admitted = gate.severity(values, baseline_keys) >= cut
        # A row only its group's curve flags -- ordinary on the global curve -- is the one the pooled model
        # may find nothing to attribute to, and the only one the group-relative fallback may explain. A row
        # the global curve flags was flagged for a reason the pooled model should see; if it finds none, the
        # all-None map stands rather than a group comparison that did not fire.
        group_only = (
            admitted & (gate.global_severity(values) < cut) if gate.has_group_curves else np.zeros(num_rows, dtype=bool)
        )
    anomalous_positions = np.flatnonzero(admitted)
    by_column: list[dict[str, float | None] | None] = [None] * num_rows
    by_basis: list[dict[str, float | None] | None] = [None] * num_rows
    if anomalous_positions.size:
        subset = feature_matrix.iloc[anomalous_positions]
        gated = _contributions_for_frame(
            models, subset, engineered_feature_cols, keys, group_only=group_only[anomalous_positions]
        )
        for position, column_map, basis_map in zip(anomalous_positions.tolist(), gated.by_column, gated.by_basis):
            by_column[position] = column_map
            by_basis[position] = basis_map
    return RowContributions(by_column=by_column, by_basis=by_basis)


def _contributions_for_frame(
    models: Sequence[Any],
    feature_matrix: pd.DataFrame,
    engineered_feature_cols: list[str],
    keys: AttributionKeys | None,
    *,
    group_only: np.ndarray | None = None,
) -> RowContributions:
    """Both public maps from a single attribution pass.

    One pass, not two, because attribution is the expensive half: TreeSHAP costs roughly ten times
    scoring. Where a basis split is sound the per-feature values are taken once and both views derived
    from them, and where it is not the existing blocked call is made unchanged.

    The blocked column map is **arithmetically identical** either way. Summing within blocks here is the
    same operation *_sum_within_blocks* performs inside the blocked call, applied to the same
    oriented values, so turning the basis split on cannot move a single published column share.
    """
    num_rows = len(feature_matrix)
    splittable = (
        keys is not None and len(engineered_feature_cols) > 1 and all(supports_basis_split(model) for model in models)
    )
    if keys is None or not splittable:
        blocks = keys.blocks if keys else None
        attribution, valid_indices, names = mean_row_attributions(
            models, feature_matrix, engineered_feature_cols, blocks
        )
        pooled = RowContributions(
            by_column=list(format_shap_contributions(attribution, valid_indices, num_rows, names)),
            by_basis=[None] * num_rows,
        )
        if keys is None:
            return pooled
        return _with_group_relative_fallback(
            pooled, feature_matrix, engineered_feature_cols, keys, group_only=group_only, basis_split=False
        )

    per_feature, valid_indices, _ = mean_row_attributions(models, feature_matrix, engineered_feature_cols, None)
    names = list(keys.blocks)
    positions = [keys.blocks[name] for name in names]
    blocked = _sum_within_blocks(per_feature, positions) if per_feature.size else per_feature
    pooled = RowContributions(
        by_column=list(format_shap_contributions(blocked, valid_indices, num_rows, names)),
        by_basis=format_basis_contributions(per_feature, keys.blocks, keys.labels, valid_indices, num_rows),
    )
    return _with_group_relative_fallback(
        pooled, feature_matrix, engineered_feature_cols, keys, group_only=group_only, basis_split=True
    )


def _with_group_relative_fallback(
    pooled: RowContributions,
    feature_matrix: pd.DataFrame,
    engineered_feature_cols: list[str],
    keys: AttributionKeys,
    *,
    group_only: np.ndarray | None,
    basis_split: bool,
) -> RowContributions:
    """Explain a row the pooled model found nothing to attribute to, from its group comparison.

    Only rows in *group_only* qualify: those a group's severity curve admitted while the global curve did
    not. Without that mask (no group curves, or an ungated call) nothing is attributed this way.

    Under *baseline_by* a row can be flagged by its own group's severity curve while the pooled model,
    which attribution reads, sees nothing unusual: the row is ordinary for the population but not for its
    group. Its pooled map is then all-``None`` although the row was flagged for a reason. That reason is
    the row's deviation from its group baseline, which is already in the matrix as the
    ``<metric>_rel_baseline`` features, so such a row is attributed to each column in proportion to how
    far that column sits from its group's baseline. The basis map, where the model supports one, then
    names the group comparison as the view that fired.

    Only derived relative features are read -- a position whose source column is a different name -- so a
    real column that happens to end in the suffix is never taken for one. A row with no group deviation
    either (its difference lies only in a categorical column, or every relative feature is zero) keeps its
    all-``None`` map: neither the model nor the group comparison points at a column.
    """
    source_of = {position: name for name, block in keys.blocks.items() for position in block}
    relative = [
        position
        for position, feature in enumerate(engineered_feature_cols)
        if feature.endswith(BASELINE_RELATIVE_SUFFIX) and source_of.get(position, feature) != feature
    ]
    if group_only is None:
        return pooled
    unexplained = [
        row
        for row, column_map in enumerate(pooled.by_column)
        if group_only[row] and column_map and all(share is None for share in column_map.values())
    ]
    if not relative or not unexplained:
        return pooled

    values = feature_matrix.iloc[unexplained].to_numpy(dtype=float)
    evidence = np.zeros_like(values)
    evidence[:, relative] = np.abs(np.nan_to_num(values[:, relative]))
    names = list(keys.blocks)
    blocked = _sum_within_blocks(evidence, [keys.blocks[name] for name in names])
    every_row = np.ones(len(unexplained), dtype=bool)
    column_maps = format_shap_contributions(blocked, every_row, len(unexplained), names)
    basis_maps = format_basis_contributions(evidence, keys.blocks, keys.labels, every_row, len(unexplained))

    by_column, by_basis = list(pooled.by_column), list(pooled.by_basis)
    for row, column_map, basis_map in zip(unexplained, column_maps, basis_maps, strict=True):
        if any(share is not None for share in column_map.values()):
            by_column[row] = column_map
            if basis_split:
                by_basis[row] = basis_map
    return RowContributions(by_column=by_column, by_basis=by_basis)


def format_contributions_map(contributions_map: dict[str, float | None] | None, top_n: int) -> str:
    """Format contributions map as string for top N contributors.

    Args:
        contributions_map: Dictionary mapping feature names to contribution values (0-100 range)
        top_n: Number of top contributors to include

    Features with no share are omitted rather than rendered as ``name (0%)``. Since attribution stopped
    crediting features that argued the row was *normal*, an exact zero is now common -- and naming one as a
    contributor states that it contributed, which is what the reader takes from seeing it in this list.

    Returns:
        Formatted string like "amount (85%), quantity (10%), discount (5%)"
        Empty string if contributions_map is None, empty, or holds nothing that contributed

    Example:
        >>> format_contributions_map(dict(amount=85.0, quantity=10.0), 2)
        'amount (85%), quantity (10%)'
    """
    return _contributions_formatter(top_n)(contributions_map)


def _contributions_formatter(top_n: int) -> Callable[[dict[str, float | None] | None], str]:
    """Capture only built-ins and the limit so Spark workers need no DQX installation."""

    def format_map(contributions_map: dict[str, float | None] | None) -> str:
        if not contributions_map:
            return ""

        contributed = [(col, val) for col, val in contributions_map.items() if val is not None and val > 0.0]
        # Rank by share, descending. Values are non-negative shares of the anomaly-driving evidence.
        top_contribs = sorted(contributed, key=lambda item: item[1], reverse=True)[:top_n]

        # Format as string: "amount (85%), quantity (10%), discount (5%)"
        return ", ".join(f"{col} ({val:.0f}%)" for col, val in top_contribs)

    return format_map


def add_top_contributors_to_message(df: DataFrame, threshold: float, top_n: int = 3) -> DataFrame:
    """
    Enhance error messages with top feature contributors from SHAP values.

    Args:
        df: DataFrame with anomaly_score and anomaly_contributions.
        threshold: Score threshold for anomalies.
        top_n: Number of top contributors to include in message.

    Returns:
        DataFrame with enhanced messages including top contributing features.
    """
    format_udf = F.udf(_contributions_formatter(top_n), StringType())

    info_col = DefaultColumnNames.INFO.value
    if "severity_percentile" in df.columns:
        severity_col = F.col("severity_percentile")
    elif info_col in df.columns:
        # Info column is array<struct<...>>; use element_at(_, 1) to avoid Spark Connect getItem(0) resolution bug
        first_info = F.element_at(F.col(info_col), 1)
        severity_col = first_info.getField("anomaly").getField("severity_percentile")
    else:
        raise InvalidParameterError(
            "severity_percentile is required to determine top contributors. "
            "Ensure scoring adds severity_percentile before calling this helper."
        )

    return df.withColumn(
        "_top_contributors",
        F.when(severity_col >= threshold, format_udf(F.col("anomaly_contributions"))).otherwise(F.lit("")),
    )
