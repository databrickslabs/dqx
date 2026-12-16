"""Drift detection and warnings for row anomaly models.

Compares current data distribution against baseline statistics to detect
significant changes; provides check/warn helpers for scoring pipelines.
"""

import warnings
from collections.abc import Iterable
from dataclasses import dataclass

import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from databricks.labs.dqx.anomaly.feature_prep import (
    apply_feature_engineering_for_scoring,
    prepare_feature_metadata,
)
from databricks.labs.dqx.anomaly.model_registry import AnomalyModelRecord
from databricks.labs.dqx.utils import quote_column_name

# Minimum sample size for reliable drift detection
# Small batches have high variance and lead to false positives
MIN_SAMPLE_SIZE_FOR_DRIFT = 1000
# Relative tolerance for treating the current mean of a feature that was constant in training as unchanged. Both
# means are Spark averages over different row counts, so the same constant can differ in its last bits.
CONSTANT_MEAN_TOLERANCE = 1e-9


@dataclass
class DriftResult:
    """Results from drift detection."""

    drift_detected: bool
    drift_score: float
    drifted_columns: list[str]
    column_scores: dict[str, float]
    recommendation: str
    sample_size: int = 0


def _build_aggregation_expressions(
    columns: list[str],
    baseline_stats: dict[str, dict[str, float]],
    col_types: dict[str, str],
) -> tuple[list, list[str]]:
    """Build aggregation expressions for drift detection.

    Returns:
        Tuple of (aggregation expressions, columns to check)
    """
    agg_exprs = []
    columns_to_check = []

    for col in columns:
        if col not in baseline_stats:
            continue

        columns_to_check.append(col)
        col_type = col_types.get(col)
        col_expr = F.col(quote_column_name(col))
        if col_type == "boolean":
            col_expr = col_expr.cast("double")

        agg_exprs.extend(
            [
                F.mean(col_expr).alias(f"mean_{col}"),
                F.stddev(col_expr).alias(f"std_{col}"),
            ]
        )

    return agg_exprs, columns_to_check


def _compute_column_drift_score(
    baseline_mean: float,
    baseline_std: float,
    current_mean: float | None,
    current_std: float | None,
    threshold: float,
) -> float:
    """Compute drift score for a single column.

    Args:
        baseline_mean: Mean from training data
        baseline_std: Standard deviation from training data
        current_mean: Mean from current data
        current_std: Standard deviation from current data
        threshold: Drift score threshold. Also the minimum score for a column that was constant in the
            training data (*baseline_std* of 0) and has changed: it now varies or has a different value.

    Returns:
        Drift score: the weighted average of z-score and std change, raised to at least *threshold* when a
        column that was constant in the training data has changed. The model cannot learn anything from a
        feature that never varied in training, so any change in it is reported as drift.
    """
    # Handle None values (can occur with single row or all identical values)
    if current_mean is None:
        current_mean = baseline_mean
    if current_std is None:
        current_std = 0.0

    # A rounding difference between the two averages of the same constant is not a change
    mean_changed = abs(current_mean - baseline_mean) > CONSTANT_MEAN_TOLERANCE * max(1.0, abs(baseline_mean))

    # Z-score for mean shift
    if baseline_std == 0:
        # Avoid division by zero; if baseline std is 0, any change is drift
        z_score = abs(current_mean - baseline_mean) if mean_changed else 0.0
    else:
        z_score = abs(current_mean - baseline_mean) / baseline_std

    # Relative change in standard deviation
    if baseline_std > 0 and current_std > 0:
        std_change = abs(current_std - baseline_std) / baseline_std
    elif baseline_std > 0:
        # Current std is 0 but baseline is not - this is drift
        std_change = 1.0
    else:
        # Baseline std is 0, so there is no spread to compare against; a change is handled below
        std_change = 0.0

    # Combined drift score (weighted average)
    score = (z_score * 0.7) + (std_change * 0.3)
    # A feature that was constant in training is invisible to the model, so any change in it is drift
    if baseline_std == 0 and (current_std > 0 or mean_changed):
        return max(score, threshold)
    return score


def compute_drift_score(
    df: DataFrame,
    columns: list[str],
    baseline_stats: dict[str, dict[str, float]],
    threshold: float = 3.0,
) -> DriftResult:
    """
    Compute drift score comparing current data to baseline statistics.

    Args:
        df: Current DataFrame to check for drift.
        columns: Columns to check for drift.
        baseline_stats: Baseline statistics from training data.
        threshold: Drift score threshold (default 3.0 = 3 std deviations).

    Returns:
        DriftResult with detection status and details.
    """
    # Early exit for small batches (high variance, unreliable statistics)
    row_count = df.count()
    if row_count < MIN_SAMPLE_SIZE_FOR_DRIFT:
        return DriftResult(
            drift_detected=False,
            drift_score=0.0,
            drifted_columns=[],
            column_scores={},
            recommendation="skipped_small_batch",
            sample_size=row_count,
        )

    # Build aggregation expressions for all columns (single Spark action)
    col_types = dict(df.dtypes)
    agg_exprs, columns_to_check = _build_aggregation_expressions(columns, baseline_stats, col_types)

    # Early exit if no columns to check
    if not agg_exprs:
        return DriftResult(
            drift_detected=False,
            drift_score=0.0,
            drifted_columns=[],
            column_scores={},
            recommendation="ok",
            sample_size=row_count,
        )

    # Single Spark action for all columns (global aggregation returns one row)
    stats_row = df.select(*agg_exprs).first()
    assert stats_row is not None  # to satisfy linter

    # Compute drift scores for each column
    column_scores = {}
    drifted_columns = []

    for col in columns_to_check:
        baseline = baseline_stats[col]
        current_mean = stats_row[f"mean_{col}"]
        current_std = stats_row[f"std_{col}"]

        col_drift_score = _compute_column_drift_score(
            baseline["mean"],
            baseline["std"],
            current_mean,
            current_std,
            threshold,
        )

        column_scores[col] = col_drift_score
        if col_drift_score >= threshold:
            drifted_columns.append(col)

    # Overall drift score (max across columns)
    overall_drift_score = max(column_scores.values()) if column_scores else 0.0
    drift_detected = overall_drift_score >= threshold

    recommendation = "retrain" if drift_detected else "ok"

    return DriftResult(
        drift_detected=drift_detected,
        drift_score=overall_drift_score,
        drifted_columns=drifted_columns,
        column_scores=column_scores,
        recommendation=recommendation,
        sample_size=row_count,
    )


def prepare_drift_df(
    df: DataFrame,
    columns: list[str],
    record: AnomalyModelRecord,
) -> tuple[DataFrame, list[str]]:
    """Prepare drift DataFrame and columns aligned to training baseline stats.

    Drift is measured over the *engineered* feature list, which for a grouped model includes the
    ``_rel_baseline`` features. Their group medians remain fixed at the values learned during
    training. A later shift in a group's level can therefore change both the raw metric and its
    deviation from that fitted baseline; scoring does not refit the group medians.
    """
    feature_metadata_json = record.features.feature_metadata
    if not feature_metadata_json:
        return df.select(*[F.col(quote_column_name(name)) for name in columns]), columns

    column_infos, feature_metadata = prepare_feature_metadata(feature_metadata_json)
    engineered_df = apply_feature_engineering_for_scoring(
        df,
        columns,
        merge_columns=[],
        column_infos=column_infos,
        feature_metadata=feature_metadata,
    )
    return engineered_df, feature_metadata.engineered_feature_names


def check_and_warn_drift(
    df: DataFrame,
    columns: list[str],
    record: AnomalyModelRecord,
    model_name: str,
    drift_threshold: float | None,
    drift_threshold_value: float,
) -> DriftResult | None:
    """Check for data drift and issue warning if detected. Returns the DriftResult when computed."""
    if drift_threshold is not None and record.training.baseline_stats:
        drift_df, drift_columns = prepare_drift_df(df, columns, record)
        drift_result = compute_drift_score(
            drift_df,
            drift_columns,
            record.training.baseline_stats,
            drift_threshold_value,
        )

        if drift_result.drift_detected:
            drifted_cols_str = ", ".join(drift_result.drifted_columns)
            retrain_cmd = f"anomaly_engine.train(df=your_dataframe, columns={columns}, model_name='{model_name}')"
            warnings.warn(
                f"DISTRIBUTION DRIFT DETECTED in columns: {drifted_cols_str} "
                f"(drift score: {drift_result.drift_score:.2f}, sample size: {drift_result.sample_size:,} rows). "
                f"Input data distribution differs significantly from training baseline. "
                f"This may indicate data quality issues or changing patterns. "
                f"Consider retraining: {retrain_cmd}",
                UserWarning,
                stacklevel=3,
            )
        return drift_result
    return None


def format_drift_summary(
    drift_result: "DriftResult | None",
    redact_columns: Iterable[str] | None = None,
) -> str:
    """Format a DriftResult for inclusion in the LLM prompt.

    Returns 'none' when no drift was computed or no drift detected; otherwise
    a semicolon-separated list of drifted feature names with their drift scores,
    e.g. 'drift detected: amount=4.12; quantity=3.55'.

    Drifted columns listed in *redact_columns* are excluded from the per-feature
    breakdown so their names are never sent to the LLM. Pass the metadata-expanded redaction set,
    including engineered features and labels, rather than only the source-column names.
    When every drifted column
    is redacted, the output collapses to an opaque 'drift detected (N features)'
    indicator so the prompt still signals drift without leaking names.
    """
    if drift_result is None or not drift_result.drift_detected:
        return "none"
    redact_set = frozenset(redact_columns or ())
    visible = [col for col in drift_result.drifted_columns if col not in redact_set]
    if not visible:
        return f"drift detected ({len(drift_result.drifted_columns)} features)"
    parts = [f"{col}={drift_result.column_scores.get(col, 0.0):.2f}" for col in visible]
    return "drift detected: " + "; ".join(parts)
