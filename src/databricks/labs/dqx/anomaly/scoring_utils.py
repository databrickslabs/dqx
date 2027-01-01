"""Anomaly scoring helpers: DataFrame/schema builders, row filter, join, reserved column checks."""

from dataclasses import dataclass

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame
from pyspark.sql.types import (
    BooleanType,
    DateType,
    DecimalType,
    DoubleType,
    MapType,
    StringType,
    StructField,
    StructType,
    TimestampNTZType,
    TimestampType,
)

from databricks.labs.dqx.anomaly.anomaly_info_schema import ai_explanation_struct_schema, anomaly_info_struct_schema
from databricks.labs.dqx.anomaly.column_names import reserve_temporary_column
from databricks.labs.dqx.anomaly.scoring_config import (
    TAIL_ANCHOR_PERCENTILE,
    TAIL_RATE_PERCENTILE,
    ScoringOutputColumns,
    group_severity_knots,
)
from databricks.labs.dqx.anomaly.segment_utils import baseline_key_column
from databricks.labs.dqx.anomaly.temporal_axis import temporal_axis_seconds, time_column_type
from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.utils import safe_filter_expr
from databricks.labs.dqx.schema.dq_info_schema import (
    build_dq_info_struct,
    register_dq_info_field,
)

# Register anomaly field for the wide _dq_info struct (so merge gets a consistent schema)
register_dq_info_field("anomaly", anomaly_info_struct_schema)

# Floor to at least one decimal, so a severity stays readable when the threshold is a whole number.
_MIN_DISPLAYED_SEVERITY_DECIMALS = 1


def displayed_severity_decimals(threshold: float) -> int:
    """How many decimals the displayed severity needs so it can be compared against *threshold*.

    The threshold's own precision, and never fewer than one. See
    *displayed_severity_expr* for why the two have to match.

    Args:
        threshold: The severity percentile a row must reach to be flagged.

    Returns:
        Decimal places to keep in the published severity.
    """
    text = f"{float(threshold):.10f}".rstrip("0")
    decimals = len(text.partition(".")[2])
    return max(_MIN_DISPLAYED_SEVERITY_DECIMALS, decimals)


def displayed_severity_expr(severity: Column, threshold: float) -> Column:
    """Floor the published severity without changing the full-precision anomaly decision.

    The display uses the threshold's precision so comparing it against that threshold gives the
    same verdict as comparing the original severity. Null values remain null.

    Spark implicitly converts a double passed to the two-argument SQL floor to a decimal with
    insufficient scale: 0.8999999999999999 becomes 0.900000000000000 before flooring. Explicit
    decimal precision preserves the float neighbours of thresholds, including thresholds at the
    ten-decimal precision supported by displayed_severity_decimals. The severity range is 0–100,
    so eight integer digits and thirty fractional digits leave ample space for that conversion.

    Use call_function because the two-argument Python floor wrapper requires PySpark 4, while the
    SQL function is supported by every supported runtime. Cast back to double to preserve the
    published schema.

    Args:
        severity: The full-precision severity column.
        threshold: The severity percentile a row must reach to be flagged.

    Returns:
        The severity rounded down at the threshold's display precision.
    """
    precise_severity = severity.cast(DecimalType(38, 30))
    displayed = F.call_function("floor", precise_severity, F.lit(displayed_severity_decimals(threshold))).cast(
        DoubleType()
    )
    actual_verdict = severity >= F.lit(threshold)
    displayed_verdict = displayed >= F.lit(threshold)
    return F.when(actual_verdict != displayed_verdict, severity.cast(DoubleType())).otherwise(displayed)


def create_null_scored_dataframe(
    df: DataFrame,
    enable_contributions: bool,
    enable_confidence_std: bool = False,
    score_col: str = "anomaly_score",
    score_std_col: str = "anomaly_score_std",
    contributions_col: str = "anomaly_contributions",
    basis_contributions_col: str = "anomaly_basis_contributions",
    severity_col: str = "severity_percentile",
    info_col_name: str = "_dq_info",
) -> DataFrame:
    """Create a DataFrame with null anomaly scores (for empty segments or filtered rows).

    Args:
        df: Input DataFrame
        enable_contributions: Whether to include null contributions column
        enable_confidence_std: Whether to include null confidence/std column
        score_col: Name for the score column
        score_std_col: Name for the standard deviation column
        contributions_col: Name for the contributions column
        basis_contributions_col: Name for the per-basis contributions column
        severity_col: Name for the severity percentile column
        info_col_name: Name for the info struct column (collision-safe UUID name expected).

    Returns:
        DataFrame with null anomaly scores and properly structured info column
    """
    result = df.withColumn(score_col, F.lit(None).cast(DoubleType()))
    if enable_confidence_std:
        result = result.withColumn(score_std_col, F.lit(None).cast(DoubleType()))
    if enable_contributions:
        result = result.withColumn(contributions_col, F.lit(None).cast(MapType(StringType(), DoubleType())))
        result = result.withColumn(basis_contributions_col, F.lit(None).cast(MapType(StringType(), DoubleType())))
    result = result.withColumn(severity_col, F.lit(None).cast(DoubleType()))

    null_anomaly_info = F.lit(None).cast(anomaly_info_struct_schema)

    return result.withColumn(info_col_name, build_dq_info_struct(anomaly=null_anomaly_info))


@dataclass(frozen=True)
class UnseenGroupContext:
    """Where to find the unseen-group verdict, and what it should mean.

    Bundled rather than passed as three more parameters to ``add_info_column``: they are only ever
    meaningful together, and the alternative is a twelve-plus argument signature nobody can read.
    """

    unseen_col: str
    group_key_col: str
    flag_as_violation: bool = False


@dataclass(frozen=True)
class StaleBaselineContext:
    """Where to find the extrapolation verdict for a temporal baseline.

    Bundled for the same reason *UnseenGroupContext* is: the two column names are only meaningful
    together. No ``flag_as_violation`` counterpart, because extrapolating is not a violation -- the score
    is still produced and is still accurate near the boundary.
    """

    stale_col: str
    horizon_col: str


def add_info_column(
    df: DataFrame,
    model_name: str,
    threshold: float,
    *,
    output_columns: ScoringOutputColumns | None = None,
    info_col_name: str | None = None,
    enable_contributions: bool = False,
    enable_confidence_std: bool = False,
    ai_explanation_col: str | None = None,
    unseen: UnseenGroupContext | None = None,
    stale: StaleBaselineContext | None = None,
) -> DataFrame:
    """Add info struct column with anomaly metadata.

    Args:
        df: Scored DataFrame with anomaly_score, prediction, etc.
        model_name: Name of the model used for scoring.
        threshold: Threshold used for row anomaly detection.
        output_columns: Internal column names to read scores, severity, contributions and std
            from, and where to write the info struct. Defaults to the standard names.
        info_col_name: Overrides ``output_columns.info`` when given (collision-safe UUID name).
        enable_contributions: Whether anomaly_contributions are available (0–100 percent).
        enable_confidence_std: Whether anomaly_score_std is available.
        ai_explanation_col: Optional column name carrying the pre-computed AI explanation struct.
            When provided and present on df, it is packaged into _dq_info.
        unseen: Where the unseen-group verdict lives and whether it counts as a violation. None
            means the model is not grouped, so no row is unseen.
        stale: Where the extrapolation verdict lives for a temporal baseline. None means the model has
            no temporal baseline, so no row can be past a horizon.

    Returns:
        DataFrame with info column added.
    """
    output_columns = output_columns or ScoringOutputColumns()
    score_col = output_columns.score
    score_std_col = output_columns.score_std
    contributions_col = output_columns.contributions
    severity_col = output_columns.severity
    info_col_name = info_col_name or output_columns.info

    # Build anomaly info struct
    unseen_col = unseen.unseen_col if unseen else None
    group_key_col = unseen.group_key_col if unseen else None
    flag_unseen_baseline_as_violation = unseen.flag_as_violation if unseen else False
    unseen_expr = F.col(unseen_col) if unseen_col and unseen_col in df.columns else F.lit(False)

    # An unseen group has a null severity, so `severity >= threshold` is null rather than False.
    # Decide it explicitly: flag_unseen_baseline_as_violation says whether "we cannot judge this row"
    # should count as a violation, which is a policy question only the caller can answer.
    is_anomaly = F.when(unseen_expr, F.lit(bool(flag_unseen_baseline_as_violation))).otherwise(
        F.col(severity_col) >= F.lit(threshold)
    )

    anomaly_info_fields = {
        "check_name": F.lit("has_no_row_anomalies"),
        "score": F.round(F.col(score_col), 3),
        "severity_percentile": displayed_severity_expr(F.col(severity_col), threshold),
        "is_anomaly": is_anomaly,
        "threshold": F.lit(threshold),
        "model": F.lit(model_name),
    }

    # Add contributions (null if not requested or not available). Contributions are only
    # surfaced for anomalous rows: SHAP is computed just for rows at or above the threshold
    # (see compute_gated_shap_contributions) and this gate makes the observable contract
    # exact — non-anomalous rows always carry a null map.
    if enable_contributions and contributions_col in df.columns:
        anomaly_info_fields["contributions"] = F.when(
            F.col(severity_col) >= F.lit(threshold), F.col(contributions_col)
        ).otherwise(F.lit(None).cast(MapType(StringType(), DoubleType())))
    else:
        anomaly_info_fields["contributions"] = F.lit(None).cast(MapType(StringType(), DoubleType()))

    # Add confidence_std (null if not requested or not available)
    if enable_confidence_std and score_std_col in df.columns:
        anomaly_info_fields["confidence_std"] = F.col(score_std_col)
    else:
        anomaly_info_fields["confidence_std"] = F.lit(None).cast(DoubleType())

    # Add ai_explanation (null when not requested or column not present)
    if ai_explanation_col and ai_explanation_col in df.columns:
        anomaly_info_fields["ai_explanation"] = F.col(ai_explanation_col)
    else:
        anomaly_info_fields["ai_explanation"] = F.lit(None).cast(ai_explanation_struct_schema)

    # Surface the unseen-group verdict, and the key that was not recognised so the caller can act
    # on it (retrain, or investigate an unexpected dimension value) without re-deriving it.
    anomaly_info_fields["is_new_baseline"] = unseen_expr
    if group_key_col and group_key_col in df.columns:
        anomaly_info_fields["new_baseline_key"] = F.when(unseen_expr, F.col(group_key_col)).otherwise(
            F.lit(None).cast(StringType())
        )
    else:
        anomaly_info_fields["new_baseline_key"] = F.lit(None).cast(StringType())

    # Surface the extrapolation verdict and where the evidence ran out. Both null when the model has no
    # temporal baseline, which is what keeps the struct's meaning unchanged for every existing model.
    # Written as a plain if/else rather than two conditional expressions, matching the group_key_col block
    # above: it narrows *stale* to non-null for the type checker in one place, instead of asserting the
    # narrowing three times at the point of use.
    if stale is not None and stale.stale_col in df.columns:
        anomaly_info_fields["is_stale_baseline"] = F.coalesce(F.col(stale.stale_col), F.lit(False))
        anomaly_info_fields["stale_baseline_horizon"] = (
            F.col(stale.horizon_col) if stale.horizon_col in df.columns else F.lit(None).cast(StringType())
        )
    else:
        anomaly_info_fields["is_stale_baseline"] = F.lit(None).cast(BooleanType())
        anomaly_info_fields["stale_baseline_horizon"] = F.lit(None).cast(StringType())

    # Appended last, matching anomaly_info_struct_schema: the struct below is cast positionally, so this
    # dict's insertion order *is* the field order. Reads oddly far from the contributions it decomposes, and
    # has to stay here regardless.
    #
    # The split rides the same severity gate as those contributions. Gating it separately could publish a
    # split for a row whose column shares are null, which reads as evidence about a row the model declined
    # to explain.
    basis_col = output_columns.basis_contributions
    if enable_contributions and basis_col in df.columns:
        anomaly_info_fields["basis_contributions"] = F.when(
            F.col(severity_col) >= F.lit(threshold), F.col(basis_col)
        ).otherwise(F.lit(None).cast(MapType(StringType(), DoubleType())))
    else:
        anomaly_info_fields["basis_contributions"] = F.lit(None).cast(MapType(StringType(), DoubleType()))

    anomaly_info = F.struct(*[value.alias(key) for key, value in anomaly_info_fields.items()]).cast(
        anomaly_info_struct_schema
    )
    return df.withColumn(info_col_name, build_dq_info_struct(anomaly=anomaly_info))


def add_severity_percentile_column(
    df: DataFrame,
    *,
    score_col: str,
    severity_col: str,
    quantile_points: list[tuple[float, float]],
) -> DataFrame:
    """Add a severity percentile column: linear interpolation up to p95, then an exponential tail.

    Args:
        df: DataFrame with anomaly score column.
        score_col: Column name containing anomaly scores.
        severity_col: Output column name for severity percentile (0–100).
        quantile_points: Ordered list of (percentile, score) points.

    Returns:
        DataFrame with severity percentile column added.
    """
    if not quantile_points:
        return df.withColumn(severity_col, F.lit(None).cast(DoubleType()))

    points = sorted(quantile_points, key=lambda p: p[0])
    expr = _piecewise_severity_expr(F.col(score_col), [(p, F.lit(float(q))) for p, q in points])
    return df.withColumn(severity_col, expr)


def _tail_severity_expr(score_expr: Column, anchor: Column, rate: Column) -> Column:
    """Severity above the p95 knot, as ``100 - 5 * 5**-u`` with ``u = (score - q95) / (q99 - q95)``.

    Interpolating linearly in *score* space is the wrong shape for a score quantile function, which is
    convex in the tail, and it put the cut for "severity 98" above the true 98th percentile. Measured
    against the training distribution itself, so with the grid as the only variable, threshold 98 flagged
    1.4 to 1.6% of rows against the 2% it promises, threshold 99.5 flagged 0.01 to 0.03% against 0.5%, and
    threshold 99.9 flagged nothing at all. Interpolating the tail *probability* instead, which is what a
    percentile is, gives 1.85 to 2.11% and 0.43 to 0.59% on the same four distributions.

    Exact at both anchors: *u* of 0 gives 95 and *u* of 1 gives 99. So no severity at or below 95 moves,
    and p99 stays a fixed point, which is what makes the default configuration byte-identical.

    It asymptotes to 100 rather than reaching it, which is deliberate. The previous expression clamped
    every score past the training maximum to severity exactly 100; on the correlation-aware detector that
    was 20% of a scored batch on average and, for one entity, all of it. Those are the rows the docs tell
    you to order by severity, and they were unrankable.

    Args:
        score_expr: The score to map.
        anchor: The score at *TAIL_ANCHOR_PERCENTILE*.
        rate: The score at *TAIL_RATE_PERCENTILE*, which sets how fast severity approaches 100.
    """
    span = rate - anchor
    head_tail_probability = 100.0 - TAIL_ANCHOR_PERCENTILE
    base = head_tail_probability / (100.0 - TAIL_RATE_PERCENTILE)
    # A degenerate tail is not handled here: this function has only the two anchors, and the sensible
    # fallback needs the knots above them. *_piecewise_severity_expr* selects between the two.
    return F.lit(100.0) - F.lit(head_tail_probability) * F.pow(F.lit(base), -(score_expr - anchor) / span)


def _linear_severity_chain(score_expr: Column, points: list[tuple[float, Column]]) -> Column:
    """Piecewise-linear severity over *points*, clamped at both ends.

    The behaviour that predates the exponential tail, kept as a named function because it is now needed in
    two places: for the knots at or below p95, and as the fallback when the tail has no width to fit.
    """
    prev_p, prev_q = points[0]
    expr = F.when(score_expr <= prev_q, F.lit(float(prev_p)))

    for current_p, current_q in points[1:]:
        span = current_q - prev_q
        # A degenerate segment (equal bounds) would divide by zero. It means every score in this
        # band sits on one point, so the upper percentile is the answer outright.
        interpolated = F.when(span == F.lit(0.0), F.lit(float(current_p))).otherwise(
            F.lit(float(prev_p)) + ((score_expr - prev_q) * F.lit(float(current_p) - float(prev_p)) / span)
        )
        expr = expr.when(score_expr <= current_q, interpolated)
        prev_p, prev_q = current_p, current_q

    return expr.otherwise(F.lit(float(prev_p)))


def _piecewise_severity_expr(score_expr: Column, points: list[tuple[float, Column]]) -> Column:
    """Map a score onto 0–100: linear interpolation up to p95, then an exponential tail.

    The score bounds are Columns rather than floats so the same interpolation serves both the
    global calibration, where each bound is a literal, and per-group calibration, where each
    bound is a column read from a broadcast lookup of that row's group.

    Above p95 the knots are too sparse for linear interpolation to honour a threshold, so that range is
    handled by *_tail_severity_expr* instead. Both anchors it needs are ordinary knots, so nothing
    extra is persisted and a model trained before this existed is corrected simply by being scored.

    Args:
        score_expr: The score to map.
        points: ``(percentile, score bound)`` pairs, ordered by percentile.
    """
    by_percentile = dict(points)
    anchor = by_percentile.get(TAIL_ANCHOR_PERCENTILE)
    rate = by_percentile.get(TAIL_RATE_PERCENTILE)
    null_guard = F.when(score_expr.isNull(), F.lit(None).cast(DoubleType()))

    # A caller supplying its own points need not include the two anchors. Without them there is no tail to
    # fit, so every point stays a knot and the behaviour is the one that predates the tail.
    if anchor is None or rate is None:
        return null_guard.otherwise(_linear_severity_chain(score_expr, points))

    head = [(p, q) for p, q in points if p <= TAIL_ANCHOR_PERCENTILE]
    # Above the anchor, two shapes. Normally the exponential tail. But when p95 and p99 sit on the same
    # score there is no width to interpolate a tail probability over, and the alternative -- pinning every
    # higher score to 95 -- makes every threshold between 95 and 100 unreachable and leaves those rows
    # unordered. So fall back to the plain linear chain across the remaining knots, which is exactly what
    # the numpy counterpart in explainability.py does. The two must agree: that function gates whether a
    # row gets SHAP inside the scoring UDF, so a disagreement drops contributions from flagged rows.
    above_anchor = [(p, q) for p, q in points if p >= TAIL_ANCHOR_PERCENTILE]
    tail = F.when(rate - anchor <= F.lit(0.0), _linear_severity_chain(score_expr, above_anchor)).otherwise(
        _tail_severity_expr(score_expr, anchor, rate)
    )

    return null_guard.otherwise(F.when(score_expr <= anchor, _linear_severity_chain(score_expr, head)).otherwise(tail))


def add_baseline_severity_percentile_column(
    df: DataFrame,
    *,
    score_col: str,
    severity_col: str,
    baseline_by: list[str],
    group_quantile_points: dict[str, list[tuple[float, float]]],
    fallback_quantile_points: list[tuple[float, float]],
    group_key_col: str | None = None,
) -> DataFrame:
    """Add a severity percentile calibrated against each row's own group.

    A raw anomaly score is not comparable across groups: severity is a percentile of a score
    distribution, and each group has its own. Calibrating per group is what makes "severity 97"
    mean the same thing in a high-volume group as in a quiet one.

    Implemented as a broadcast join of a ``(group key, p00 … p100)`` lookup plus one piecewise
    expression over those columns — deliberately *not* a nested
    ``when(group_key == lit(k), <interpolation>)`` chain, which at 90 groups and 11 points is
    around a thousand branches of generated code and blows up compilation.

    Groups absent from *group_quantile_points* fall back to global calibration. The caller separately
    nulls scores for genuinely unseen groups. When *group_key_col* is supplied, reuse and preserve
    that already computed identity rather than evaluating the raw grouping columns again.
    """
    if not group_quantile_points:
        return add_severity_percentile_column(
            df, score_col=score_col, severity_col=severity_col, quantile_points=fallback_quantile_points
        )

    knots = group_severity_knots(group_quantile_points, fallback_quantile_points)
    percentiles = knots.percentiles
    occupied_names = set(df.columns)

    owns_group_key = group_key_col is None
    group_key_col = group_key_col or reserve_temporary_column("__dqx_severity_group_key", occupied_names)
    occupied_names.add(group_key_col)
    quantile_cols = {
        p: reserve_temporary_column(f"__dqx_group_q{int(p * 100):05d}", occupied_names) for p in percentiles
    }
    if owns_group_key:
        df = df.withColumn(group_key_col, baseline_key_column(baseline_by))

    schema = StructType(
        [StructField(group_key_col, StringType(), False)]
        + [StructField(quantile_cols[p], DoubleType(), True) for p in percentiles]
    )
    # Gaps are already filled from the global curve, so the coalesce below only covers rows whose group has
    # no curve at all. The attribution gate resolves curves through the same helper.
    rows = [(key, *bounds) for key, bounds in knots.groups.items()]
    lookup_df = df.sparkSession.createDataFrame(rows, schema=schema)

    df = df.join(F.broadcast(lookup_df), on=group_key_col, how="left")

    bounds = [
        (p, F.coalesce(F.col(quantile_cols[p]), F.lit(fallback))) for p, fallback in zip(percentiles, knots.fallback)
    ]
    df = df.withColumn(severity_col, _piecewise_severity_expr(F.col(score_col), bounds))

    temporary_columns = [*quantile_cols.values()]
    if owns_group_key:
        temporary_columns.append(group_key_col)
    return df.drop(*temporary_columns)


#: Above this many known group keys, membership is tested with a broadcast anti-join rather than
#: an `isin` list. An `isin` of thousands of literals bloats the query plan.
_MAX_ISIN_GROUP_KEYS = 200


#: How far past the fitted window a row may sit before its expectation is called extrapolation, as a
#: multiple of the training span. One span is deliberately early: measured, false flags one window out
#: are 3.4% against 2.8% at the boundary, so the flag fires while the score is still good. That is the
#: point of a warning. It becomes worth acting on further out, where the same measurement gives 6.4% at
#: five windows and 89.6% at twenty-five.
STALE_HORIZON_SPANS = 1.0


def mark_stale_baselines(
    df: DataFrame,
    baseline_over_time: str,
    temporal_window: dict[str, float],
    *,
    stale_col: str,
    horizon_col: str,
) -> DataFrame:
    """Add a boolean *stale_col*, True where the row's timestamp is more than one window span outside the
    fitted window, on either side.

    Also adds *horizon_col*, the horizon on the row's side rendered as a timestamp string, so a caller
    reading ``_dq_info`` learns *when* the evidence ran out rather than only that it did. Actionable
    without re-deriving it. The expected level outside the window is a linear extrapolation of the
    fitted trend.

    The score is deliberately left alone. An unseen group cannot be judged at all, because no baseline
    for it exists; a future timestamp can be, because the expectation is a function of time and does
    extrapolate. The flag reports that it is extrapolating, and the accompanying horizon says from where.

    Returns *df* unchanged when the model has no temporal baseline, which keeps the ungrouped and
    non-temporal paths free of any extra columns.
    """
    t_min = temporal_window.get("t_min")
    t_max = temporal_window.get("t_max")
    if not baseline_over_time or t_min is None or t_max is None:
        return df

    span = max(float(t_max) - float(t_min), 1.0)
    # Both sides of the window, with the same one-span grace. Scoring a fresh batch just after training is
    # the normal case and stays unflagged; rows far before the window extrapolate the trend backwards and
    # are flagged exactly as rows far after it are.
    lower_epoch = float(t_min) - STALE_HORIZON_SPANS * span
    upper_epoch = float(t_max) + STALE_HORIZON_SPANS * span
    row_seconds = temporal_axis_seconds(df, baseline_over_time)
    calendar_axis = isinstance(time_column_type(df, baseline_over_time), (DateType, TimestampNTZType))

    def render(epoch: float) -> Column:
        if calendar_axis:
            # Calendar values have no session time zone. Render on the same axis used
            # by fitting, rather than displaying a shifted absolute timestamp.
            return F.lit("1970-01-01 00:00:00").cast(TimestampNTZType()) + F.make_dt_interval(secs=F.lit(epoch))
        return F.lit(epoch).cast(TimestampType())

    before_window = row_seconds < F.lit(lower_epoch)
    return df.withColumn(
        # A null timestamp is not stale: it has no position to be past the horizon, and the temporal
        # feature already fell back to zero for it. Calling it stale would blame the wrong thing.
        stale_col,
        F.coalesce(before_window | (row_seconds > F.lit(upper_epoch)), F.lit(False)),
    ).withColumn(
        # The edge on the row's own side: where the evidence ran out in the direction it extrapolates.
        horizon_col,
        F.when(F.coalesce(before_window, F.lit(False)), render(lower_epoch))
        .otherwise(render(upper_epoch))
        .cast(StringType()),
    )


def mark_unseen_baselines(
    df: DataFrame,
    baseline_by: list[str],
    known_group_keys: list[str],
    *,
    unseen_col: str,
    group_key_col: str,
) -> DataFrame:
    """Add a boolean *unseen_col*, True where the row's group was absent from training.

    Both categorical encoders mishandle an unseen value, in opposite directions, and neither
    tells the caller:

    - One-hot emits all zeros. Because each one-hot column is 0 for most training rows, an
      all-zeros row looks like the majority on *every* axis, so axis-aligned splits cannot see
      that no category is set at all. Result: a false negative — the most normal-looking score
      in the table.
    - Frequency encoding coalesces the miss to 0.0, which sits *below every frequency seen in
      training*. Result: a false positive, a fabricated extreme. This is the branch taken above
      the cardinality threshold, so it is the one that fires on wide groupings.

    Either way the score is not meaningful, so the honest answer is to flag it rather than emit a
    number. Uses ``isin`` for a modest number of known keys and a broadcast left-join for many,
    since an ``isin`` over thousands of literals bloats the query plan.
    """
    if not baseline_by:
        return df.withColumn(unseen_col, F.lit(False)).withColumn(group_key_col, F.lit(None).cast(StringType()))

    df = df.withColumn(group_key_col, baseline_key_column(baseline_by))

    if not known_group_keys:
        # A grouped model with no recorded groups cannot judge membership; treating every row as
        # unseen would null the whole frame, so trust the score instead.
        return df.withColumn(unseen_col, F.lit(False))

    if len(known_group_keys) <= _MAX_ISIN_GROUP_KEYS:
        return df.withColumn(unseen_col, ~F.col(group_key_col).isin(known_group_keys))

    known_col = reserve_temporary_column("__dqx_known_group_key", set(df.columns))
    known_df = df.sparkSession.createDataFrame(
        [(key,) for key in known_group_keys],
        schema=StructType([StructField(known_col, StringType(), False)]),
    )
    joined = df.join(F.broadcast(known_df), F.col(group_key_col) == F.col(known_col), "left")
    return joined.withColumn(unseen_col, F.col(known_col).isNull()).drop(known_col)


def null_out_unseen_baseline_scores(
    df: DataFrame,
    *,
    unseen_col: str,
    score_col: str,
    severity_col: str,
    contributions_col: str | None,
    score_std_col: str | None,
) -> DataFrame:
    """Null the score, severity and contributions of unseen-group rows, in place.

    Deliberately not routed through ``create_null_scored_dataframe``: that builds the anomaly
    struct as ``lit(None).cast(schema)``, a wholly null struct, which cannot carry
    ``is_new_baseline``. Overwriting the individual columns keeps the struct intact so the flag
    survives to the caller.

    The attribution gate (*AttributionGate* in explainability.py) relies on this: it never computes
    contributions for an unseen group's rows, because they are nulled here whatever the configuration.
    """
    unseen = F.col(unseen_col)
    df = df.withColumn(score_col, F.when(unseen, F.lit(None).cast(DoubleType())).otherwise(F.col(score_col)))
    df = df.withColumn(severity_col, F.when(unseen, F.lit(None).cast(DoubleType())).otherwise(F.col(severity_col)))
    if contributions_col and contributions_col in df.columns:
        df = df.withColumn(
            contributions_col,
            F.when(unseen, F.lit(None).cast(MapType(StringType(), DoubleType()))).otherwise(F.col(contributions_col)),
        )
    if score_std_col and score_std_col in df.columns:
        df = df.withColumn(
            score_std_col, F.when(unseen, F.lit(None).cast(DoubleType())).otherwise(F.col(score_std_col))
        )
    return df


def create_udf_schema(enable_contributions: bool) -> StructType:
    """Create schema for scoring UDF output.

    The anomaly_score is used internally for populating _dq_info (array of structs).
    After merge, first check's anomaly info is at _dq_info[0].anomaly; check _dq_info[0].anomaly.is_anomaly for status.

    Args:
        enable_contributions: Whether to include contributions field

    Returns:
        StructType schema for the UDF output
    """
    schema_fields = [
        StructField("anomaly_score", DoubleType(), True),
    ]
    if enable_contributions:
        schema_fields.append(StructField("anomaly_contributions", MapType(StringType(), DoubleType()), True))
        # Rides with the contributions rather than behind a flag of its own: it is derived from the very
        # attribution that *enable_contributions* pays for, so it costs nothing extra once that is on and
        # there is nothing to switch off independently.
        schema_fields.append(StructField("anomaly_basis_contributions", MapType(StringType(), DoubleType()), True))
    return StructType(schema_fields)


def check_reserved_row_id_columns(df: DataFrame) -> None:
    """Raise if DataFrame has reserved _dqx_row_id / __dqx_row_id columns."""
    reserved_prefixes = ("_dqx_row_id", "__dqx_row_id")
    for col_name in df.columns:
        if col_name.startswith(reserved_prefixes) or col_name == "_dqx_row_id":
            raise InvalidParameterError(
                f"Input DataFrame must not contain reserved column '{col_name}'. "
                "Rename or drop this column before running the anomaly check."
            )


def join_filtered_results_back(
    df: DataFrame,
    result: DataFrame,
    merge_columns: list[str],
    score_col: str,
    info_col: str,
) -> DataFrame:
    """Left-join scored result onto df so every input row is preserved.

    Rows that were scored get score/info; rows that were not (e.g. filtered out by
    row_filter) get null. merge_columns (e.g. row_id) must exist on both df and result.
    """
    score_cols_to_join = [score_col, info_col]
    scored_subset = result.select(*merge_columns, *score_cols_to_join)

    agg_exprs = [
        F.max(score_col).alias(score_col),
        # max_by returns null when every score in the group is null, which would throw away the
        # info struct for rows that are deliberately unscored — an unseen group carries a null
        # score but still has is_new_baseline to report. Fall back to any non-null info in that case.
        F.coalesce(F.max_by(info_col, score_col), F.first(info_col, ignorenulls=True)).alias(info_col),
    ]
    scored_subset_unique = scored_subset.groupBy(*merge_columns).agg(*agg_exprs)

    return df.join(scored_subset_unique, on=merge_columns, how="left")


def apply_row_filter(df: DataFrame, row_filter: str | None) -> DataFrame:
    """Return only rows that match row_filter for scoring; if no filter, return df unchanged.

    row_filter is a SQL expression (e.g. \"region = 'US'\"). Only these rows are run
    through anomaly detection; elsewhere we join results back so output has same row count.
    """
    return df.filter(safe_filter_expr(row_filter)) if row_filter else df
