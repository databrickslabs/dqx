"""Prepare feature metadata and apply feature engineering for anomaly scoring."""

import collections.abc
import uuid
from typing import NamedTuple, cast

import numpy as np
import pandas as pd
import pyspark.sql.functions as F
from pyspark.sql import DataFrame

from databricks.labs.dqx.anomaly.transformers import (
    ColumnTypeInfo,
    SparkFeatureMetadata,
    apply_feature_engineering_from_metadata,
    reconstruct_column_infos,
)
from databricks.labs.dqx.anomaly.segment_utils import allocate_baseline_key_column
from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.utils import quote_column_name


class ScoringFrame(NamedTuple):
    """A frame ready for scoring, and the internal columns a scorer reads off it."""

    engineered_df: DataFrame
    """The engineered features, with the original row and the group key carried alongside."""
    original_row_col: str
    """The struct column holding the original row, restored after scoring."""
    baseline_key_col: str | None
    """The column holding each row's group key; None for a model without *baseline_by*."""


def collect_feature_matrix(df: DataFrame, columns: list[str]) -> pd.DataFrame:
    """Collect literal feature columns in their model-defined order."""
    return cast(pd.DataFrame, df.select(*[F.col(quote_column_name(name)) for name in columns]).toPandas())


def prepare_feature_metadata(feature_metadata_json: str) -> tuple[list[ColumnTypeInfo], SparkFeatureMetadata]:
    """Load and prepare feature metadata from JSON."""
    feature_metadata = SparkFeatureMetadata.from_json(feature_metadata_json)
    column_infos = reconstruct_column_infos(feature_metadata)
    return column_infos, feature_metadata


def scoring_input_columns(
    feature_cols: collections.abc.Iterable[str],
    merge_columns: collections.abc.Iterable[str],
    feature_metadata: SparkFeatureMetadata,
    passthrough_columns: collections.abc.Iterable[str] | None = None,
) -> list[str]:
    """The columns the scoring transform must be handed, in the order it expects them.

    A comparison basis is not a feature, but it is still *read*: the grouping columns say what a metric is
    compared against and the time column is the axis it is measured along, so both have to survive the
    narrowing even though feature engineering drops them again before the model sees anything. Leaving
    either off does not degrade the score, it fails the query outright on an unresolved column.

    Deduplicated while preserving order, since a column may legitimately appear in more than one role.
    """
    time_cols = [feature_metadata.baseline_over_time] if feature_metadata.baseline_over_time else []
    return list(
        dict.fromkeys(
            [
                *feature_cols,
                *feature_metadata.baseline_by,
                *time_cols,
                *merge_columns,
                *(passthrough_columns or []),
            ]
        )
    )


def apply_feature_engineering_for_scoring(
    df: DataFrame,
    feature_cols: list[str],
    merge_columns: list[str],
    column_infos: list[ColumnTypeInfo],
    feature_metadata: SparkFeatureMetadata,
    passthrough_columns: list[str] | None = None,
    baseline_key_col: str | None = None,
) -> DataFrame:
    """Apply feature engineering to DataFrame for scoring.

    Note: the internal row identifier must exist in the DataFrame as it is required for
    joining results back in row_filter cases. *passthrough_columns* are carried through
    the transformation untouched (feature engineering preserves columns it does not know
    about). *baseline_key_col*, when given, names the column that receives each row's group
    key for a grouped model; it survives on the engineered frame.
    """
    missing_cols = [c for c in merge_columns if c not in df.columns]
    if missing_cols:
        raise InvalidParameterError(
            f"Internal row identifier {missing_cols} not found in DataFrame. "
            f"Available columns: {df.columns}. "
            "Ensure the anomaly check is applied to the same DataFrame instance."
        )

    cols_to_select = scoring_input_columns(feature_cols, merge_columns, feature_metadata, passthrough_columns)

    engineered_df, _ = apply_feature_engineering_from_metadata(
        df.select(*[F.col(quote_column_name(c)) for c in cols_to_select]),
        feature_metadata,
        column_infos=column_infos,
        baseline_key_col=baseline_key_col,
    )

    return engineered_df


def apply_feature_engineering_with_row_passthrough(
    df: DataFrame,
    feature_cols: list[str],
    merge_columns: list[str],
    column_infos: list[ColumnTypeInfo],
    feature_metadata: SparkFeatureMetadata,
) -> ScoringFrame:
    """Apply feature engineering while carrying every original column through unchanged.

    Feature engineering mutates feature columns in place (imputation, encodings) and drops
    some of them (e.g. datetime), so scorers used to re-join scores onto the caller's
    DataFrame to restore the original rows — recomputing the source a second time and
    shuffling on a non-deterministic row id. Instead, pack the pristine original row into a
    collision-proof struct column that rides through the transformation untouched; after
    scoring, selecting ``<struct>.*`` restores the exact original columns without a join.

    For a grouped model, feature engineering also computes each row's group key, with the expression
    scoring later uses to pick the row's severity curve, so the scorer can gate attribution on that
    same curve without evaluating the key again.

    Returns:
        A *ScoringFrame*: the engineered DataFrame, the struct column holding the original row, and
        the column holding each row's group key (None for a model without *baseline_by*).
    """
    original_row_col = f"__dqx_orig_{uuid.uuid4().hex}"
    packed = df.withColumn(original_row_col, F.struct(*[F.col(quote_column_name(c)) for c in df.columns]))
    baseline_key_col = (
        allocate_baseline_key_column([*packed.columns, *feature_metadata.engineered_feature_names])
        if feature_metadata.baseline_by
        else None
    )
    engineered_df = apply_feature_engineering_for_scoring(
        packed,
        feature_cols,
        merge_columns,
        column_infos,
        feature_metadata,
        passthrough_columns=[original_row_col],
        baseline_key_col=baseline_key_col,
    )
    return ScoringFrame(engineered_df, original_row_col, baseline_key_col)


def scoring_udf_inputs(engineered_feature_cols: list[str], key_col: str | None) -> list[str]:
    """The columns a scorer hands to scoring: every feature in model order, then the group key if gated by it."""
    return [*engineered_feature_cols, key_col] if key_col else list(engineered_feature_cols)


def split_baseline_keys(
    cols: collections.abc.Sequence[pd.Series], with_baseline_keys: bool
) -> tuple[collections.abc.Sequence[pd.Series], np.ndarray | None]:
    """Separate the trailing group-key argument of a scoring UDF from its feature arguments."""
    if not with_baseline_keys:
        return cols, None
    return cols[:-1], cols[-1].to_numpy(dtype=object)


class CollectedScoringRows(NamedTuple):
    """A frame collected to the driver for scoring there."""

    original_rows: list[object]
    """Each original row, in Spark's Python representation."""
    feature_matrix: pd.DataFrame
    """The engineered features of the same rows, in model order."""
    baseline_keys: np.ndarray | None
    """The group key of each row, when the attribution gate needs it."""


def collect_scoring_rows(
    frame: ScoringFrame, engineered_feature_cols: list[str], key_col: str | None
) -> CollectedScoringRows:
    """Collect every original row beside its features, and its group key when the gate needs it.

    The original row is restored from the same collection that scores it: joining back by a generated row
    ID would evaluate the input a second time, where repartitioning can assign the same ID to a different
    row. Only features cross the pandas boundary, so original nested values, nulls and timestamps keep
    Spark's Python representation for an exact schema round trip.

    Args:
        frame: The engineered frame, as *apply_feature_engineering_with_row_passthrough* returns it.
        engineered_feature_cols: The model's features, in model order.
        key_col: The group-key column to collect too, or None.

    Returns:
        The collected original rows, their feature matrix, and their group keys when *key_col* is given.
    """
    rows = frame.engineered_df.select(
        *[
            F.col(quote_column_name(name))
            for name in (frame.original_row_col, *scoring_udf_inputs(engineered_feature_cols, key_col))
        ]
    ).collect()
    feature_count = len(engineered_feature_cols)
    return CollectedScoringRows(
        original_rows=[row[0] for row in rows],
        feature_matrix=pd.DataFrame.from_records(
            [row[1 : 1 + feature_count] for row in rows], columns=engineered_feature_cols
        ),
        baseline_keys=np.array([row[-1] for row in rows], dtype=object) if key_col else None,
    )
