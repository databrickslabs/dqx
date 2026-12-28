"""Single-model anomaly scoring (distributed UDF and driver-local)."""

import uuid

import cloudpickle
import numpy as np
import pandas as pd
from pyspark.sql import DataFrame
from pyspark.sql.functions import col, pandas_udf
from pyspark.sql.types import StructType

from databricks.labs.dqx.anomaly.feature_prep import (
    apply_feature_engineering_with_row_passthrough,
    collect_scoring_rows,
    prepare_feature_metadata,
    scoring_udf_inputs,
    split_baseline_keys,
)
from databricks.labs.dqx.anomaly.model_loader import load_and_validate_model
from databricks.labs.dqx.anomaly.model_registry import AnomalyModelRecord
from databricks.labs.dqx.anomaly.scoring_utils import create_udf_schema
from databricks.labs.dqx.anomaly.scoring_config import ScoringOutputColumns
from databricks.labs.dqx.anomaly.explainability import (
    AttributionGate,
    RowContributions,
    compute_gated_shap_contributions,
)
from databricks.labs.dqx.anomaly.feature_naming import AttributionKeys
from databricks.labs.dqx.utils import quote_column_name


def create_scoring_udf(
    model_bytes: bytes,
    engineered_feature_cols: list[str],
    schema: StructType,
):
    """Create pandas UDF for distributed scoring."""

    @pandas_udf(schema)  # type: ignore[call-overload]
    def predict_udf(*cols: pd.Series) -> pd.DataFrame:
        model_local = cloudpickle.loads(model_bytes)
        feature_matrix = pd.concat(cols, axis=1)
        feature_matrix.columns = engineered_feature_cols
        scores = -model_local.score_samples(feature_matrix)
        return pd.DataFrame({"anomaly_score": scores})

    return predict_udf


def create_scoring_udf_with_contributions(
    model_bytes: bytes,
    engineered_feature_cols: list[str],
    schema: StructType,
    quantile_points: list[tuple[float, float]] | None = None,
    threshold: float | None = None,
    keys: AttributionKeys | None = None,
    gate: AttributionGate | None = None,
    *,
    with_baseline_keys: bool = False,
):
    """Create pandas UDF for distributed scoring with SHAP contributions.

    When *quantile_points* and *threshold* are provided, SHAP runs only for rows whose
    severity reaches the threshold (contributions are only surfaced for anomalous rows);
    other rows get a null contributions map.
    With *with_baseline_keys*, the UDF receives each row's group key as one argument after the features,
    and the gate admits each row on its own group's severity curve.
    """

    @pandas_udf(schema)  # type: ignore[call-overload]
    def predict_with_shap_udf(*cols: pd.Series) -> pd.DataFrame:
        model_local = cloudpickle.loads(model_bytes)
        feature_series, baseline_keys = split_baseline_keys(cols, with_baseline_keys)
        feature_matrix = pd.concat(feature_series, axis=1)
        feature_matrix.columns = engineered_feature_cols
        scores = -model_local.score_samples(feature_matrix)

        contributions = compute_gated_shap_contributions(
            [model_local],
            feature_matrix,
            engineered_feature_cols,
            scores,
            quantile_points,
            threshold,
            keys,
            gate,
            baseline_keys,
        )

        return pd.DataFrame({"anomaly_score": scores, **contributions.as_columns()})

    return predict_with_shap_udf


def score_with_sklearn_model(
    model_uri: str,
    df: DataFrame,
    feature_cols: list[str],
    feature_metadata_json: str,
    merge_columns: list[str],
    enable_contributions: bool = False,
    *,
    model_record: AnomalyModelRecord,
    quantile_points: list[tuple[float, float]] | None = None,
    threshold: float | None = None,
    output_columns: ScoringOutputColumns | None = None,
    gate: AttributionGate | None = None,
) -> DataFrame:
    """Score DataFrame using scikit-learn model with distributed pandas UDF.

    The original row rides through feature engineering inside a struct column and is
    restored after scoring, so scores are attached in the same pass — no join back onto
    the caller's DataFrame (which would recompute the source and shuffle on the row id).
    """
    sklearn_model = load_and_validate_model(model_uri, model_record)
    column_infos, feature_metadata = prepare_feature_metadata(feature_metadata_json)
    frame = apply_feature_engineering_with_row_passthrough(
        df, feature_cols, merge_columns, column_infos, feature_metadata
    )
    key_col = gate.key_column(frame.baseline_key_col) if enable_contributions and gate is not None else None

    engineered_feature_cols = feature_metadata.engineered_feature_names
    model_bytes = cloudpickle.dumps(sklearn_model)

    schema = create_udf_schema(enable_contributions)
    if enable_contributions:
        # Blocks are a pure function of the persisted metadata, so they are built once here and closed
        # over rather than rebuilt per partition.
        predict_udf = create_scoring_udf_with_contributions(
            model_bytes,
            engineered_feature_cols,
            schema,
            quantile_points=quantile_points,
            threshold=threshold,
            keys=AttributionKeys.from_metadata(feature_metadata),
            gate=gate,
            with_baseline_keys=key_col is not None,
        )
    else:
        predict_udf = create_scoring_udf(model_bytes, engineered_feature_cols, schema)

    scores_col = f"__dqx_scores_{uuid.uuid4().hex}"
    scored_df = frame.engineered_df.withColumn(
        scores_col,
        predict_udf(*[col(quote_column_name(c)) for c in scoring_udf_inputs(engineered_feature_cols, key_col)]),
    )
    aliases = (output_columns or ScoringOutputColumns()).result_aliases(enable_contributions)
    return scored_df.select(
        f"{frame.original_row_col}.*", *[col(f"{scores_col}.{name}").alias(alias) for name, alias in aliases.items()]
    )


def score_with_sklearn_model_local(
    model_uri: str,
    df: DataFrame,
    feature_cols: list[str],
    feature_metadata_json: str,
    merge_columns: list[str],
    enable_contributions: bool = False,
    *,
    model_record: AnomalyModelRecord,
    quantile_points: list[tuple[float, float]] | None = None,
    threshold: float | None = None,
    output_columns: ScoringOutputColumns | None = None,
    gate: AttributionGate | None = None,
) -> DataFrame:
    """Score DataFrame using scikit-learn model locally on the driver."""
    sklearn_model = load_and_validate_model(model_uri, model_record)
    column_infos, feature_metadata = prepare_feature_metadata(feature_metadata_json)
    frame = apply_feature_engineering_with_row_passthrough(
        df, feature_cols, merge_columns, column_infos, feature_metadata
    )
    key_col = gate.key_column(frame.baseline_key_col) if enable_contributions and gate is not None else None

    engineered_feature_cols = feature_metadata.engineered_feature_names
    collected = collect_scoring_rows(frame, engineered_feature_cols, key_col)
    # An empty input (a row_filter matching nothing, an empty batch) has nothing to score; sklearn refuses a
    # zero-row matrix, so it is skipped and an empty result with the same schema comes back.
    scores = -sklearn_model.score_samples(collected.feature_matrix) if collected.original_rows else np.empty(0)

    result = {frame.original_row_col: collected.original_rows, "anomaly_score": scores.tolist()}

    if enable_contributions and not collected.original_rows:
        result.update(RowContributions(by_column=[], by_basis=[]).as_columns())
    elif enable_contributions:
        contributions = compute_gated_shap_contributions(
            [sklearn_model],
            collected.feature_matrix,
            engineered_feature_cols,
            scores,
            quantile_points=quantile_points,
            threshold=threshold,
            keys=AttributionKeys.from_metadata(feature_metadata),
            gate=gate,
            baseline_keys=collected.baseline_keys,
        )
        result.update(contributions.as_columns())

    scored_df = df.sparkSession.createDataFrame(
        list(zip(*result.values(), strict=True)),
        schema=StructType(
            [frame.engineered_df.schema[frame.original_row_col], *create_udf_schema(enable_contributions).fields]
        ),
    )
    aliases = (output_columns or ScoringOutputColumns()).result_aliases(enable_contributions)
    return scored_df.select(f"{frame.original_row_col}.*", *[col(name).alias(alias) for name, alias in aliases.items()])
