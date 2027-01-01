"""Type definitions for row anomaly detection module.

Contains:
- Type protocols for duck typing (TrainedModel, MLflowSignature)
- Immutable data classes for training results and context
"""

from dataclasses import dataclass
from typing import Any, Protocol, runtime_checkable

import numpy as np
import pandas as pd
from pyspark.sql import DataFrame, SparkSession
from sklearn.pipeline import Pipeline

from databricks.labs.dqx.anomaly.transformers import SparkFeatureMetadata
from databricks.labs.dqx.config import AnomalyParams


@runtime_checkable
class TrainedModel(Protocol):
    """Protocol for trained sklearn-compatible models.

    Any object with predict, decision_function, and fit methods satisfies this protocol.
    Uses sklearn naming convention where input features are passed as 'data'.
    """

    def predict(self, data: pd.DataFrame) -> np.ndarray:
        """Predict anomaly labels (-1 for anomaly, 1 for normal)."""

    def decision_function(self, data: pd.DataFrame) -> np.ndarray:
        """Return anomaly scores (lower = more anomalous)."""

    def fit(self, data: pd.DataFrame) -> "TrainedModel":
        """Fit the model on training data."""


class MLflowSignature(Protocol):
    """Protocol for MLflow model signatures."""

    inputs: Any
    outputs: Any


@dataclass(frozen=True)
class ScoreCalibration:
    """Explicit training calibration, independent of feature transformation metadata."""

    global_quantiles: dict[str, float]
    group_quantiles: dict[str, dict[str, float]]
    known_group_keys: tuple[str, ...]


@dataclass(frozen=True)
class TrainingResult:
    """Result of single model training."""

    model_uri: str
    run_id: str | None
    hyperparams: dict[str, Any]
    validation_metrics: dict[str, float]
    calibration: ScoreCalibration
    feature_metadata: SparkFeatureMetadata
    ensemble_size: int
    algorithm: str


@dataclass(frozen=True)
class EnsembleTrainingResult:
    """Result of ensemble training."""

    model_uris: list[str]
    models: list[Pipeline]
    hyperparams: dict[str, Any]
    aggregated_metrics: dict[str, float]
    calibration: ScoreCalibration
    feature_metadata: SparkFeatureMetadata


@dataclass(frozen=True)
class AnomalyTrainingContext:
    """Context containing all inputs needed for training.

    ``baseline_by`` names the columns each metric is judged against, and ``baseline_over_time`` the
    column it is judged along. Both are expressed as features on a single model, so neither the group
    count nor the length of history ever decides how many models are trained.
    """

    spark: SparkSession
    df: DataFrame
    df_filtered: DataFrame
    model_name: str
    registry_table: str
    columns: list[str]
    params: AnomalyParams
    exclude_columns: list[str] | None
    auto_discovery_used: bool
    baseline_by: list[str] | None = None
    # Which kind of data the user says this is, which selects the detector. None means "distribution",
    # i.e. exactly the behaviour that predates this option. Appended last:
    # a defaulted field cannot precede a non-defaulted one, and appending also keeps positional
    # construction stable for anything building this directly.
    profile: str | None = None
    # The time column each metric's expected level is fitted along. Appended for the same reason as
    # *profile*: defaulted fields follow non-defaulted ones, and appending keeps positional
    # construction stable for anything building this directly.
    baseline_over_time: str | None = None
    # Every group key in the training table, taken before sampling, so a real group the training
    # sample missed is still recognised at scoring instead of being treated as new. Empty when
    # *baseline_by* is not set. Appended last for the same reason as *profile*.
    known_group_keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class TrainingArtifacts:
    """Artifacts produced by training a model."""

    model_name: str
    model_uri: str
    run_id: str | None
    ensemble_size: int
    feature_metadata: SparkFeatureMetadata
    hyperparams: dict[str, Any]
    training_rows: int
    validation_metrics: dict[str, float]
    calibration: ScoreCalibration
    baseline_stats: dict[str, dict[str, float]]
    algorithm: str
