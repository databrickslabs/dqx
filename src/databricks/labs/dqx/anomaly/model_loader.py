"""Load and validate sklearn anomaly models from MLflow."""

import re
import sys
from datetime import datetime, timezone
from typing import Any
import warnings

import sklearn
import mlflow
import mlflow.sklearn

from databricks.labs.dqx.anomaly.mlflow_registry import get_default_registry
from databricks.labs.dqx.errors import ModelLoadError
from databricks.labs.dqx.anomaly.model_registry import AnomalyModelRecord
from databricks.labs.dqx.anomaly.validation import validate_sklearn_compatibility
from databricks.labs.dqx.sql_utils import unquote_table_name


def validate_model_uris(model_record: AnomalyModelRecord, registry_table: str) -> None:
    """Check every model URI against the registered name and registry table before scoring."""
    identity = model_record.identity
    name = identity.model_name
    if not isinstance(name, str) or not re.fullmatch(r"[\w-]+\.[\w-]+\.[\w-]+", name):
        raise ModelLoadError("Expected a fully qualified Unity Catalog model name.")
    namespace = unquote_table_name(registry_table).rpartition(".")[0]
    if name.rpartition(".")[0].lower() != namespace.lower():
        raise ModelLoadError("The model must share the registry table's catalog and schema.")

    if not isinstance(identity.model_uri, str):
        raise ModelLoadError("Missing model URI in the anomaly registry.")
    uris = identity.model_uris
    ensemble = len(uris) > 1
    if ensemble and identity.algorithm != f"IsolationForest_Ensemble_{len(uris)}":
        raise ModelLoadError("Model URIs do not match the registered ensemble size.")
    if not ensemble and identity.algorithm.startswith("IsolationForest_Ensemble"):
        raise ModelLoadError("Missing ensemble members in the anomaly registry.")

    for index, uri in enumerate(uris):
        expected = f"{name}_ensemble_{index}" if ensemble else name
        path, _, version = uri.rpartition("/")
        if path != f"models:/{expected}" or not re.fullmatch("[0-9]+", version):
            raise ModelLoadError("Expected a versioned Unity Catalog URI for the registered model.")


def load_sklearn_model_with_error_handling(model_uri: str, model_record: AnomalyModelRecord) -> Any:
    """Load sklearn model from MLflow with graceful error handling.

    Args:
        model_uri: MLflow model URI
        model_record: Model record with metadata for error messages

    Returns:
        Loaded sklearn model

    Raises:
        ModelLoadError with actionable error message if loading fails
    """
    get_default_registry().ensure_registry_configured()

    try:
        return mlflow.sklearn.load_model(model_uri)
    except (ValueError, AttributeError, TypeError) as e:
        error_msg = str(e)
        trained_version = model_record.grouping.sklearn_version or "unknown"
        current_version = sklearn.__version__
        python_version = f"{sys.version_info.major}.{sys.version_info.minor}"

        raise ModelLoadError(
            f"\nFAILED TO LOAD ANOMALY DETECTION MODEL\n"
            f"\n"
            f"Model Information:\n"
            f"  - Model: {model_record.identity.model_name}\n"
            f"  - Trained with: sklearn {trained_version}\n"
            f"  - Current environment: sklearn {current_version}, Python {python_version}\n"
            f"  - Model URI: {model_uri}\n"
            f"\n"
            f"Error Details:\n"
            f"  {type(e).__name__}: {error_msg}\n"
            f"\n"
            f"This typically happens when scikit-learn's internal pickle format changes between versions.\n"
            f"Common causes:\n"
            f"  - Major/minor sklearn version mismatch (e.g., 1.2.x vs 1.3.x)\n"
            f"  - Python version changes (e.g., 3.11 vs 3.12)\n"
            f"  - Databricks runtime upgrades\n"
            f"\n"
            f"SOLUTIONS:\n"
            f"\n"
            f"1. Retrain the model (RECOMMENDED):\n"
            f"   anomaly_engine.train(\n"
            f"       df=df_train,\n"
            f"       model_name=\"{model_record.identity.model_name}\",\n"
            f"       columns={model_record.training.columns},\n"
            f"       registry_table=\"<your_registry_table>\"\n"
            f"   )\n"
            f"\n"
            f"2. Downgrade sklearn (temporary workaround):\n"
            f"   %pip install scikit-learn=={trained_version}\n"
            f"   # Then restart Python kernel\n"
            f"\n"
            f"3. Clear registry and retrain all models:\n"
            f"   spark.sql(\"DROP TABLE IF EXISTS <your_registry_table>\")\n"
            f"   # Then retrain all models\n"
        ) from e


def load_and_validate_model(model_uri: str, model_record: AnomalyModelRecord) -> Any:
    """Load model with validation and error handling.

    Args:
        model_uri: MLflow model URI
        model_record: Model record for version validation

    Returns:
        Loaded sklearn model
    """
    validate_sklearn_compatibility(model_record)
    return load_sklearn_model_with_error_handling(model_uri, model_record)


def check_model_staleness(record: AnomalyModelRecord, model_name: str) -> None:
    """Check model training age and issue warning if stale (>30 days)."""
    if record.training.training_time:
        now = datetime.now(timezone.utc)
        training_time = record.training.training_time.replace(tzinfo=timezone.utc)
        age_days = (now - training_time).days
        if age_days > 30:
            warnings.warn(
                f"Model '{model_name}' is {age_days} days old. Consider retraining.",
                UserWarning,
                stacklevel=3,
            )
