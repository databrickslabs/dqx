"""Registry URI checks before anomaly model deserialization."""

from unittest.mock import call, create_autospec, patch

import pytest
from pyspark.sql import DataFrame

from databricks.labs.dqx.anomaly.mlflow_registry import ModelRegistryBase, get_default_registry, set_default_registry
from databricks.labs.dqx.anomaly.model_config import AnomalyModelRecord
from databricks.labs.dqx.anomaly.scoring_config import SEVERITY_QUANTILE_KEYS, ScoringConfig
from databricks.labs.dqx.anomaly.scoring_run import score_global_model
from databricks.labs.dqx.anomaly.transformers import SparkFeatureMetadata
from databricks.labs.dqx.errors import ModelLoadError


_TABLE = "catalog.schema.registry"
_MODEL = "catalog.schema.model"
_FIRST = "models:/catalog.schema.model_ensemble_0/1"
_SECOND = "models:/catalog.schema.model_ensemble_1/23"


@pytest.mark.parametrize(
    "registry_table, model_name, algorithm, uri, expected",
    [
        (_TABLE, _MODEL, "IsolationForest", None, []),
        (_TABLE, _MODEL, "IsolationForest", "", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/catalog.schema.model/", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/catalog.schema.model/１", []),
        (_TABLE, _MODEL, "IsolationForest", "runs:/run/model", []),
        (_TABLE, _MODEL, "IsolationForest", "file:///model", []),
        (_TABLE, _MODEL, "IsolationForest", "models://host/catalog.schema.model/1", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/model/1", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/catalog.schema.model@latest", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/catalog.schema.model/Production", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/catalog.schema.model/1/path", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/catalog.schema.model/1?query", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/catalog.schema.model/1#fragment", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/catalog.schema.model/1\n", []),
        (_TABLE, _MODEL, "IsolationForest", "models:/catalog.schema.other/1", []),
        (_TABLE, "other.schema.model", "IsolationForest", "models:/other.schema.model/1", []),
        (_TABLE, "catalog.other.model", "IsolationForest", "models:/catalog.other.model/1", []),
        (_TABLE, "catalog.schema.a%2Fb", "IsolationForest", "models:/catalog.schema.a%2Fb/1", []),
        (_TABLE, _MODEL, "IsolationForest", f"{_FIRST},{_SECOND}", []),
        (_TABLE, _MODEL, "IsolationForest_Ensemble_2", "models:/catalog.schema.model/1", []),
        (_TABLE, _MODEL, "IsolationForest_Ensemble_3", f"{_FIRST},{_SECOND}", []),
        (_TABLE, _MODEL, "IsolationForest_Ensemble_2", f"{_FIRST},{_FIRST}", []),
        (_TABLE, _MODEL, "IsolationForest_Ensemble_2", f"{_FIRST},file:///model", []),
        (_TABLE, _MODEL, "IsolationForest_Ensemble_2", f"{_FIRST},", []),
        pytest.param(
            _TABLE,
            _MODEL,
            "IsolationForest",
            "models:/catalog.schema.model/12",
            ["models:/catalog.schema.model/12"],
            id="valid-single",
        ),
        pytest.param(
            _TABLE,
            _MODEL,
            "Mahalanobis",
            "models:/catalog.schema.model/1",
            ["models:/catalog.schema.model/1"],
            id="valid-correlation",
        ),
        pytest.param(
            _TABLE, _MODEL, "IsolationForest_Ensemble_2", f"{_FIRST},{_SECOND}", [_FIRST, _SECOND], id="valid-ensemble"
        ),
        pytest.param(
            "`my-catalog`.`sales-data`.registry",
            "my-catalog.sales-data.model",
            "IsolationForest",
            "models:/my-catalog.sales-data.model/1",
            ["models:/my-catalog.sales-data.model/1"],
            id="valid-quoted",
        ),
        pytest.param(
            "Catalog.SCHEMA.registry",
            _MODEL,
            "IsolationForest",
            "models:/catalog.schema.model/1",
            ["models:/catalog.schema.model/1"],
            id="valid-casing",
        ),
    ],
)
def test_scoring_model_uris(
    anomaly_model_record: AnomalyModelRecord,
    registry_table: str,
    model_name: str,
    algorithm: str,
    uri: str,
    expected: list[str],
) -> None:
    record = anomaly_model_record
    record.identity.model_name = model_name
    record.identity.algorithm = algorithm
    record.identity.model_uri = uri
    record.features.feature_metadata = SparkFeatureMetadata([], {}, {}, ["a", "b"]).to_json()
    record.training.score_quantiles = {key: percentile for percentile, key in SEVERITY_QUANTILE_KEYS}
    config = ScoringConfig(["a", "b"], model_name, registry_table, 95.0, ["row_id"])
    df = create_autospec(DataFrame, instance=True)
    original = get_default_registry()
    registry = create_autospec(ModelRegistryBase, instance=True)
    set_default_registry(registry)
    try:
        with patch("mlflow.sklearn.load_model", autospec=True) as load:
            load.side_effect = (
                [None] * (len(expected) - 1) + [ValueError("stop at MLflow")]
                if expected
                else AssertionError("Unexpected model load")
            )
            with pytest.raises(ModelLoadError):
                score_global_model(df, record, config)
            assert load.call_args_list == [call(member) for member in expected]
    finally:
        set_default_registry(original)
