import pyspark.sql.types as T
import pytest

from databricks.labs.dqx.config import DQSecret, InputConfig, LLMModelConfig
from databricks.labs.dqx.errors import MissingParameterError, InvalidConfigError
from databricks.labs.dqx.profiler.profiler import DQProfiler
import databricks.labs.dqx.profiler.profiler as profiler_module
from databricks.labs.dqx.profiler.profile_builder import PROFILE_BUILDER_REGISTRY


def test_get_columns_or_fields():
    inp = T.StructType(
        [
            T.StructField("ts1", T.IntegerType()),
            T.StructField(
                "ss1",
                T.StructType(
                    [
                        T.StructField("ns1", T.TimestampType()),
                        T.StructField(
                            "s2",
                            T.StructType([T.StructField("ns2", T.StringType()), T.StructField("ns3", T.DateType())]),
                        ),
                    ]
                ),
            ),
        ]
    )
    fields = DQProfiler.get_columns_or_fields(inp.fields)
    expected = [
        T.StructField("ts1", T.IntegerType()),
        T.StructField("ss1.ns1", T.TimestampType()),
        T.StructField("ss1.s2.ns2", T.StringType()),
        T.StructField("ss1.s2.ns3", T.DateType()),
    ]
    assert fields == expected


@pytest.mark.parametrize(
    "input_config,expected_error",
    [
        (None, "Input config with location is required"),
        (InputConfig(""), "Input config with location is required"),
    ],
)
def test_profiler_profile_input_config_missing(input_config, expected_error, profiler):
    with pytest.raises(MissingParameterError, match=expected_error):
        profiler.profile_table(input_config=input_config)


def test_profiler_llm_disabled(profiler, monkeypatch):
    """Test error when llm is not installed."""
    monkeypatch.setattr(profiler_module, "LLM_ENABLED", False)

    # Attempt to generate rules should raise ImportError
    with pytest.raises(MissingParameterError, match="LLM engine not available"):
        profiler.detect_primary_keys_with_llm(input_config=InputConfig(location="fake"))


def test_input_location_missing_when_detecting_primary_keys(mock_workspace_client, mock_spark):
    input_config = InputConfig(location="")
    with pytest.raises(InvalidConfigError, match="Input location not configured"):
        profiler = DQProfiler(workspace_client=mock_workspace_client, spark=mock_spark)
        profiler.detect_primary_keys_with_llm(input_config=input_config)


def test_profile_builder_registry_has_expected_builders():
    assert "null_or_empty" in PROFILE_BUILDER_REGISTRY
    assert "is_in" in PROFILE_BUILDER_REGISTRY
    assert "min_max" in PROFILE_BUILDER_REGISTRY


def test_profiler_resolves_llm_secret_references(mock_workspace_client, mock_spark):
    mock_workspace_client.dbutils.secrets.get.return_value = "plain-key"
    llm_model_config = LLMModelConfig(api_key=DQSecret("my_scope", "api_key"), api_base="https://example.com/v1")

    DQProfiler(mock_workspace_client, mock_spark, llm_model_config)

    mock_workspace_client.dbutils.secrets.get.assert_called_once_with("my_scope", "api_key")
    # The reference in the caller's config is not replaced by its value.
    assert llm_model_config.api_key == DQSecret("my_scope", "api_key")


def test_profiler_does_not_resolve_llm_secrets_when_llm_is_disabled(mock_workspace_client, mock_spark, monkeypatch):
    monkeypatch.setattr(profiler_module, "LLM_ENABLED", False)
    llm_model_config = LLMModelConfig(api_key=DQSecret("my_scope", "api_key"))

    profiler = DQProfiler(mock_workspace_client, mock_spark, llm_model_config)

    assert profiler.llm_engine is None
    mock_workspace_client.dbutils.secrets.get.assert_not_called()
