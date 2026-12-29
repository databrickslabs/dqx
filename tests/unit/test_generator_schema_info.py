"""Unit tests for *DQGenerator.generate_dq_rules_ai_assisted* context plumbing.

Exercises the public signature and the plumbing from the generator into the LLM engine:
*user_input*, *summary_stats*, *input_config* and *uc_metadata_config* are independent context
inputs, combined in the prompt when supplied. Whenever *input_config* is given, the Unity Catalog
metadata is collected and enriched inside the generator; *uc_metadata_config* only customizes the enrichment.
Location resolution details (reading schemas from UC vs. Spark) live in *test_collect_uc_metadata.py*.
"""

import json
import logging
from types import SimpleNamespace
from unittest.mock import MagicMock, Mock, create_autospec

import pytest
from databricks.sdk.service.catalog import ColumnInfo, TableInfo

from databricks.labs.dqx.config import InputConfig, UnityCatalogMetadataConfig
from databricks.labs.dqx.errors import InvalidParameterError, MissingParameterError
from databricks.labs.dqx.llm.llm_engine import DQLLMEngine
from databricks.labs.dqx.profiler.generator import DQGenerator


@pytest.fixture
def llm_engine() -> MagicMock:
    """LLM engine double returning no rules; its call records what the generator forwarded."""
    engine = create_autospec(DQLLMEngine, instance=True)
    engine.detect_business_rules_with_llm.return_value = SimpleNamespace(quality_rules="[]", reasoning="test")
    return engine


def _forwarded(engine: MagicMock) -> dict:
    """Return the keyword arguments the generator passed to the LLM engine."""
    return engine.detect_business_rules_with_llm.call_args.kwargs


@pytest.fixture
def uc_workspace_client(mock_workspace_client: MagicMock) -> MagicMock:
    """Workspace client returning a commented single-column Unity Catalog table with no external lineage."""
    mock_workspace_client.tables.get.return_value = TableInfo(
        comment="Registered users",
        columns=[ColumnInfo(name="id", type_text="string", comment="User primary key")],
    )
    mock_workspace_client.external_lineage.list_external_lineage_relationships.return_value = iter([])
    return mock_workspace_client


@pytest.fixture
def uc_spark(mock_spark: Mock) -> Mock:
    """Spark double returning no tags and no lineage."""
    mock_spark.sql.return_value.collect.return_value = []
    mock_spark.table.return_value.filter.return_value.select.return_value.collect.return_value = []
    return mock_spark


ENRICHED_SCHEMA = {
    "table": "main.default.users",
    "columns": [{"name": "id", "type": "string", "comment": "User primary key"}],
    "table_comment": "Registered users",
}


def test_generate_with_uc_input_config_enriches_by_default(
    uc_workspace_client: MagicMock, uc_spark: Mock, llm_engine: MagicMock
) -> None:
    """Without *uc_metadata_config* a UC table is enriched with the default config."""
    generator = DQGenerator(workspace_client=uc_workspace_client, spark=uc_spark)
    generator.llm_engine = llm_engine

    generator.generate_dq_rules_ai_assisted(
        user_input="id must be unique",
        input_config=InputConfig(location="main.default.users"),
    )

    assert json.loads(_forwarded(llm_engine)["schema_info"]) == ENRICHED_SCHEMA
    assert _forwarded(llm_engine)["user_input"] == "id must be unique"
    assert _forwarded(llm_engine)["summary_stats"] is None
    uc_workspace_client.external_lineage.list_external_lineage_relationships.assert_called()


def test_generate_quotes_literal_column_from_input_schema(uc_workspace_client, uc_spark, llm_engine):
    uc_workspace_client.tables.get.return_value = TableInfo(columns=[ColumnInfo(name="net.usd", type_text="int")])
    generator = DQGenerator(workspace_client=uc_workspace_client, spark=uc_spark)
    generator.llm_engine = llm_engine
    llm_engine.detect_business_rules_with_llm.return_value = SimpleNamespace(
        quality_rules=json.dumps([{"check": {"function": "is_not_null", "arguments": {"column": "net.usd"}}}]),
        reasoning="test",
    )

    rules = generator.generate_dq_rules_ai_assisted(
        user_input="Check for nulls", input_config=InputConfig(location="main.default.users")
    )

    assert [rule["check"]["arguments"]["column"] for rule in rules] == ["`net.usd`"]


def test_generate_with_uc_metadata_config_customizes_enrichment(
    uc_workspace_client: MagicMock, uc_spark: Mock, llm_engine: MagicMock
) -> None:
    """*uc_metadata_config* narrows what is collected (here: comments only, no tags or lineage)."""
    generator = DQGenerator(workspace_client=uc_workspace_client, spark=uc_spark)
    generator.llm_engine = llm_engine

    generator.generate_dq_rules_ai_assisted(
        user_input="id must be unique",
        input_config=InputConfig(location="main.default.users"),
        uc_metadata_config=UnityCatalogMetadataConfig(
            include_table_comment=False, include_tags=False, column_upstream_lineage=None, external_lineage=None
        ),
    )

    assert json.loads(_forwarded(llm_engine)["schema_info"]) == {
        "table": "main.default.users",
        "columns": [{"name": "id", "type": "string", "comment": "User primary key"}],
    }
    uc_spark.sql.assert_not_called()
    uc_workspace_client.external_lineage.list_external_lineage_relationships.assert_not_called()


def test_generate_with_non_uc_input_config_uses_schema_only(
    mock_workspace_client: MagicMock, mock_spark: Mock, llm_engine: MagicMock, caplog: pytest.LogCaptureFixture
) -> None:
    """Non-UC locations cannot be enriched — the schema is read with Spark and no skip warning is logged."""
    mock_spark.read.options.return_value.load.return_value.schema.fields = [
        SimpleNamespace(name="id", dataType=SimpleNamespace(simpleString=lambda: "string"))
    ]
    generator = DQGenerator(workspace_client=mock_workspace_client, spark=mock_spark)
    generator.llm_engine = llm_engine

    with caplog.at_level(logging.WARNING, logger="databricks.labs.dqx.profiler.unity_catalog_metadata"):
        generator.generate_dq_rules_ai_assisted(
            user_input="id must be unique",
            input_config=InputConfig(location="s3://bucket/data", format="parquet"),
        )

    assert json.loads(_forwarded(llm_engine)["schema_info"]) == {"columns": [{"name": "id", "type": "string"}]}
    assert "Skipping Unity Catalog metadata enrichment" not in caplog.text
    mock_workspace_client.tables.get.assert_not_called()


def test_generate_forwards_all_context_inputs_when_present(
    uc_workspace_client: MagicMock, uc_spark: Mock, llm_engine: MagicMock
) -> None:
    """user_input, summary_stats, and input_config are combined — not mutually exclusive."""
    generator = DQGenerator(workspace_client=uc_workspace_client, spark=uc_spark)
    generator.llm_engine = llm_engine

    stats = {"profile": {"metrics": {"count": 100}}}
    generator.generate_dq_rules_ai_assisted(
        user_input="generate rules",
        summary_stats=stats,
        input_config=InputConfig(location="main.default.users"),
    )

    assert _forwarded(llm_engine)["user_input"] == "generate rules"
    assert _forwarded(llm_engine)["summary_stats"] == stats
    assert json.loads(_forwarded(llm_engine)["schema_info"]) == ENRICHED_SCHEMA


def test_generate_without_input_config_passes_empty_schema_info(
    mock_workspace_client: MagicMock, llm_engine: MagicMock
) -> None:
    """Without *input_config* the engine receives schema_info=\"\" (LLM-side inference)."""
    generator = DQGenerator(workspace_client=mock_workspace_client, spark=None)
    generator.llm_engine = llm_engine

    generator.generate_dq_rules_ai_assisted(user_input="age must be positive")

    assert _forwarded(llm_engine)["schema_info"] == ""
    mock_workspace_client.tables.get.assert_not_called()


def test_generate_rejects_uc_metadata_config_without_input_config(
    mock_workspace_client: MagicMock, llm_engine: MagicMock
) -> None:
    generator = DQGenerator(workspace_client=mock_workspace_client, spark=None)
    generator.llm_engine = llm_engine

    with pytest.raises(InvalidParameterError, match="'input_config' must be provided"):
        generator.generate_dq_rules_ai_assisted(
            user_input="age must be positive", uc_metadata_config=UnityCatalogMetadataConfig()
        )


def test_generate_rejects_context_only_calls(mock_workspace_client: MagicMock, llm_engine: MagicMock) -> None:
    """*input_config* / *uc_metadata_config* on their own are context, not intent — raise instead of returning []."""
    generator = DQGenerator(workspace_client=mock_workspace_client, spark=None)
    generator.llm_engine = llm_engine

    with pytest.raises(MissingParameterError, match="summary statistics or user input"):
        generator.generate_dq_rules_ai_assisted(
            input_config=InputConfig(location="main.default.users"),
            uc_metadata_config=UnityCatalogMetadataConfig(),
        )


def test_generate_rejects_fully_empty_calls(mock_workspace_client: MagicMock, llm_engine: MagicMock) -> None:
    generator = DQGenerator(workspace_client=mock_workspace_client, spark=None)
    generator.llm_engine = llm_engine

    with pytest.raises(MissingParameterError, match="summary statistics or user input"):
        generator.generate_dq_rules_ai_assisted()
