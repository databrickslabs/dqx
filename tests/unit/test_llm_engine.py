import json
from unittest.mock import Mock, create_autospec

import pytest

from databricks.labs.dqx.config import LLMModelConfig
from databricks.labs.dqx.llm.llm_core import LLMRuleCompiler
from databricks.labs.dqx.llm.llm_engine import DQLLMEngine

SCHEMA_INFO = json.dumps(
    {"columns": [{"name": "id", "type": "int", "comment": "primary key"}], "tags": {"domain": "sales"}}
)


@pytest.fixture
def rule_compiler() -> LLMRuleCompiler:
    compiler = create_autospec(LLMRuleCompiler, instance=True)
    # The two models are cached properties holding callable DSPy modules.
    compiler.model = Mock(return_value="schema-prediction")
    compiler.model_using_data_stats = Mock(return_value="stats-prediction")
    return compiler


def _engine(compiler: LLMRuleCompiler) -> DQLLMEngine:
    return DQLLMEngine(model_config=LLMModelConfig(model_name="test-model"), rule_compiler=compiler)


def test_summary_stats_are_combined_with_the_schema_and_unity_catalog_context(rule_compiler):
    """With summary statistics the schema (and its Unity Catalog comments, tags and lineage)
    must still reach the model, not only the prompt-size log."""
    result = _engine(rule_compiler).detect_business_rules_with_llm(
        user_input="ids are unique", schema_info=SCHEMA_INFO, summary_stats={"id": {"count": 10}}
    )

    assert result == "stats-prediction"
    kwargs = rule_compiler.model_using_data_stats.call_args.kwargs
    assert kwargs["schema_info"] == SCHEMA_INFO
    assert kwargs["business_description"] == "ids are unique"
    assert json.loads(kwargs["data_summary_stats"])
    rule_compiler.model.assert_not_called()


def test_summary_stats_without_a_schema_send_an_empty_schema(rule_compiler):
    _engine(rule_compiler).detect_business_rules_with_llm(summary_stats={"id": {"count": 10}})

    assert rule_compiler.model_using_data_stats.call_args.kwargs["schema_info"] == ""


def test_without_summary_stats_the_schema_model_is_used(rule_compiler):
    result = _engine(rule_compiler).detect_business_rules_with_llm(user_input="ids are unique", schema_info=SCHEMA_INFO)

    assert result == "schema-prediction"
    assert rule_compiler.model.call_args.kwargs["schema_info"] == SCHEMA_INFO
    rule_compiler.model_using_data_stats.assert_not_called()
