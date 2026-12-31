import json
import logging
from types import SimpleNamespace

import pytest

from databricks.labs.dqx.config import DQSecret, LLMModelConfig
from databricks.labs.dqx.errors import MissingParameterError
import databricks.labs.dqx.profiler.generator as generator_module
from databricks.labs.dqx.profiler.generator import DQGenerator
from databricks.labs.dqx.profiler.profile import DQProfile


def test_profiler_llm_disabled(generator, monkeypatch):
    """Test error when llm is not installed."""
    monkeypatch.setattr(generator_module, "LLM_ENABLED", False)

    # Attempt to generate rules should raise ImportError
    with pytest.raises(MissingParameterError, match="LLM engine not available"):
        generator.generate_dq_rules_ai_assisted(user_input="Some input")


def test_generate_dq_rules_ai_assisted_logs_dropped_invalid_rule(generator, caplog):
    """Invalid LLM-generated rules are dropped with a WARNING whose rendered message
    includes the offending rule — so operators can see what was rejected.
    Regression guard: the logger must use %-style placeholders, not `{}`."""
    invalid_rule = {
        "criticality": "error",
        "check": {"function": "nonexistent_function_xyz", "arguments": {"column": "name"}},
    }
    prediction = SimpleNamespace(quality_rules=json.dumps([invalid_rule]), reasoning="test")
    generator.llm_engine = SimpleNamespace(detect_business_rules_with_llm=lambda **_: prediction)

    with caplog.at_level(logging.WARNING, logger=generator_module.__name__):
        result = generator.generate_dq_rules_ai_assisted(user_input="anything")

    assert result == []
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1, f"Expected exactly one WARNING, got {warnings}"

    rendered = warnings[0].getMessage()
    assert (
        "nonexistent_function_xyz" in rendered
    ), f"Log message must interpolate the dropped rule content, got: {rendered!r}"
    assert (
        "{}" not in rendered
    ), f"Log message still contains literal '{{}}' — logger placeholder style is wrong: {rendered!r}"


def test_generate_dq_rules_ai_assisted_keeps_valid_drops_invalid(generator, caplog):
    """Mixed LLM output: valid rules are returned and invalid ones dropped."""
    valid_rule = {
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "name"}},
    }
    invalid_rule = {
        "criticality": "error",
        "check": {"function": "nonexistent_function_xyz", "arguments": {"column": "name"}},
    }
    prediction = SimpleNamespace(quality_rules=json.dumps([valid_rule, invalid_rule]), reasoning="test")
    generator.llm_engine = SimpleNamespace(detect_business_rules_with_llm=lambda **_: prediction)

    with caplog.at_level(logging.WARNING, logger=generator_module.__name__):
        result = generator.generate_dq_rules_ai_assisted(user_input="anything")

    assert result == [valid_rule]
    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 1, f"Expected one WARNING for the invalid rule only, got {warnings}"
    assert "nonexistent_function_xyz" in warnings[0].getMessage()


@pytest.mark.parametrize(
    ("column", "expected"),
    [
        ("customer_id", "customer_id"),
        ("`Long Name`", "`Long Name`"),
        ("Long Name", "`Long Name`"),
        ("gross-margin", "`gross-margin`"),
        ("amount (usd)", "`amount (usd)`"),
        ("a`b", "`a``b`"),
        ("order", "`order`"),
        ("sales data.line.amount (usd)", "`sales data`.line.`amount (usd)`"),
        ("sales.`amount.usd`", "sales.`amount.usd`"),
    ],
)
def test_generate_quotes_column_without_changing_rule_name_or_filter(generator, column, expected):
    profile = DQProfile(name="is_not_null", column=column, filter="region = 'US'")

    (rule,) = generator.generate_dq_rules([profile])

    assert rule["check"]["arguments"]["column"] == expected
    assert rule["name"] == f"{column}_is_null"
    assert rule["filter"] == profile.filter


def test_generate_distinguishes_literal_dot_from_struct_path(generator):
    literal, nested = generator.generate_dq_rules(
        [DQProfile(name="is_not_null", column=column) for column in ("`net.usd`", "net.usd")]
    )

    assert literal["name"] == "net.usd_is_null"
    assert literal["check"]["arguments"]["column"] == "`net.usd`"
    assert nested["check"]["arguments"]["column"] == "net.usd"


def test_generate_quotes_each_primary_key_column(generator):
    profile = DQProfile(name="is_unique", column="id, Long Name")

    (rule,) = generator.generate_dq_rules([profile])

    assert rule["check"]["arguments"]["columns"] == ["id", "`Long Name`"]
    assert rule["name"] == "primary_key_id_Long Name_validation"


def test_generate_ai_quotes_only_known_columns(generator):
    checks = [
        {"function": "is_not_null", "arguments": {"column": "amount (usd)"}},
        {"function": "is_unique", "arguments": {"columns": ["id", "gross-margin"]}},
        {"function": "is_not_null", "arguments": {"column": "coalesce(a, b)"}},
        {"function": "has_no_outliers", "arguments": {"column": "gross-margin"}},
    ]
    prediction = SimpleNamespace(quality_rules=json.dumps([{"check": check} for check in checks]), reasoning="test")
    generator.llm_engine = SimpleNamespace(detect_business_rules_with_llm=lambda **_: prediction)

    rules = generator.generate_dq_rules_ai_assisted(summary_stats={"amount (usd)": {}, "gross-margin": {}, "id": {}})

    assert [rule["check"]["arguments"] for rule in rules] == [
        {"column": "`amount (usd)`"},
        {"columns": ["id", "`gross-margin`"]},
        {"column": "coalesce(a, b)"},
        {"column": "gross-margin"},
    ]


def test_generate_preserves_raw_outlier_column(generator):
    (rule,) = generator.generate_dq_rules([DQProfile(name="has_no_outliers", column="amount (usd)")])
    assert rule["check"]["arguments"]["column"] == "amount (usd)"


def test_generate_ai_quotes_known_group_and_reference_columns(generator):
    checks = [
        {
            "function": "is_aggr_not_greater_than",
            "arguments": {"column": "id", "limit": 2, "group_by": ["Long Name", "year(ts)"]},
        },
        {
            "function": "foreign_key",
            "arguments": {"columns": ["id", "code"], "ref_columns": ["Long Name", "ref id"], "ref_df_name": "ref"},
        },
    ]
    prediction = SimpleNamespace(quality_rules=json.dumps([{"check": check} for check in checks]), reasoning="test")
    generator.llm_engine = SimpleNamespace(detect_business_rules_with_llm=lambda **_: prediction)

    rules = generator.generate_dq_rules_ai_assisted(summary_stats={"Long Name": {}, "id": {}})

    assert rules[0]["check"]["arguments"]["group_by"] == ["`Long Name`", "year(ts)"]
    assert rules[1]["check"]["arguments"]["ref_columns"] == ["`Long Name`", "ref id"]


def test_generate_has_no_outliers(generator, caplog):
    """Test to check has_no_outliers rule generated out from profile"""
    profiles = [DQProfile(name="has_no_outliers", column="measurement")]
    rules = generator.generate_dq_rules(profiles)
    assert len(rules) == 1
    assert "has_no_outliers" in rules[0]["check"]["function"]
    assert "measurement" in rules[0]["check"]["arguments"]["column"]
    assert "error" in rules[0]["criticality"]


def test_generate_is_in_quotes_string_values(generator):
    """is_in_list resolves bare strings as column expressions, so generated string allowlist values
    must be quoted to be compared as string literals. Single quotes are escaped; non-string values
    (numbers) are passed through unchanged."""
    profiles = [
        DQProfile(name="is_in", column="status", parameters={"in": ["active", "O'Brien"]}),
        DQProfile(name="is_in", column="code", parameters={"in": [1, 2, 3]}),
    ]

    rules = generator.generate_dq_rules(profiles)

    assert rules[0]["check"]["function"] == "is_in_list"
    assert rules[0]["check"]["arguments"]["allowed"] == ["'active'", "'O\\'Brien'"]
    assert rules[1]["check"]["arguments"]["allowed"] == [1, 2, 3]


def test_generator_resolves_llm_secret_references(mock_workspace_client, mock_spark):
    mock_workspace_client.dbutils.secrets.get.return_value = "plain-key"
    llm_model_config = LLMModelConfig(api_key=DQSecret("my_scope", "api_key"), api_base="https://example.com/v1")

    generator = DQGenerator(mock_workspace_client, mock_spark, llm_model_config)

    mock_workspace_client.dbutils.secrets.get.assert_called_once_with("my_scope", "api_key")
    assert generator.llm_engine.model_config.api_key == "plain-key"
    # The reference in the caller's config is not replaced by its value.
    assert llm_model_config.api_key == DQSecret("my_scope", "api_key")


def test_generator_does_not_resolve_llm_secrets_when_llm_is_disabled(mock_workspace_client, mock_spark, monkeypatch):
    monkeypatch.setattr(generator_module, "LLM_ENABLED", False)
    llm_model_config = LLMModelConfig(api_key=DQSecret("my_scope", "api_key"))

    generator = DQGenerator(mock_workspace_client, mock_spark, llm_model_config)

    assert generator.llm_engine is None
    mock_workspace_client.dbutils.secrets.get.assert_not_called()
