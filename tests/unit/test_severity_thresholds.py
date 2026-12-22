"""Unit tests for the per-check severity thresholds (*severity_warn_if* / *severity_error_if*)."""

import re
from unittest.mock import create_autospec

import pytest
from pyspark.sql import DataFrame, Row, SparkSession

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.checks_serializer import deserialize_checks, serialize_checks
from databricks.labs.dqx.checks_storage import CHECKS_TABLE_SCHEMA, DataFrameConverter, LakebaseChecksStorageHandler
from databricks.labs.dqx.checks_validator import ChecksValidator
from databricks.labs.dqx.errors import InvalidCheckError, InvalidParameterError
from databricks.labs.dqx.rule import DQDatasetRule, DQForEachColRule, DQRowRule, compute_rule_fingerprint
from databricks.labs.dqx.severity_threshold import SeverityThreshold, parse_severity_thresholds

_CHECK = {"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}}
_CHECK_WITH_THRESHOLDS = {**_CHECK, "severity_warn_if": ">= 5", "severity_error_if": "> 20"}


@pytest.mark.parametrize(
    "value, operator, number",
    [
        (">=5", ">=", "5"),
        ("> 5", ">", "5"),
        (">= 12.5", ">=", "12.5"),
        ("  >  0  ", ">", "0"),
        (">=100", ">=", "100"),
        (">= 100.0", ">=", "100.0"),
        (">0.01", ">", "0.01"),
    ],
)
def test_parse_valid_threshold(value: str, operator: str, number: str):
    assert SeverityThreshold.parse(value, "severity_warn_if") == SeverityThreshold(operator=operator, number=number)


@pytest.mark.parametrize(
    "value",
    ["", "5", ">=", "=> 5", "== 5", "= 5", "!= 5", ">= -1", ">= 5%", ">= 1e2", ">= 5.", ">= .5", ">= 5 5", ">= ٥"],
)
def test_parse_rejects_malformed_threshold(value: str):
    with pytest.raises(InvalidParameterError, match="Invalid 'severity_warn_if' value"):
        SeverityThreshold.parse(value, "severity_warn_if")


@pytest.mark.parametrize("value", ["< 5", "<= 5", "<=5", "<0", " <= 12.5 "])
def test_parse_rejects_operators_met_by_a_low_violation_rate(value: str):
    # A check without violations would be graded as a warning or an error, so only > and >= are accepted.
    with pytest.raises(InvalidParameterError, match="Expected an operator \\(>= or >\\)"):
        SeverityThreshold.parse(value, "severity_warn_if")


@pytest.mark.parametrize("value", ["> 100.01", ">= 101", "> 1000"])
def test_parse_rejects_threshold_above_100(value: str):
    with pytest.raises(InvalidParameterError, match="between 0 and 100"):
        SeverityThreshold.parse(value, "severity_error_if")


@pytest.mark.parametrize("value", [5, 5.0, True, [">= 5"], {"op": ">="}])
def test_parse_rejects_non_string_threshold(value: object):
    with pytest.raises(InvalidParameterError, match="'severity_error_if' must be a string"):
        SeverityThreshold.parse(value, "severity_error_if")


def test_threshold_to_sql_condition():
    assert SeverityThreshold.parse(" >= 12.5 ", "severity_warn_if").to_sql_condition("rate") == "rate >= 12.5"


def test_parse_severity_thresholds_orders_error_first_and_skips_unset():
    assert list(parse_severity_thresholds(">= 20", ">= 5")) == ["error", "warn"]
    assert list(parse_severity_thresholds(None, ">= 5")) == ["warn"]
    assert not parse_severity_thresholds(None, None)


def test_row_rule_carries_thresholds():
    rule = DQRowRule(check_func=check_funcs.is_not_null, column="id", severity_warn_if=">= 5", severity_error_if="> 20")

    assert rule.severity_warn_if == ">= 5"
    assert rule.severity_error_if == "> 20"
    assert rule.severity_thresholds == {
        "error": SeverityThreshold(operator=">", number="20"),
        "warn": SeverityThreshold(operator=">=", number="5"),
    }


def test_rule_without_thresholds_has_none():
    rule = DQRowRule(check_func=check_funcs.is_not_null, column="id")

    assert rule.severity_warn_if is None
    assert rule.severity_error_if is None
    assert not rule.severity_thresholds


def test_dataset_rule_carries_thresholds():
    rule = DQDatasetRule(check_func=check_funcs.is_unique, columns=["id"], severity_error_if="> 0")

    assert rule.severity_error_if == "> 0"


@pytest.mark.parametrize(
    "warn_if, error_if, message",
    [
        ("=> 5", None, "Invalid 'severity_warn_if' value"),
        (None, ">= 150", "'severity_error_if' value: '>= 150'. Expected an operator"),
        (">= 5", "five", "Invalid 'severity_error_if' value"),
    ],
)
def test_row_rule_rejects_invalid_threshold(warn_if: str | None, error_if: str | None, message: str):
    with pytest.raises(InvalidCheckError, match=re.escape(message)):
        DQRowRule(check_func=check_funcs.is_not_null, column="id", severity_warn_if=warn_if, severity_error_if=error_if)


def test_for_each_col_rule_passes_thresholds_to_generated_rules():
    rules = DQForEachColRule(
        check_func=check_funcs.is_not_null,
        columns=["a", "b"],
        severity_warn_if=">= 5",
        severity_error_if="> 20",
    ).get_rules()

    assert [(rule.severity_warn_if, rule.severity_error_if) for rule in rules] == [(">= 5", "> 20")] * 2


def test_for_each_col_rule_rejects_invalid_threshold_when_built():
    with pytest.raises(InvalidCheckError, match="severity_warn_if"):
        DQForEachColRule(check_func=check_funcs.is_not_null, columns=["a"], severity_warn_if="about 5")


@pytest.mark.parametrize(
    "operator, number",
    [("=", "5"), (">= 5 OR 1", "1"), (">=", "5) OR (1 = 1"), (">=", "101"), ("<", "١٢"), (">", "=5"), (">=", " 5")],
)
def test_threshold_built_directly_is_validated(operator: str, number: str):
    with pytest.raises(InvalidParameterError, match="Invalid severity threshold"):
        SeverityThreshold(operator=operator, number=number)


def test_to_dict_includes_thresholds_only_when_set():
    with_thresholds = DQRowRule(
        check_func=check_funcs.is_not_null, column="id", severity_warn_if=">= 5", severity_error_if="> 20"
    ).to_dict()
    without_thresholds = DQRowRule(check_func=check_funcs.is_not_null, column="id").to_dict()

    assert with_thresholds["severity_warn_if"] == ">= 5"
    assert with_thresholds["severity_error_if"] == "> 20"
    assert "severity_warn_if" not in without_thresholds
    assert "severity_error_if" not in without_thresholds


def test_deserialize_carries_thresholds():
    rule = deserialize_checks([_CHECK_WITH_THRESHOLDS])[0]

    assert rule.severity_warn_if == ">= 5"
    assert rule.severity_error_if == "> 20"


def test_deserialize_sql_expression_check_carries_thresholds():
    check = {
        "check": {"function": "sql_expression", "arguments": {"expression": "amount >= 0"}},
        "severity_warn_if": ">= 25",
        "severity_error_if": ">= 50",
    }

    rule = deserialize_checks([check])[0]

    assert (rule.severity_warn_if, rule.severity_error_if) == (">= 25", ">= 50")
    assert list(rule.severity_thresholds) == ["error", "warn"]


def test_deserialize_for_each_column_carries_thresholds():
    check = {
        "check": {"function": "is_not_null", "for_each_column": ["a", "b"]},
        "severity_warn_if": "> 1",
    }

    rules = deserialize_checks([check])

    assert [rule.severity_warn_if for rule in rules] == ["> 1", "> 1"]
    assert all(rule.severity_error_if is None for rule in rules)


def test_serialize_round_trip_keeps_thresholds():
    rule = DQRowRule(check_func=check_funcs.is_not_null, column="id", severity_warn_if=">= 5", severity_error_if="> 20")

    round_tripped = deserialize_checks(serialize_checks([rule]))[0]

    assert round_tripped.severity_warn_if == ">= 5"
    assert round_tripped.severity_error_if == "> 20"
    assert round_tripped.rule_fingerprint == rule.rule_fingerprint


def test_metadata_round_trip_keeps_thresholds():
    serialized = serialize_checks(deserialize_checks([_CHECK_WITH_THRESHOLDS]))[0]

    assert serialized["severity_warn_if"] == ">= 5"
    assert serialized["severity_error_if"] == "> 20"


def test_validate_checks_accepts_valid_thresholds():
    assert not ChecksValidator.validate_checks([_CHECK_WITH_THRESHOLDS]).has_errors


@pytest.mark.parametrize(
    "field, value, message",
    [
        ("severity_warn_if", "=> 5", "Invalid 'severity_warn_if' value: '=> 5'"),
        ("severity_error_if", "> 101", "between 0 and 100"),
        ("severity_error_if", 5, "'severity_error_if' must be a string"),
    ],
)
def test_validate_checks_reports_invalid_threshold(field: str, value: object, message: str):
    status = ChecksValidator.validate_checks([{**_CHECK, field: value}])

    assert status.has_errors
    assert message in str(status)
    assert "Value error" not in str(status)


def test_deserialize_rejects_invalid_threshold():
    with pytest.raises(InvalidCheckError, match="severity_warn_if"):
        deserialize_checks([{**_CHECK, "severity_warn_if": "high"}])


def test_fingerprint_unchanged_when_thresholds_are_not_set():
    """Rules without thresholds keep the fingerprint computed before the thresholds existed."""
    check = {
        "name": "id_not_null",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
    }
    # Fingerprint of this rule computed by DQX 0.18.0, before the severity thresholds were introduced.
    expected = "c7cdc9ef8525e0a21cfd5bee89d9db592b826040da386db8f4886d759e674ab2"

    assert compute_rule_fingerprint(check) == expected
    assert compute_rule_fingerprint({**check, "severity_warn_if": None, "severity_error_if": None}) == expected


def test_fingerprint_changes_when_thresholds_are_set():
    base = DQRowRule(name="id_not_null", check_func=check_funcs.is_not_null, column="id")
    warn = DQRowRule(name="id_not_null", check_func=check_funcs.is_not_null, column="id", severity_warn_if=">= 5")
    error = DQRowRule(name="id_not_null", check_func=check_funcs.is_not_null, column="id", severity_error_if=">= 5")

    assert len({base.rule_fingerprint, warn.rule_fingerprint, error.rule_fingerprint}) == 3


def test_fingerprint_ignores_whitespace_in_thresholds():
    spaced = DQRowRule(check_func=check_funcs.is_not_null, column="id", severity_warn_if=" >= 5 ")
    compact = DQRowRule(check_func=check_funcs.is_not_null, column="id", severity_warn_if=">=5")

    assert spaced.rule_fingerprint == compact.rule_fingerprint


def test_checks_table_schema_has_threshold_columns():
    assert CHECKS_TABLE_SCHEMA.endswith("severity_warn_if STRING, severity_error_if STRING")


def test_to_dataframe_writes_thresholds():
    spark = create_autospec(SparkSession)

    DataFrameConverter.to_dataframe(spark, [_CHECK_WITH_THRESHOLDS, _CHECK])

    rows = spark.createDataFrame.call_args.args[0]
    assert rows[0][-2:] == [">= 5", "> 20"]
    assert rows[1][-2:] == [None, None]


def test_from_dataframe_reads_thresholds_when_present():
    df = _checks_df(_table_row(severity_warn_if=">= 5", severity_error_if="> 20"), _table_row(name="b"))

    checks = DataFrameConverter.from_dataframe(df)

    assert checks[0]["severity_warn_if"] == ">= 5"
    assert checks[0]["severity_error_if"] == "> 20"
    assert "severity_warn_if" not in checks[1]
    assert "severity_error_if" not in checks[1]


def test_from_dataframe_reads_legacy_table_without_threshold_columns():
    df = _checks_df(_table_row(include_threshold_columns=False))

    checks = DataFrameConverter.from_dataframe(df)

    assert "severity_warn_if" not in checks[0]
    assert "severity_error_if" not in checks[0]


def test_lakebase_table_definition_threshold_columns():
    table = LakebaseChecksStorageHandler.get_table_definition("schema", "table")
    legacy_table = LakebaseChecksStorageHandler.get_table_definition(
        "schema", "table", include_severity_thresholds=False
    )

    for column in ("severity_warn_if", "severity_error_if"):
        assert table.columns[column].nullable
        assert table.columns[column].type.__class__.__name__ == "Text"
        assert column not in legacy_table.columns


def _table_row(name: str = "a", include_threshold_columns: bool = True, **thresholds: str) -> Row:
    fields: dict[str, object] = {
        "name": name,
        "criticality": "error",
        "check": Row(function="is_not_null", for_each_column=[], arguments={"column": '"id"'}),
        "filter": None,
        "run_config_name": "default",
        "user_metadata": None,
    }
    if include_threshold_columns:
        fields["severity_warn_if"] = thresholds.get("severity_warn_if")
        fields["severity_error_if"] = thresholds.get("severity_error_if")
    return Row(**fields)


def _checks_df(*rows: Row) -> DataFrame:
    """An unversioned checks table holding *rows*, so all rows for the run config are loaded."""
    df = create_autospec(DataFrame)
    df.columns = list(rows[0].asDict())
    df.where.return_value.collect.return_value = list(rows)
    return df
