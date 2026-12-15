"""
Integration tests for data contract (ODCS) rule generation.

Covers all code paths through DQGenerator.generate_rules_from_contract and the
underlying DataContractRulesGenerator: contract loading (file, object, YAML string),
rule generation flags (schema validation, predefined, text rules), default_criticality,
multiple schemas, recursive type validation, DECIMAL validation, and error paths
(ParameterError, NotFound, ODCSContractError, InvalidPhysicalTypeError).
"""

import contextlib
import datetime
import logging
import os
import tempfile
from typing import Any, NamedTuple

import pytest
import yaml
from datacontract.data_contract import DataContract
from pyspark.sql import Row, SparkSession
from pyspark.sql import types as spark_types

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.errors import InvalidPhysicalTypeError, ODCSContractError, ParameterError
from databricks.labs.dqx.profiler.generator import DQGenerator
from tests.conftest import get_schema_validation_rules


def _generate_rules_from_temp_contract(
    workspace_client: WorkspaceClient,
    spark: SparkSession,
    contract: dict[str, Any],
    **kwargs: Any,
) -> list[dict[str, Any]]:
    """Write contract to a temp YAML file, run generator, return rules. Cleans up the file."""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        yaml.safe_dump(contract, f)
        path = f.name
    try:
        generator = DQGenerator(workspace_client=workspace_client, spark=spark)
        return generator.generate_rules_from_contract(contract_file=path, **kwargs)
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


def _flagged_names(row: Row) -> set[str]:
    """Return the set of check names present in a row's _errors array (empty set if none)."""
    errors = row["_errors"]
    return {e["name"] for e in errors} if errors else set()


def _flagged_names_by_row_under_ansi(ws, spark, test_df, rules) -> dict[int, set[str]]:
    """Apply the rules with ANSI on, where a malformed text value would fail the run without try_cast."""
    original_ansi_enabled = spark.conf.get("spark.sql.ansi.enabled")
    try:
        spark.conf.set("spark.sql.ansi.enabled", "true")
        checked = DQEngine(ws, spark).apply_checks_by_metadata(test_df, rules)
        rows = checked.select("row_id", "_errors").collect()
    finally:
        spark.conf.set("spark.sql.ansi.enabled", original_ansi_enabled)
    return {row["row_id"]: _flagged_names(row) for row in rows}


def _assert_flagged_only(flagged_by_row: dict[int, set[str]], check_name: str, expected_row_ids: set[int]) -> None:
    """Assert check_name is flagged for exactly expected_row_ids among flagged_by_row's rows."""
    for row_id, names in flagged_by_row.items():
        if row_id in expected_row_ids:
            assert check_name in names, f"row {row_id}: expected '{check_name}' violation"
        else:
            assert check_name not in names, f"row {row_id}: unexpected '{check_name}' violation"


@contextlib.contextmanager
def _temp_contract_file(content: str):
    """Write raw content to a temp YAML file and yield its path. Cleans up on exit."""
    with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
        f.write(content)
        path = f.name
    try:
        yield path
    finally:
        try:
            os.unlink(path)
        except OSError:
            pass


# Minimal valid ODCS v3.x contract (single schema, one property) for contract-from-string path
MINIMAL_ODCS_YAML = """
kind: DataContract
apiVersion: v3.0.2
id: test:minimal
name: Minimal Contract
version: 1.0.0
status: active
schema:
  - name: minimal_schema
    physicalType: table
    properties:
      - name: id
        physicalType: STRING
        logicalType: string
        required: true
"""

# Two schemas for multiple-schema path
MULTI_SCHEMA_ODCS = {
    "kind": "DataContract",
    "apiVersion": "v3.0.2",
    "id": "test:multi",
    "name": "Multi Schema Contract",
    "version": "1.0.0",
    "status": "active",
    "schema": [
        {
            "name": "schema_a",
            "physicalType": "table",
            "properties": [
                {"name": "id_a", "physicalType": "STRING", "logicalType": "string", "required": True},
            ],
        },
        {
            "name": "schema_b",
            "physicalType": "table",
            "properties": [
                {"name": "id_b", "physicalType": "STRING", "logicalType": "string", "required": True},
            ],
        },
    ],
}


@pytest.mark.parametrize(("column_name", "note_name"), [("customer", "note"), ("customer.info", "note.text")])
@pytest.mark.parametrize("note_required", [False, True])
def test_required_object_rule_applies_on_spark(
    ws: WorkspaceClient, spark: SparkSession, column_name: str, note_name: str, note_required: bool
) -> None:
    """Check missing structs and child fields independently, including literal dots."""
    contract = {
        "kind": "DataContract",
        "apiVersion": "v3.0.2",
        "id": "test:required-object",
        "name": "Required object",
        "version": "1.0.0",
        "status": "active",
        "schema": [
            {
                "name": "customers",
                "physicalType": "table",
                "properties": [
                    {
                        "name": column_name,
                        "physicalType": f"STRUCT<`{note_name}`: STRING>",
                        "logicalType": "object",
                        "required": True,
                        "properties": [
                            {
                                "name": note_name,
                                "physicalType": "STRING",
                                "logicalType": "string",
                                "required": note_required,
                            }
                        ],
                    }
                ],
            }
        ],
    }
    rules = _generate_rules_from_temp_contract(
        ws, spark, contract, process_text_rules=False, generate_schema_validation=False
    )
    test_df = spark.createDataFrame(
        [("missing_object", None), ("missing_note", (None,)), ("valid", ("hello",))],
        f"case: string, `{column_name}`: struct<`{note_name}`: string>",
    )

    checked_df = DQEngine(ws, spark).apply_checks_by_metadata(test_df, rules)
    flagged = {row["case"]: _flagged_names(row) for row in checked_df.select("case", "_errors").collect()}
    note_errors = {f"{column_name}.{note_name}_is_null"} if note_required else set()
    assert flagged == {
        "missing_object": {f"{column_name}_is_null"} | note_errors,
        "missing_note": note_errors,
        "valid": set(),
    }


class TestDataContractIntegration:
    """Integration tests for data contract processing."""

    @pytest.fixture
    def sample_contract_path(self):
        """Path to sample data contract."""
        tests_dir = os.path.dirname(os.path.dirname(__file__))
        return os.path.join(tests_dir, "resources", "sample_datacontract.yaml")

    @pytest.fixture
    def multi_schema_contract_path(self):
        """Path to a temporary contract file with two schemas."""
        with tempfile.NamedTemporaryFile(mode="w", suffix=".yaml", delete=False) as f:
            yaml.safe_dump(MULTI_SCHEMA_ODCS, f)
            path = f.name
        yield path
        try:
            os.unlink(path)
        except OSError:
            pass

    def test_generate_rules_with_text_processing(self, ws, spark, sample_contract_path):
        """Full path: contract_file, predefined + text rules + schema validation; validates checks."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path, generate_predefined_rules=True, process_text_rules=True
        )
        assert len(rules) > 36
        text_llm_rules = [r for r in rules if r["user_metadata"]["rule_type"] == "text_llm"]
        assert len(text_llm_rules) > 0
        predefined_rules = [r for r in rules if r["user_metadata"]["rule_type"] == "predefined"]
        explicit_rules = [r for r in rules if r["user_metadata"]["rule_type"] == "explicit"]
        assert len(predefined_rules) > 0
        assert len(explicit_rules) > 0
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

    def test_generate_rules_includes_schema_validation(self, ws, spark, sample_contract_path):
        """Full path: contract_file, schema validation on; one schema_validation rule, validate_checks."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path,
            generate_predefined_rules=True,
            process_text_rules=False,
        )
        schema_validation_rules = get_schema_validation_rules(rules)
        assert len(schema_validation_rules) >= 1
        assert schema_validation_rules[0]["check"]["arguments"].get("strict") is True
        assert "expected_schema" in schema_validation_rules[0]["check"]["arguments"]
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

    def test_generate_schema_validation_false_no_schema_rules(self, ws, spark, sample_contract_path):
        """When generate_schema_validation=False, no schema_validation rules are generated; other rules remain."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path,
            generate_predefined_rules=True,
            process_text_rules=False,
            generate_schema_validation=False,
        )
        schema_validation_rules = get_schema_validation_rules(rules)
        assert len(schema_validation_rules) == 0
        assert len(rules) > 0
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

    def test_strict_schema_validation_false_integration(self, ws, spark, sample_contract_path):
        """strict_schema_validation=False produces schema_validation rules with strict=False."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path,
            generate_predefined_rules=False,
            process_text_rules=False,
            strict_schema_validation=False,
        )
        schema_validation_rules = get_schema_validation_rules(rules)
        assert len(schema_validation_rules) >= 1
        assert schema_validation_rules[0]["check"]["arguments"]["strict"] is False
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

    def test_generate_rules_from_contract_object_from_file_path(self, ws, spark, sample_contract_path):
        """Path: load from DataContract(data_contract_file=...); same output as contract_file."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        contract = DataContract(data_contract_file=sample_contract_path)
        rules_from_object = generator.generate_rules_from_contract(
            contract=contract, generate_predefined_rules=True, process_text_rules=False
        )
        rules_from_file = generator.generate_rules_from_contract(
            contract_file=sample_contract_path, generate_predefined_rules=True, process_text_rules=False
        )
        assert len(rules_from_object) == len(rules_from_file)
        status = DQEngine.validate_checks(rules_from_object)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

    def test_generate_rules_from_contract_object_from_yaml_string(self, ws, spark):
        """Path: load from DataContract(data_contract_str=...); ODCS from string, validate_checks."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        contract = DataContract(data_contract_str=MINIMAL_ODCS_YAML)
        rules = generator.generate_rules_from_contract(
            contract=contract,
            generate_predefined_rules=True,
            process_text_rules=False,
        )
        schema_rules = get_schema_validation_rules(rules)
        assert len(schema_rules) == 1
        assert schema_rules[0]["user_metadata"]["schema"] == "minimal_schema"
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

    def test_generate_rules_predefined_disabled(self, ws, spark, sample_contract_path):
        """Path: generate_predefined_rules=False; schema_validation + explicit only, validate_checks."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path,
            generate_predefined_rules=False,
            process_text_rules=False,
        )
        predefined_rules = [r for r in rules if r.get("user_metadata", {}).get("rule_type") == "predefined"]
        assert len(predefined_rules) == 0
        schema_rules = get_schema_validation_rules(rules)
        assert len(schema_rules) >= 1
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

    def test_generate_rules_default_criticality_warn(self, ws, spark, sample_contract_path):
        """Path: default_criticality='warn'; at least one rule has criticality warn, validate_checks."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path,
            generate_predefined_rules=True,
            process_text_rules=False,
            default_criticality="warn",
        )
        warn_rules = [r for r in rules if r.get("criticality") == "warn"]
        assert len(warn_rules) >= 1
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

    def test_generate_rules_multiple_schemas(self, ws, spark, multi_schema_contract_path):
        """Path: contract with two schemas; two schema_validation rules, one per schema, validate_checks."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        rules = generator.generate_rules_from_contract(
            contract_file=multi_schema_contract_path,
            generate_predefined_rules=True,
            process_text_rules=False,
        )
        schema_validation_rules = get_schema_validation_rules(rules)
        assert len(schema_validation_rules) == 2
        names = {r["name"] for r in schema_validation_rules}
        assert "schema_a_schema_validation" in names
        assert "schema_b_schema_validation" in names
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

    def test_schema_validation_expected_schema_parseable_by_spark(self, ws, spark, sample_contract_path):
        """Generated expected_schema DDL string is parseable by Spark StructType.fromDDL (required at runtime)."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        rules = generator.generate_rules_from_contract(
            contract_file=sample_contract_path,
            generate_predefined_rules=False,
            process_text_rules=False,
        )
        schema_validation_rules = get_schema_validation_rules(rules)
        assert len(schema_validation_rules) >= 1
        ddl = schema_validation_rules[0]["check"]["arguments"]["expected_schema"]
        parsed = spark_types.StructType.fromDDL(ddl)
        assert isinstance(parsed, spark_types.StructType)
        assert len(parsed.fields) > 0

    def test_generate_rules_complex_nested_types_valid(self, ws, spark):
        """Contract with nested ARRAY, MAP, STRUCT generates valid rules and DDL parseable by Spark."""
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:complex",
            "name": "Complex Types",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "nested_schema",
                    "physicalType": "table",
                    "properties": [
                        {"name": "id", "physicalType": "STRING", "required": True},
                        {"name": "tags", "physicalType": "ARRAY<ARRAY<INT>>"},
                        {"name": "meta", "physicalType": "MAP<STRING, ARRAY<INT>>"},
                        {"name": "nested", "physicalType": "STRUCT<a:INT, b:ARRAY<STRING>>"},
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws,
            spark,
            contract,
            generate_predefined_rules=True,
            process_text_rules=False,
        )
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"
        schema_rules = get_schema_validation_rules(rules)
        assert len(schema_rules) == 1
        ddl = schema_rules[0]["check"]["arguments"]["expected_schema"]
        assert "tags ARRAY<ARRAY<INT>>" in ddl or "ARRAY<ARRAY<INT>>" in ddl
        assert "MAP<STRING,ARRAY<INT>>" in ddl or "MAP<STRING, ARRAY<INT>>" in ddl
        assert "STRUCT<" in ddl and "a:INT" in ddl and "b:ARRAY<STRING>" in ddl
        parsed = spark_types.StructType.fromDDL(ddl)
        assert isinstance(parsed, spark_types.StructType)

    def test_generate_rules_decimal_within_spark_limit(self, ws, spark):
        """Contract with DECIMAL(38,10) (Spark max precision) generates valid rules."""
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:decimal",
            "name": "Decimal",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "dec_schema",
                    "physicalType": "table",
                    "properties": [
                        {"name": "id", "physicalType": "STRING"},
                        {"name": "amount", "physicalType": "DECIMAL(38,10)"},
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws,
            spark,
            contract,
            generate_predefined_rules=False,
            process_text_rules=False,
        )
        schema_rules = get_schema_validation_rules(rules)
        assert len(schema_rules) == 1
        ddl = schema_rules[0]["check"]["arguments"]["expected_schema"]
        assert "DECIMAL(38,10)" in ddl
        status = DQEngine.validate_checks(rules)
        assert not status.has_errors

    def test_generate_rules_geography_interval_types_valid(self, ws, spark):
        """Contract with GEOGRAPHY or INTERVAL physicalType generates rules and DDL contains type (prefix branch)."""
        for physical_type in ("GEOGRAPHY(Point)", "INTERVAL DAY"):
            contract = {
                "kind": "DataContract",
                "apiVersion": "v3.0.2",
                "id": "test:geo",
                "name": "Geo",
                "version": "1.0.0",
                "status": "active",
                "schema": [
                    {
                        "name": "geo_schema",
                        "physicalType": "table",
                        "properties": [
                            {"name": "id", "physicalType": "STRING"},
                            {"name": "geom", "physicalType": physical_type},
                        ],
                    },
                ],
            }
            rules = _generate_rules_from_temp_contract(
                ws,
                spark,
                contract,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
            schema_rules = get_schema_validation_rules(rules)
            assert len(schema_rules) == 1
            ddl = schema_rules[0]["check"]["arguments"]["expected_schema"]
            assert physical_type.upper() in ddl or physical_type in ddl
            status = DQEngine.validate_checks(rules)
            assert not status.has_errors

    def test_generated_format_rules_apply_on_spark(self, ws, spark):
        """Rules generated from logicalTypeOptions format pass valid values and fail invalid ones on Spark."""
        string_formats = ["email", "uuid", "uri", "ipv4", "ipv6"]
        valid_strings = [
            "user@example.com",
            "123e4567-e89b-12d3-a456-426614174000",
            "https://example.com/path",
            "192.168.1.1",
            "2001:db8::1",
        ]
        # Other valid forms: an uppercase UUID, and a URI that isn't a web address
        other_valid_strings = [
            "first.last@example.co.uk",
            "123E4567-E89B-12D3-A456-426614174000",
            "urn:isbn:0451450523",
            "10.0.0.255",
            "::1",
        ]
        invalid_strings = ["user-at-example", "123e4567", "example.com", "999.168.1.1", "2001:db8::zzzz"]
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:formats",
            "name": "Formats",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "events",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": "event_date",
                            "physicalType": "STRING",
                            "logicalType": "date",
                            "logicalTypeOptions": {"format": "yyyy-MM-dd"},
                        },
                        {
                            "name": "short_date",
                            "physicalType": "STRING",
                            "logicalType": "date",
                            "logicalTypeOptions": {"format": "dd/MM/yy"},
                        },
                        {
                            "name": "event_ts",
                            "physicalType": "STRING",
                            "logicalType": "timestamp",
                            "logicalTypeOptions": {"format": "yyyy-MM-dd'T'HH:mm:ss.SSS"},
                        },
                        {
                            "name": "start_time",
                            "physicalType": "STRING",
                            "logicalType": "time",
                            "logicalTypeOptions": {"format": "HH:mm:ss"},
                        },
                        *(
                            {
                                "name": f"{string_format}_value",
                                "physicalType": "STRING",
                                "logicalType": "string",
                                "logicalTypeOptions": {"format": string_format},
                            }
                            for string_format in string_formats
                        ),
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws,
            spark,
            contract,
            process_text_rules=False,
            generate_schema_validation=False,
        )
        test_df = spark.createDataFrame(
            [
                ["valid", "2024-01-15", "15/01/24", "2024-01-15T10:30:00.123", "10:30:00", *valid_strings],
                ["invalid", "2024-13-45", "2024-01-15", "2024-01-15 10:30:00", "25:61:00", *invalid_strings],
                ["time_not_a_time", "2024-01-15", "15/01/24", "2024-01-15T10:30:00.123", "abc", *other_valid_strings],
                ["time_missing_seconds", "2024-01-15", "15/01/24", "2024-01-15T10:30:00.123", "10:30", *valid_strings],
                ["null", None, None, None, None, *[None] * len(string_formats)],
            ],
            "case: string, event_date: string, short_date: string, event_ts: string, start_time: string, "
            + ", ".join(f"{string_format}_value: string" for string_format in string_formats),
        )

        checked_df = DQEngine(ws, spark).apply_checks_by_metadata(test_df, rules)

        flagged_by_case = {row["case"]: _flagged_names(row) for row in checked_df.select("case", "_errors").collect()}
        assert flagged_by_case == {
            "valid": set(),
            "invalid": {
                "event_date_valid_date_format",
                "event_ts_valid_timestamp_format",
                "short_date_valid_date_format",
                "start_time_valid_time_format",
                *(f"{string_format}_value_valid_{string_format}_format" for string_format in string_formats),
            },
            "time_not_a_time": {"start_time_valid_time_format"},
            "time_missing_seconds": {"start_time_valid_time_format"},
            "null": set(),
        }

    def test_schema_with_empty_properties_no_crash(self, ws, spark, caplog):
        """Schema with properties: [] produces no schema_validation rule for that schema; no exception."""
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:empty_props",
            "name": "Empty Props",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "empty_schema",
                    "physicalType": "table",
                    "properties": [],
                },
            ],
        }
        with caplog.at_level(logging.WARNING):
            rules = _generate_rules_from_temp_contract(
                ws,
                spark,
                contract,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
        schema_rules = get_schema_validation_rules(rules)
        assert len(schema_rules) == 0
        assert "no flat properties" in caplog.text or "skipping schema validation" in caplog.text.lower()

    def test_nameless_property_warning_in_schema_info(self, ws, spark, caplog):
        """Schema with nameless property and text rule triggers warning when building schema info for LLM."""
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:nameless",
            "name": "Nameless",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "mixed_schema",
                    "physicalType": "table",
                    "properties": [
                        {"name": "id", "physicalType": "STRING", "logicalType": "string"},
                        {"name": "", "physicalType": "STRING", "logicalType": "string"},
                        {
                            "name": "data",
                            "physicalType": "STRING",
                            "logicalType": "string",
                            "quality": [
                                {"type": "text", "description": "Data must be non-empty"},
                            ],
                        },
                    ],
                },
            ],
        }
        with caplog.at_level(logging.WARNING):
            _generate_rules_from_temp_contract(
                ws,
                spark,
                contract,
                generate_predefined_rules=False,
                process_text_rules=True,
            )
        assert "has a field with no 'name'" in caplog.text

    def test_error_invalid_inner_physical_type_raises(self, ws, spark):
        """Contract with invalid inner type (e.g. ARRAY<NOT_A_TYPE>) raises InvalidPhysicalTypeError."""
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:invalid",
            "name": "Invalid",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "s",
                    "physicalType": "table",
                    "properties": [
                        {"name": "id", "physicalType": "STRING"},
                        {"name": "bad", "physicalType": "ARRAY<NOT_A_VALID_TYPE>"},
                    ],
                },
            ],
        }
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws,
                spark,
                contract,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
        assert "NOT_A_VALID_TYPE" in str(exc_info.value) or "not a valid" in str(exc_info.value).lower()

    def test_error_decimal_precision_over_38_raises(self, ws, spark):
        """Contract with DECIMAL(100,2) raises InvalidPhysicalTypeError (Spark limit 38)."""
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:decimal_invalid",
            "name": "Invalid Decimal",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "s",
                    "physicalType": "table",
                    "properties": [
                        {"name": "id", "physicalType": "STRING"},
                        {"name": "col", "physicalType": "DECIMAL(100,2)"},
                    ],
                },
            ],
        }
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws,
                spark,
                contract,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
        assert "38" in str(exc_info.value) or "precision" in str(exc_info.value).lower()

    def test_error_decimal_scale_over_precision_raises(self, ws, spark):
        """Contract with DECIMAL(10,50) (scale > precision) raises InvalidPhysicalTypeError."""
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:decimal_scale",
            "name": "Invalid Scale",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "s",
                    "physicalType": "table",
                    "properties": [
                        {"name": "id", "physicalType": "STRING"},
                        {"name": "col", "physicalType": "DECIMAL(10,50)"},
                    ],
                },
            ],
        }
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws,
                spark,
                contract,
                generate_predefined_rules=False,
                process_text_rules=False,
            )
        assert "scale" in str(exc_info.value).lower() or "precision" in str(exc_info.value).lower()


def test_generated_array_size_rules_apply_on_spark(ws, spark):
    """Array minItems and maxItems rules pass valid sizes and nulls and fail invalid ones on Spark."""
    contract = {
        "kind": "DataContract",
        "apiVersion": "v3.0.2",
        "id": "test:array_sizes",
        "name": "Array Sizes",
        "version": "1.0.0",
        "status": "active",
        "schema": [
            {
                "name": "records",
                "physicalType": "table",
                "properties": [
                    {
                        "name": "min_only",
                        "physicalType": "ARRAY<STRING>",
                        "logicalType": "array",
                        "logicalTypeOptions": {"minItems": 2},
                    },
                    {
                        "name": "max_only",
                        "physicalType": "ARRAY<STRING>",
                        "logicalType": "array",
                        "logicalTypeOptions": {"maxItems": 3},
                    },
                    {
                        "name": "bounded",
                        "physicalType": "ARRAY<STRING>",
                        "logicalType": "array",
                        "logicalTypeOptions": {"minItems": 1, "maxItems": 2},
                    },
                ],
            },
        ],
    }
    rules = _generate_rules_from_temp_contract(
        ws,
        spark,
        contract,
        process_text_rules=False,
        generate_schema_validation=False,
    )
    test_df = spark.createDataFrame(
        [
            ["valid", ["a", "b"], ["x"], ["1"]],
            ["too_few", ["a"], ["x"], []],
            ["too_many", ["a", "b"], ["x", "y", "z", "w"], ["1", "2", "3"]],
            ["null", None, None, None],
        ],
        "case: string, min_only: array<string>, max_only: array<string>, bounded: array<string>",
    )

    checked_df = DQEngine(ws, spark).apply_checks_by_metadata(test_df, rules)

    flagged_by_case = {row["case"]: _flagged_names(row) for row in checked_df.select("case", "_errors").collect()}
    assert flagged_by_case == {
        "valid": set(),
        "too_few": {"min_only_too_few_items", "bounded_invalid_size"},
        "too_many": {"max_only_too_many_items", "bounded_invalid_size"},
        "null": set(),
    }


class TestDataContractRangeRulesIntegration:
    """Range rules generated from logicalTypeOptions bounds, applied on Spark."""

    def test_generated_range_rules_flag_only_out_of_range_rows(self, ws, spark, set_utc_timezone):
        """Range rules generated from logicalTypeOptions flag only the rows outside the bounds, on Spark."""
        properties = [
            ("qty", "INT", "integer", {"minimum": 0}),
            ("price", "DOUBLE", "number", {"maximum": 100.5}),
            ("pct", "DOUBLE", "number", {"minimum": 0.0, "maximum": 1.0}),
            ("shipped", "DATE", "date", {"minimum": "2020-01-01"}),
            ("created", "TIMESTAMP", "timestamp", {"maximum": "2030-01-01T00:00:00"}),
            ("Päivämäärä", "DOUBLE", "number", {"minimum": 0}),
            # Stored as text: compared through try_cast, so a malformed value can't fail the run under ANSI
            ("shipped_text", "STRING", "date", {"minimum": "2020-01-01"}),
        ]
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.1.0",
            "id": "test:ranges",
            "name": "Ranges",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "orders",
                    "physicalType": "table",
                    "properties": [
                        {"name": name, "physicalType": physical, "logicalType": logical, "logicalTypeOptions": options}
                        for name, physical, logical, options in properties
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        test_df = spark.createDataFrame(
            [
                # On the bounds
                [1, 0, 100.5, 0.0, datetime.date(2020, 1, 1), datetime.datetime(2030, 1, 1), 0.0, "2020-01-01"],
                # Inside the bounds (a malformed date string is left to a format rule)
                [2, 5, 1.0, 1.0, datetime.date(2024, 6, 1), datetime.datetime(2024, 1, 1, 10), 50.0, "not a date"],
                # Just outside the bounds
                [
                    3,
                    -1,
                    100.6,
                    1.01,
                    datetime.date(2019, 12, 31),
                    datetime.datetime(2030, 1, 1, 0, 0, 1),
                    -0.1,
                    "2019-12-31",
                ],
                [4, None, None, None, None, None, None, None],
            ],
            "row_id int, qty int, price double, pct double, shipped date, created timestamp, `Päivämäärä` double, "
            "shipped_text string",
        )

        flagged_by_row = _flagged_names_by_row_under_ansi(ws, spark, test_df, rules)
        assert flagged_by_row == {
            1: set(),
            2: set(),
            3: {
                "qty_below_minimum",
                "price_above_maximum",
                "pct_out_of_range",
                "shipped_below_minimum",
                "created_above_maximum",
                "Päivämäärä_below_minimum",
                "shipped_text_below_minimum",
            },
            4: set(),
        }

    def test_generated_exclusive_bound_rules_flag_values_on_the_bound(self, ws, spark, set_utc_timezone):
        """Strict rules from exclusiveMinimum/exclusiveMaximum (both ODCS forms) flag values on or past the bound."""
        properties = [
            ("qty", "INT", "integer", {"minimum": 0, "exclusiveMinimum": True}),  # ODCS v3.0.x form
            ("ratio", "DOUBLE", "number", {"exclusiveMinimum": 0, "exclusiveMaximum": 1.0}),  # ODCS v3.1.0+ form
            ("price", "INT", "integer", {"exclusiveMaximum": 5.5}),  # a decimal bound on an integer column
            ("shipped", "DATE", "date", {"exclusiveMinimum": "2020-01-01"}),
            ("created", "TIMESTAMP", "timestamp", {"exclusiveMaximum": "2030-01-01T00:00:00"}),
            ("shipped_text", "STRING", "date", {"exclusiveMinimum": "2020-01-01"}),
        ]
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.1.0",
            "id": "test:exclusive_ranges",
            "name": "Exclusive Ranges",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "orders",
                    "physicalType": "table",
                    "properties": [
                        {"name": name, "physicalType": physical, "logicalType": logical, "logicalTypeOptions": options}
                        for name, physical, logical, options in properties
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        test_df = spark.createDataFrame(
            [
                # On the bounds: only the strict rules flag these (price 5 is below 5.5)
                [1, 0, 1.0, 5, datetime.date(2020, 1, 1), datetime.datetime(2030, 1, 1), "2020-01-01"],
                # Inside the bounds (a malformed date string is left to a format rule)
                [2, 5, 0.5, 5, datetime.date(2024, 6, 1), datetime.datetime(2024, 1, 1, 10), "not a date"],
                # Past the bounds
                [3, -1, 1.5, 6, datetime.date(2019, 12, 31), datetime.datetime(2030, 1, 2), "2019-12-31"],
                [4, None, None, None, None, None, None],
                # On the exclusive minimum of ratio, which the rows above only test on its maximum
                [5, None, 0.0, None, None, None, None],
            ],
            "row_id int, qty int, ratio double, price int, shipped date, created timestamp, shipped_text string",
        )

        flagged_by_row = _flagged_names_by_row_under_ansi(ws, spark, test_df, rules)
        strict_rules = {
            "qty_at_or_below_exclusive_minimum",
            "ratio_at_or_above_exclusive_maximum",
            "shipped_at_or_below_exclusive_minimum",
            "created_at_or_above_exclusive_maximum",
            "shipped_text_at_or_below_exclusive_minimum",
        }
        assert flagged_by_row == {
            1: strict_rules,
            2: set(),
            3: strict_rules | {"price_at_or_above_exclusive_maximum"},
            4: set(),
            5: {"ratio_at_or_below_exclusive_minimum"},
        }

    def test_timestamp_bounds_are_read_in_the_default_timezone(self, ws, spark, set_utc_timezone):
        """Timestamp bounds without an offset are read in defaultTimezone (UTC by default), as ODCS says, on Spark."""
        properties = [
            # 09:00 in Sydney (UTC+11 in January) is 22:00 UTC the day before
            ("starts", "TIMESTAMP", {"minimum": "2024-01-01T09:00:00", "defaultTimezone": "Australia/Sydney"}),
            # Text values with their own offset are compared as instants
            ("ends_text", "STRING", {"maximum": "2024-06-30T00:00:00"}),
            # A date bound on a timestamp is midnight at the start of that day
            ("closed", "TIMESTAMP", {"maximum": "2024-12-31"}),
        ]
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.1.0",
            "id": "test:timestamp-bounds",
            "name": "Timestamp bounds",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "events",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": name,
                            "physicalType": physical,
                            "logicalType": "timestamp",
                            "logicalTypeOptions": options,
                        }
                        for name, physical, options in properties
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        test_df = spark.createDataFrame(
            [
                # On the bounds
                [
                    1,
                    datetime.datetime(2023, 12, 31, 22, 0),
                    "2024-06-30T02:00:00+02:00",
                    datetime.datetime(2024, 12, 31),
                ],
                # Just outside the bounds
                [
                    2,
                    datetime.datetime(2023, 12, 31, 21, 59, 59),
                    "2024-06-30T00:00:01Z",
                    datetime.datetime(2024, 12, 31, 10, 0),
                ],
                [3, None, None, None],
            ],
            "row_id int, starts timestamp, ends_text string, closed timestamp",
        )

        flagged_by_row = _flagged_names_by_row_under_ansi(ws, spark, test_df, rules)
        assert flagged_by_row == {
            1: set(),
            2: {"starts_below_minimum", "ends_text_above_maximum", "closed_above_maximum"},
            3: set(),
        }

    def test_timestamp_ntz_bounds_flag_the_same_rows_in_any_session_time_zone(self, ws, spark, set_utc_timezone):
        """Bounds on wall-clock timestamps flag the same rows in any session time zone.

        Covers a TIMESTAMP_NTZ column and a text column whose timestamps have no time zone (timezone: false).
        """
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.1.0",
            "id": "test:timestamp-ntz-bounds",
            "name": "Timestamp NTZ bounds",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "events",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": "seen",
                            "physicalType": "TIMESTAMP_NTZ",
                            "logicalType": "timestamp",
                            # 18:00 at +02:00 is 16:00 in UTC, the default time zone
                            "logicalTypeOptions": {
                                "minimum": "2024-01-01T12:00:00",
                                "maximum": "2024-01-01T18:00:00+02:00",
                            },
                        },
                        {
                            "name": "seen_text",
                            "physicalType": "STRING",
                            "logicalType": "timestamp",
                            "logicalTypeOptions": {
                                "minimum": "2024-01-01T12:00:00",
                                "maximum": "2024-01-01T18:00:00+02:00",
                                "timezone": False,
                            },
                        },
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        test_df = spark.sql(
            "SELECT * FROM VALUES "
            "(1, TIMESTAMP_NTZ'2024-01-01 12:00:00', '2024-01-01T12:00:00'), "
            "(2, TIMESTAMP_NTZ'2024-01-01 16:00:00', '2024-01-01T16:00:00'), "
            "(3, TIMESTAMP_NTZ'2024-01-01 11:59:59', '2024-01-01T11:59:59'), "
            "(4, TIMESTAMP_NTZ'2024-01-01 16:00:01', '2024-01-01T16:00:01'), "
            "(5, CAST(NULL AS TIMESTAMP_NTZ), CAST(NULL AS STRING)) AS t(row_id, seen, seen_text)"
        )

        original_time_zone = spark.conf.get("spark.sql.session.timeZone")
        try:
            for time_zone in ("UTC", "America/New_York", "Asia/Tokyo"):
                spark.conf.set("spark.sql.session.timeZone", time_zone)
                flagged_by_row = _flagged_names_by_row_under_ansi(ws, spark, test_df, rules)
                assert flagged_by_row == {
                    1: set(),
                    2: set(),
                    3: {"seen_out_of_range", "seen_text_out_of_range"},
                    4: {"seen_out_of_range", "seen_text_out_of_range"},
                    5: set(),
                }, time_zone
        finally:
            spark.conf.set("spark.sql.session.timeZone", original_time_zone)

    def test_integer_text_bounds_compare_exactly(self, ws, spark, set_utc_timezone):
        """Bounds on integers stored as text flag a value just past them.

        As doubles, 9007199254740993 equals 2^53, so a DOUBLE cast would let it through; DECIMAL(38, 6) doesn't, and it
        keeps a fraction, so '-0.4' isn't rounded up to the minimum of 0.
        """
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.2.0",
            "id": "test:range-precision",
            "name": "Range precision",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "sample",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": "text_count",
                            "physicalType": "STRING",
                            "logicalType": "integer",
                            "logicalTypeOptions": {"minimum": 0, "maximum": 9007199254740992},
                        },
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        test_df = spark.sql(
            "SELECT * FROM VALUES "
            "(1, '9007199254740992'), (2, '9007199254740993'), (3, 'not a number'), (4, '-0.4') "
            "AS sample(row_id, text_count)"
        )

        assert _flagged_names_by_row_under_ansi(ws, spark, test_df, rules) == {
            1: set(),
            2: {"text_count_out_of_range"},
            3: set(),
            4: {"text_count_out_of_range"},
        }

    def test_range_rules_on_names_needing_escaping_compare_the_named_column(self, ws, spark, set_utc_timezone):
        """Property names that look like SQL are back-quoted, so the range check compares the column they name."""
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.1.0",
            "id": "test:escaped-range-names",
            "name": "Escaped range names",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "orders",
                    "physicalType": "table",
                    "properties": [
                        # Stored as text: compared through try_cast on the quoted name
                        {
                            "name": "amount (usd)",
                            "physicalType": "STRING",
                            "logicalType": "integer",
                            "logicalTypeOptions": {"minimum": 0},
                        },
                        # A name that reads as an expression, which must not be evaluated
                        {
                            "name": "v - (SELECT 1000)",
                            "physicalType": "INT",
                            "logicalType": "integer",
                            "logicalTypeOptions": {"maximum": 10},
                        },
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        test_df = spark.createDataFrame(
            [[1, "5", 5], [2, "-1", 500], [3, None, None]],
            "row_id int, `amount (usd)` string, `v - (SELECT 1000)` int",
        )

        flagged_by_row = _flagged_names_by_row_under_ansi(ws, spark, test_df, rules)
        assert flagged_by_row == {
            1: set(),
            2: {"amount (usd)_below_minimum", "v - (SELECT 1000)_above_maximum"},
            3: set(),
        }

    @staticmethod
    def _range_contract(contract_id: str, properties: list[dict]) -> dict:
        """Return a contract with one schema holding *properties*."""
        return {
            "kind": "DataContract",
            "apiVersion": "v3.1.0",
            "id": contract_id,
            "name": contract_id,
            "version": "1.0.0",
            "status": "active",
            "schema": [{"name": "events", "physicalType": "table", "properties": properties}],
        }

    def test_text_dates_in_their_format_are_range_checked(self, ws, spark, set_utc_timezone):
        """Text dates written in the field's format are parsed with it, so the bound applies to them."""
        contract = self._range_contract(
            "test:formatted-text-dates",
            [
                {
                    "name": "shipped",
                    "physicalType": "STRING",
                    "logicalType": "date",
                    "logicalTypeOptions": {"format": "dd/MM/yyyy", "minimum": "2020-01-01"},
                }
            ],
        )
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        range_rules = [rule for rule in rules if rule["name"] == "shipped_below_minimum"]
        test_df = spark.createDataFrame(
            [[1, "01/01/2021"], [2, "31/12/1999"], [3, "not a date"], [4, None]], "row_id int, shipped string"
        )

        flagged_by_row = _flagged_names_by_row_under_ansi(ws, spark, test_df, range_rules)
        assert flagged_by_row == {1: set(), 2: {"shipped_below_minimum"}, 3: set(), 4: set()}

    def test_text_timestamps_are_read_value_by_value_in_any_session_time_zone(self, ws, spark, set_utc_timezone):
        """A text timestamp with an offset keeps it; one without is read in defaultTimezone, whatever the session."""
        contract = self._range_contract(
            "test:per-value-text-timestamps",
            [
                {
                    "name": "seen",
                    "physicalType": "STRING",
                    "logicalType": "timestamp",
                    # 09:00 in Tokyo is 00:00 UTC
                    "logicalTypeOptions": {"minimum": "2024-01-01T09:00:00", "defaultTimezone": "Asia/Tokyo"},
                }
            ],
        )
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        test_df = spark.createDataFrame(
            [
                [1, "2024-01-01 10:00:00"],  # 10:00 in Tokyo
                [2, "2024-01-01 08:00:00"],  # 08:00 in Tokyo, before the bound
                [3, "2024-01-01T01:00:00+00:00"],
                [4, "2023-12-31T23:59:59Z"],
                [5, "not a timestamp"],
                [6, None],
                [7, "2023-12-31 23:59:59 UTC"],  # a zone name, before the bound
                [8, "2024-01-01T01:00:00 Europe/Paris"],  # 00:00 UTC, on the bound
                [9, " 2024-01-01T00:30:00+05:30 "],  # 19:00 UTC the day before, with spaces around it
                [10, "2023-12-31T20:00:00 Etc/GMT+5"],  # UTC-5, so 01:00 UTC, after the bound
                [11, "2023-12-31T18:00:00 America/Port-au-Prince"],  # UTC-5, so 23:00 UTC the day before
            ],
            "row_id int, seen string",
        )

        original_time_zone = spark.conf.get("spark.sql.session.timeZone")
        try:
            for time_zone in ("UTC", "America/New_York", "Asia/Tokyo"):
                spark.conf.set("spark.sql.session.timeZone", time_zone)
                flagged_by_row = _flagged_names_by_row_under_ansi(ws, spark, test_df, rules)
                assert flagged_by_row == {
                    1: set(),
                    2: {"seen_below_minimum"},
                    3: set(),
                    4: {"seen_below_minimum"},
                    5: set(),
                    6: set(),
                    7: {"seen_below_minimum"},
                    8: set(),
                    9: {"seen_below_minimum"},
                    10: set(),
                    11: {"seen_below_minimum"},
                }, time_zone
        finally:
            spark.conf.set("spark.sql.session.timeZone", original_time_zone)

    def test_float_bounds_on_decimal_columns_compare_exactly(self, ws, spark, set_utc_timezone):
        """A float bound on a DECIMAL column compares exactly, not as a double that rounds the column."""
        contract = self._range_contract(
            "test:decimal-bounds",
            [
                {
                    "name": "ratio",
                    "physicalType": "DECIMAL(20,18)",
                    "logicalType": "number",
                    "logicalTypeOptions": {"maximum": 0.1},
                }
            ],
        )
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        test_df = spark.sql(
            "SELECT * FROM VALUES (1, CAST('0.100000000000000000' AS DECIMAL(20,18))), "
            "(2, CAST('0.100000000000000001' AS DECIMAL(20,18))), (3, CAST(NULL AS DECIMAL(20,18))) AS t(row_id, ratio)"
        )

        flagged_by_row = _flagged_names_by_row_under_ansi(ws, spark, test_df, rules)
        assert flagged_by_row == {1: set(), 2: {"ratio_above_maximum"}, 3: set()}

    def test_exclusive_bounds_on_timestamp_ntz_compare_as_wall_clock(self, ws, spark, set_utc_timezone):
        """Exclusive bounds on a TIMESTAMP_NTZ column are wall-clock literals, so every session flags the same rows."""
        contract = self._range_contract(
            "test:exclusive-ntz-bounds",
            [
                {
                    "name": "seen",
                    "physicalType": "TIMESTAMP_NTZ",
                    "logicalType": "timestamp",
                    # 18:00 at +02:00 is 16:00 in UTC, the default time zone
                    "logicalTypeOptions": {
                        "exclusiveMinimum": "2024-01-01T12:00:00",
                        "exclusiveMaximum": "2024-01-01T18:00:00+02:00",
                    },
                }
            ],
        )
        rules = _generate_rules_from_temp_contract(
            ws, spark, contract, process_text_rules=False, generate_schema_validation=False
        )
        test_df = spark.sql(
            "SELECT * FROM VALUES "
            "(1, TIMESTAMP_NTZ'2024-01-01 12:00:00'), (2, TIMESTAMP_NTZ'2024-01-01 12:00:01'), "
            "(3, TIMESTAMP_NTZ'2024-01-01 15:59:59'), (4, TIMESTAMP_NTZ'2024-01-01 16:00:00'), "
            "(5, CAST(NULL AS TIMESTAMP_NTZ)) AS t(row_id, seen)"
        )

        original_time_zone = spark.conf.get("spark.sql.session.timeZone")
        try:
            for time_zone in ("UTC", "America/New_York", "Asia/Tokyo"):
                spark.conf.set("spark.sql.session.timeZone", time_zone)
                flagged_by_row = _flagged_names_by_row_under_ansi(ws, spark, test_df, rules)
                assert flagged_by_row == {
                    1: {"seen_at_or_below_exclusive_minimum"},
                    2: set(),
                    3: set(),
                    4: {"seen_at_or_above_exclusive_maximum"},
                    5: set(),
                }, time_zone
        finally:
            spark.conf.set("spark.sql.session.timeZone", original_time_zone)


class TestDataContractIntegrationErrors:
    """Integration tests for data contract error paths and invalid inputs."""

    @pytest.fixture
    def sample_contract_path(self):
        """Path to sample data contract."""
        tests_dir = os.path.dirname(os.path.dirname(__file__))
        return os.path.join(tests_dir, "resources", "sample_datacontract.yaml")

    def test_error_neither_contract_nor_file(self, ws, spark):
        """Error path: neither contract nor contract_file; raises ParameterError."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        with pytest.raises(ParameterError, match="Either .*contract.*contract_file.*must be provided"):
            generator.generate_rules_from_contract()

    def test_error_contract_object_without_path_or_data(self, ws, spark):
        """Error path: DataContract() with no file path, data_contract, or data_contract_str; ParameterError."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        empty_contract = DataContract()
        with pytest.raises(ParameterError, match="DataContract has no contract"):
            generator.generate_rules_from_contract(contract=empty_contract)

    def test_error_both_contract_and_file(self, ws, spark, sample_contract_path):
        """Error path: both contract and contract_file; raises ParameterError."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        contract = DataContract(data_contract_file=sample_contract_path)
        with pytest.raises(ParameterError, match="Cannot provide both"):
            generator.generate_rules_from_contract(contract=contract, contract_file=sample_contract_path)

    def test_error_unsupported_contract_format(self, ws, spark, sample_contract_path):
        """Error path: contract_format != 'odcs'; raises ParameterError."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        with pytest.raises(ParameterError, match="not supported"):
            generator.generate_rules_from_contract(contract_file=sample_contract_path, contract_format="unknown")

    def test_error_contract_file_not_found(self, ws, spark):
        """Error path: contract_file path does not exist; raises NotFound."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        with pytest.raises(NotFound, match="Contract file not found"):
            generator.generate_rules_from_contract(contract_file="/nonexistent/contract.yaml")

    def test_error_invalid_contract_raises_odcs_error(self, ws, spark):
        """Error path: malformed ODCS (missing required fields); raises ODCSContractError."""
        with _temp_contract_file(
            "kind: DataContract\napiVersion: v3.0.2\ninvalid_structure: missing_required_fields\n"
        ) as path:
            generator = DQGenerator(workspace_client=ws, spark=spark)
            with pytest.raises(ODCSContractError, match="Failed to parse ODCS contract"):
                generator.generate_rules_from_contract(contract_file=path)

    def _contract_with_physical_type(self, physical_type: str) -> dict[str, Any]:
        """Minimal ODCS contract with one schema and one property with given physicalType."""
        return {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:pt",
            "name": "PT",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "s",
                    "physicalType": "table",
                    "properties": [
                        {"name": "id", "physicalType": "STRING"},
                        {"name": "col", "physicalType": physical_type},
                    ],
                },
            ],
        }

    def test_error_unmatched_angle_brackets_raises(self, ws, spark):
        """Contract with physicalType ARRAY<INT (no closing >) raises InvalidPhysicalTypeError."""
        contract = self._contract_with_physical_type("ARRAY<INT")
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
            )
        msg = str(exc_info.value).lower()
        assert "unmatched" in msg or "bracket" in msg or "angle" in msg or "invalid" in msg

    def test_error_empty_array_raises(self, ws, spark):
        """Contract with physicalType ARRAY<> raises InvalidPhysicalTypeError."""
        contract = self._contract_with_physical_type("ARRAY<>")
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
            )
        assert "empty" in str(exc_info.value).lower() or "ARRAY" in str(exc_info.value)

    def test_error_empty_map_raises(self, ws, spark):
        """Contract with physicalType MAP<> raises InvalidPhysicalTypeError."""
        contract = self._contract_with_physical_type("MAP<>")
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
            )
        assert "empty" in str(exc_info.value).lower() or "MAP" in str(exc_info.value)

    def test_error_map_wrong_number_of_params_raises(self, ws, spark):
        """Contract with physicalType MAP<STRING> or MAP<INT,INT,INT> raises InvalidPhysicalTypeError."""
        for bad_type in ("MAP<STRING>", "MAP<INT,INT,INT>"):
            contract = self._contract_with_physical_type(bad_type)
            with pytest.raises(InvalidPhysicalTypeError) as exc_info:
                _generate_rules_from_temp_contract(
                    ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
                )
            msg = str(exc_info.value).lower()
            assert "two" in msg or "exactly" in msg or "parameter" in msg

    def test_error_empty_struct_raises(self, ws, spark):
        """Contract with physicalType STRUCT<> raises InvalidPhysicalTypeError."""
        contract = self._contract_with_physical_type("STRUCT<>")
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
            )
        assert "empty" in str(exc_info.value).lower() or "STRUCT" in str(exc_info.value)

    def test_error_struct_field_without_colon_raises(self, ws, spark):
        """Contract with physicalType STRUCT<id INT> (no colon) raises InvalidPhysicalTypeError."""
        contract = self._contract_with_physical_type("STRUCT<id INT>")
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
            )
        msg = str(exc_info.value).lower()
        assert "name" in msg and ("type" in msg or ":" in msg or "colon" in msg)

    def test_error_struct_field_missing_name_or_type_raises(self, ws, spark):
        """Contract with physicalType STRUCT<:INT> or STRUCT<name:> raises InvalidPhysicalTypeError."""
        for bad_type in ("STRUCT<:INT>", "STRUCT<name:>"):
            contract = self._contract_with_physical_type(bad_type)
            with pytest.raises(InvalidPhysicalTypeError):
                _generate_rules_from_temp_contract(
                    ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
                )

    def test_error_recursion_depth_exceeded_raises(self, ws, spark):
        """Contract with physicalType nested beyond max depth raises InvalidPhysicalTypeError."""
        nested = "ARRAY<" * 51 + "INT" + ">" * 51
        contract = self._contract_with_physical_type(nested)
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
            )
        msg = str(exc_info.value)
        assert "50" in msg or "depth" in msg.lower() or "maximum" in msg.lower()

    def test_error_empty_physical_type_raises(self, ws, spark):
        """Contract with physicalType '' or whitespace raises InvalidPhysicalTypeError."""
        for bad_type in ("", "   "):
            contract = self._contract_with_physical_type(bad_type)
            with pytest.raises(InvalidPhysicalTypeError) as exc_info:
                _generate_rules_from_temp_contract(
                    ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
                )
            assert "physicalType" in str(exc_info.value) or "Unity" in str(exc_info.value)

    def test_error_unknown_physical_type_raises(self, ws, spark):
        """Contract with physicalType NOT_A_UC_TYPE raises InvalidPhysicalTypeError."""
        contract = self._contract_with_physical_type("NOT_A_UC_TYPE")
        with pytest.raises(InvalidPhysicalTypeError) as exc_info:
            _generate_rules_from_temp_contract(
                ws, spark, contract, generate_predefined_rules=False, process_text_rules=False
            )
        msg = str(exc_info.value).lower()
        assert "not a valid" in msg or "unity catalog" in msg or "NOT_A_UC_TYPE" in str(exc_info.value)


class TestLibraryMetricsIntegration:
    """End-to-end integration coverage for ODCS `type: library` quality metric rule generation."""

    @pytest.fixture
    def library_metrics_contract_path(self):
        """Path to the type: library quality metrics fixture contract."""
        tests_dir = os.path.dirname(os.path.dirname(__file__))
        return os.path.join(tests_dir, "resources", "sample_datacontract_library_metrics.yaml")

    def test_generate_and_apply_library_metric_rules_end_to_end(self, ws, spark, library_metrics_contract_path):
        """Generate rules from a contract covering all five library metrics and apply them to real data."""
        generator = DQGenerator(workspace_client=ws, spark=spark)
        rules = generator.generate_rules_from_contract(
            contract_file=library_metrics_contract_path,
            generate_predefined_rules=False,
            process_text_rules=False,
            generate_schema_validation=False,
        )

        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"

        generated_metrics = {r["user_metadata"]["metric"] for r in rules}
        assert generated_metrics == {"rowCount", "nullValues", "missingValues", "invalidValues", "duplicateValues"}

        missing_values_rule = next(r for r in rules if r["user_metadata"]["metric"] == "missingValues")
        assert (
            missing_values_rule["check"]["function"] == "sql_query"
        ), "missingValues mustBeGreaterThan has no aggregate equivalent and must fall back to sql_query"

        schema = "row_id: int, customer_id: string, email: string, status: string, phone: string"
        test_df = spark.createDataFrame(
            [
                [1, "C1", "a@example.com", "ACTIVE", "111-111-1111"],
                [2, "C2", None, "ACTIVE", "222-222-2222"],
                [3, "C2", "c@example.com", "ACTIVE", "333-333-3333"],
                [4, "C3", "d@example.com", "PENDING", None],
                [5, "C4", "e@example.com", "INACTIVE", ""],
            ],
            schema,
        )

        dq_engine = DQEngine(workspace_client=ws)
        checked = dq_engine.apply_checks_by_metadata(test_df, rules)

        flagged_by_row = {row["row_id"]: _flagged_names(row) for row in checked.collect()}

        # rowCount (mustBeGreaterOrEqualTo: 10, no row_filter) is a dataset-wide aggregate: the
        # contract's 5-row dataset fails count >= 10, so every row is flagged with it.
        _assert_flagged_only(flagged_by_row, "customers_rowCount_mustBeGreaterOrEqualTo", {1, 2, 3, 4, 5})

        # nullValues (mustBe: 0) is row-level: only the row with a null email is flagged.
        _assert_flagged_only(flagged_by_row, "email_nullValues_mustBe", {2})

        # invalidValues (mustBe: 0) is row-level: only the row with an out-of-list status is flagged.
        _assert_flagged_only(flagged_by_row, "status_invalidValues_mustBe_allowed", {4})

        # duplicateValues (mustBe: 0) flags only the rows sharing the duplicated customer_id.
        _assert_flagged_only(flagged_by_row, "customer_id_duplicateValues_mustBe", {2, 3})

        # missingValues (mustBeGreaterThan: 3, sql_query fallback): the 2 missing phone values don't
        # exceed 3, so the dataset-level condition is a violation reported on every row.
        _assert_flagged_only(flagged_by_row, "phone_missingValues_mustBeGreaterThan", {1, 2, 3, 4, 5})

        # Row 1 satisfies every row-level metric; only the two dataset-level checks apply.
        assert flagged_by_row[1] == {
            "customers_rowCount_mustBeGreaterOrEqualTo",
            "phone_missingValues_mustBeGreaterThan",
        }

    def test_apply_non_zero_duplicate_values_threshold_does_not_raise(self, ws, spark):
        """A non-zero duplicateValues threshold must actually apply against a real DataFrame
        without raising an AnalysisException, and must count distinct recurring values (matching
        datacontract-cli's reference mapping), not rows sitting in a duplicated group.

        The duplicate count is computed via a GROUP BY ... HAVING subquery selected with no outer
        FROM (rather than a window function passed as an is_aggr_* `column` argument, or a scalar
        subquery re-selected FROM the input view, both of which raise at apply time -- the window
        form because Spark rejects a window function nested inside an aggregate, the outer-FROM
        form because sql_query's dataset-level check requires exactly one result row). Every
        non-mustBe:0 duplicateValues threshold hits this path, and it was previously only ever
        asserted as a generated SQL string in unit tests, never executed.
        """
        contract = {
            "kind": "DataContract",
            "apiVersion": "v3.0.2",
            "id": "test:duplicate_values_non_zero",
            "name": "Duplicate Values Non-Zero Threshold",
            "version": "1.0.0",
            "status": "active",
            "schema": [
                {
                    "name": "sales_orders",
                    "physicalType": "table",
                    "properties": [
                        {
                            "name": "order_ref",
                            "physicalType": "STRING",
                            "quality": [
                                {"type": "library", "metric": "duplicateValues", "mustBeLessOrEqualTo": 4},
                            ],
                        },
                    ],
                },
            ],
        }
        rules = _generate_rules_from_temp_contract(
            ws,
            spark,
            contract,
            generate_predefined_rules=False,
            process_text_rules=False,
            generate_schema_validation=False,
        )
        assert len(rules) == 1
        assert rules[0]["check"]["function"] == "sql_query"

        status = DQEngine.validate_checks(rules)
        assert not status.has_errors, f"Generated rule has validation errors: {status.errors}"

        # order_ref has two recurring values ("A" recurs 3x, "B" recurs 2x; "C" is unique). The
        # duplicate value count is 2 (A and B), not the 5 rows sitting in those two groups -- 2 is
        # within the mustBeLessOrEqualTo: 4 threshold, so nothing is flagged. A regression to
        # summing group sizes instead of counting distinct recurring values would report 5 here,
        # which exceeds 4 and would incorrectly flag every row.
        test_df = spark.createDataFrame(
            [["A"], ["A"], ["A"], ["B"], ["B"], ["C"]],
            "order_ref: string",
        )
        dq_engine = DQEngine(workspace_client=ws)
        checked = dq_engine.apply_checks_by_metadata(test_df, rules)
        rows = checked.collect()

        assert len(rows) == 6
        for row in rows:
            assert _flagged_names(row) == set()


# A 10-row dataset with known library metric values, used to check the verdict of every
# metric x threshold x unit combination at apply time. It has 10 rows; 2 null emails (rows 3
# and 7, 20%); 3 missing phones (row 2 NULL, row 5 empty, row 9 N/A, 30%); 4 invalid statuses
# (row 3 fails the pattern, rows 4 and 10 fail the allowlist, row 5 fails both, 40%); and 2
# recurring customer ids (C1 and C2, 20%).
_METRICS_DATA_SCHEMA = "row_id: int, customer_id: string, email: string, phone: string, status: string"
_METRICS_DATA = [
    [1, "C1", "a@x.com", "111", "ACTIVE"],
    [2, "C1", "b@x.com", None, "INACTIVE"],
    [3, "C2", None, "333", "C:\\temp"],
    [4, "C2", "d@x.com", "444", "PENDING"],
    [5, "C3", "e@x.com", "", "pending"],
    [6, "C4", "f@x.com", "666", "ACTIVE"],
    [7, "C5", None, "777", None],
    [8, "C6", "h@x.com", "888", "ACTIVE"],
    [9, "C7", "i@x.com", "N/A", "INACTIVE"],
    [10, "C8", "j@x.com", "000", "DELETE"],
]


class _MetricCase(NamedTuple):
    """A library metric entry and the value it measures on *_METRICS_DATA*."""

    property_name: str | None  # None for a schema-level entry
    extra: dict[str, Any]
    values: dict[str, float]  # measured value per unit


_METRIC_ENTRIES: dict[str, _MetricCase] = {
    "rowCount": _MetricCase(None, {}, {"rows": 10}),
    "nullValues": _MetricCase("email", {}, {"rows": 2, "percent": 20.0}),
    "missingValues": _MetricCase("phone", {"arguments": {"missingValues": ["", "N/A"]}}, {"rows": 3, "percent": 30.0}),
    "invalidValues": _MetricCase(
        "status",
        {"arguments": {"validValues": ["ACTIVE", "INACTIVE", "C:\\temp"], "pattern": "^[A-Z]+$"}},
        {"rows": 4, "percent": 40.0},
    ),
    "duplicateValues": _MetricCase("customer_id", {}, {"rows": 2, "percent": 20.0}),
}


def _thresholds_for(value: float) -> dict[str, tuple[Any, Any]]:
    """(passing, failing) value for each threshold field, given the measured value. Ranges are inclusive."""
    return {
        "mustBe": (value, value + 1),
        "mustNotBe": (value + 1, value),
        "mustBeGreaterOrEqualTo": (value, value + 1),
        "mustBeLessOrEqualTo": (value, value - 1),
        "mustBeGreaterThan": (value - 1, value),
        "mustBeLessThan": (value + 1, value),
        "mustBeBetween": ([value, value], [value + 1, value + 2]),
        "mustNotBeBetween": ([value + 1, value + 2], [value - 1, value]),
    }


def _matrix_cases(values: dict[str, float]) -> list[tuple[str, float, str, str, Any]]:
    """(unit, measured value, threshold field, "pass"/"fail", threshold value) for every combination."""
    return [
        (unit, value, threshold_field, verdict, threshold_value)
        for unit, value in values.items()
        for threshold_field, (passing, failing) in _thresholds_for(value).items()
        for verdict, threshold_value in (("pass", passing), ("fail", failing))
    ]


def _metrics_contract(schema_quality: list[dict], property_quality: dict[str, list[dict]]) -> dict[str, Any]:
    properties: list[dict[str, Any]] = [{"name": "row_id", "physicalType": "INT"}]
    for name in ("customer_id", "email", "phone", "status"):
        properties.append({"name": name, "physicalType": "STRING", "quality": property_quality.get(name, [])})
    return {
        "kind": "DataContract",
        "apiVersion": "v3.0.2",
        "id": "test:library_metrics_matrix",
        "name": "Library Metrics Matrix",
        "version": "1.0.0",
        "status": "active",
        "schema": [{"name": "metrics", "physicalType": "table", "properties": properties, "quality": schema_quality}],
    }


def _generate_library_rules(ws: WorkspaceClient, spark: SparkSession, contract: dict[str, Any]) -> list[dict]:
    rules = _generate_rules_from_temp_contract(
        ws, spark, contract, generate_predefined_rules=False, process_text_rules=False, generate_schema_validation=False
    )
    status = DQEngine.validate_checks(rules)
    assert not status.has_errors, f"Generated rules have validation errors: {status.errors}"
    return rules


class TestLibraryMetricsApplyMatrix:
    """Applies every library metric x threshold x unit against real data and asserts the verdict."""

    @pytest.mark.parametrize("metric", list(_METRIC_ENTRIES))
    def test_every_threshold_and_unit_gives_the_expected_verdict(self, ws, spark, metric) -> None:
        property_name, extra, values = _METRIC_ENTRIES[metric]
        # Rules are applied in small batches (one passing and one failing rule per threshold): the
        # cost of a single apply grows quickly with the number of dataset-level checks in it.
        batches: dict[tuple[str, str], list[dict]] = {}
        expected: dict[str, bool] = {}  # rule name -> violated
        for unit, value, threshold_field, verdict, threshold_value in _matrix_cases(values):
            entry = {"metric": metric, threshold_field: threshold_value, "unit": unit, **extra}
            if property_name:
                contract = _metrics_contract([], {property_name: [entry]})
            else:
                contract = _metrics_contract([entry], {})
            generated = _generate_library_rules(ws, spark, contract)
            assert len(generated) == 1, f"{unit} {threshold_field}={threshold_value} (measured {value})"
            rule = generated[0]
            rule["name"] = f"{verdict}_{unit}_{rule['name']}"
            expected[rule["name"]] = verdict == "fail"
            batches.setdefault((unit, threshold_field), []).append(rule)

        test_df = spark.createDataFrame(_METRICS_DATA, _METRICS_DATA_SCHEMA)
        engine = DQEngine(workspace_client=ws)
        for rules in batches.values():
            flagged_by_row = [_flagged_names(row) for row in engine.apply_checks_by_metadata(test_df, rules).collect()]
            assert len(flagged_by_row) == len(_METRICS_DATA)
            for rule in rules:
                flagged_rows = sum(rule["name"] in names for names in flagged_by_row)
                # Dataset-level checks report a violation on every row.
                expected_rows = len(_METRICS_DATA) if expected[rule["name"]] else 0
                assert flagged_rows == expected_rows, f"{rule['name']}: flagged on {flagged_rows} rows"

    def test_zero_must_be_row_level_rules_flag_the_offending_rows(self, ws, spark):
        property_quality = {
            name: [{"metric": metric, "mustBe": 0, **extra}]
            for metric, (name, extra, _) in _METRIC_ENTRIES.items()
            if name is not None
        }
        rules = _generate_library_rules(ws, spark, _metrics_contract([], property_quality))

        test_df = spark.createDataFrame(_METRICS_DATA, _METRICS_DATA_SCHEMA)
        checked = DQEngine(workspace_client=ws).apply_checks_by_metadata(test_df, rules)
        flagged_by_row = {row["row_id"]: _flagged_names(row) for row in checked.collect()}

        _assert_flagged_only(flagged_by_row, "email_nullValues_mustBe", {3, 7})
        _assert_flagged_only(flagged_by_row, "phone_missingValues_mustBe_null", {2})
        _assert_flagged_only(flagged_by_row, "phone_missingValues_mustBe_sentinel", {5, 9})
        # "C:\temp" is in the allowlist: the row-level rendering must escape it the same way as the
        # aggregate rendering, which counts 4 invalid rows in the matrix test above.
        _assert_flagged_only(flagged_by_row, "status_invalidValues_mustBe_allowed", {4, 5, 10})
        _assert_flagged_only(flagged_by_row, "status_invalidValues_mustBe_pattern", {3, 5})
        _assert_flagged_only(flagged_by_row, "customer_id_duplicateValues_mustBe", {1, 2, 3, 4})

    def test_thresholds_apply_to_an_empty_dataframe_without_failing_the_run(self, ws, spark):
        """AVG over zero rows is NULL; the generated checks must not turn that into a failed run."""
        property_quality = {
            name: [
                {"metric": metric, "mustBeLessThan": 50, "unit": "percent", **extra},
                {"metric": metric, "mustBeLessOrEqualTo": 50, "unit": "percent", **extra},
                {"metric": metric, "mustBeBetween": [0, 50], **extra},
            ]
            for metric, (name, extra, _) in _METRIC_ENTRIES.items()
            if name is not None
        }
        schema_quality = [{"metric": "rowCount", "mustBeLessThan": 5}]
        rules = _generate_library_rules(ws, spark, _metrics_contract(schema_quality, property_quality))

        empty_df = spark.createDataFrame([], _METRICS_DATA_SCHEMA)
        checked = DQEngine(workspace_client=ws).apply_checks_by_metadata(empty_df, rules)

        assert checked.collect() == []

    def test_row_filter_custom_property_scopes_the_metric(self, ws, spark):
        """Only rows 1-5 are in scope: five rows, one of them (row 3) with a null email."""
        row_filter = [{"property": "row_filter", "value": "row_id <= 5"}]
        property_quality = {"email": [{"metric": "nullValues", "mustBe": 1, "customProperties": row_filter}]}
        schema_quality = [
            {"metric": "rowCount", "mustBe": 5, "customProperties": row_filter},
            {"metric": "rowCount", "mustBeGreaterThan": 5, "customProperties": row_filter},
        ]
        rules = _generate_library_rules(ws, spark, _metrics_contract(schema_quality, property_quality))

        test_df = spark.createDataFrame(_METRICS_DATA, _METRICS_DATA_SCHEMA)
        checked = DQEngine(workspace_client=ws).apply_checks_by_metadata(test_df, rules)
        flagged_by_row = {row["row_id"]: _flagged_names(row) for row in checked.collect()}

        _assert_flagged_only(flagged_by_row, "email_nullValues_mustBe", set())
        _assert_flagged_only(flagged_by_row, "metrics_rowCount_mustBe", set())
        # The violated check is reported only on the rows in scope.
        _assert_flagged_only(flagged_by_row, "metrics_rowCount_mustBeGreaterThan", {1, 2, 3, 4, 5})

    def test_sql_keyword_literals_apply_for_every_unit(self, ws, spark):
        """Allowlists of CDC operation codes must not trip the SQL safety check at apply time."""
        arguments = {"validValues": ["ACTIVE", "INACTIVE", "INSERT", "UPDATE", "DELETE"]}
        property_quality = {
            "status": [
                {"metric": "invalidValues", "mustBeLessThan": 3, "unit": "rows", "arguments": arguments},
                {"metric": "invalidValues", "mustBeLessThan": 30, "unit": "percent", "arguments": arguments},
            ]
        }
        rules = _generate_library_rules(ws, spark, _metrics_contract([], property_quality))
        assert len(rules) == 2

        test_df = spark.createDataFrame(_METRICS_DATA, _METRICS_DATA_SCHEMA)
        checked = DQEngine(workspace_client=ws).apply_checks_by_metadata(test_df, rules)

        # Rows 3, 4 and 5 are invalid (3 rows, 30%): both strict thresholds are violated on every row.
        for row in checked.collect():
            assert {rule["name"] for rule in rules} <= _flagged_names(row)


_SLA_CONTRACT = {
    "kind": "DataContract",
    "apiVersion": "v3.1.0",
    "id": "test:sla-latency",
    "name": "SLA latency",
    "version": "1.0.0",
    "status": "active",
    "schema": [
        {
            "name": "events",
            "physicalType": "table",
            "properties": [
                {"name": "ts", "physicalType": "TIMESTAMP", "logicalType": "timestamp"},
                {"name": "ntz", "physicalType": "TIMESTAMP_NTZ", "logicalType": "timestamp"},
                {"name": "dt", "physicalType": "DATE", "logicalType": "date"},
            ],
        },
    ],
    "slaProperties": [{"property": "latency", "value": 4, "unit": "d", "element": "events.ts, events.ntz, events.dt"}],
}


_SLA_TIME_ZONES = ("UTC", "America/Los_Angeles", "Asia/Kolkata")


@contextlib.contextmanager
def _session_time_zone(spark: SparkSession, time_zone: str):
    original = spark.conf.get("spark.sql.session.timeZone")
    spark.conf.set("spark.sql.session.timeZone", time_zone)
    try:
        yield
    finally:
        if original is None:
            spark.conf.unset("spark.sql.session.timeZone")
        else:
            spark.conf.set("spark.sql.session.timeZone", original)


def _sla_errors_by_row(ws, spark, test_df, rules) -> dict[int, set[tuple[str, str]]]:
    """Return each row's failed rules as (name, message) pairs."""
    rows = DQEngine(ws, spark).apply_checks_by_metadata(test_df, rules).select("row_id", "_errors").collect()
    return {row["row_id"]: {(e["name"], e["message"]) for e in row["_errors"] or []} for row in rows}


class TestDataContractSlaRulesIntegration:
    """Rules generated from ODCS slaProperties, applied on Spark.

    The contract has one latency SLA of 4 days on three columns: ts (TIMESTAMP), ntz (TIMESTAMP_NTZ) and dt (DATE).
    Every test runs in three session time zones. Ages are at least a day away from the 4-day limit, so a midnight
    during the run can't change the result, except for a date exactly 4 days old, which must pass because dates are
    measured from today's midnight.
    """

    def test_incremental_flags_each_row_older_than_4_days(self, ws, spark):
        rules = _generate_rules_from_temp_contract(
            ws, spark, _SLA_CONTRACT, process_text_rules=False, generate_schema_validation=False
        )
        assert [(rule["name"], rule["check"]["function"]) for rule in rules] == [
            ("ts_latency", "is_data_fresh"),
            ("ntz_latency", "is_data_fresh"),
            ("dt_latency", "is_data_fresh"),
        ]

        test_df = spark.sql(
            """
            SELECT * FROM VALUES
              -- row_id, ts,                                    ntz,                                 dt
              (1, current_timestamp() - INTERVAL 2 DAYS,  localtimestamp() - INTERVAL 2 DAYS,  current_date() - 2),
              (2, current_timestamp() - INTERVAL 10 DAYS, localtimestamp() - INTERVAL 10 DAYS, current_date() - 10),
              (3, current_timestamp() - INTERVAL 2 DAYS,  localtimestamp() - INTERVAL 2 DAYS,  current_date() - 4),
              (4, NULL,                                   NULL,                                NULL)
            AS t(row_id, ts, ntz, dt)
            """
        )
        expected = {
            1: set(),  # 2 days old
            2: {"ts_latency", "ntz_latency", "dt_latency"},  # 10 days old
            3: set(),  # dt exactly 4 days old
            4: set(),  # NULLs aren't flagged
        }
        for time_zone in _SLA_TIME_ZONES:
            with _session_time_zone(spark, time_zone):
                assert _flagged_names_by_row_under_ansi(ws, spark, test_df, rules) == expected, time_zone

    def test_full_table_passes_while_the_newest_value_is_within_4_days(self, ws, spark):
        rules = _generate_rules_from_temp_contract(
            ws,
            spark,
            _SLA_CONTRACT,
            process_text_rules=False,
            generate_schema_validation=False,
            sla_checks_mode="full_table",
        )
        assert [(rule["name"], rule["check"]["function"]) for rule in rules] == [
            ("ts_latency", "is_aggr_not_less_than"),
            ("ntz_latency", "is_aggr_not_less_than"),
            ("dt_latency", "is_aggr_not_less_than"),
        ]

        # The newest values are 2 days old (dt exactly 4 days); the 30-day-old row doesn't matter.
        test_df = spark.sql(
            """
            SELECT * FROM VALUES
              -- row_id, ts,                                    ntz,                                 dt
              (1, current_timestamp() - INTERVAL 2 DAYS,  localtimestamp() - INTERVAL 2 DAYS,  current_date() - 4),
              (2, current_timestamp() - INTERVAL 30 DAYS, localtimestamp() - INTERVAL 30 DAYS, current_date() - 30)
            AS t(row_id, ts, ntz, dt)
            """
        )
        # With no values there is no newest value, so nothing is flagged either.
        all_null_df = spark.sql(
            "SELECT 1 AS row_id, CAST(NULL AS TIMESTAMP) AS ts, CAST(NULL AS TIMESTAMP_NTZ) AS ntz, "
            "CAST(NULL AS DATE) AS dt"
        )
        for time_zone in _SLA_TIME_ZONES:
            with _session_time_zone(spark, time_zone):
                assert _flagged_names_by_row_under_ansi(ws, spark, test_df, rules) == {1: set(), 2: set()}, time_zone
                assert _flagged_names_by_row_under_ansi(ws, spark, all_null_df, rules) == {1: set()}, time_zone

    def test_full_table_flags_every_row_when_the_newest_value_is_older_than_4_days(self, ws, spark):
        rules = _generate_rules_from_temp_contract(
            ws,
            spark,
            _SLA_CONTRACT,
            process_text_rules=False,
            generate_schema_validation=False,
            sla_checks_mode="full_table",
        )

        # The newest ts is 10 days old: stale. The newest ntz is 2 days old and the newest dt exactly 4: both fresh.
        test_df = spark.sql(
            """
            SELECT * FROM VALUES
              -- row_id, ts,                                    ntz,                                 dt
              (1, current_timestamp() - INTERVAL 10 DAYS, localtimestamp() - INTERVAL 2 DAYS,  current_date() - 4),
              (2, current_timestamp() - INTERVAL 11 DAYS, localtimestamp() - INTERVAL 30 DAYS, current_date() - 30)
            AS t(row_id, ts, ntz, dt)
            """
        )
        # Only ts fails, and its failure is reported on every row, with the SLA's message.
        expected = {("ts_latency", "No data in ts within the last 4 d (ODCS latency SLA)")}
        for time_zone in _SLA_TIME_ZONES:
            with _session_time_zone(spark, time_zone):
                assert _sla_errors_by_row(ws, spark, test_df, rules) == {1: expected, 2: expected}, time_zone
