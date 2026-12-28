from collections.abc import Callable
from unittest.mock import MagicMock, create_autospec

import pytest
from py4j.protocol import Py4JJavaError
from pyspark.errors import AnalysisException
from pyspark.sql import Column, DataFrame, Row, SparkSession
from pyspark.sql.functions import col, lit
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.sdk.service.database import DatabaseAPI, DatabaseCredential, DatabaseInstance
from databricks.sdk.service.postgres import DatabaseCredential as PostgresDatabaseCredential
from databricks.sdk.service.postgres import Endpoint, EndpointHosts, EndpointStatus, EndpointType, PostgresAPI
from databricks.sdk.service.iam import User

from databricks.labs.dqx.check_funcs import make_condition
from databricks.labs.dqx.checks_serializer import ChecksNormalizer, deserialize_checks, serialize_checks
from databricks.labs.dqx.config_serializer import ConfigSerializer
from databricks.labs.dqx.checks_storage import (
    DataFrameConverter,
    InstallationChecksStorageHandler,
    LakebaseChecksStorageHandler,
    TableChecksStorageHandler,
    is_table_location,
)
from databricks.labs.dqx.config import (
    InstallationChecksStorageConfig,
    LakebaseChecksStorageConfig,
    RunConfig,
    TableChecksStorageConfig,
)
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.errors import InvalidCheckError, InvalidConfigError, InvalidParameterError, UnsafeSqlQueryError
from databricks.labs.dqx.rule import DQDatasetRule, register_rule
from databricks.labs.dqx.rule_fingerprint import compute_rule_set_fingerprint_by_metadata

_SIMPLE_CHECK = [{"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}}]
_VERSIONING_COLUMNS = ("created_at", "rule_fingerprint", "rule_set_fingerprint")
_SEVERITY_THRESHOLD_COLUMNS = ("severity_warn_if", "severity_error_if")
_CUSTOM_CHECK = [{"criticality": "error", "check": {"function": "custom_not_null", "arguments": {"column": "id"}}}]


def custom_not_null(column: str) -> Column:
    return col(column)


_CUSTOM_CHECK_FUNCTIONS = {"custom_not_null": custom_not_null}


@pytest.mark.parametrize(
    "location, expected",
    [
        ("catalog.schema.table", True),  # Valid table location
        ("schema.table", True),  # Valid 2-level table location
        ("catalog.`my-schema`.table", True),  # Backticked schema with special chars
        ("catalog.`my-schema`.`my-table`", True),  # Backticked schema and table
        ("`my-schema`.table", True),  # Backticked schema in 2-level location
        ("catalog.schema.`my-table`", True),  # Backticked table with special chars
        ("`my-catalog`.schema.table", True),  # Backticked catalog with special chars
        ("`bad`catalog.schema.table", False),  # Malformed backticks (not spanning the segment)
        ("catalog/schema/table.yml", False),  # File path with known extension
        ("catalog.schema.table.json", False),  # File path with known extension
        ("", False),  # Empty string
        ("invalid_location", False),  # Malformed input
        ("catalog.schema.table\n", False),  # Trailing newline: quote_table_name would reject it
        ("catalog.`tick``name`.table", True),  # Escaped backtick inside a backticked part
    ],
)
def test_is_table_location(location: str, expected: bool):
    assert is_table_location(location) == expected


@pytest.mark.parametrize(
    "run_config_name",
    [
        "default'; DROP TABLE x; --",  # SQL injection via quote
        "a b",  # space
        "name'value",  # single quote
        "a;DELETE FROM t",  # semicolon
        "x\nDROP",  # newline
    ],
)
def test_save_to_table_rejects_unsafe_run_config_name(run_config_name: str):
    """save() with mode='overwrite' raises UnsafeSqlQueryError for run_config_name values outside the allowlist."""
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    ws.tables.get.side_effect = NotFound("table not found")  # _table_exists → False

    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(
        location="catalog.schema.table", run_config_name=run_config_name, mode="overwrite"
    )

    with pytest.raises(UnsafeSqlQueryError, match="run_config_name must not contain unsafe SQL"):
        handler.save(_SIMPLE_CHECK, config)


@pytest.mark.parametrize(
    "run_config_name",
    [
        "default",
        "my-job",
        "table.name",
        "run_v2",
        "A1.B2-C3_D4",
    ],
)
def test_save_to_table_accepts_valid_run_config_name(run_config_name: str):
    """save() with mode='overwrite' does not raise for run_config_name values matching the allowlist."""
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    ws.tables.get.side_effect = NotFound("table not found")

    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(
        location="catalog.schema.table", run_config_name=run_config_name, mode="overwrite"
    )

    # Should not raise — only asserting no UnsafeSqlQueryError
    try:
        handler.save(_SIMPLE_CHECK, config)
    except UnsafeSqlQueryError:
        pytest.fail(f"UnsafeSqlQueryError raised unexpectedly for run_config_name='{run_config_name}'")


def test_save_to_table_skips_run_config_name_check_in_append_mode():
    """save() with mode='append' does not validate run_config_name (replaceWhere is not used)."""
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    ws.tables.get.side_effect = NotFound("table not found")

    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(
        location="catalog.schema.table",
        run_config_name="default'; DROP TABLE x; --",  # would fail in overwrite mode
        mode="append",
    )

    try:
        handler.save(_SIMPLE_CHECK, config)
    except UnsafeSqlQueryError:
        pytest.fail("UnsafeSqlQueryError should not be raised in append mode")


class _MockField:
    """Minimal stand-in for a Spark StructField exposing only .name."""

    def __init__(self, name: str):
        self.name = name


def _make_handler_with_existing_table(
    schema_fields: list, location: str = "catalog.schema.table"
) -> tuple[TableChecksStorageHandler, TableChecksStorageConfig, MagicMock]:
    """Return a handler/config pair where the table already exists.

    *schema_fields* is set on the mock DataFrame returned by spark.read.table so that
    _ensure_versioning_columns sees the desired existing columns.  The idempotency guard
    is configured to report no matching fingerprint so save() always proceeds past it.
    """
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    spark.read.table.return_value.schema.fields = schema_fields
    # No matching fingerprint in the table → idempotency guard does not short-circuit
    spark.read.table.return_value.filter.return_value.limit.return_value.isEmpty.return_value = True
    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(location=location, run_config_name="default")
    return handler, config, spark


def test_ensure_versioning_columns_quotes_location():
    """ALTER TABLE statements use backtick-quoted identifiers to prevent SQL injection via location."""
    handler, config, spark = _make_handler_with_existing_table(schema_fields=[])

    handler.save(_SIMPLE_CHECK, config)

    expected_quoted = "`catalog`.`schema`.`table`"
    for actual_call in spark.sql.call_args_list:
        sql_str = actual_call.args[0]
        assert expected_quoted in sql_str, f"Expected quoted identifier in SQL: {sql_str!r}"


def test_ensure_versioning_columns_strips_existing_backticks_before_quoting():
    """`location` values that already contain backticks are normalised before quoting."""
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    spark.read.table.return_value.schema.fields = []
    spark.read.table.return_value.filter.return_value.limit.return_value.isEmpty.return_value = True
    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(location="`catalog`.`schema`.`table`", run_config_name="default")

    handler.save(_SIMPLE_CHECK, config)

    expected_quoted = "`catalog`.`schema`.`table`"
    for actual_call in spark.sql.call_args_list:
        assert expected_quoted in actual_call.args[0]


def test_ensure_versioning_columns_skips_ddl_when_all_columns_exist():
    """No ALTER TABLE is issued when the table already has all versioning and additional columns."""
    handler, config, spark = _make_handler_with_existing_table(
        schema_fields=[
            _MockField(col)
            for col in (
                *_VERSIONING_COLUMNS,
                "message_expr",
                "expanded_rule_fingerprints",
                *_SEVERITY_THRESHOLD_COLUMNS,
            )
        ]
    )

    handler.save(_SIMPLE_CHECK, config)

    spark.sql.assert_not_called()


def test_ensure_versioning_columns_adds_only_missing_columns():
    """Only the missing versioning and additional columns are added via ALTER TABLE."""
    # Table already has rule_fingerprint and rule_set_fingerprint but not the other columns
    handler, config, spark = _make_handler_with_existing_table(
        schema_fields=[_MockField("rule_fingerprint"), _MockField("rule_set_fingerprint")]
    )

    handler.save(_SIMPLE_CHECK, config)

    assert spark.sql.call_count == 5
    altered_columns = " ".join(call.args[0] for call in spark.sql.call_args_list)
    assert "created_at" in altered_columns
    assert "message_expr" in altered_columns
    assert "`expanded_rule_fingerprints` ARRAY<STRING>" in altered_columns
    assert "`severity_warn_if` STRING" in altered_columns
    assert "`severity_error_if` STRING" in altered_columns
    assert "`rule_fingerprint`" not in altered_columns


def test_ensure_columns_quotes_added_column_names():
    """Columns added via ALTER TABLE are backtick-quoted, like the table name."""
    handler, config, spark = _make_handler_with_existing_table(
        schema_fields=[_MockField(col) for col in _VERSIONING_COLUMNS]
    )

    handler.save(_SIMPLE_CHECK, config)

    assert [call.args[0] for call in spark.sql.call_args_list] == [
        "ALTER TABLE `catalog`.`schema`.`table` ADD COLUMN `message_expr` STRING",
        "ALTER TABLE `catalog`.`schema`.`table` ADD COLUMN `expanded_rule_fingerprints` ARRAY<STRING>",
        "ALTER TABLE `catalog`.`schema`.`table` ADD COLUMN `severity_warn_if` STRING",
        "ALTER TABLE `catalog`.`schema`.`table` ADD COLUMN `severity_error_if` STRING",
    ]


def test_save_in_append_mode_with_none_config_fingerprint_writes_to_new_table():
    """config.rule_set_fingerprint=None (the default) does not suppress save() when the table is new.

    save() always computes rule_set_fingerprint from the checks content.  config.rule_set_fingerprint
    is a load-time filter, not a save-time override — setting it to None must never be interpreted
    as "no version known, skip the write".
    """
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    ws.tables.get.side_effect = NotFound("table not found")  # _table_exists → False

    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(
        location="catalog.schema.table",
        run_config_name="default",
        mode="append",
        rule_set_fingerprint=None,  # explicit default — must not suppress the write
    )

    handler.save(_SIMPLE_CHECK, config)

    # saveAsTable must be called: the None config fingerprint is irrelevant to save()
    spark.createDataFrame.return_value.write.saveAsTable.assert_called_once()


def test_save_in_append_mode_skips_write_when_computed_fingerprint_already_exists():
    """save() is idempotent: a second call with identical checks is skipped.

    Idempotency is keyed on the fingerprint *computed from the checks content*, not on
    config.rule_set_fingerprint.  When the table already contains a matching fingerprint,
    saveAsTable must NOT be called again regardless of the config fingerprint value.
    """
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    # _table_exists → True (ws.tables.get does not raise)
    spark.read.table.return_value.schema.fields = [_MockField(c) for c in _VERSIONING_COLUMNS]
    # isEmpty() → fingerprint already in table → idempotency guard fires;
    # no saved row has a NULL expanded_rule_fingerprints → no backfill
    spark.read.table.return_value.filter.return_value.isEmpty.return_value = False
    spark.read.table.return_value.filter.return_value.join.return_value.isEmpty.return_value = True

    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(
        location="catalog.schema.table",
        run_config_name="default",
        mode="append",
        rule_set_fingerprint=None,
    )

    handler.save(_SIMPLE_CHECK, config)

    spark.createDataFrame.return_value.write.saveAsTable.assert_not_called()


def test_save_in_append_mode_proceeds_when_computed_fingerprint_differs_from_existing():
    """save() appends a new version when the computed fingerprint is not yet in the table.

    Demonstrates that config.rule_set_fingerprint=None means "no filter at load time", not
    "skip the write".  A new fingerprint (different checks content) always triggers a write.
    """
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    # _table_exists → True
    spark.read.table.return_value.schema.fields = [_MockField(c) for c in _VERSIONING_COLUMNS]
    # isEmpty() returns True → no matching fingerprint in table → write proceeds
    spark.read.table.return_value.filter.return_value.isEmpty.return_value = True

    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(
        location="catalog.schema.table",
        run_config_name="default",
        mode="append",
        rule_set_fingerprint=None,
    )

    handler.save(_SIMPLE_CHECK, config)

    spark.createDataFrame.return_value.write.saveAsTable.assert_called_once()


def test_save_writes_metadata_only_edit_with_new_rule_set_fingerprint():
    """A save that changes only user_metadata writes the rules with a new rule set fingerprint (#1476).

    Whether the table already holds a fingerprint is decided by a Spark filter, so the skip itself is covered by
    the Delta and Lakebase integration tests. This test checks what each save writes.
    """
    stored_checks = [{**_SIMPLE_CHECK[0], "user_metadata": {"threshold_pct": "50"}}]
    edited_checks = [{**_SIMPLE_CHECK[0], "user_metadata": {"threshold_pct": "10"}}]
    stored_fingerprint = compute_rule_set_fingerprint_by_metadata(stored_checks)
    edited_fingerprint = compute_rule_set_fingerprint_by_metadata(edited_checks)

    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    spark.read.table.return_value.schema.fields = [_MockField(c) for c in _VERSIONING_COLUMNS]
    # isEmpty() returns True: the table has no version with the computed fingerprint, so each save writes.
    spark.read.table.return_value.filter.return_value.isEmpty.return_value = True

    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(location="catalog.schema.table", run_config_name="default", mode="overwrite")
    handler.save(stored_checks, config)
    handler.save(edited_checks, config)

    stored_rows, edited_rows = (call.args[0] for call in spark.createDataFrame.call_args_list)
    assert stored_fingerprint != edited_fingerprint
    assert stored_fingerprint in stored_rows[0]
    assert edited_fingerprint in edited_rows[0]
    assert stored_fingerprint not in edited_rows[0]


def _make_handler_with_stored_rule_set(
    has_null_expanded_fingerprints: bool, location: str = "catalog.schema.table"
) -> tuple[TableChecksStorageHandler, TableChecksStorageConfig, MagicMock]:
    """Build a handler whose existing table already holds the rule set being saved."""
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    spark.read.table.return_value.schema.fields = [
        _MockField(c)
        for c in (*_VERSIONING_COLUMNS, "message_expr", "expanded_rule_fingerprints", *_SEVERITY_THRESHOLD_COLUMNS)
    ]
    # The rule set is already stored; the backfill checks whether a row being saved lacks expanded fingerprints
    existing_rows = spark.read.table.return_value.filter.return_value
    existing_rows.isEmpty.return_value = False
    existing_rows.join.return_value.isEmpty.return_value = not has_null_expanded_fingerprints
    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(location=location, run_config_name="default", mode="append")
    return handler, config, spark


def test_save_backfills_expanded_fingerprints_for_stored_rule_set():
    """Re-saving a rule set stored before expanded_rule_fingerprints existed fills in only that column."""
    handler, config, spark = _make_handler_with_stored_rule_set(has_null_expanded_fingerprints=True)

    handler.save(_SIMPLE_CHECK, config)

    spark.createDataFrame.return_value.write.saveAsTable.assert_not_called()
    statements = [call.args[0] for call in spark.sql.call_args_list]
    merges = [stmt for stmt in statements if stmt.startswith("MERGE INTO `catalog`.`schema`.`table`")]
    assert len(merges) == 1
    assert "WHEN MATCHED AND target.expanded_rule_fingerprints IS NULL" in merges[0]
    assert "target.rule_fingerprint = source.rule_fingerprint" in merges[0]
    assert "WHEN NOT MATCHED" not in merges[0]
    assert any(stmt.startswith("DROP VIEW IF EXISTS dqx_expanded_rule_fingerprints_") for stmt in statements)


def test_save_skips_backfill_when_expanded_fingerprints_present():
    """No MERGE is issued when every stored row already has expanded_rule_fingerprints (e.g. append-only tables)."""
    handler, config, spark = _make_handler_with_stored_rule_set(has_null_expanded_fingerprints=False)

    handler.save(_SIMPLE_CHECK, config)

    spark.sql.assert_not_called()
    spark.createDataFrame.return_value.write.saveAsTable.assert_not_called()


@pytest.mark.parametrize(
    "error",
    [
        AnalysisException(message="DELTA_CONCURRENT_APPEND"),
        # On classic clusters, Java errors PySpark doesn't map (e.g. ConcurrentAppendException) arrive unmapped.
        # Its constructor needs a live JVM object, so the error is created without calling it.
        Py4JJavaError.__new__(Py4JJavaError),
    ],
    ids=["pyspark", "py4j"],
)
def test_save_skips_rule_set_when_backfill_fails(error: Exception):
    """A failing backfill (e.g. a concurrent write or missing MODIFY permission) does not fail the no-op save."""
    handler, config, spark = _make_handler_with_stored_rule_set(has_null_expanded_fingerprints=True)

    def fail_merge(statement: str) -> None:
        if statement.startswith("MERGE INTO"):
            raise error

    spark.sql.side_effect = fail_merge

    handler.save(_SIMPLE_CHECK, config)

    spark.createDataFrame.return_value.write.saveAsTable.assert_not_called()
    statements = [call.args[0] for call in spark.sql.call_args_list]
    assert any(stmt.startswith("DROP VIEW IF EXISTS dqx_expanded_rule_fingerprints_") for stmt in statements)


def test_save_backfill_rejects_unsafe_location():
    """The table location is validated before it is embedded in the backfill MERGE statement."""
    handler, config, spark = _make_handler_with_stored_rule_set(
        has_null_expanded_fingerprints=True, location="catalog.schema.table; DROP TABLE other"
    )

    with pytest.raises(InvalidParameterError, match="Invalid table or view name"):
        handler.save(_SIMPLE_CHECK, config)

    spark.sql.assert_not_called()


@pytest.mark.parametrize(
    "location, quoted_location",
    [
        # Parts named like SQL keywords are valid identifiers once quoted.
        ("main.analyze.dq_checks", "`main`.`analyze`.`dq_checks`"),
        ("main.default.merge", "`main`.`default`.`merge`"),
        # A backtick-quoted part keeps its dot instead of being split into two parts.
        ("`my.cat`.schema.checks", "`my.cat`.`schema`.`checks`"),
    ],
)
def test_save_backfill_quotes_each_part_of_location(location: str, quoted_location: str):
    """The backfill MERGE targets the table named by the location, whatever its parts are called."""
    handler, config, spark = _make_handler_with_stored_rule_set(has_null_expanded_fingerprints=True, location=location)

    handler.save(_SIMPLE_CHECK, config)

    statements = [call.args[0] for call in spark.sql.call_args_list]
    assert any(stmt.startswith(f"MERGE INTO {quoted_location} AS target") for stmt in statements)


@pytest.mark.parametrize(
    "location, quoted_location",
    [
        ("main.analyze.dq_checks", "`main`.`analyze`.`dq_checks`"),
        ("`my.cat`.schema.checks", "`my.cat`.`schema`.`checks`"),
    ],
)
def test_ensure_columns_quotes_each_part_of_location(location: str, quoted_location: str):
    """Columns are added to the table named by the location, whatever its parts are called."""
    handler, config, spark = _make_handler_with_existing_table(
        schema_fields=[_MockField(col) for col in (*_VERSIONING_COLUMNS, "message_expr", *_SEVERITY_THRESHOLD_COLUMNS)],
        location=location,
    )

    handler.save(_SIMPLE_CHECK, config)

    spark.sql.assert_called_once_with(
        f"ALTER TABLE {quoted_location} ADD COLUMN `expanded_rule_fingerprints` ARRAY<STRING>"
    )


def _resolve_stored_fingerprints(
    check: dict, custom_checks: dict[str, Callable] | None = None
) -> tuple[str | None, str, list[str]]:
    return DataFrameConverter.resolve_stored_fingerprints(check, ChecksNormalizer.normalize([check])[0], custom_checks)


def test_resolve_stored_fingerprints_for_plain_check():
    """A check without for_each_column expands to a single fingerprint equal to the applied rule's."""
    check = {"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}}

    name, rule_fingerprint, expanded = _resolve_stored_fingerprints(check)

    applied = deserialize_checks([check])[0]
    assert expanded == [applied.rule_fingerprint]
    assert (name, rule_fingerprint) == (applied.name, applied.rule_fingerprint)
    assert (name, rule_fingerprint) == DataFrameConverter.resolve_name_and_fingerprint(
        check, ChecksNormalizer.normalize([check])[0]
    )


def test_resolve_stored_fingerprints_for_for_each_column_check_with_filter():
    """A for_each_column check expands to the applied per-column fingerprints, in column order."""
    check = {
        "criticality": "warn",
        "filter": "b > 0",
        "check": {"function": "is_not_null", "for_each_column": ["c", "a", "b"]},
    }

    name, compact_fingerprint, expanded = _resolve_stored_fingerprints(check)

    applied = deserialize_checks([check])
    assert expanded == [rule.rule_fingerprint for rule in applied]
    assert [rule.column for rule in applied] == ["c", "a", "b"]
    assert len(set(expanded)) == 3
    assert (name, compact_fingerprint) == DataFrameConverter.resolve_name_and_fingerprint(
        check, ChecksNormalizer.normalize([check])[0]
    )
    assert compact_fingerprint not in expanded


def _custom_not_negative(column: str) -> Column:
    return make_condition(col(column) < 0, "negative", f"{column}_negative")


def test_resolve_stored_fingerprints_for_custom_check():
    """Custom check functions are resolved through the provided mapping."""
    check = {
        "criticality": "error",
        "check": {"function": "_custom_not_negative", "for_each_column": ["x", "y"]},
    }
    custom_checks = {"_custom_not_negative": _custom_not_negative}

    _, _, expanded = _resolve_stored_fingerprints(check, custom_checks)

    assert expanded == [rule.rule_fingerprint for rule in deserialize_checks([check], custom_checks)]
    assert len(expanded) == 2


def _lakebase_config() -> LakebaseChecksStorageConfig:
    """Build a valid LakebaseChecksStorageConfig without touching any database."""
    return LakebaseChecksStorageConfig(
        location="db.schema.table",
        instance_name="my-instance",
        run_config_name="default",
    )


_LAKEBASE_ENDPOINT = "projects/dqx-studio-db/branches/production/endpoints/primary"


def _lakebase_ws() -> MagicMock:
    # create_autospec(WorkspaceClient) does not spec the property-backed service APIs, so spec them explicitly
    # to catch wrong argument names on get_endpoint / generate_database_credential.
    ws = create_autospec(WorkspaceClient)
    ws.postgres = create_autospec(PostgresAPI, instance=True)
    ws.database = create_autospec(DatabaseAPI, instance=True)
    return ws


def _endpoint(host: str | None, endpoint_type: EndpointType = EndpointType.ENDPOINT_TYPE_READ_WRITE) -> Endpoint:
    return Endpoint(status=EndpointStatus(hosts=EndpointHosts(host=host), endpoint_type=endpoint_type))


def _lakebase_handler(ws: MagicMock) -> LakebaseChecksStorageHandler:
    spark = create_autospec(SparkSession)
    return LakebaseChecksStorageHandler(ws, spark)


def test_lakebase_connection_url_resolves_autoscaling_endpoint_host():
    ws = _lakebase_ws()
    ws.postgres.get_endpoint.return_value = _endpoint("ep-primary.database.example.com")
    ws.current_user.me.return_value.user_name = "user@example.com"
    config = LakebaseChecksStorageConfig(
        location="databricks_postgres.dqx_studio.dq_rules_core", endpoint=_LAKEBASE_ENDPOINT
    )

    url = _lakebase_handler(ws)._get_connection_url(config)

    assert url == (
        "postgresql+psycopg2://user@example.com@ep-primary.database.example.com:5432/databricks_postgres?sslmode=require"
    )
    ws.postgres.get_endpoint.assert_called_once_with(name=_LAKEBASE_ENDPOINT)
    ws.database.get_database_instance.assert_not_called()


def test_lakebase_connection_url_uses_client_id_with_autoscaling_endpoint():
    ws = _lakebase_ws()
    ws.postgres.get_endpoint.return_value = _endpoint("ep-primary.database.example.com")
    config = LakebaseChecksStorageConfig(
        location="databricks_postgres.dqx_studio.dq_rules_core",
        endpoint=_LAKEBASE_ENDPOINT,
        client_id="00000000-0000-0000-0000-000000000000",
    )

    url = _lakebase_handler(ws)._get_connection_url(config)

    assert url.startswith("postgresql+psycopg2://00000000-0000-0000-0000-000000000000@ep-primary.database.example.com:")
    ws.current_user.me.assert_not_called()


@pytest.mark.parametrize(
    "endpoint, error",
    [
        (Endpoint(status=None), "returned no status"),
        (
            Endpoint(status=EndpointStatus(hosts=None, endpoint_type=EndpointType.ENDPOINT_TYPE_READ_WRITE)),
            "has no host",
        ),
        (_endpoint(None), "has no host"),
        (
            _endpoint("ep-replica.database.example.com", EndpointType.ENDPOINT_TYPE_READ_ONLY),
            "is not a read/write endpoint",
        ),
    ],
)
def test_lakebase_connection_url_raises_when_autoscaling_endpoint_is_not_usable(endpoint, error):
    ws = _lakebase_ws()
    ws.postgres.get_endpoint.return_value = endpoint
    config = LakebaseChecksStorageConfig(location="db.schema.table", endpoint=_LAKEBASE_ENDPOINT)

    with pytest.raises(InvalidConfigError, match=error):
        _lakebase_handler(ws)._get_connection_url(config)


def test_lakebase_connection_url_uses_the_identity_user_name():
    ws = _lakebase_ws()
    ws.postgres.get_endpoint.return_value = _endpoint("ep-primary.database.example.com")
    ws.current_user.me.return_value = User(user_name="user@example.com", id="123")
    config = LakebaseChecksStorageConfig(location="db.schema.table", endpoint=_LAKEBASE_ENDPOINT)

    url = _lakebase_handler(ws)._get_connection_url(config)

    assert url.startswith("postgresql+psycopg2://user@example.com@ep-primary.database.example.com:")


@pytest.mark.parametrize("user_name", [None, ""])
def test_lakebase_connection_url_raises_when_identity_has_no_user_name(user_name):
    """Postgres roles are named after a user's email or a service principal's application ID (its user_name), never
    the numeric SCIM id, so an identity with no user_name gets a clear error rather than a login as a missing role."""
    ws = _lakebase_ws()
    ws.postgres.get_endpoint.return_value = _endpoint("ep-primary.database.example.com")
    ws.current_user.me.return_value = User(user_name=user_name, id="123")
    config = LakebaseChecksStorageConfig(location="db.schema.table", endpoint=_LAKEBASE_ENDPOINT)

    with pytest.raises(InvalidConfigError, match="Could not determine the workspace identity"):
        _lakebase_handler(ws)._get_connection_url(config)


def test_lakebase_connection_url_resolves_database_instance_host():
    ws = _lakebase_ws()
    ws.database.get_database_instance.return_value = DatabaseInstance(
        name="my-instance", read_write_dns="instance.database.example.com"
    )
    ws.current_user.me.return_value.user_name = "user@example.com"

    url = _lakebase_handler(ws)._get_connection_url(_lakebase_config())

    assert url == "postgresql+psycopg2://user@example.com@instance.database.example.com:5432/db?sslmode=require"
    ws.database.get_database_instance.assert_called_once_with("my-instance")
    ws.postgres.get_endpoint.assert_not_called()


def test_lakebase_before_connect_generates_autoscaling_endpoint_credential():
    ws = _lakebase_ws()
    ws.postgres.generate_database_credential.return_value = PostgresDatabaseCredential(token="endpoint-token")
    config = LakebaseChecksStorageConfig(location="db.schema.table", endpoint=_LAKEBASE_ENDPOINT)
    cparams = {}

    _lakebase_handler(ws)._prepare_before_connect(config)(None, None, None, cparams)

    assert cparams["password"] == "endpoint-token"
    ws.postgres.generate_database_credential.assert_called_once_with(endpoint=_LAKEBASE_ENDPOINT)
    ws.database.generate_database_credential.assert_not_called()


def test_lakebase_before_connect_raises_when_endpoint_credential_has_no_token():
    ws = _lakebase_ws()
    ws.postgres.generate_database_credential.return_value = PostgresDatabaseCredential(token=None)
    config = LakebaseChecksStorageConfig(location="db.schema.table", endpoint=_LAKEBASE_ENDPOINT)

    with pytest.raises(InvalidConfigError, match="Lakebase credential response contained no token."):
        _lakebase_handler(ws)._prepare_before_connect(config)(None, None, None, {})


def test_lakebase_connection_url_raises_when_database_instance_has_no_dns():
    ws = _lakebase_ws()
    ws.database.get_database_instance.return_value = DatabaseInstance(name="my-instance", read_write_dns=None)

    with pytest.raises(InvalidConfigError, match="has no read/write DNS"):
        _lakebase_handler(ws)._get_connection_url(_lakebase_config())


def test_lakebase_before_connect_generates_database_instance_credential():
    ws = _lakebase_ws()
    ws.database.generate_database_credential.return_value = DatabaseCredential(token="instance-token")
    cparams = {}

    _lakebase_handler(ws)._prepare_before_connect(_lakebase_config())(None, None, None, cparams)

    assert cparams["password"] == "instance-token"
    assert ws.database.generate_database_credential.call_args.kwargs["instance_names"] == ["my-instance"]
    ws.postgres.generate_database_credential.assert_not_called()


def _installation_handler(lakebase_instance_name: str | None = None) -> InstallationChecksStorageHandler:
    config_serializer = create_autospec(ConfigSerializer)
    config_serializer.load_run_config.return_value = RunConfig(
        checks_location="db.schema.table", lakebase_instance_name=lakebase_instance_name
    )
    ws = create_autospec(WorkspaceClient)
    spark = create_autospec(SparkSession)
    return InstallationChecksStorageHandler(ws, spark, config_serializer)


def test_installation_storage_routes_autoscaling_endpoint_to_lakebase_without_run_config_instance():
    handler = _installation_handler(lakebase_instance_name="run-config-instance")
    config = InstallationChecksStorageConfig(endpoint=_LAKEBASE_ENDPOINT, install_folder="/Workspace/dqx")

    resolved_handler, resolved_config = handler._get_storage_handler_and_config(config)

    assert resolved_handler is handler.lakebase_handler
    assert resolved_config.endpoint == _LAKEBASE_ENDPOINT
    assert resolved_config.instance_name is None  # the explicit endpoint is not combined with the run config's instance


def test_installation_storage_rejects_both_instance_name_and_endpoint():
    handler = _installation_handler()
    config = InstallationChecksStorageConfig(
        location="db.schema.table",
        overwrite_location=True,
        instance_name="instance",
        endpoint=_LAKEBASE_ENDPOINT,
        install_folder="/Workspace/dqx",
    )

    with pytest.raises(InvalidParameterError, match="Specify either 'instance_name' or 'endpoint', not both."):
        handler._get_storage_handler_and_config(config)


def test_installation_storage_rejects_invalid_endpoint():
    handler = _installation_handler()
    config = InstallationChecksStorageConfig(
        location="db.schema.table", overwrite_location=True, endpoint="primary", install_folder="/Workspace/dqx"
    )

    with pytest.raises(InvalidParameterError, match="Invalid Lakebase endpoint"):
        handler._get_storage_handler_and_config(config)


def _normalize_lakebase_checks(checks: list[dict], config: LakebaseChecksStorageConfig) -> list[dict]:
    """Invoke the pure Lakebase normalization step under test.

    Calls the real normalization logic (types survive, message_expr copied) without a live
    Lakebase connection.
    """
    return LakebaseChecksStorageHandler._normalize_checks(checks, config)


def test_lakebase_table_definition_includes_nullable_message_expr_column():
    """get_table_definition exposes a nullable text message_expr column."""
    table = LakebaseChecksStorageHandler.get_table_definition("schema", "table")

    message_expr_col = table.columns["message_expr"]
    assert message_expr_col.nullable
    # Text renders as a variable-length string type in the Postgres dialect.
    assert "TEXT" in message_expr_col.type.__class__.__name__.upper() or "STRING" in str(message_expr_col.type).upper()


def test_lakebase_normalize_checks_emits_message_expr_when_present():
    """_normalize_checks copies a top-level message_expr onto the normalized row."""
    checks = [
        {
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
            "message_expr": "'custom message'",
        }
    ]

    normalized = _normalize_lakebase_checks(checks, _lakebase_config())

    assert normalized[0]["message_expr"] == "'custom message'"


def test_lakebase_normalize_checks_message_expr_defaults_to_none():
    """_normalize_checks sets message_expr to None when the check omits it."""
    normalized = _normalize_lakebase_checks(_SIMPLE_CHECK, _lakebase_config())

    assert normalized[0]["message_expr"] is None


def test_lakebase_normalize_checks_preserves_non_string_user_metadata():
    """Lakebase stores user_metadata as JSONB, so non-string values pass through unchanged (no json.dumps)."""
    checks = [
        {
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
            "user_metadata": {"confidence": 0.95, "enabled": True, "owner": "a@b.com"},
        }
    ]

    normalized = _normalize_lakebase_checks(checks, _lakebase_config())

    assert normalized[0]["user_metadata"] == {"confidence": 0.95, "enabled": True, "owner": "a@b.com"}


def test_lakebase_table_definition_omits_message_expr_when_disabled():
    """get_table_definition(include_message_expr=False) drops the message_expr column (legacy tables)."""
    table = LakebaseChecksStorageHandler.get_table_definition("schema", "table", include_message_expr=False)

    assert "message_expr" not in table.columns
    # Default keeps it, mirroring the versioning column behavior.
    default_table = LakebaseChecksStorageHandler.get_table_definition("schema", "table")
    assert "message_expr" in default_table.columns


def test_lakebase_table_definition_expanded_fingerprints_column():
    """get_table_definition includes a JSONB expanded_rule_fingerprints column unless disabled (legacy tables)."""
    table = LakebaseChecksStorageHandler.get_table_definition("schema", "table")
    legacy_table = LakebaseChecksStorageHandler.get_table_definition(
        "schema", "table", include_expanded_fingerprints=False
    )

    assert table.columns["expanded_rule_fingerprints"].type.__class__.__name__ == "JSONB"
    assert "expanded_rule_fingerprints" not in legacy_table.columns


def test_lakebase_normalize_checks_emits_expanded_fingerprints():
    """_normalize_checks stores the per-column fingerprints of a for_each_column check."""
    checks = [{"criticality": "error", "check": {"function": "is_not_null", "for_each_column": ["a", "b"]}}]

    normalized = _normalize_lakebase_checks(checks, _lakebase_config())

    assert normalized[0]["expanded_rule_fingerprints"] == [rule.rule_fingerprint for rule in deserialize_checks(checks)]


def test_row_to_check_dict_omits_message_expr_for_legacy_row():
    """A row without a message_expr field (legacy table) yields a dict without the key."""
    row = Row(
        name="id_not_null",
        criticality="error",
        check=Row(function="is_not_null", for_each_column=[], arguments={}),
        filter=None,
        user_metadata=None,
    )

    check_dict = DataFrameConverter._row_to_check_dict(row)

    assert "message_expr" not in check_dict


def test_row_to_check_dict_reads_message_expr_when_present():
    """A row carrying message_expr surfaces it on the reconstructed check dict."""
    row = Row(
        name="id_not_null",
        criticality="error",
        check=Row(function="is_not_null", for_each_column=[], arguments={}),
        filter=None,
        user_metadata=None,
        message_expr="'m'",
    )

    check_dict = DataFrameConverter._row_to_check_dict(row)

    assert check_dict["message_expr"] == "'m'"


def test_row_to_check_dict_handles_null_user_metadata_value():
    """A legacy row whose user_metadata map holds a SQL NULL value decodes to None, not a crash."""
    row = Row(
        name="id_not_null",
        criticality="error",
        check=Row(function="is_not_null", for_each_column=[], arguments={"column": '"id"'}),
        filter=None,
        user_metadata={"missing": None, "owner": '"a@b.com"'},
    )

    check_dict = DataFrameConverter._row_to_check_dict(row)

    assert check_dict["user_metadata"] == {"missing": None, "owner": "a@b.com"}


def test_save_checks_to_table_stores_resolved_name_and_fingerprint_for_custom_check():
    ws, spark = _mock_spark_without_table()
    engine = DQEngine(ws, spark=spark)

    engine.save_checks(
        _CUSTOM_CHECK,
        TableChecksStorageConfig(location="catalog.schema.table"),
        custom_check_functions=_CUSTOM_CHECK_FUNCTIONS,
    )

    rule = deserialize_checks(_CUSTOM_CHECK, _CUSTOM_CHECK_FUNCTIONS)[0]
    row = _saved_table_rows(spark)[0]
    assert row[0] == rule.name
    assert row[2]["function"] == "custom_not_null"
    assert row[8] == rule.rule_fingerprint
    spark.createDataFrame.return_value.write.saveAsTable.assert_called_once()


def test_save_checks_to_table_rejects_custom_check_without_custom_check_functions():
    ws, spark = _mock_spark_without_table()
    engine = DQEngine(ws, spark=spark)

    with pytest.raises(InvalidCheckError, match="custom_not_null"):
        engine.save_checks(_CUSTOM_CHECK, TableChecksStorageConfig(location="catalog.schema.table"))

    spark.createDataFrame.assert_not_called()


def test_save_checks_to_installation_table_uses_custom_check_functions():
    ws, spark = _mock_spark_without_table()
    engine = DQEngine(ws, spark=spark)
    config = InstallationChecksStorageConfig(
        location="catalog.schema.table", overwrite_location=True, install_folder="/Workspace/dqx"
    )

    engine.save_checks(_CUSTOM_CHECK, config, custom_check_functions=_CUSTOM_CHECK_FUNCTIONS)

    rule = deserialize_checks(_CUSTOM_CHECK, _CUSTOM_CHECK_FUNCTIONS)[0]
    assert _saved_table_rows(spark)[0][8] == rule.rule_fingerprint


@register_rule("dataset")
def custom_dataset_check(col_name: str) -> tuple[Column, Callable]:
    def apply(df: DataFrame) -> DataFrame:
        return df.withColumn("tmp_cond", lit(False))

    return make_condition(condition=col("tmp_cond"), message=f"{col_name} failed", alias="tmp_alias"), apply


def test_save_checks_to_table_with_serialized_custom_dataset_rule():
    checks = serialize_checks(
        [
            DQDatasetRule(
                criticality="error",
                check_func=custom_dataset_check,
                name="test custom check",
                check_func_kwargs={"col_name": "x"},
            )
        ]
    )
    custom_check_functions = {"custom_dataset_check": custom_dataset_check}
    config = TableChecksStorageConfig(location="catalog.schema.table", mode="append")
    ws, spark = _mock_spark_without_table()
    engine = DQEngine(ws, spark=spark)

    with pytest.raises(InvalidCheckError, match="custom_dataset_check"):
        engine.save_checks(checks, config)

    engine.save_checks(checks, config, custom_check_functions=custom_check_functions)

    rule = deserialize_checks(checks, custom_check_functions)[0]
    row = _saved_table_rows(spark)[0]
    assert row[0] == "test custom check"
    assert row[2]["function"] == "custom_dataset_check"
    assert row[8] == rule.rule_fingerprint


def _saved_table_rows(spark: MagicMock) -> list[list]:
    return spark.createDataFrame.call_args.args[0]


def _mock_spark_without_table() -> tuple[MagicMock, MagicMock]:
    ws = create_autospec(WorkspaceClient)
    ws.tables.get.side_effect = NotFound("table not found")
    spark = create_autospec(SparkSession)
    return ws, spark


def test_save_to_table_looks_up_quoted_location_by_its_unquoted_name():
    """A quoted part with an escaped backtick is looked up in Unity Catalog as the name it stands for."""
    spark = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    ws.tables.get.side_effect = NotFound("table not found")

    handler = TableChecksStorageHandler(ws, spark)
    config = TableChecksStorageConfig(location="catalog.`tick``name`.table", run_config_name="default", mode="append")
    handler.save(_SIMPLE_CHECK, config)

    assert ws.tables.get.call_args.kwargs["full_name"] == "catalog.tick%60name.table"
