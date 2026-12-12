"""Unit tests for the Unity Catalog metadata enrichment module.

Covers Pydantic config validators, the *UnityCatalogMetadata* value type, collectors (table
metadata, tags, column + table upstream lineage, external lineage), and the top-level
*build_unity_catalog_metadata* builder. No real Spark or workspace is involved — all
externals are mocked with *create_autospec*.
"""

import json
from collections.abc import Callable, Iterator
from unittest.mock import create_autospec

import pytest
from pydantic import ValidationError
from pyspark.sql import DataFrame, Row, SparkSession
from pyspark.sql.catalog import Catalog

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import (
    ColumnInfo,
    ColumnRelationship,
    ExternalLineageExternalMetadataInfo,
    ExternalLineageFileInfo,
    ExternalLineageInfo,
    ExternalLineageObject,
    ExternalLineageRelationshipInfo,
    ExternalLineageTableInfo,
    LineageDirection,
    SystemType,
    TableInfo,
)

from databricks.labs.dqx.config import (
    ColumnUpstreamLineageConfig,
    ExternalLineageConfig,
    UnityCatalogMetadataConfig,
)
from databricks.labs.dqx.profiler.unity_catalog_metadata import (
    UnityCatalogMetadata,
    build_unity_catalog_metadata,
    collect_column_upstream_lineage,
    collect_external_upstream_lineage,
    collect_table_comments,
    collect_table_tags,
    collect_upstream_table_lineage,
    serialize_unity_catalog_metadata,
)


def test_unity_catalog_metadata_serializes_an_empty_column_list():
    metadata = UnityCatalogMetadata(columns=[])
    assert serialize_unity_catalog_metadata(metadata) == '{"columns": []}'


def test_unity_catalog_metadata_json_emits_columns_only_for_baseline_shape():
    metadata = UnityCatalogMetadata(columns=[{"name": "id", "type": "string"}])
    payload = json.loads(serialize_unity_catalog_metadata(metadata))
    assert payload == {"columns": [{"name": "id", "type": "string"}]}
    # The baseline shape has no `table` key; None fields are omitted from the payload.
    assert "table" not in payload


def test_unity_catalog_metadata_json_emits_only_populated_enrichment_keys():
    metadata = UnityCatalogMetadata(
        table="main.default.users",
        columns=[{"name": "id", "type": "string"}],
        table_comment="users dim",
        external_lineage=[
            {
                "target_table": "main.default.users",
                "source_kind": "external_metadata",
                "source_name": "sap_sd_invoices",
                "system_type": None,
                "entity_type": None,
                "columns": [],
                "properties": None,
            }
        ],
    )
    payload = json.loads(serialize_unity_catalog_metadata(metadata))
    assert payload == {
        "table": "main.default.users",
        "columns": [{"name": "id", "type": "string"}],
        "table_comment": "users dim",
        "external_lineage": [
            {
                "target_table": "main.default.users",
                "source_kind": "external_metadata",
                "source_name": "sap_sd_invoices",
                "system_type": None,
                "entity_type": None,
                "columns": [],
                "properties": None,
            }
        ],
    }
    # Unset fields (tags, lineage, upstream_tables) must not appear.
    for omitted in ("table_tags", "column_upstream_lineage", "upstream_tables"):
        assert omitted not in payload


# -- Pydantic config validation ----------------------------------------------------------


def test_unity_catalog_metadata_config_defaults_enable_everything():
    config = UnityCatalogMetadataConfig()
    assert config.include_table_comment is True
    assert config.include_column_comments is True
    assert config.include_tags is True
    assert isinstance(config.column_upstream_lineage, ColumnUpstreamLineageConfig)
    assert isinstance(config.external_lineage, ExternalLineageConfig)


def test_unity_catalog_metadata_config_sub_models_optional():
    config = UnityCatalogMetadataConfig(column_upstream_lineage=None, external_lineage=None)
    assert config.column_upstream_lineage is None
    assert config.external_lineage is None


@pytest.mark.parametrize(
    "field, value",
    [
        ("depth", 0),
        ("lookback_days", 0),
        ("max_nodes", 0),
    ],
)
def test_column_upstream_lineage_config_rejects_zero(field, value):
    with pytest.raises(ValidationError):
        ColumnUpstreamLineageConfig(**{field: value})


def test_column_upstream_lineage_config_depth_none_allowed():
    assert ColumnUpstreamLineageConfig(depth=None).depth is None


def test_external_lineage_config_rejects_zero():
    with pytest.raises(ValidationError):
        ExternalLineageConfig(max_relationships=0)


def test_unity_catalog_metadata_config_forbids_unknown_fields():
    with pytest.raises(ValidationError):
        UnityCatalogMetadataConfig(unexpected=True)  # type: ignore[call-arg]


# -- test helpers ------------------------------------------------------------------------


def _dataframe_with_rows(rows: list[Row]) -> DataFrame:
    """Return an autospec'd DataFrame whose chainable ops (filter/select) return self and
    whose ``.collect()`` returns ``rows``. Supports both the DataFrame-API tag reads and the
    raw-SQL lineage reads."""
    df = create_autospec(DataFrame, instance=True)
    df.filter.return_value = df
    df.select.return_value = df
    df.collect.return_value = list(rows)
    return df


def _spark_mock(
    *,
    sql_results: list[list[Row]] | None = None,
    table_results: list[list[Row]] | None = None,
) -> SparkSession:
    """Return an autospec'd SparkSession that serves ``spark.sql(...)`` and
    ``spark.table(...)`` from the two queues (consumed in call order)."""
    spark = create_autospec(SparkSession, instance=True)
    spark.sql.side_effect = [_dataframe_with_rows(r) for r in sql_results or []]
    spark.table.side_effect = [_dataframe_with_rows(r) for r in table_results or []]
    spark.createDataFrame.return_value = create_autospec(DataFrame, instance=True)
    # create_autospec(SparkSession) does not deep-spec the lazy ``catalog`` attribute, so
    # ``spark.catalog.dropTempView`` would otherwise raise AttributeError.
    spark.catalog = create_autospec(Catalog, instance=True)
    return spark


# -- collect_table_comments --------------------------------------------------------------


def test_collect_table_comments_returns_table_and_column_values(mock_workspace_client):
    mock_workspace_client.tables.get.return_value = TableInfo(
        comment="  Source table  ",
        columns=[
            ColumnInfo(name="id", type_text="string", comment="Primary key"),
            ColumnInfo(name="val", type_text="int", comment=None),
            ColumnInfo(name="misc", type_text="string", comment="   "),
        ],
    )
    table_comment, column_comments = collect_table_comments(mock_workspace_client, "cat.sch.tab")
    assert table_comment == "Source table"
    assert column_comments == {"id": "Primary key"}
    # One SDK call satisfies both table + column needs.
    mock_workspace_client.tables.get.assert_called_once_with("cat.sch.tab")


def test_collect_table_comments_returns_none_when_table_comment_missing(mock_workspace_client):
    mock_workspace_client.tables.get.return_value = TableInfo(comment=None, columns=[])
    assert collect_table_comments(mock_workspace_client, "cat.sch.tab") == (None, {})


def test_collect_table_comments_tolerates_sdk_error(mock_workspace_client):
    mock_workspace_client.tables.get.side_effect = RuntimeError("boom")
    assert collect_table_comments(mock_workspace_client, "cat.sch.tab") == (None, {})


def test_collect_table_comments_normalises_mixed_case_name(mock_workspace_client):
    """Mixed-case UC names are lowercased before the SDK call so they match UC storage."""
    mock_workspace_client.tables.get.return_value = TableInfo(columns=[])
    collect_table_comments(mock_workspace_client, "Main.Sales.Invoices")
    mock_workspace_client.tables.get.assert_called_once_with("main.sales.invoices")


def test_collect_table_comments_normalises_backticked_name(mock_workspace_client):
    """Backtick-quoted identifiers are unquoted and lowercased before the SDK call."""
    mock_workspace_client.tables.get.return_value = TableInfo(columns=[])
    collect_table_comments(mock_workspace_client, "`Cat`.`Sch`.`Tbl`")
    mock_workspace_client.tables.get.assert_called_once_with("cat.sch.tbl")


def test_collect_table_comments_rejects_bad_name(mock_workspace_client):
    """Malformed names degrade to the empty structure without invoking the SDK."""
    result = collect_table_comments(mock_workspace_client, "two.part")
    assert result == (None, {})
    mock_workspace_client.tables.get.assert_not_called()


# -- collect_table_tags ------------------------------------------------------------------


def test_collect_table_tags_merges_rows():
    spark = _spark_mock(
        table_results=[
            [
                Row(tag_name="pii", tag_value="yes"),
                Row(tag_name="domain", tag_value="finance"),
            ],
            [
                Row(column_name="id", tag_name="pk", tag_value="true"),
                Row(column_name="id", tag_name="pii", tag_value="client"),
                Row(column_name="amount", tag_name="financial", tag_value="true"),
            ],
        ],
    )
    result = collect_table_tags(spark, "cat.sch.tab")
    assert result["table_tags"] == [
        {"key": "pii", "value": "yes"},
        {"key": "domain", "value": "finance"},
    ]
    assert result["column_tags"]["id"] == [
        {"key": "pk", "value": "true"},
        {"key": "pii", "value": "client"},
    ]
    assert result["column_tags"]["amount"] == [{"key": "financial", "value": "true"}]
    assert [call.args[0] for call in spark.table.call_args_list] == [
        "system.information_schema.table_tags",
        "system.information_schema.column_tags",
    ]


def test_collect_table_tags_degrades_on_table_read_error():
    spark = create_autospec(SparkSession, instance=True)
    spark.table.side_effect = RuntimeError("denied")
    assert collect_table_tags(spark, "cat.sch.tab") == {"table_tags": [], "column_tags": {}}


def test_collect_table_tags_rejects_bad_name():
    spark = create_autospec(SparkSession, instance=True)
    # Bad name — collector logs a warning and returns the empty structure without hitting Spark.
    assert collect_table_tags(spark, "two.part") == {"table_tags": [], "column_tags": {}}
    spark.table.assert_not_called()


def test_collect_table_tags_strips_whitespace_from_uc_values():
    """UC-sourced tag names, values, and column names are stripped before reaching the prompt."""
    spark = _spark_mock(
        table_results=[
            [Row(tag_name="  pii  ", tag_value="\tyes\n")],
            [Row(column_name="  id  ", tag_name="  pk  ", tag_value="\ttrue\n")],
        ],
    )
    result = collect_table_tags(spark, "cat.sch.tab")
    assert result["table_tags"] == [{"key": "pii", "value": "yes"}]
    assert "id" in result["column_tags"]
    assert result["column_tags"]["id"] == [{"key": "pk", "value": "true"}]


# -- collect_column_upstream_lineage -----------------------------------------------------


def test_collect_column_upstream_lineage_sql_has_cycle_guard_and_limits():
    spark = _spark_mock(sql_results=[[]])

    collect_column_upstream_lineage(
        spark,
        "cat.sch.tab",
        ["id", "name"],
        config=ColumnUpstreamLineageConfig(depth=3, lookback_days=10, max_nodes=25),
    )
    assert spark.sql.call_count == 1
    sql_text = spark.sql.call_args.args[0]
    assert "WITH RECURSIVE edges" in sql_text
    assert "NOT array_contains(e.path" in sql_text
    assert "LIMIT 25" in sql_text  # per-member and tail LIMITs
    assert "INTERVAL 10 DAYS" in sql_text
    assert "e.depth < 3" in sql_text
    # Anchor table literal is escaped as a SQL string literal with single quotes doubled.
    assert "'cat.sch.tab'" in sql_text
    # Seed columns are inlined as escaped literals (sorted, de-duplicated).
    assert "target_column_name IN ('id', 'name')" in sql_text
    # No temp view registered on the session.
    spark.createDataFrame.assert_not_called()


def test_collect_column_upstream_lineage_escapes_seed_column_quotes():
    """Column names containing single quotes must be escaped, not inlined raw."""
    spark = _spark_mock(sql_results=[[]])
    collect_column_upstream_lineage(
        spark,
        "cat.sch.tab",
        ["weird'name"],
        config=ColumnUpstreamLineageConfig(),
    )
    sql_text = spark.sql.call_args.args[0]
    assert "'weird\\'name'" in sql_text


def test_collect_column_upstream_lineage_unbounded_depth_omits_predicate():
    spark = _spark_mock(sql_results=[[]])
    collect_column_upstream_lineage(
        spark,
        "cat.sch.tab",
        ["id"],
        config=ColumnUpstreamLineageConfig(depth=None),
    )
    sql_text = spark.sql.call_args.args[0]
    assert "e.depth <" not in sql_text


def test_collect_column_upstream_lineage_tolerates_sql_failure():
    spark = create_autospec(SparkSession, instance=True)
    spark.sql.side_effect = RuntimeError("permission denied")

    result = collect_column_upstream_lineage(
        spark,
        "cat.sch.tab",
        ["id"],
        config=ColumnUpstreamLineageConfig(),
    )
    assert not result


def test_collect_column_upstream_lineage_no_seed_columns_short_circuits():
    spark = create_autospec(SparkSession, instance=True)
    result = collect_column_upstream_lineage(
        spark,
        "cat.sch.tab",
        [],
        config=ColumnUpstreamLineageConfig(),
    )
    assert not result
    spark.sql.assert_not_called()


def test_collect_column_upstream_lineage_normalises_mixed_case_name():
    """Mixed-case UC names are lowercased before the SQL literal so they match
    ``system.access.column_lineage`` (which stores lowercase full names)."""
    spark = _spark_mock(sql_results=[[]])
    collect_column_upstream_lineage(
        spark,
        "Main.Sales.Invoices",
        ["id"],
        config=ColumnUpstreamLineageConfig(),
    )
    sql_text = spark.sql.call_args.args[0]
    assert "'main.sales.invoices'" in sql_text
    assert "Main.Sales.Invoices" not in sql_text


def test_collect_column_upstream_lineage_normalises_backticked_name():
    """Backtick-quoted identifiers are unquoted + lowercased, not inlined verbatim."""
    spark = _spark_mock(sql_results=[[]])
    collect_column_upstream_lineage(
        spark,
        "`Cat`.`Sch`.`Tbl`",
        ["id"],
        config=ColumnUpstreamLineageConfig(),
    )
    sql_text = spark.sql.call_args.args[0]
    assert "'cat.sch.tbl'" in sql_text
    assert "`" not in sql_text


def test_collect_column_upstream_lineage_rejects_bad_name():
    """Malformed names degrade to the empty list without issuing SQL."""
    spark = create_autospec(SparkSession, instance=True)
    result = collect_column_upstream_lineage(
        spark,
        "two.part",
        ["id"],
        config=ColumnUpstreamLineageConfig(),
    )
    assert result == []
    spark.sql.assert_not_called()


def test_collect_upstream_table_lineage_builds_recursive_cte():
    spark = _spark_mock(sql_results=[[]])
    collect_upstream_table_lineage(
        spark,
        "cat.sch.tab",
        config=ColumnUpstreamLineageConfig(depth=2, lookback_days=7, max_nodes=10),
    )
    sql_text = spark.sql.call_args.args[0]
    assert "WITH RECURSIVE edges" in sql_text
    assert "LIMIT 10" in sql_text
    assert "INTERVAL 7 DAYS" in sql_text
    assert "e.depth < 2" in sql_text


def test_collect_upstream_table_lineage_normalises_name():
    """Table-lineage walker is seeded with the lowercased, backtick-stripped name."""
    spark = _spark_mock(sql_results=[[]])
    collect_upstream_table_lineage(
        spark,
        "`Main`.`Sales`.`Invoices`",
        config=ColumnUpstreamLineageConfig(),
    )
    sql_text = spark.sql.call_args.args[0]
    assert "'main.sales.invoices'" in sql_text
    assert "`" not in sql_text


def test_collect_upstream_table_lineage_rejects_bad_name():
    spark = create_autospec(SparkSession, instance=True)
    result = collect_upstream_table_lineage(
        spark,
        "two.part",
        config=ColumnUpstreamLineageConfig(),
    )
    assert result == []
    spark.sql.assert_not_called()


def test_lineage_collectors_strip_whitespace_from_uc_row_fields():
    """UC *system.access.*_lineage* identifiers are stripped before being forwarded to the prompt."""
    spark = _spark_mock(
        sql_results=[
            [
                Row(
                    predecessor="  up.sch.tab  ",
                    frontier_table="\tdown.sch.tab\n",
                    source_column="  c1  ",
                    target_column="\tc2\n",
                    depth=1,
                )
            ],
            [Row(anchor="  up.sch.tab  ", neighbour="\tdown.sch.tab\n", depth=2)],
        ],
    )
    col_rows = collect_column_upstream_lineage(spark, "cat.sch.tab", ["c2"], config=ColumnUpstreamLineageConfig())
    tab_rows = collect_upstream_table_lineage(spark, "cat.sch.tab", config=ColumnUpstreamLineageConfig())
    assert col_rows == [
        {
            "predecessor": "up.sch.tab",
            "source_table": "down.sch.tab",
            "source_column": "c1",
            "target_column": "c2",
            "depth": 1,
        }
    ]
    assert tab_rows == [{"predecessor": "up.sch.tab", "target_table": "down.sch.tab", "depth": 2}]


# -- collect_external_upstream_lineage ---------------------------------------------------


def _external_metadata_info(system_type: SystemType = SystemType.SAP) -> ExternalLineageInfo:
    return ExternalLineageInfo(
        external_metadata_info=ExternalLineageExternalMetadataInfo(
            name="sap_sd_invoices",
            system_type=system_type,
            entity_type="TABLE",
        ),
        external_lineage_info=ExternalLineageRelationshipInfo(
            source=ExternalLineageObject(),
            target=ExternalLineageObject(),
            columns=[
                ColumnRelationship(source="VBELN", target="invoice_id"),
                ColumnRelationship(source="WAERK", target="currency_code"),
            ],
            properties={"module": "SD"},
        ),
    )


def _external_table_info() -> ExternalLineageInfo:
    return ExternalLineageInfo(
        table_info=ExternalLineageTableInfo(catalog_name="src", schema_name="raw", name="orders"),
        external_lineage_info=ExternalLineageRelationshipInfo(
            source=ExternalLineageObject(), target=ExternalLineageObject()
        ),
    )


def _external_file_info() -> ExternalLineageInfo:
    return ExternalLineageInfo(
        file_info=ExternalLineageFileInfo(
            path="s3://bucket/path", securable_name="volumes.ext", securable_type="VOLUME"
        ),
        external_lineage_info=ExternalLineageRelationshipInfo(
            source=ExternalLineageObject(), target=ExternalLineageObject()
        ),
    )


def test_collect_external_upstream_lineage_discriminates_variants():
    ws = create_autospec(WorkspaceClient, instance=True)
    ws.external_lineage.list_external_lineage_relationships.return_value = iter(
        [_external_metadata_info(), _external_table_info(), _external_file_info()]
    )
    result = collect_external_upstream_lineage(ws, "cat.sch.tab", config=ExternalLineageConfig())
    assert [r["source_kind"] for r in result] == ["external_metadata", "table", "file"]
    sap = result[0]
    assert sap["system_type"] == SystemType.SAP.value
    assert sap["entity_type"] == "TABLE"
    assert sap["columns"] == [
        {"source": "VBELN", "target": "invoice_id"},
        {"source": "WAERK", "target": "currency_code"},
    ]
    assert sap["properties"] == {"module": "SD"}
    assert result[1]["source_name"] == "src.raw.orders"
    assert result[2]["source_kind"] == "file"

    kwargs = ws.external_lineage.list_external_lineage_relationships.call_args.kwargs
    assert kwargs["lineage_direction"] is LineageDirection.UPSTREAM
    assert kwargs["page_size"] == 50  # min(1000, max_relationships default 50)


def test_collect_external_upstream_lineage_respects_max_relationships():
    ws = create_autospec(WorkspaceClient, instance=True)
    infos = [_external_metadata_info(), _external_table_info(), _external_file_info()]

    class CountingIter:
        def __init__(self, items):
            self._items = iter(items)
            self.count = 0

        def __iter__(self):
            return self

        def __next__(self):
            self.count += 1
            return next(self._items)

    counter = CountingIter(infos)
    ws.external_lineage.list_external_lineage_relationships.return_value = counter

    result = collect_external_upstream_lineage(ws, "cat.sch.tab", config=ExternalLineageConfig(max_relationships=1))
    assert len(result) == 1
    # Collector pulls one record, appends it, pulls once more to detect the cap, then breaks —
    # i.e. two ``__next__`` calls total for *max_relationships=1*.
    assert counter.count == 2
    kwargs = ws.external_lineage.list_external_lineage_relationships.call_args.kwargs
    assert kwargs["page_size"] == 1


def test_collect_external_upstream_lineage_degrades_on_sdk_error():
    ws = create_autospec(WorkspaceClient, instance=True)
    ws.external_lineage.list_external_lineage_relationships.side_effect = RuntimeError("api disabled")
    assert not collect_external_upstream_lineage(ws, "cat.sch.tab", config=ExternalLineageConfig())


def test_collect_external_upstream_lineage_normalises_name():
    """Mixed-case / backtick-quoted names are lowercased before the SDK lookup."""
    ws = create_autospec(WorkspaceClient, instance=True)
    ws.external_lineage.list_external_lineage_relationships.return_value = iter([])
    collect_external_upstream_lineage(ws, "`Main`.`Sales`.`Invoices`", config=ExternalLineageConfig())
    kwargs = ws.external_lineage.list_external_lineage_relationships.call_args.kwargs
    assert kwargs["object_info"].table.name == "main.sales.invoices"


def test_collect_external_upstream_lineage_strips_whitespace_from_uc_values():
    """UC-sourced source names and relationship property k/v are stripped before reaching the prompt."""
    ws = create_autospec(WorkspaceClient, instance=True)
    info = ExternalLineageInfo(
        external_metadata_info=ExternalLineageExternalMetadataInfo(
            name="  sap_sd_invoices  ",
            system_type=SystemType.SAP,
            entity_type="TABLE",
        ),
        external_lineage_info=ExternalLineageRelationshipInfo(
            source=ExternalLineageObject(),
            target=ExternalLineageObject(),
            properties={"  module  ": "\tSD\n"},
        ),
    )
    ws.external_lineage.list_external_lineage_relationships.return_value = iter([info])
    result = collect_external_upstream_lineage(ws, "cat.sch.tab", config=ExternalLineageConfig())
    assert result[0]["source_name"] == "sap_sd_invoices"
    assert result[0]["properties"] == {"module": "SD"}


# -- build_unity_catalog_metadata --------------------------------------------------------


def test_build_unity_catalog_metadata_leaves_disabled_fields_none(mock_workspace_client):
    """Baseline enrichment with no comments/tags/lineage leaves every optional field *None*."""
    mock_workspace_client.tables.get.return_value = TableInfo(columns=[ColumnInfo(name="id", type_text="string")])
    ws = mock_workspace_client
    ws.external_lineage.list_external_lineage_relationships.return_value = iter([])

    spark = _spark_mock(table_results=[[], []], sql_results=[[], []])  # 2 tag reads + 2 lineage reads

    result = build_unity_catalog_metadata(
        table_full_name="cat.sch.tab",
        column_dicts=[{"name": "id", "type": "string"}],
        ws=ws,
        spark=spark,
        config=UnityCatalogMetadataConfig(),
    )
    assert result["table"] == "cat.sch.tab"
    assert result["columns"] == [{"name": "id", "type": "string"}]
    assert "table_comment" not in result
    assert "table_tags" not in result
    assert "column_upstream_lineage" not in result
    assert "upstream_tables" not in result
    assert "external_lineage" not in result


def test_build_unity_catalog_metadata_skips_disabled_sub_models(mock_workspace_client):
    """Setting column_upstream_lineage=None and external_lineage=None skips both walks entirely."""
    mock_workspace_client.tables.get.return_value = TableInfo(columns=[ColumnInfo(name="id", type_text="string")])
    ws = mock_workspace_client
    spark = _spark_mock(table_results=[[], []])  # table tags, column tags only

    config = UnityCatalogMetadataConfig(column_upstream_lineage=None, external_lineage=None)
    result = build_unity_catalog_metadata(
        table_full_name="cat.sch.tab",
        column_dicts=[{"name": "id", "type": "string"}],
        ws=ws,
        spark=spark,
        config=config,
    )
    assert "column_upstream_lineage" not in result
    assert "external_lineage" not in result
    assert "upstream_tables" not in result
    assert spark.table.call_count == 2  # only the two tag reads (DataFrame API)
    spark.sql.assert_not_called()  # no lineage CTEs issued
    ws.external_lineage.list_external_lineage_relationships.assert_not_called()


def test_build_unity_catalog_metadata_includes_comments_and_external_lineage(mock_workspace_client):
    mock_workspace_client.tables.get.return_value = TableInfo(
        comment="Invoice fact table",
        columns=[ColumnInfo(name="invoice_id", type_text="string", comment="Invoice primary key")],
    )
    ws = mock_workspace_client
    ws.external_lineage.list_external_lineage_relationships.return_value = iter([_external_metadata_info()])
    spark = _spark_mock(table_results=[[], []], sql_results=[[], []])  # 2 tag reads + 2 lineage reads

    result = build_unity_catalog_metadata(
        table_full_name="cat.sch.tab",
        column_dicts=[{"name": "invoice_id", "type": "string"}],
        ws=ws,
        spark=spark,
        config=UnityCatalogMetadataConfig(),
    )
    assert result["table_comment"] == "Invoice fact table"
    assert result["columns"][0]["comment"] == "Invoice primary key"
    assert result["external_lineage"][0]["system_type"] == SystemType.SAP.value


def test_build_unity_catalog_metadata_normalises_table_name(mock_workspace_client):
    """Mixed-case + backtick-quoted *table_full_name* is normalised once; every downstream
    enrichment plus the emitted ``table`` field see the same canonical lowercase form."""
    mock_workspace_client.tables.get.return_value = TableInfo(columns=[ColumnInfo(name="id", type_text="string")])
    ws = mock_workspace_client
    ws.external_lineage.list_external_lineage_relationships.return_value = iter([])
    spark = _spark_mock(table_results=[[], []], sql_results=[[], []])

    result = build_unity_catalog_metadata(
        table_full_name="`Main`.`Sales`.`Invoices`",
        column_dicts=[{"name": "id", "type": "string"}],
        ws=ws,
        spark=spark,
        config=UnityCatalogMetadataConfig(),
    )
    assert result["table"] == "main.sales.invoices"
    # Comments SDK is called with the normalised name.
    ws.tables.get.assert_called_once_with("main.sales.invoices")
    # Lineage SQL inlines the normalised anchor literal.
    for call in spark.sql.call_args_list:
        assert "'main.sales.invoices'" in call.args[0]
        assert "`" not in call.args[0]
    # External-lineage SDK gets the normalised name.
    kwargs = ws.external_lineage.list_external_lineage_relationships.call_args.kwargs
    assert kwargs["object_info"].table.name == "main.sales.invoices"


def test_build_unity_catalog_metadata_dedupes_diamond_upstreams_and_fetches_once_per_table(mock_workspace_client):
    """A diamond-shaped lineage graph collapses to one upstream entry per distinct table.

    Regression for PR #1572 review comment #6: previously each lineage *edge* triggered its own
    `tables.get` + tag reads, so a grandparent reached via two predecessors paid for identical
    fetches twice and the LLM prompt carried duplicate upstream blocks. The fix dedupes by
    upstream table name (keeping the minimum depth) and dispatches the per-table enrichment via
    blueprint `Threads.gather`.
    """
    ws = mock_workspace_client
    ws.tables.get.return_value = TableInfo(columns=[])
    ws.external_lineage.list_external_lineage_relationships.return_value = iter([])
    # Table-lineage CTE: cat.sch.tab fans out via A and B (depth 1), both reach U (depth 2).
    # The same upstream `cat.sch.u` appears twice — once per predecessor path.
    diamond_rows = [
        Row(anchor="cat.sch.tab", neighbour="cat.sch.a", depth=1),
        Row(anchor="cat.sch.tab", neighbour="cat.sch.b", depth=1),
        Row(anchor="cat.sch.a", neighbour="cat.sch.u", depth=2),
        Row(anchor="cat.sch.b", neighbour="cat.sch.u", depth=2),
    ]
    # Spark side-effect queues: column-lineage CTE is empty, table-lineage CTE returns the diamond,
    # all tag reads (seed + 3 upstreams × 2 views each = 8) return empty.
    spark = _spark_mock(sql_results=[[], diamond_rows], table_results=[[]] * 8)

    result = build_unity_catalog_metadata(
        table_full_name="cat.sch.tab",
        column_dicts=[{"name": "id", "type": "string"}],
        ws=ws,
        spark=spark,
        config=UnityCatalogMetadataConfig(),
    )

    # One upstream_tables entry per *distinct* upstream, not per edge.
    assert [u["name"] for u in result["upstream_tables"]] == ["cat.sch.a", "cat.sch.b", "cat.sch.u"]
    # Minimum depth retained for the duplicated upstream; sort is (depth, name).
    assert [u["depth"] for u in result["upstream_tables"]] == [1, 1, 2]
    # `tables.get` fires once for the seed + once per distinct upstream (4 total, 4 unique names).
    called_names = [call.args[0] for call in ws.tables.get.call_args_list]
    assert sorted(called_names) == ["cat.sch.a", "cat.sch.b", "cat.sch.tab", "cat.sch.u"]
    assert ws.tables.get.call_count == 4


def test_build_unity_catalog_metadata_degrades_on_bad_name(mock_workspace_client):
    """A malformed *table_full_name* still produces a baseline record; no SDK / Spark calls fire
    on paths that require a parsed 3-part name."""
    ws = mock_workspace_client
    spark = _spark_mock(table_results=[], sql_results=[])

    result = build_unity_catalog_metadata(
        table_full_name="two.part",
        column_dicts=[{"name": "id", "type": "string"}],
        ws=ws,
        spark=spark,
        config=UnityCatalogMetadataConfig(),
    )
    # Raw name is kept so the baseline record remains well-formed.
    assert result["table"] == "two.part"
    assert result["columns"] == [{"name": "id", "type": "string"}]
    # Comments: _normalize_three_part_name fails → tables.get is never called.
    ws.tables.get.assert_not_called()
    # Tag + lineage + external-lineage paths all re-validate the name and short-circuit.
    spark.table.assert_not_called()
    spark.sql.assert_not_called()
    ws.external_lineage.list_external_lineage_relationships.assert_not_called()


def _external_lineage_by_target(
    infos_by_target: dict[str, list[ExternalLineageInfo]], failing_targets: frozenset[str] = frozenset()
) -> Callable[..., Iterator[ExternalLineageInfo]]:
    """Side effect for *list_external_lineage_relationships* serving relationships per target table."""

    def list_relationships(*, object_info: ExternalLineageObject, **_kwargs: object) -> Iterator[ExternalLineageInfo]:
        assert object_info.table is not None
        if object_info.table.name in failing_targets:
            raise RuntimeError("permission denied")
        return iter(infos_by_target.get(object_info.table.name or "", []))

    return list_relationships


def _build_with_bronze_upstream(ws: WorkspaceClient, config: UnityCatalogMetadataConfig) -> UnityCatalogMetadata:
    """Build metadata for *cat.sch.gold* whose lineage walk finds a single upstream *cat.sch.bronze*."""
    table_lineage = [Row(anchor="cat.sch.gold", neighbour="cat.sch.bronze", depth=1)]
    spark = _spark_mock(sql_results=[[], table_lineage], table_results=[[]] * 4)  # seed + upstream tag reads
    return build_unity_catalog_metadata(
        table_full_name="cat.sch.gold",
        column_dicts=[{"name": "invoice_id", "type": "string"}],
        ws=ws,
        spark=spark,
        config=config,
    )


def test_build_unity_catalog_metadata_collects_external_lineage_of_upstream_tables(mock_workspace_client):
    """External sources feeding an upstream (bronze) table reach the prompt, tagged with the table they feed,
    after the source table's own relationships."""
    ws = mock_workspace_client
    ws.tables.get.return_value = TableInfo(columns=[])
    ws.external_lineage.list_external_lineage_relationships.side_effect = _external_lineage_by_target(
        {
            "cat.sch.gold": [_external_table_info()],
            "cat.sch.bronze": [_external_metadata_info()],
        }
    )

    result = _build_with_bronze_upstream(ws, UnityCatalogMetadataConfig())

    assert [(r["target_table"], r["source_kind"]) for r in result["external_lineage"]] == [
        ("cat.sch.gold", "table"),
        ("cat.sch.bronze", "external_metadata"),
    ]
    assert result["external_lineage"][1]["system_type"] == SystemType.SAP.value


def test_build_unity_catalog_metadata_caps_external_lineage_across_tables(mock_workspace_client):
    """*max_relationships* is a total budget; the source table's relationships are kept first."""
    ws = mock_workspace_client
    ws.tables.get.return_value = TableInfo(columns=[])
    ws.external_lineage.list_external_lineage_relationships.side_effect = _external_lineage_by_target(
        {
            "cat.sch.gold": [_external_table_info()],
            "cat.sch.bronze": [_external_metadata_info(), _external_file_info()],
        }
    )

    result = _build_with_bronze_upstream(
        ws, UnityCatalogMetadataConfig(external_lineage=ExternalLineageConfig(max_relationships=2))
    )

    assert [(r["target_table"], r["source_kind"]) for r in result["external_lineage"]] == [
        ("cat.sch.gold", "table"),
        ("cat.sch.bronze", "external_metadata"),
    ]


def test_build_unity_catalog_metadata_keeps_external_lineage_when_one_upstream_fails(mock_workspace_client):
    """An SDK failure for one table does not drop relationships collected for the others."""
    ws = mock_workspace_client
    ws.tables.get.return_value = TableInfo(columns=[])
    ws.external_lineage.list_external_lineage_relationships.side_effect = _external_lineage_by_target(
        {"cat.sch.bronze": [_external_metadata_info()]}, failing_targets=frozenset({"cat.sch.gold"})
    )

    result = _build_with_bronze_upstream(ws, UnityCatalogMetadataConfig())

    assert [r["target_table"] for r in result["external_lineage"]] == ["cat.sch.bronze"]


def test_build_unity_catalog_metadata_lists_external_lineage_for_source_only_without_lineage_walk(
    mock_workspace_client,
):
    """With the column upstream lineage walk disabled there are no upstream tables to query."""
    ws = mock_workspace_client
    ws.tables.get.return_value = TableInfo(columns=[])
    ws.external_lineage.list_external_lineage_relationships.side_effect = _external_lineage_by_target(
        {"cat.sch.gold": [_external_metadata_info()]}
    )
    spark = _spark_mock(table_results=[[], []])

    result = build_unity_catalog_metadata(
        table_full_name="cat.sch.gold",
        column_dicts=[{"name": "invoice_id", "type": "string"}],
        ws=ws,
        spark=spark,
        config=UnityCatalogMetadataConfig(column_upstream_lineage=None),
    )

    assert [r["target_table"] for r in result["external_lineage"]] == ["cat.sch.gold"]
    ws.external_lineage.list_external_lineage_relationships.assert_called_once()
