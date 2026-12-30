import json

import pytest
from databricks.sdk.service.catalog import ColumnInfo, TableInfo

from databricks.labs.dqx.config import UC_TABLE_PATTERN
from databricks.labs.dqx.utils import get_table_column_dicts, get_table_column_metadata


def test_get_table_column_metadata_returns_name_and_type(mock_workspace_client):
    mock_workspace_client.tables.get.return_value = TableInfo(
        columns=[
            ColumnInfo(name="user_id", type_text="string"),
            ColumnInfo(name="age", type_text="int"),
            ColumnInfo(name="balance", type_text="decimal(10,2)"),
        ]
    )

    result = get_table_column_metadata(mock_workspace_client, "main.default.users")

    assert json.loads(result) == {
        "columns": [
            {"name": "user_id", "type": "string"},
            {"name": "age", "type": "int"},
            {"name": "balance", "type": "decimal(10,2)"},
        ]
    }
    mock_workspace_client.tables.get.assert_called_once_with("main.default.users")


@pytest.mark.parametrize("columns", [None, []])
def test_get_table_column_metadata_handles_table_without_columns(mock_workspace_client, columns):
    mock_workspace_client.tables.get.return_value = TableInfo(columns=columns)

    result = get_table_column_metadata(mock_workspace_client, "main.default.empty")

    assert json.loads(result) == {"columns": []}


def test_get_table_column_metadata_normalizes_type_case(mock_workspace_client):
    """Unity Catalog returns DDL type text, which must match Spark's lowercase simpleString form."""
    mock_workspace_client.tables.get.return_value = TableInfo(
        columns=[
            ColumnInfo(name="tags", type_text="ARRAY<INT>"),
            ColumnInfo(name="address", type_text="STRUCT<city: STRING>"),
            ColumnInfo(name="amount", type_text="DECIMAL(10,2)"),
        ]
    )

    result = get_table_column_metadata(mock_workspace_client, "main.default.users")

    assert json.loads(result) == {
        "columns": [
            {"name": "tags", "type": "array<int>"},
            {"name": "address", "type": "struct<city: string>"},
            {"name": "amount", "type": "decimal(10,2)"},
        ]
    }


def test_get_table_column_metadata_tolerates_missing_field_values(mock_workspace_client):
    """Unity Catalog may omit a name or type; those become empty strings rather than nulls."""
    mock_workspace_client.tables.get.return_value = TableInfo(columns=[ColumnInfo(name="user_id")])

    result = get_table_column_metadata(mock_workspace_client, "main.default.users")

    assert json.loads(result) == {"columns": [{"name": "user_id", "type": ""}]}


@pytest.mark.parametrize(
    "location",
    [
        "main.default.users",
        "catalog1.schema1.customers",
        "cat_1.sch_2.tbl_3",
        "`my-catalog`.schema.table",  # backtick-quoted names are valid UC tables
        "main.`my-schema`.tbl",
        "`my-catalog`.`my-schema`.`my-table`",
    ],
)
def test_uc_table_pattern_matches_three_level_names(location):
    assert UC_TABLE_PATTERN.match(location)


@pytest.mark.parametrize(
    "location",
    [
        "default.users",  # two-level, resolved against the session catalog
        "users",  # bare name or temporary view
        "temp_from_dataframe_1_abcdef",
        "/Volumes/main/default/data",
        "s3://bucket/path",
        "main.default.users.extra",
    ],
)
def test_uc_table_pattern_rejects_non_uc_locations(location):
    assert not UC_TABLE_PATTERN.match(location)


def test_get_table_column_dicts_returns_name_and_type(mock_workspace_client):
    """``get_table_column_dicts`` is the typed-list seed used by the enrichment path."""
    mock_workspace_client.tables.get.return_value = TableInfo(
        columns=[ColumnInfo(name="id", type_text="STRING"), ColumnInfo(name="age", type_text="int")],
    )
    assert get_table_column_dicts(mock_workspace_client, "main.default.t") == [
        {"name": "id", "type": "string"},
        {"name": "age", "type": "int"},
    ]


def test_get_table_column_dicts_strips_whitespace_from_uc_values(mock_workspace_client):
    """UC-sourced column names and types are surrounded by whitespace defensively — stripped
    so the LLM prompt and downstream matchers see the canonical identifier."""
    mock_workspace_client.tables.get.return_value = TableInfo(
        columns=[
            ColumnInfo(name="  id  ", type_text="\tSTRING\n"),
            ColumnInfo(name="\tage\n", type_text="  int  "),
        ],
    )
    assert get_table_column_dicts(mock_workspace_client, "main.default.t") == [
        {"name": "id", "type": "string"},
        {"name": "age", "type": "int"},
    ]


@pytest.mark.parametrize(
    "table, full_name",
    [
        ("`my-catalog`.`my-schema`.`my-table`", "my-catalog.my-schema.my-table"),
        ("main.`tick``name`.users", "main.tick`name.users"),
        ("my-catalog.sales.orders", "my-catalog.sales.orders"),
    ],
)
def test_get_table_column_metadata_looks_up_the_unquoted_name(mock_workspace_client, table, full_name):
    mock_workspace_client.tables.get.return_value = TableInfo(columns=[])

    get_table_column_metadata(mock_workspace_client, table)

    mock_workspace_client.tables.get.assert_called_once_with(full_name)
