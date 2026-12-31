from unittest.mock import create_autospec

import pandas as pd
import pytest
from pyspark.sql import SparkSession

from databricks.labs.dqx.errors import InvalidParameterError, UnsafeSqlQueryError
from databricks.labs.dqx.table_manager import (
    ColumnDefinitionExtractor,
    ColumnStatisticsFormatter,
    PropertyMetadataFormatter,
    SparkTableDataProvider,
    TableDefinitionBuilder,
    TableManager,
)


class _StubRepository:
    def __init__(self, describe_df: pd.DataFrame, props_df: pd.DataFrame, stats_df: pd.DataFrame, columns: list[str]):
        self._describe_df = describe_df
        self._props_df = props_df
        self._stats_df = stats_df
        self._columns = columns
        self.executed_queries: list[str] = []

    def get_table_columns(self, _table: str) -> pd.DataFrame:
        return self._describe_df

    def get_existing_primary_key(self, _table: str) -> str | None:
        return "PRIMARY KEY (id)"

    def get_table_properties(self, _table: str) -> pd.DataFrame:
        return self._props_df

    def get_table_foreign_keys(self, _table: str) -> dict[str, dict[str, object]]:
        return {}

    def get_column_statistics(self, _table: str) -> pd.DataFrame:
        return self._stats_df

    def get_table_column_names(self, _table: str) -> list[str]:
        return list(self._columns)

    def execute_query(self, query: str):
        self.executed_queries.append(query)
        return query


def test_column_definition_extractor_and_builder():
    describe_df = pd.DataFrame(
        [
            {"col_name": "id", "data_type": "bigint", "comment": "not null"},
            {"col_name": "name", "data_type": "string", "comment": ""},
            {"col_name": "# Partition Information", "data_type": "", "comment": ""},
            {"col_name": "", "data_type": "", "comment": ""},
        ]
    )
    columns = ColumnDefinitionExtractor.extract_columns(describe_df)
    assert columns == ["    id bigint NOT NULL", "    name string"]

    definition = TableDefinitionBuilder().add_columns(columns).add_primary_key("PRIMARY KEY (id)").build()
    assert "PRIMARY KEY (id)" in definition


def test_metadata_formatters():
    props_df = pd.DataFrame(
        [
            {"key": "numRows", "value": "100"},
            {"key": "randomKey", "value": "ignore"},
            {"key": "totalSize", "value": "2048"},
        ]
    )
    stats_df = pd.DataFrame(
        [
            {"col_name": "amount", "data_type": "double"},
            {"col_name": "name", "data_type": "string"},
            {"col_name": "created_at", "data_type": "timestamp"},
            {"col_name": "# partition", "data_type": ""},
        ]
    )

    prop_lines = PropertyMetadataFormatter().format(props_df)
    assert prop_lines == ["numRows: 100", "totalSize: 2048"]

    stats_lines = ColumnStatisticsFormatter().format(stats_df)
    assert stats_lines[0] == "Column type distribution:"
    assert "Numeric columns (1)" in stats_lines[1]
    assert "String columns (1)" in stats_lines[2]


def test_table_manager_definition_and_metadata():
    describe_df = pd.DataFrame([{"col_name": "id", "data_type": "bigint", "comment": ""}])
    props_df = pd.DataFrame([{"key": "numRows", "value": "10"}])
    stats_df = pd.DataFrame([{"col_name": "id", "data_type": "bigint"}])
    repo = _StubRepository(describe_df, props_df, stats_df, columns=["id"])

    manager = TableManager(repository=repo)
    definition = manager.get_table_definition("catalog.schema.table")
    assert "id bigint" in definition

    metadata = manager.get_table_metadata_info("catalog.schema.table")
    assert metadata.startswith("Metadata information:")

    assert manager.get_table_column_names("catalog.schema.table") == ["id"]

    assert manager.run_sql("SELECT 1") == "SELECT 1"


def test_table_manager_metadata_handles_exceptions():
    describe_df = pd.DataFrame([{"col_name": "id", "data_type": "bigint", "comment": ""}])
    props_df = pd.DataFrame([])
    stats_df = pd.DataFrame([])
    repo = _StubRepository(describe_df, props_df, stats_df, columns=["id"])

    def _raise(*_args, **_kwargs):
        raise ValueError("boom")

    repo.get_table_properties = _raise  # type: ignore[assignment]
    repo.get_column_statistics = _raise  # type: ignore[assignment]

    manager = TableManager(repository=repo)
    assert manager.get_table_metadata_info("catalog.schema.table") == "Limited metadata available"


@pytest.mark.parametrize(
    "method, statement",
    [
        ("get_table_columns", "DESCRIBE TABLE EXTENDED"),
        ("get_existing_primary_key", "SHOW TBLPROPERTIES"),
        ("get_table_properties", "SHOW TBLPROPERTIES"),
        ("get_column_statistics", "DESCRIBE TABLE EXTENDED"),
    ],
)
def test_spark_table_data_provider_quotes_table_name(method: str, statement: str):
    spark = create_autospec(SparkSession)
    provider = SparkTableDataProvider(spark)

    getattr(provider, method)("catalog.schema.table")

    spark.sql.assert_called_once_with(f"{statement} `catalog`.`schema`.`table`")


@pytest.mark.parametrize(
    "method", ["get_table_columns", "get_existing_primary_key", "get_table_properties", "get_column_statistics"]
)
def test_spark_table_data_provider_rejects_injected_table_name(method: str):
    spark = create_autospec(SparkSession)
    provider = SparkTableDataProvider(spark)

    with pytest.raises(InvalidParameterError, match="Invalid table or view name"):
        getattr(provider, method)("catalog.schema.table; DROP TABLE catalog.schema.other")

    spark.sql.assert_not_called()


def test_table_manager_run_sql_rejects_destructive_query():
    spark = create_autospec(SparkSession)
    manager = TableManager(spark=spark)

    with pytest.raises(UnsafeSqlQueryError, match="Unsafe SQL query"):
        manager.run_sql("DROP TABLE catalog.schema.table")

    spark.sql.assert_not_called()


@pytest.mark.parametrize(
    "query",
    [
        "EXECUTE IMMEDIATE 'DROP TABLE catalog.schema.table'",
        "VACUUM catalog.schema.table RETAIN 0 HOURS",
        "RESTORE TABLE catalog.schema.table TO VERSION AS OF 0",
        "COPY INTO catalog.schema.table FROM '/x'",
    ],
)
def test_table_manager_run_sql_rejects_statements_that_are_not_read_only(query: str):
    spark = create_autospec(SparkSession)
    manager = TableManager(spark=spark)

    with pytest.raises(UnsafeSqlQueryError, match="Unsafe SQL query"):
        manager.run_sql(query)

    spark.sql.assert_not_called()


@pytest.mark.parametrize(
    "query",
    [
        "VALUES (1, 2)",
        "FROM catalog.schema.table SELECT id",
        "TABLE catalog.schema.table",
        "-- a comment\nSELECT id FROM catalog.schema.table /* another */",
        "SELECT /*+ BROADCAST(t) */ id FROM catalog.schema.table t",
        "SHOW TBLPROPERTIES catalog.schema.table",
        "DESCRIBE TABLE EXTENDED catalog.schema.table",
        "SELECT 1;",
    ],
)
def test_table_manager_run_sql_accepts_read_only_statements(query: str):
    spark = create_autospec(SparkSession)
    manager = TableManager(spark=spark)

    manager.run_sql(query)

    spark.sql.assert_called_once_with(query)


@pytest.mark.parametrize("query", ["SELECT 1;;", "SELECT 1; SELECT 2", "SELECT 1; -- a comment"])
def test_table_manager_run_sql_rejects_more_than_one_statement(query: str):
    spark = create_autospec(SparkSession)
    manager = TableManager(spark=spark)

    with pytest.raises(UnsafeSqlQueryError, match="Unsafe SQL query"):
        manager.run_sql(query)

    spark.sql.assert_not_called()


def test_table_manager_run_sql_accepts_keywords_used_as_names():
    spark = create_autospec(SparkSession)
    manager = TableManager(spark=spark)
    query = "SELECT replace(name, 'a', 'b') AS update FROM catalog.schema.table"

    manager.run_sql(query)

    spark.sql.assert_called_once_with(query)


def test_table_manager_run_sql_executes_safe_query():
    spark = create_autospec(SparkSession)
    manager = TableManager(spark=spark)

    manager.run_sql("SELECT `id`, COUNT(*) FROM `catalog`.`update`.`table` GROUP BY `id`")

    spark.sql.assert_called_once_with("SELECT `id`, COUNT(*) FROM `catalog`.`update`.`table` GROUP BY `id`")


def test_spark_table_data_provider_quotes_table_name_for_column_names():
    spark = create_autospec(SparkSession)
    provider = SparkTableDataProvider(spark)

    provider.get_table_column_names("catalog.schema.table")

    spark.table.assert_called_once_with("`catalog`.`schema`.`table`")


def test_spark_table_data_provider_rejects_injected_table_name_for_column_names():
    spark = create_autospec(SparkSession)
    provider = SparkTableDataProvider(spark)

    with pytest.raises(InvalidParameterError, match="Invalid table or view name"):
        provider.get_table_column_names("catalog.schema.table; DROP TABLE catalog.schema.other")

    spark.table.assert_not_called()
