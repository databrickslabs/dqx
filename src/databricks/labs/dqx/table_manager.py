import logging
from abc import ABC, abstractmethod
from typing import Any, Protocol
from pandas import DataFrame  # type: ignore
from pyspark.sql import DataFrame as SparkDataFrame, SparkSession

from databricks.labs.dqx.errors import UnsafeSqlQueryError
from databricks.labs.dqx.sql_utils import is_read_only_sql_statement, quote_table_name

logger = logging.getLogger(__name__)


class TableDataProvider(Protocol):
    """
    Protocol defining the interface for table data access operations.
    """

    def get_table_columns(self, table: str) -> DataFrame:
        """
        Retrieve table column definitions.

        Args:
            table: Fully qualified table name.

        Returns:
            DataFrame with columns: col_name, data_type, comment.
        """

    def get_existing_primary_key(self, table: str) -> str | None:
        """
        Retrieve existing primary key constraint from table properties.

        Args:
            table: Fully qualified table name.

        Returns:
            Primary key constraint string if exists, None otherwise.
        """

    def get_table_properties(self, table: str) -> DataFrame:
        """
        Retrieve table properties/metadata.

        Args:
            table: Fully qualified table name.

        Returns:
            DataFrame with columns: key, value containing table properties.
        """

    def get_table_foreign_keys(self, table: str) -> dict[str, dict[str, Any]]:
        """
        Retrieve foreign key constraints from table properties.

        Args:
            table: Fully qualified table name.

        Returns:
            Dictionary mapping foreign key names to their metadata.
        """

    def get_column_statistics(self, table: str) -> DataFrame:
        """
        Retrieve column-level statistics and metadata.

        Args:
            table: Fully qualified table name.

        Returns:
            DataFrame with columns: col_name, data_type, and other stats.
        """

    def get_table_column_names(self, table: str) -> list[str]:
        """
        Get list of column names for a table.

        Args:
            table: Fully qualified table name.

        Returns:
            List of column names.
        """

    def execute_query(self, query: str) -> SparkDataFrame:
        """
        Execute a SQL query and return results.

        Args:
            query: SQL query string.

        Returns:
            DataFrame containing query results.

        Raises:
            ValueError: If query execution fails.
        """


class SparkTableDataProvider:
    """
    Spark implementation of the TableDataProvider protocol.

    This class encapsulates all Spark SQL operations for table metadata retrieval,
    providing a clean interface for accessing table data and structure.

    Attributes:
        spark: SparkSession instance for executing SQL queries.
    """

    def __init__(self, spark: SparkSession | None = None) -> None:
        """
        Initialize the Spark data provider.

        Args:
            spark: SparkSession instance. If None, gets or creates a session.
        """
        self.spark = SparkSession.builder.getOrCreate() if spark is None else spark

    @staticmethod
    def _parse_fk_source_columns(fk_def: str) -> list[str]:
        """Extract source columns from FK definition."""
        if 'FOREIGN KEY' not in fk_def or '(' not in fk_def:
            return []
        cols_start = fk_def.index('(', fk_def.index('FOREIGN KEY')) + 1
        cols_end = fk_def.index(')', cols_start)
        return [col.strip() for col in fk_def[cols_start:cols_end].split(',')]

    @staticmethod
    def _parse_fk_referenced_table_and_columns(fk_def: str) -> tuple[str | None, list[str]]:
        """Extract referenced table and columns from FK definition."""
        if 'REFERENCES' not in fk_def:
            return None, []
        ref_part = fk_def.split('REFERENCES')[1].strip()
        if '(' not in ref_part:
            return ref_part.strip(), []
        ref_table = ref_part[: ref_part.index('(')].strip()
        ref_cols_start = ref_part.index('(') + 1
        ref_cols_end = ref_part.index(')', ref_cols_start)
        ref_cols = [col.strip() for col in ref_part[ref_cols_start:ref_cols_end].split(',')]
        return ref_table, ref_cols

    @staticmethod
    def _parse_foreign_key_definition(value: str) -> dict[str, Any] | None:
        """
        Parse a foreign key definition string into structured components.

        Expected format: "FOREIGN KEY (col1, col2) REFERENCES ref_table(ref_col1, ref_col2)"
        """
        fk_def = str(value).upper()
        source_cols = SparkTableDataProvider._parse_fk_source_columns(fk_def)
        ref_table, ref_cols = SparkTableDataProvider._parse_fk_referenced_table_and_columns(fk_def)
        if source_cols and ref_table:
            return {
                "columns": source_cols,
                "referenced_table": ref_table,
                "referenced_columns": ref_cols,
            }
        return None

    @staticmethod
    def _extract_foreign_keys_from_properties(fk_rows: list[dict[str, Any]]) -> dict[str, dict[str, Any]]:
        """Extract foreign key constraints from table property rows."""
        foreign_keys: dict[str, dict[str, Any]] = {}
        for row in fk_rows:
            key = row.get("key")
            value = row.get("value")
            if not (key and 'foreign' in str(key).lower() and value):
                continue
            fk_name = str(key).rsplit('.', maxsplit=1)[-1]
            fk_metadata = SparkTableDataProvider._parse_foreign_key_definition(value)
            if fk_metadata:
                foreign_keys[fk_name] = fk_metadata
        return foreign_keys

    def get_table_columns(self, table: str) -> DataFrame:
        """
        Retrieve table column definitions from DESCRIBE TABLE EXTENDED.

        Args:
            table: Fully qualified table name.

        Returns:
            Pandas DataFrame with columns: col_name, data_type, comment.

        Raises:
            ValueError: If table is not found.
            TypeError: If there's a type error in processing.
        """
        describe_query = f"DESCRIBE TABLE EXTENDED {quote_table_name(table)}"
        describe_result = self.spark.sql(describe_query)
        return describe_result.toPandas()

    def get_existing_primary_key(self, table: str) -> str | None:
        """
        Retrieve existing primary key from table properties.

        Args:
            table: Fully qualified table name.

        Returns:
            Primary key constraint string if exists, None otherwise.
        """
        try:
            pk_query = f"SHOW TBLPROPERTIES {quote_table_name(table)}"
            pk_result = self.spark.sql(pk_query)
            pk_df: DataFrame = pk_result.toPandas()

            for _, row in pk_df.iterrows():
                if 'primary' in str(row.get('key', '')).lower():
                    return row.get('value', '')
        except (ValueError, RuntimeError, KeyError):
            # Silently continue if table properties are not accessible
            pass
        return None

    def get_table_properties(self, table: str) -> DataFrame:
        """
        Retrieve table properties using SHOW TBLPROPERTIES.

        Args:
            table: Fully qualified table name.

        Returns:
            Pandas DataFrame with columns: key, value.
        """
        stats_query = f"SHOW TBLPROPERTIES {quote_table_name(table)}"
        stats_result = self.spark.sql(stats_query)
        return stats_result.toPandas()

    def get_table_foreign_keys(self, table: str) -> dict[str, dict[str, Any]]:
        """
        Retrieve foreign key constraints from table properties.

        Args:
            table: Fully qualified table name.

        Returns:
            Dictionary mapping foreign key names to their metadata.
        """
        try:
            props_df = self.get_table_properties(table)
            rows = props_df.to_dict("records") if hasattr(props_df, "to_dict") else []
        except (ValueError, RuntimeError, KeyError, TypeError):
            return {}

        return self._extract_foreign_keys_from_properties(rows)

    def get_column_statistics(self, table: str) -> DataFrame:
        """
        Retrieve column statistics from DESCRIBE TABLE EXTENDED.

        Args:
            table: Fully qualified table name.

        Returns:
            Pandas DataFrame with column information.
        """
        col_stats_query = f"DESCRIBE TABLE EXTENDED {quote_table_name(table)}"
        col_result = self.spark.sql(col_stats_query)
        return col_result.toPandas()

    def get_table_column_names(self, table: str) -> list[str]:
        """
        Get list of column names for a table.

        Args:
            table: Fully qualified table name.

        Returns:
            List of column names.
        """
        df = self.spark.table(quote_table_name(table))
        return df.columns

    def execute_query(self, query: str) -> SparkDataFrame:
        """
        Execute a SQL query and return Spark DataFrame.

        This path is read-only by design: the query must pass *is_read_only_sql_statement* before it runs, so
        only a single read-only query (e.g. *SELECT* or *WITH*) or a *SHOW* or *DESCRIBE* statement is accepted. Every other
        statement, such as DELETE, DROP, CREATE, ALTER, VACUUM or EXECUTE IMMEDIATE, is rejected. Only the
        statement type is checked, not the functions a query calls. Run DQX's own DDL directly with *spark.sql*
        rather than through this method.

        Args:
            query: SQL query string.

        Returns:
            Spark DataFrame containing query results.

        Raises:
            UnsafeSqlQueryError: If the query is not a single read-only statement.
            Exception: If query execution fails.
        """
        if not is_read_only_sql_statement(query):
            raise UnsafeSqlQueryError(
                "Unsafe SQL query: only a single read-only query, SHOW or DESCRIBE statement can be run on this path"
            )
        return self.spark.sql(query)


class TableDefinitionBuilder:
    """
    Builder for constructing table definition strings.

    This class uses the Builder pattern to construct complex table definition
    strings step by step, separating the construction logic from representation.
    """

    def __init__(self) -> None:
        """Initialize the builder with empty state."""
        self._columns: list[str] = []
        self._primary_key: str | None = None

    def add_columns(self, columns: list[str]) -> "TableDefinitionBuilder":
        """
        Add column definitions to the table.

        Args:
            columns: List of column definition strings (e.g., "id bigint").

        Returns:
            Self for method chaining.
        """
        self._columns = columns
        return self

    def add_primary_key(self, primary_key: str | None) -> "TableDefinitionBuilder":
        """
        Add primary key constraint information.

        Args:
            primary_key: Primary key constraint string, or None if no PK exists.

        Returns:
            Self for method chaining.
        """
        self._primary_key = primary_key
        return self

    def build(self) -> str:
        """
        Build and return the final table definition string.

        Returns:
            Formatted table definition string.
        """
        table_definition = "{\n" + ",\n".join(self._columns) + "\n}"
        if self._primary_key:
            table_definition += f"\n-- Existing Primary Key: {self._primary_key}"
        return table_definition


class MetadataFormatter(ABC):
    """
    Abstract base class for metadata formatting strategies.

    This uses the Strategy pattern to allow different formatting
    approaches for various types of metadata.
    """

    @abstractmethod
    def format(self, data: DataFrame) -> list[str]:
        """
        Format metadata from a DataFrame into string lines.

        Args:
            data: DataFrame containing metadata to format.

        Returns:
            List of formatted string lines.
        """
        raise NotImplementedError


class PropertyMetadataFormatter(MetadataFormatter):
    """
    Formatter for table property metadata.

    Extracts and formats useful properties like row counts, data sizes,
    and constraint information.
    """

    def format(self, data: DataFrame) -> list[str]:
        """
        Extract useful properties from table properties DataFrame.

        Args:
            data: DataFrame with columns: key, value.

        Returns:
            List of formatted property strings.
        """
        metadata_info = []
        for _, row in data.iterrows():
            key = row.get('key', '')
            value = row.get('value', '')
            if any(keyword in key.lower() for keyword in ('numrows', 'rawdatasize', 'totalsize', 'primary', 'unique')):
                metadata_info.append(f"{key}: {value}")
        return metadata_info


class ColumnStatisticsFormatter(MetadataFormatter):
    """
    Formatter for column statistics and type distribution.

    Categorizes columns by data type and formats distribution information.
    """

    def format(self, data: DataFrame) -> list[str]:
        """
        Format column type distribution from column statistics.

        Args:
            data: DataFrame with columns: col_name, data_type.

        Returns:
            List of formatted column distribution strings.
        """
        numeric_cols, string_cols, date_cols, timestamp_cols = self._categorize_columns(data)
        return self._format_distribution(numeric_cols, string_cols, date_cols, timestamp_cols)

    def _categorize_columns(self, col_df: DataFrame) -> tuple[list[str], list[str], list[str], list[str]]:
        """
        Categorize columns by their data types.

        Args:
            col_df: DataFrame with column information.

        Returns:
            Tuple of (numeric_cols, string_cols, date_cols, timestamp_cols).
        """
        numeric_cols = []
        string_cols = []
        date_cols = []
        timestamp_cols = []

        for _, row in col_df.iterrows():
            col_name = row.get('col_name', '')
            data_type = str(row.get('data_type', '')).lower()

            # Stop at delimiter rows
            if col_name.startswith('#') or col_name.strip() == '':
                break

            if any(t in data_type for t in ('int', 'long', 'bigint', 'decimal', 'double', 'float')):
                numeric_cols.append(col_name)
            elif any(t in data_type for t in ('string', 'varchar', 'char')):
                string_cols.append(col_name)
            elif 'date' in data_type:
                date_cols.append(col_name)
            elif 'timestamp' in data_type:
                timestamp_cols.append(col_name)

        return numeric_cols, string_cols, date_cols, timestamp_cols

    def _format_distribution(
        self, numeric_cols: list[str], string_cols: list[str], date_cols: list[str], timestamp_cols: list[str]
    ) -> list[str]:
        """
        Format column type distribution information.

        Args:
            numeric_cols: List of numeric column names.
            string_cols: List of string column names.
            date_cols: List of date column names.
            timestamp_cols: List of timestamp column names.

        Returns:
            List of formatted distribution strings.
        """
        metadata_info = [
            "Column type distribution:",
            f"  Numeric columns ({len(numeric_cols)}): {', '.join(numeric_cols[:5])}",
            f"  String columns ({len(string_cols)}): {', '.join(string_cols[:5])}",
            f"  Date columns ({len(date_cols)}): {', '.join(date_cols)}",
            f"  Timestamp columns ({len(timestamp_cols)}): {', '.join(timestamp_cols)}",
        ]
        return metadata_info


class ColumnDefinitionExtractor:
    """
    Extracts and formats column definitions from DESCRIBE TABLE results.

    This class handles the parsing of DESCRIBE TABLE output and converts
    it into formatted column definition strings.
    """

    @staticmethod
    def extract_columns(describe_df: DataFrame) -> list[str]:
        """
        Extract column definitions from DESCRIBE TABLE DataFrame.

        Args:
            describe_df: DataFrame from DESCRIBE TABLE EXTENDED query.

        Returns:
            List of formatted column definition strings.
        """
        definition_lines = []
        in_column_section = True

        for _, row in describe_df.iterrows():
            col_name = row['col_name']
            data_type = row['data_type']
            comment = row['comment'] if 'comment' in row else ''

            # Stop at delimiter or empty rows
            if col_name.startswith('#') or col_name.strip() == '':
                in_column_section = False
                continue

            if in_column_section and not col_name.startswith('#'):
                nullable = " NOT NULL" if "not null" in str(comment).lower() else ""
                definition_lines.append(f"    {col_name} {data_type}{nullable}")

        return definition_lines


class TableManager:
    """
    Facade for table operations providing schema retrieval and metadata checking.

    This class acts as a simplified interface (Facade pattern) that coordinates
    between the data repository and formatters. It delegates actual operations
    to specialized components.

    Attributes:
        repository: Data provider for table operations (defaults to SparkTableDataProvider)
        property_formatter: Formatter for table property metadata
        stats_formatter: Formatter for column statistics and distribution
    """

    def __init__(self, spark: SparkSession | None = None, repository=None) -> None:
        """
        Initialize TableManager with optional dependency injection.

        Args:
            spark: SparkSession instance. Used if repository is not provided.
            repository: Optional TableDataProvider implementation. If None,
                       creates SparkTableDataProvider with the provided spark session.
        """
        if repository is None:
            self.repository = SparkTableDataProvider(spark)
        else:
            self.repository = repository

        self.property_formatter = PropertyMetadataFormatter()
        self.stats_formatter = ColumnStatisticsFormatter()

    def get_table_definition(self, table: str) -> str:
        """
        Retrieve table definition using repository and formatters.

        This method coordinates between the repository for data access and
        the builder/extractor for formatting the result.

        Args:
            table: Fully qualified table name.

        Returns:
            Formatted table definition string with columns and primary key.
        """
        logger.info(f"🔍 Retrieving schema for table: {table}")

        # Retrieve data from repository
        describe_df = self.repository.get_table_columns(table)
        existing_pk = self.repository.get_existing_primary_key(table)

        # Extract and format using dedicated components
        definition_lines = ColumnDefinitionExtractor.extract_columns(describe_df)
        table_definition = TableDefinitionBuilder().add_columns(definition_lines).add_primary_key(existing_pk).build()

        logger.info("✅ Table definition retrieved successfully")
        return table_definition

    def get_table_metadata_info(self, table: str) -> str:
        """
        Get additional metadata information to help with primary key detection.

        This method coordinates multiple formatters to build comprehensive
        metadata information from the repository.

        Args:
            table: Fully qualified table name.

        Returns:
            Formatted metadata information string.
        """
        try:
            metadata_info = []

            # Get and format table properties
            try:
                properties_df = self.repository.get_table_properties(table)
                metadata_info.extend(self.property_formatter.format(properties_df))
            except (ValueError, RuntimeError, KeyError):
                # Silently continue if table properties are not accessible
                pass

            # Get and format column statistics
            try:
                stats_df = self.repository.get_column_statistics(table)
                metadata_info.extend(self.stats_formatter.format(stats_df))
            except (ValueError, RuntimeError, KeyError):
                # Silently continue if column statistics are not accessible
                pass

            return (
                "Metadata information:\n" + "\n".join(metadata_info) if metadata_info else "Limited metadata available"
            )
        except Exception as e:
            logger.warning(f"Unexpected error retrieving metadata: {e}")
            return f"Could not retrieve metadata due to unexpected error: {e}"

    def get_table_column_names(self, table: str) -> list[str]:
        """
        Get table column names.

        Args:
            table: Fully qualified table name.

        Returns:
            List of column names.
        """
        return self.repository.get_table_column_names(table)

    def run_sql(self, query: str) -> SparkDataFrame:
        """
        Run a read-only SQL query and return the result DataFrame.

        The default repository runs only a single *SELECT*, *SHOW*, *DESCRIBE* or *WITH* query without comments
        and rejects every other statement (see *SparkTableDataProvider.execute_query*), so do not route DQX's own
        DDL through this method. A *WITH* query is also scanned for SQL keywords, so one that uses a function or
        column name that is also a keyword (e.g. *replace* or *update*) is rejected; write it without the common
        table expression.

        Args:
            query: SQL query string.

        Returns:
            Spark DataFrame containing query results.

        Raises:
            UnsafeSqlQueryError: If the default repository rejects a statement that isn't read-only.
        """
        return self.repository.execute_query(query)
