import os
import json
import datetime
import logging
import re
from decimal import Decimal
from enum import Enum
from importlib.util import find_spec
from typing import Any, Literal, TypeGuard, TypeVar, overload, Annotated
from fnmatch import fnmatch
from pathlib import Path

from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.types import StructType
import pyspark.sql.functions as F

# Import spark connect column if spark session is created using spark connect
try:
    from pyspark.sql.connect.column import Column as ConnectColumn
except ImportError:
    ConnectColumn = None  # type: ignore

from pydantic import BaseModel, ConfigDict
from pydantic.functional_validators import PlainValidator
from pydantic.json_schema import WithJsonSchema
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.catalog import TableInfo
from databricks.labs.blueprint.limiter import rate_limited
from databricks.labs.dqx.errors import InvalidParameterError, UnsafeSqlQueryError
from databricks.labs.dqx.table_manager import SparkTableDataProvider
from databricks.sdk.errors import NotFound


def to_utc(value: datetime.datetime) -> datetime.datetime:
    """Return *value* as a timezone-aware UTC datetime.

    Datetimes read back from Spark or SQL *TIMESTAMP* columns can be timezone-naive (for example,
    Spark Connect returns naive datetimes), while values produced in-process are timezone-aware UTC.
    Mixing the two in arithmetic raises *TypeError*, so this normalizes everything to UTC: a naive
    value is assumed to already be in UTC and given UTC tzinfo, and an aware value is converted to UTC.

    Args:
        value: A timezone-aware or timezone-naive datetime.

    Returns:
        The equivalent timezone-aware UTC datetime.
    """
    if value.tzinfo is None:
        return value.replace(tzinfo=datetime.timezone.utc)
    return value.astimezone(datetime.timezone.utc)


def is_spark_column(value: object) -> TypeGuard[Column]:
    """Return True if *value* is a PySpark Column, including the Spark Connect variant.

    In environments using Spark Connect (e.g. Databricks serverless / Python 3.10–3.11 CI),
    *F.col()* / *F.lit()* return *pyspark.sql.connect.column.Column*, which is not an *isinstance* of
    the classic *pyspark.sql.Column*. Checking both keeps column detection correct in either runtime.
    Reading ConnectColumn at call time (not at import time) means monkeypatching in tests works.

    Returns a *TypeGuard[Column]* so callers keep the type narrowing a bare *isinstance* would give.
    """
    valid_types: tuple = (Column,) if ConnectColumn is None else (Column, ConnectColumn)
    return isinstance(value, valid_types)


def _validate_spark_column(value: Any) -> Any:
    """Accept both classic pyspark.sql.Column and the Spark Connect variant.

    See *is_spark_column* for why both variants must be accepted.
    """
    if is_spark_column(value):
        return value
    raise ValueError(f"Expected a PySpark Column, got {type(value).__name__}")


SparkColumn = Annotated[
    Column,
    PlainValidator(_validate_spark_column),
    WithJsonSchema({"type": "string"}),
]
"""Pydantic-compatible Column type that accepts both classic and Spark Connect columns."""

logger = logging.getLogger(__name__)


T = TypeVar("T")


COLUMN_NORMALIZE_EXPRESSION = re.compile("[^a-zA-Z0-9]+")
COLUMN_PATTERN = re.compile(r"Column<'(.*?)(?: AS (\w+))?'>$", re.DOTALL)
INVALID_COLUMN_NAME_PATTERN = re.compile(r"[\s,;{}\(\)\n\t=]+")
VALID_UNQUOTED_IDENTIFIER_PATTERN = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
# Keywords that Spark SQL reserves in ANSI mode, from the keyword table in Spark's ANSI compliance docs:
# https://spark.apache.org/docs/latest/sql-ref-ansi-compliance.html#sql-keywords-optional-disabled-by-default
# With spark.sql.ansi.enforceReservedKeywords enabled, such a word cannot be used as a bare identifier, e.g. a
# column named "order" must be back-quoted.
ANSI_RESERVED_KEYWORDS = frozenset(
    {
        "all",
        "and",
        "any",
        "as",
        "authorization",
        "both",
        "call",
        "case",
        "cast",
        "check",
        "collate",
        "collation",
        "collations",
        "column",
        "constraint",
        "create",
        "cross",
        "current_date",
        "current_path",
        "current_schema",
        "current_time",
        "current_timestamp",
        "current_user",
        "distinct",
        "else",
        "end",
        "escape",
        "except",
        "execute",
        "false",
        "fetch",
        "filter",
        "for",
        "foreign",
        "from",
        "full",
        "grant",
        "group",
        "having",
        "in",
        "inner",
        "intersect",
        "into",
        "is",
        "join",
        "lateral",
        "leading",
        "left",
        "localtime",
        "natural",
        "not",
        "null",
        "offset",
        "on",
        "only",
        "or",
        "order",
        "outer",
        "overlaps",
        "primary",
        "recursive",
        "references",
        "right",
        "select",
        "session_user",
        "some",
        "sql",
        "table",
        "then",
        "time",
        "to",
        "trailing",
        "union",
        "unique",
        "unknown",
        "user",
        "using",
        "when",
        "where",
        "with",
        "within",
    }
)
SQL_EXPRESSION_STRUCTURE_PATTERN = re.compile(r"""[()\[\]{},;'"`*]""")
SQL_EXPRESSION_OPERATOR_PATTERN = re.compile(r"[-+/%<>=!&|~^]\s|\s[-+/%<>=!&|~^]")
_UNRESOLVED_PLACEHOLDER_PATTERN = re.compile(r"\{\{[^}]*\}\}")

# Destructive SQL statement keywords rejected by `is_sql_query_safe`. SELECT is intentionally
# omitted: filters may legitimately use subqueries and are authored by trusted operators.
_FORBIDDEN_SQL_KEYWORDS = (
    "delete",
    "insert",
    "update",
    "drop",
    "truncate",
    "alter",
    "create",
    "replace",
    "grant",
    "revoke",
    "merge",
    "use",
    "refresh",
    "analyze",
    "optimize",
    "zorder",
)
# Precompiled once at module scope (this helper is on the LLM / rule-validation hot path).
_FORBIDDEN_SQL_KEYWORDS_PATTERN = re.compile(rf"\b(?:{'|'.join(_FORBIDDEN_SQL_KEYWORDS)})\b")
# Matches SQL comments (line `-- ...`, block `/* ... */`), quoted string literals, and backtick-quoted
# identifiers. Scanned left-to-right so a comment marker inside a string literal (e.g. '-- not a comment')
# is correctly treated as data, and a quote inside a comment is treated as part of the comment.
# String literals recognise both doubled-quote ('') and backslash (\') escapes, matching Spark's default
# parser, so a closing quote is not detected prematurely (e.g. 'can\'t drop' is one literal, not two).
_SQL_COMMENT_OR_LITERAL_PATTERN = re.compile(
    r"(?P<comment>--[^\n]*|/\*.*?\*/)"  # line or block comment
    r"|'(?:[^'\\]|''|\\.)*'"  # single-quoted string literal ('' and \\ escapes)
    r"|\"(?:[^\"\\]|\"\"|\\.)*\""  # double-quoted string literal ('' and \\ escapes)
    r"|`(?:[^`]|``)*`",  # backtick-quoted identifier (with `` escapes)
    re.DOTALL,
)


def _strip_literals_keep_comments(match: "re.Match[str]") -> str:
    """Replace a quoted literal/identifier with a space, keeping comment text so its keywords are scanned."""
    return match.group() if match.group("comment") is not None else " "


def _strip_literals_and_comments(match: "re.Match[str]") -> str:
    """Remove a comment entirely and replace a quoted literal/identifier with a space."""
    return "" if match.group("comment") is not None else " "


_SCALAR_VARIABLE_TYPES: tuple[type, ...] = (
    str,
    int,
    float,
    bool,
    Decimal,
    datetime.date,
    datetime.datetime,
    datetime.time,
)

VariableValue = str | int | float | bool | Decimal | datetime.date | datetime.datetime | datetime.time
"""Supported scalar types for variable substitution into SQL / column expressions."""


def get_column_name_or_alias(
    column: "str | Column | ConnectColumn", normalize: bool = False, allow_simple_expressions_only: bool = False
) -> str:
    """
    Extracts the column alias or name from a PySpark Column or ConnectColumn expression.

    PySpark does not provide direct access to the alias of an unbound column, so this function
    parses the alias from the column's string representation.

    - Supports columns with one or multiple aliases.
    - Ensures the extracted expression is truncated to 255 characters.
    - Provides an optional normalization step for consistent naming.
    - Supports ConnectColumn when PySpark Connect is available (falls back gracefully when not available).

    Args:
        column: Column, ConnectColumn (if PySpark Connect available), or string representing a column.
        normalize: If True, normalizes the column name (removes special characters, converts to lowercase).
            For string inputs, any surrounding back-quotes the user supplied (e.g. "`Customer Name`") are
            stripped first so quotes do not leak into display names or generated check names.
        allow_simple_expressions_only: If True, raises an error if the column expression is not a simple expression.
            Complex PySpark expressions (e.g., conditionals, arithmetic, or nested transformations), cannot be fully
            reconstructed correctly when converting to string (e.g. F.col("a") + F.lit(1)).
            However, in certain situations this is acceptable, e.g. when using the output for reporting purposes.

    Returns:
        The extracted column alias or name.

    Raises:
        InvalidParameterError: If the column expression is invalid or unsupported.
    """
    if isinstance(column, str):
        col_str = unquote_column_name(column)
        if normalize:
            col_str = normalize_col_str(col_str)
    else:
        # Extract the last alias or column name from the PySpark Column string representation.
        # Strip the representation first to guard against trailing whitespace or CRLF line endings
        # that may appear in some PySpark versions (e.g. Databricks Serverless v5), which would prevent the
        # end-of-string anchor in COLUMN_PATTERN from matching.
        match = COLUMN_PATTERN.search(str(column).strip())
        if not match:
            raise InvalidParameterError(f"Invalid column expression: {column}")
        col_expr, alias = match.groups()
        if alias:
            return alias
        col_str = col_expr

        if normalize:
            col_str = normalize_col_str(col_str)

    if allow_simple_expressions_only and not is_simple_column_expression(col_str):
        raise InvalidParameterError(
            "Unable to interpret column expression. Only simple references are allowed, e.g: F.col('name')"
        )
    return col_str


def get_columns_as_strings(columns: list[str | Column], allow_simple_expressions_only: bool = True) -> list[str]:
    """
    Extracts column names from a list of PySpark Column or ConnectColumn expressions.

    This function processes each column, ensuring that only valid column names are returned.
    Supports ConnectColumn when PySpark Connect is available (falls back gracefully when not available).

    Args:
        columns: List of columns, ConnectColumns (if PySpark Connect available), or strings representing columns.
        allow_simple_expressions_only: If True, raises an error if the column expression is not a simple expression.

    Returns:
        List of column names as strings.

    Raises:
        InvalidParameterError: If any column expression is invalid or unsupported.
    """
    columns_as_strings = []
    for col in columns:
        col_str = (
            get_column_name_or_alias(col, allow_simple_expressions_only=allow_simple_expressions_only)
            if not isinstance(col, str)
            else col
        )
        columns_as_strings.append(col_str)
    return columns_as_strings


def is_simple_column_expression(col_name: str) -> bool:
    """
    Returns True if the column name does not contain any disallowed characters:
    space, comma, semicolon, curly braces, parentheses, newline, tab, or equals sign.

    Args:
        col_name: Column name to validate.

    Returns:
        True if the column name is valid, False otherwise.
    """
    return not bool(INVALID_COLUMN_NAME_PATTERN.search(col_name))


def _normalize_leaf_value(val: Any, allow_simple_expressions_only: bool) -> Any:
    """Normalize a leaf (non-collection) value. Called by normalize_bound_args."""
    if isinstance(val, (str, int, float, bool)):
        return val

    if isinstance(val, (datetime.date, datetime.datetime)):
        return str(val)

    if isinstance(val, Decimal):
        return {"__decimal__": str(val)}

    column_types: tuple[type[Any], ...] = (Column, ConnectColumn) if ConnectColumn is not None else (Column,)
    if isinstance(val, column_types):
        return get_column_name_or_alias(val, allow_simple_expressions_only=allow_simple_expressions_only)

    if isinstance(val, StructType):
        return val.simpleString()

    if isinstance(val, Enum):
        return normalize_bound_args(val.value, allow_simple_expressions_only)

    raise TypeError(f"Unsupported type for normalization: {type(val).__name__}")


def normalize_bound_args(val: Any, allow_simple_expressions_only: bool = True) -> Any:
    """
    Normalize a value or collection of values for consistent processing.

    Handles primitives, dates, Decimal, and column-like objects. Collections are recursively
    normalized, preserving list and tuple order while canonicalizing set and frozenset order.

    For Decimal values, uses a special JSON-serializable format to preserve type information
    for round-trip deserialization.

    Args:
        val: Value or collection of values to normalize.
        allow_simple_expressions_only: If True (default), Column values must be simple expressions
            (e.g. F.col("name")). If False, complex expressions (e.g. F.try_element_at(...)) are
            allowed and serialized as their string representation. Use False when serializing
            for fingerprinting/metadata only, where round-trip reconstruction is not required.

    Returns:
        Normalized value or collection.

    Raises:
        TypeError: If a column type is unsupported.
    """
    if val is None:
        return None

    if isinstance(val, (set, frozenset)):
        normalized = [normalize_bound_args(v, allow_simple_expressions_only) for v in val]
        return sorted(normalized, key=lambda item: json.dumps(item, sort_keys=True, default=str))

    if isinstance(val, (list, tuple)):
        return [normalize_bound_args(v, allow_simple_expressions_only) for v in val]

    if isinstance(val, dict):
        return {k: normalize_bound_args(v, allow_simple_expressions_only) for k, v in val.items()}

    return _normalize_leaf_value(val, allow_simple_expressions_only)


def escape_sql_string_literal(value: str) -> str:
    """Escape a string for inclusion in a single-quoted Spark SQL literal.

    Spark's parser honours backslash escapes inside string literals by default
    (*spark.sql.parser.escapedStringLiterals* is false), which drives both replacements:

      * The backslash must be doubled, or the parser consumes it (e.g. a JSON-encoded *\\"*
        collapses back to a bare *"*).
      * The single quote must be escaped as *\\'*, not doubled as *''*. ANSI doubling is not
        honoured in this mode: Spark reads *'it''s'* as two adjacent literals and concatenates
        them, so the value becomes *its*.

    Args:
        value: The raw string.

    Returns:
        The escaped string, without the enclosing quotes.
    """
    return value.replace("\\", "\\\\").replace("'", "\\'")


def quote_column_name(name: str) -> str:
    """
    Wraps a column name in backticks so it can be used as a SQL identifier.

    Column names containing spaces, non-ASCII characters, or other characters that require escaping
    (e.g. "Customer Name", "Ääkkönen") are not valid bare SQL identifiers and must be back-quoted before
    being parsed by *F.expr*.

    Args:
        name: Column name to quote.

    Returns:
        The column name wrapped in backticks with embedded backticks escaped.
    """
    escaped = name.replace("`", "``")
    return f"`{escaped}`"


def unquote_column_name(name: str) -> str:
    """
    Removes surrounding back-quotes from a column name, reversing *quote_column_name*.

    A column reference that the user already back-quoted (e.g. "`Customer Name`") is unwrapped to its
    plain form ("Customer Name") for use in display names and messages. Strings that are not a single
    back-quoted identifier (plain names, dotted paths, SQL expressions) are returned unchanged.

    Args:
        name: Column reference provided as a string.

    Returns:
        The column name without surrounding back-quotes.
    """
    if len(name) >= 2 and name.startswith("`") and name.endswith("`"):
        inner = name[1:-1]
        # Only unwrap a single back-quoted identifier. A dotted path of individually quoted segments
        # (e.g. "`Odd Name`.`field`") also starts and ends with a back-quote but is not one identifier;
        # unwrapping it would mangle the path, so leave it unchanged for F.expr to resolve. A lone
        # back-quote surviving after doubled "``" escapes are removed marks such a multi-segment string.
        if "`" not in inner.replace("``", ""):
            return inner.replace("``", "`")
    return name


def normalize_column_expr(column: str) -> str:
    """
    Prepares a column reference string for use with *F.expr*, back-quoting names that require SQL
    identifier escaping while leaving SQL expressions untouched.

    Check functions accept a column as either a plain name or a SQL expression string. A plain name that
    is not a valid bare identifier (spaces, dashes, non-ASCII letters, etc., e.g. "Customer Name",
    "gross-margin" or "Päivämäärä") does not parse when passed to *F.expr* and must be back-quoted. A
    SQL expression (e.g. "a + b", "substr(x, 1, 2)", "*") must be passed through as-is.

    Name and expression cannot be told apart with certainty from a string alone. This function uses a
    conservative heuristic. A string is treated as an expression, and returned unchanged, when it
    contains characters that typically appear in expressions (parentheses, brackets, quotes, comma, star)
    or arithmetic/comparison operators that are whitespace-separated (e.g. "a + b"). Everything else is
    treated as a dotted column path: each segment is left alone if it is a valid bare identifier. Otherwise
    it is back-quoted.

    This heuristic intentionally excludes two ambiguous cases: names that contain expression characters
    (e.g. "amount (usd)"), and operator-free SQL expressions such as "col IS NOT NULL" (which is treated
    as a name). Callers with such columns should back-quote the name themselves, pass a Column expression,
    or use the *sql_expression* check.

    Args:
        column: Column reference provided as a string (plain name, nested path, or SQL expression).

    Returns:
        A string safe to pass to *F.expr*.
    """
    if SQL_EXPRESSION_STRUCTURE_PATTERN.search(column) or SQL_EXPRESSION_OPERATOR_PATTERN.search(column):
        return column

    return ".".join(
        segment if VALID_UNQUOTED_IDENTIFIER_PATTERN.fullmatch(segment) else quote_column_name(segment)
        for segment in column.split(".")
    )


def normalize_col_str(col_str: str) -> str:
    """
    Normalizes string to be compatible with metastore column names by applying the following transformations:
    * remove special characters
    * convert to lowercase
    * limit the length to 255 characters to be compatible with metastore column names

    Args:
        col_str: Column or string representing a column.

    Returns:
        Normalized column name.
    """
    max_chars = 255
    return re.sub(COLUMN_NORMALIZE_EXPRESSION, "_", col_str[:max_chars].lower()).rstrip("_")


def is_sql_query_safe(query: str) -> bool:
    """
    Returns True if the query contains no destructive SQL statement keyword, otherwise False.

    Quoted string literals and backtick-quoted identifiers are stripped before scanning so that a
    forbidden keyword appearing as data (e.g. ``status = 'drop'``) or as a quoted column name
    (e.g. `` `drop` ``) is not mistaken for a statement. Comments are checked two ways so both a
    keyword *inside* a comment (e.g. ``/* delete */``) and a keyword *split* by a comment
    (e.g. ``dr/**/op``) are caught. ``SELECT`` is allowed: filters may legitimately use subqueries
    and are authored by trusted operators.

    Args:
        query: The SQL query or filter predicate to validate.

    Returns:
        True if the query is free of destructive statement keywords, False otherwise.
    """
    # Strip quoted literals/identifiers so keywords appearing as data are not flagged, keeping comment
    # text so a keyword hidden inside a comment (e.g. /* delete */) is still caught. Lowercase for a
    # case-insensitive match.
    with_comments = _SQL_COMMENT_OR_LITERAL_PATTERN.sub(_strip_literals_keep_comments, query).lower()
    if _FORBIDDEN_SQL_KEYWORDS_PATTERN.search(with_comments):
        return False

    # The first pass is clean. Only when a comment is present do we re-scan with comments removed, to
    # catch a keyword split by an inline comment (e.g. dr/**/op). This second pass is skipped for the
    # common comment-free query (this helper is on the LLM / rule-validation hot path).
    if "--" not in with_comments and "/*" not in with_comments:
        return True
    without_comments = _SQL_COMMENT_OR_LITERAL_PATTERN.sub(_strip_literals_and_comments, query).lower()
    return not _FORBIDDEN_SQL_KEYWORDS_PATTERN.search(without_comments)


def safe_filter_expr(filter_expr: str | None) -> Column:
    """Build a Spark column from a filter expression, rejecting unsafe SQL.

    Validates the filter with *is_sql_query_safe* before compiling it. Destructive
    statements (e.g. DELETE, DROP) are rejected; SELECT and subqueries are allowed,
    since filters are authored by trusted operators. Used for both check filters and
    *row_filter* parameters.

    Args:
        filter_expr: The filter predicate as a string, or None.

    Returns:
        The compiled filter column, or a literal true column when no filter is given.

    Raises:
        UnsafeSqlQueryError: If the filter contains a destructive statement such as DELETE or DROP.
    """
    if filter_expr and not is_sql_query_safe(filter_expr):
        raise UnsafeSqlQueryError(f"Unsafe filter expression: '{sanitize_for_logging(filter_expr)}'")
    return F.expr(filter_expr) if filter_expr else F.lit(True)


def sanitize_for_logging(value: str) -> str:
    """
    Escapes newline and carriage-return characters in a user-supplied string so it cannot forge or
    corrupt log entries (CWE-117) when interpolated into a log message or user-facing result message.

    Args:
        value: The untrusted string to sanitize.

    Returns:
        The string with CR and LF replaced by their escaped literal representations.
    """
    return value.replace("\r", "\\r").replace("\n", "\\n")


def safe_json_load(value: str | None) -> object:
    """
    Safely load a JSON string, returning the original value if it fails to parse.
    This allows to specify string value without a need to escape the quotes.

    A *None* value is returned unchanged (a stored MAP<STRING, STRING> may contain SQL NULL values,
    which surface as None and must not be passed to json.loads).

    Args:
        value: The value to parse as JSON, or None.
    """
    if value is None:
        return None
    try:
        return json.loads(value)
    except json.JSONDecodeError:
        return value


def safe_strip_file_from_path(path: str) -> str:
    """
    Safely removes the file name from a given path, treating it as a directory if no file extension is present.
    - Hidden directories (e.g., .folder) are preserved.
    - Hidden files with extensions (e.g., .file.yml) are treated as files.

    Args:
        path: The input path from which to remove the file name.

    Returns:
        The path without the file name, or the original path if it is already a directory.
    """
    if not path:
        return ""

    # Remove trailing slash
    path = path.rstrip("/")

    head, tail = os.path.split(path)

    if not tail:
        return path  # it's already a directory

    # If it looks like a file:
    # - contains a dot and (doesn't start with '.' OR has another dot after the first char)
    if "." in tail and (not tail.startswith(".") or tail.count(".") > 1):
        return head

    # Otherwise, treat as directory
    return path


@rate_limited(max_requests=100)
def list_tables(
    workspace_client: WorkspaceClient,
    patterns: list[str] | None,
    exclude_matched: bool = False,
    exclude_patterns: list[str] | None = None,
) -> list[str]:
    """
    Gets a list of table names from Unity Catalog given a list of wildcard patterns.

    Args:
        workspace_client (WorkspaceClient): Databricks SDK WorkspaceClient.
        patterns (list[str] | None): A list of wildcard patterns to match against the table name.
        exclude_matched (bool): Specifies whether to include tables matched by the pattern.
            If True, matched tables are excluded. If False, matched tables are included.
        exclude_patterns (list[str] | None): A list of wildcard patterns to exclude from the table names.

    Returns:
        list[str]: A list of fully qualified table names.
        DataFrame with values read from the input data

    Raises:
        NotFound: If no tables are found matching the include or exclude criteria.
    """
    allowed_catalogs, allowed_schemas = _get_allowed_catalogs_and_schemas(patterns, exclude_matched)
    tables = _get_tables_from_catalogs(workspace_client, allowed_catalogs, allowed_schemas)

    if patterns:
        tables = _filter_tables_by_patterns(tables, patterns, exclude_matched)

    if exclude_patterns:
        tables = _filter_tables_by_patterns(tables, exclude_patterns, exclude_matched=True)

    if tables:
        return tables
    raise NotFound("No tables found matching include or exclude criteria")


def _split_pattern(pattern: str) -> tuple[str, str, str]:
    """
    Splits a wildcard pattern into its catalog, schema, and table components.

    Args:
        pattern (str): A wildcard pattern in the form 'catalog.schema.table'.

    Returns:
        tuple[str, str, str]: A tuple containing the catalog, schema, and table components.
        DataFrame with values read from the file data
    """
    parts = pattern.split(".")
    catalog = parts[0] if len(parts) > 0 else "*"
    schema = parts[1] if len(parts) > 1 else "*"
    table = ".".join(parts[2:]) if len(parts) > 2 else "*"
    return catalog, schema, table


def _build_include_scope_for_patterns(patterns: list[str]) -> tuple[set[str] | None, dict[str, set[str]] | None]:
    """
    Builds allowed catalogs and schemas from a list of wildcard patterns.

    Args:
        patterns (list[str]): A list of wildcard patterns to match against the table name.

    Returns:
        tuple[set[str] | None, dict[str, set[str]] | None]: A tuple containing:
            - A set of allowed catalogs or None if no specific catalogs are constrained.
            - A dictionary mapping allowed catalogs to their respective sets of allowed schemas or
              None if no specific schemas are constrained.
    """
    parts = [_split_pattern(p) for p in patterns]
    # If any pattern uses '*' at catalog → don’t constrain catalogs
    if any(cat == "*" for cat, _, _ in parts):
        return None, None
    allowed_catalogs: set[str] = set()
    allowed_schemas: dict[str, set[str]] = {}
    for catalog, schema, _ in parts:
        if catalog != "*":
            allowed_catalogs.add(catalog)
            if schema != "*":
                allowed_schemas.setdefault(catalog, set()).add(schema)
    return (allowed_catalogs or None), (allowed_schemas or None)


def _get_allowed_catalogs_and_schemas(
    patterns: list[str] | None, exclude_matched: bool
) -> tuple[set[str] | None, dict[str, set[str]] | None]:
    """
    Determines allowed catalogs and schemas based on provided patterns and exclusion flag.

    Args:
        patterns (list[str] | None): A list of wildcard patterns to match against the table name.
        exclude_matched (bool): Specifies whether to include tables matched by the pattern.
            If True, matched tables are excluded. If False, matched tables are included.

    Returns:
        tuple[set[str] | None, dict[str, set[str]] | None]: A tuple containing:
            - A set of allowed catalogs or None if no specific catalogs are constrained.
            - A dictionary mapping allowed catalogs to their respective sets of allowed schemas or
              None if no specific schemas are constrained.
    """
    if patterns and not exclude_matched:
        return _build_include_scope_for_patterns(patterns)
    return None, None


def _get_tables_from_catalogs(
    client: WorkspaceClient, allowed_catalogs: set[str] | None, allowed_schemas: dict[str, set[str]] | None
) -> list[str]:
    """
    Retrieves tables from Unity Catalog based on allowed catalogs and schemas.

    Args:
        client (WorkspaceClient): Databricks SDK WorkspaceClient.
        allowed_catalogs (set[str] | None): A set of allowed catalogs or None if no specific catalogs are constrained.
        allowed_schemas (dict[str, set[str]] | None): A dictionary mapping allowed catalogs to their respective sets
            of allowed schemas or None if no specific schemas are constrained.

    Returns:
        list[str]: A list of fully qualified table names.
    """
    tables: list[str] = []
    for catalog in client.catalogs.list():
        catalog_name = catalog.name
        if not catalog_name or (allowed_catalogs and catalog_name not in allowed_catalogs):
            continue

        schema_filter = allowed_schemas.get(catalog_name) if allowed_schemas else None
        tables.extend(_get_tables_from_schemas(client, catalog_name, schema_filter))
    return tables


def _get_tables_from_schemas(client: WorkspaceClient, catalog_name: str, schema_filter: set[str] | None) -> list[str]:
    """
    Retrieves tables from schemas within a specified catalog.

    Args:
        client (WorkspaceClient): Databricks SDK WorkspaceClient.
        catalog_name (str): The name of the catalog to retrieve tables from.
        schema_filter (set[str] | None): A set of allowed schemas within the catalog or None if no specific schemas are constrained.

    Returns:
        list[str]: A list of fully qualified table names within the specified catalog and schemas.
    """
    tables: list[str] = []
    for schema in client.schemas.list(catalog_name=catalog_name):
        schema_name = schema.name
        if not schema_name or (schema_filter and schema_name not in schema_filter):
            continue

        tables.extend(
            table.full_name
            for table in client.tables.list_summaries(catalog_name=catalog_name, schema_name_pattern=schema_name)
            if table.full_name
        )
    return tables


def _filter_tables_by_patterns(tables: list[str], patterns: list[str], exclude_matched: bool) -> list[str]:
    """
    Filters a list of table names based on provided wildcard patterns.

    Args:
        tables (list[str]): A list of fully qualified table names.
        patterns (list[str]): A list of wildcard patterns to match against the table name.
        exclude_matched (bool): Specifies whether to include tables matched by the pattern.
            If True, matched tables are excluded. If False, matched tables are included.

    Returns:
        list[str]: A filtered list of table names based on the matching criteria.
    """
    if exclude_matched:
        return [table for table in tables if not _match_table_patterns(table, patterns)]
    return [table for table in tables if _match_table_patterns(table, patterns)]


def _match_table_patterns(table: str, patterns: list[str]) -> bool:
    """
    Checks if a table name matches any of the provided wildcard patterns.

    Args:
        table (str): The table name to check.
        patterns (list[str]): A list of wildcard patterns (e.g., 'catalog.schema.*') to match against the table name.

    Returns:
        bool: True if the table name matches any of the patterns, False otherwise.
    """
    return any(fnmatch(table, pattern) for pattern in patterns)


def to_lowercase(col_expr: Column, is_array: bool = False) -> Column:
    """Converts a column expression to lowercase, handling both scalar and array types.

    Args:
        col_expr: Column expression to convert
        is_array: Whether the column contains array values

    Returns:
        Column expression with lowercase transformation applied
    """
    if is_array:
        return F.transform(col_expr, F.lower)
    return F.lower(col_expr)


def table_exists(spark: Any, table: str) -> bool:
    """
    Check if a table exists (Unity Catalog compatible).

    Uses the catalog API only (no Spark job). Requires Spark 3.4+ for
    fully qualified table names (e.g. catalog.schema.table).

    Args:
        spark: SparkSession instance.
        table: Fully qualified table name (e.g. "catalog.schema.table").

    Returns:
        True if the table exists, False otherwise.
    """
    return spark.catalog.tableExists(table)


def get_table_primary_keys(table: str, spark: Any) -> set[str]:
    """
    Retrieve primary key columns from Unity Catalog table metadata.

    Uses SparkTableDataProvider (table_manager) to read table properties and
    parses the primary key constraint into a set of column names.

    Args:
        table: Fully qualified table name (e.g., "catalog.schema.table")
        spark: SparkSession instance

    Returns:
        Set of column names that are primary keys. Returns empty set if:
        - Table doesn't exist
        - No primary key is defined
        - Metadata is not accessible

    Examples:
        >>> pk_cols = get_table_primary_keys("main.default.users", spark)
        >>> if "user_id" in pk_cols:
        ...     print("user_id is a primary key")
    """
    try:
        provider = SparkTableDataProvider(spark)
        pk_str = provider.get_existing_primary_key(table)
        if pk_str is None:
            return set()
        return {c.strip() for c in pk_str.split(",")}
    except Exception:
        # Silently handle errors (table not found, permissions, etc.)
        return set()


def extract_column_dicts(table_info: TableInfo) -> list[dict[str, str]]:
    """Return the ``[{"name","type"}]`` column list derived from an already-fetched *TableInfo*.

    Factored out so callers that have a *TableInfo* in hand (for example, the enriched UC
    path in *DQGenerator._get_schema_info*, which needs the comment and column data from
    the same SDK call) can avoid an extra *tables.get* round-trip.
    """
    return [
        {"name": (col.name or "").strip(), "type": (col.type_text or "").strip().lower()}
        for col in (table_info.columns or [])
    ]


def get_table_column_dicts(workspace_client: WorkspaceClient, table: str) -> list[dict[str, str]]:
    """Return the ``[{"name","type"}]`` column list used to seed the LLM schema prompt."""
    return extract_column_dicts(workspace_client.tables.get(table.replace("`", "")))


def get_table_column_metadata(workspace_client: WorkspaceClient, table: str) -> str:
    """
    Gets column metadata for a Unity Catalog table using the Databricks SDK.

    Note:
        This method is used in place of *databricks.labs.dqx.llm.llm_utils.get_column_metadata*
        when no Spark session is available. Schemas are read from Unity Catalog. The returned JSON
        has the same shape, so methods can be used interchangeably for LLM-based rule generation.

    Args:
        workspace_client: Databricks WorkspaceClient instance.
        table: Fully qualified table name (e.g. *catalog.schema.table*). Backtick-quoted identifiers
            are accepted and unquoted before the lookup.

    Returns:
        A JSON string containing the column metadata with columns wrapped in a "columns" key.

    Raises:
        NotFound: If the table does not exist or is not accessible.
    """
    return json.dumps({"columns": get_table_column_dicts(workspace_client, table)})


def missing_required_packages(packages: list[str]) -> bool:
    """
    Checks if any of the required packages are missing.

    Args:
        packages: A list of package names to check.

    Returns:
        True if any package is missing, False otherwise.
    """
    return not all(find_spec(spec) for spec in packages)


def get_template_placeholders(text: str) -> set[str]:
    """Return the names of the placeholders (keys in double curly braces) in *text*."""
    return {match.strip("{} \t") for match in _UNRESOLVED_PLACEHOLDER_PATTERN.findall(text)}


def replace_template(text: str, variables: dict[str, str]) -> str:
    """Replace placeholders (keys in double curly braces) in *text* with values from *variables*.

    Uses a single-pass regex substitution, so a replacement value is never substituted again.
    Tolerates whitespace inside the braces around the key.
    Logs a warning if any unresolved placeholders remain after substitution.

    Args:
        text: Input string potentially containing placeholders.
        variables: Pre-stringified mapping of placeholder names to values.

    Returns:
        String with all matching placeholders replaced.
    """
    if not variables:
        if _UNRESOLVED_PLACEHOLDER_PATTERN.search(text):
            logger.warning(f"Unresolved placeholder found: '{text}'")
        return text

    def _resolve(match_obj: re.Match[str]) -> str:
        key = match_obj.group(0).strip("{} \t")
        if key in variables:
            return variables[key]
        unresolved.append(key)
        return match_obj.group(0)

    unresolved: list[str] = []
    output = _UNRESOLVED_PLACEHOLDER_PATTERN.sub(_resolve, text)
    if unresolved:
        logger.warning(
            f"Unresolved placeholders found: {unresolved}. "
            f"They may be resolved at runtime for certain checks (e.g. sql_query)."
        )
    return output


@overload
def _substitute_variables(obj: str, variables: dict[str, str]) -> str: ...


@overload
def _substitute_variables(obj: list[T], variables: dict[str, str]) -> list[T]: ...


@overload
def _substitute_variables(obj: dict[str, T], variables: dict[str, str]) -> dict[str, T]: ...


@overload
def _substitute_variables(obj: T, variables: dict[str, str]) -> T: ...


def _substitute_variables(obj: Any, variables: dict[str, str]) -> Any:
    """Recursively replace **{{ key }}** placeholders in all string values within *obj*.

    Traverses dicts, lists, and strings. Non-string/non-collection values are
    returned unchanged. Dict keys are not substituted.

    Args:
        obj: A string, dict, list, or other value to process.
        variables: Pre-stringified mapping of placeholder names to values.

    Returns:
        A new object with all string values having placeholders replaced.
    """
    if isinstance(obj, str):
        return replace_template(obj, variables)
    if isinstance(obj, dict):
        return {k: _substitute_variables(v, variables) for k, v in obj.items()}
    if isinstance(obj, list):
        return [_substitute_variables(item, variables) for item in obj]
    return obj


def _validate_variable_types(variables: dict[str, VariableValue]) -> None:
    """Raise :class:`InvalidParameterError` if any variable value is not a supported scalar type."""
    for key, val in variables.items():
        if not isinstance(val, _SCALAR_VARIABLE_TYPES):
            raise InvalidParameterError(
                f"Variable '{key}' has unsupported type '{type(val).__name__}'. "
                f"Only scalar types are supported: str, int, float, bool, Decimal, "
                f"datetime.date, datetime.datetime, datetime.time."
            )


def resolve_variables(checks: list[dict], variables: dict[str, VariableValue] | None) -> list[dict]:
    """Resolve variable substitution in check definitions.

    Replaces placeholders in all string values of *checks* with the corresponding values
    from *variables*.

    Variable values must be scalar types (e.g. *str*, *int*, *float*, *bool*, *Decimal*,
    *datetime.date*, *datetime.datetime*, *datetime.time*). Non-string scalars are
    converted to strings via *str()* in the substituted string. Collection type
    variables (e.g. *list*, *dict*, *set*, etc.) are rejected with
    *databricks.labs.dqx.errors.InvalidParameterError* because their string representation
    is rarely meaningful in SQL or column expressions.

    Logs a warning for any placeholders that remain unresolved after substitution
    (e.g. misspelled variable names).

    Note:
    Variable values substituted into *sql_expression* checks are not sanitized and are
    passed directly to *F.expr()*. Callers must **ensure variable values come from trusted
    sources** to prevent SQL injection.

    Args:
        checks: List of check definition dictionaries (metadata format).
        variables: Mapping of placeholder names to scalar replacement values.
            If *None* or empty the checks are returned unchanged.

    Returns:
        A new list of check dicts with placeholders resolved, or the original list
        when no substitution is needed.

    Raises:
        InvalidParameterError: If any variable value is not a supported scalar type.
    """
    if not variables:
        return checks

    _validate_variable_types(variables)
    str_variables = {k: str(v) for k, v in variables.items()}
    return _substitute_variables(checks, str_variables)


def get_file_extension(file_path: str | os.PathLike) -> str:
    """
    Extract file extension from a file path.

    Args:
        file_path: File path as string or path-like object.

    Returns:
        File extension (e.g., ".json", ".yaml", ".yml") or empty string if no extension.
    """
    return Path(file_path).suffix


# ---------------------------------------------------------------------------
# Shared lineage SQL helpers.
#
# Recursive-CTE walkers over the Unity Catalog *system.access.table_lineage* and
# *system.access.column_lineage* views, plus the single-quote / backslash escape rule used
# by every DQX query that inlines a Python string into Spark SQL. Imported by both
# *actions/lineage.py* and *profiler/unity_catalog_metadata.py* so a single implementation
# owns the escape semantics, the in-CTE cycle guard, and the LIMIT pattern.
# ---------------------------------------------------------------------------


SYSTEM_ACCESS_TABLE_LINEAGE = "system.access.table_lineage"
SYSTEM_ACCESS_COLUMN_LINEAGE = "system.access.column_lineage"


class InlineColumnSeeds(BaseModel):
    """Seed set for *walk_column_lineage*'s profiler path.

    Produces an inlined ``IN ('a', 'b', …)`` filter against the column-lineage anchor;
    each entry is escaped via *escape_sql_string_literal* so user-supplied column names cannot
    inject SQL. Immutable: the model is frozen once constructed.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    columns: list[str]


class ViewColumnSeeds(BaseModel):
    """Seed set for *walk_column_lineage*'s actions path.

    Produces an ``IN (SELECT col_name FROM <view_name>)`` filter against the
    column-lineage anchor. *view_name* names a session temp view (owned by the caller)
    with a single ``col_name STRING`` column. Immutable: the model is frozen once
    constructed.
    """

    model_config = ConfigDict(extra="forbid", frozen=True)

    view_name: str


ColumnLineageSeed = InlineColumnSeeds | ViewColumnSeeds
"""Discriminated input type consumed by *walk_column_lineage*."""


def walk_table_lineage(
    spark: SparkSession,
    *,
    table: str,
    direction: Literal["upstream", "downstream"],
    depth: int | None,
    lookback_days: int,
    max_nodes: int,
) -> DataFrame:
    """Walk *table*'s upstream or downstream neighbours over *system.access.table_lineage*.

    Builds a single ``WITH RECURSIVE edges(anchor, neighbour, depth, path)`` query with an
    in-CTE full-path cycle guard (``array_contains(path, …)``), a *lookback_days* window
    applied via ``INTERVAL n DAYS``, and *max_nodes* applied as a ``LIMIT`` inside both
    the anchor and recursive members **and** once more at the tail. Each member is
    ``SELECT DISTINCT`` so duplicate event rows for the same ``(anchor, neighbour, depth,
    path)`` tuple are collapsed **before** the member ``LIMIT`` applies —
    ``system.access.table_lineage`` holds one row per lineage *event*, so without this a
    daily-written edge would consume ~*lookback_days* slots out of *max_nodes*. Returns
    the lazy DataFrame produced by *spark.sql(query)* — materialisation (and the
    try/except that isolates non-fatal lineage read failures) is the caller's job.

    *depth* is an optional guardrail: when *None* the recursive member omits the
    ``e.depth < N`` predicate (unbounded walk, still bounded by *max_nodes* and the cycle
    guard). Requires DBR 17+ for the recursive-CTE SQL feature.

    Args:
        spark: SparkSession used to issue the recursive-CTE query.
        table: Fully qualified Unity Catalog name of the anchor table. Escaped via
            *escape_sql_string_literal* before interpolation — callers do not need to pre-escape.
        direction: ``"upstream"`` or ``"downstream"``; chooses which side of the lineage
            edge seeds the walk.
        depth: Max hops from the anchor (``>= 1``). *None* opts into an unbounded walk.
        lookback_days: *INTERVAL* window over *event_time*. Expected to be a
            Pydantic-validated int (``>= 1``) supplied by the caller's config.
        max_nodes: Row cap applied inside each CTE member and at the tail. Expected to
            be a Pydantic-validated int (``>= 1``) supplied by the caller's config.

    Returns:
        A lazy DataFrame with columns ``anchor``, ``neighbour``, ``depth`` — the raw
        walked edges. Callers project to their own final shape; the shared walker does
        not stamp run metadata.
    """
    key_source = "target_table_full_name" if direction == "upstream" else "source_table_full_name"
    key_other = "source_table_full_name" if direction == "upstream" else "target_table_full_name"
    table_literal = f"'{escape_sql_string_literal(table)}'"
    depth_predicate = f"e.depth < {int(depth)} AND " if depth is not None else ""
    # nosec B608: the anchor table name is escaped and single-quoted before interpolation.
    # *depth* (when set), *lookback_days*,
    # and *max_nodes* are expected to be Pydantic-validated ints (>= 1) interpolated as bare
    # constants.
    # ORDER BY before each LIMIT makes truncation deterministic — without it Spark picks
    # arbitrary rows when the result set exceeds *max_nodes*, and two runs can produce
    # different lineage subsets for the same inputs.
    query = (
        "WITH RECURSIVE edges(anchor, neighbour, depth, path) AS ("
        " ("
        f"  SELECT DISTINCT {table_literal} AS anchor, {key_other} AS neighbour, 1 AS depth, "
        f"         array({table_literal}, {key_other}) AS path "
        f"  FROM {SYSTEM_ACCESS_TABLE_LINEAGE} "
        f"  WHERE {key_source} = {table_literal} "
        f"    AND {key_other} IS NOT NULL "
        f"    AND {key_other} <> {table_literal} "
        f"    AND event_time >= current_timestamp() - INTERVAL {int(lookback_days)} DAYS "
        f"  ORDER BY neighbour "
        f"  LIMIT {int(max_nodes)} "
        " )"
        "  UNION ALL "
        f" ("
        f"  SELECT DISTINCT e.neighbour AS anchor, t.{key_other} AS neighbour, e.depth + 1, "
        f"         array_append(e.path, t.{key_other}) "
        f"  FROM edges e JOIN {SYSTEM_ACCESS_TABLE_LINEAGE} t "
        f"    ON t.{key_source} = e.neighbour "
        f"  WHERE {depth_predicate}t.{key_other} IS NOT NULL "
        f"    AND NOT array_contains(e.path, t.{key_other}) "
        f"    AND t.event_time >= current_timestamp() - INTERVAL {int(lookback_days)} DAYS "
        f"  ORDER BY anchor, neighbour "
        f"  LIMIT {int(max_nodes)} "
        " )"
        ") "
        "SELECT DISTINCT anchor, neighbour, depth "
        "FROM edges "
        "ORDER BY depth, anchor, neighbour "
        f"LIMIT {int(max_nodes)}"
    )
    return spark.sql(query)


def walk_column_lineage(
    spark: SparkSession,
    *,
    table: str,
    direction: Literal["upstream", "downstream"],
    depth: int | None,
    lookback_days: int,
    max_nodes: int,
    column_seed: ColumnLineageSeed,
) -> DataFrame:
    """Walk *table*'s per-column lineage over *system.access.column_lineage*.

    Mirrors *walk_table_lineage* against *system.access.column_lineage*. The path tracks
    table/column pairs, starting with the seed, and the anchor excludes direct self-edges. Each member
    is ``SELECT DISTINCT`` so duplicate event rows for the same
    ``(frontier_table, frontier_column, predecessor, source_column, target_column,
    depth, path)`` tuple are collapsed **before** the member ``LIMIT`` applies —
    ``system.access.column_lineage`` holds one row per lineage *event*, so without this a
    daily-written edge would consume ~*lookback_days* slots out of *max_nodes*.

    *column_seed* chooses the seed-filter dialect:

      - *InlineColumnSeeds*: inlines ``IN (<escaped-literal>, …)`` for each entry in
        *columns* (profiler path).
      - *ViewColumnSeeds*: references ``IN (SELECT col_name FROM <view_name>)`` where
        *view_name* names a session temp view with a single ``col_name STRING`` column
        (actions path). Adds the actions-side ``NOT (frontier_table = <table> AND
        frontier_column IN (...))`` guard against revisiting the originally-seeded
        ``(anchor_table, failed_col)`` pair.

    Args:
        spark: SparkSession used to issue the recursive-CTE query.
        table: Fully qualified Unity Catalog name of the anchor table. Escaped via
            *escape_sql_string_literal* before interpolation.
        direction: ``"upstream"`` or ``"downstream"``.
        depth: Max hops from the anchor (``>= 1``); *None* for an unbounded walk.
        lookback_days: *INTERVAL* window over *event_time*. Pydantic-validated by the
            caller (``>= 1``).
        max_nodes: Row cap inside each CTE member and at the tail. Pydantic-validated
            by the caller (``>= 1``).
        column_seed: Either *InlineColumnSeeds* or *ViewColumnSeeds* — see above.

    Returns:
        A lazy DataFrame with columns ``predecessor``, ``frontier_table``,
        ``frontier_column``, ``source_column``, ``target_column``, ``depth`` — the
        superset of columns the two existing implementations project.
    """
    if direction == "upstream":
        anchor_key, anchor_col_key = "target_table_full_name", "target_column_name"
        frontier_key, frontier_col_key = "source_table_full_name", "source_column_name"
    else:
        anchor_key, anchor_col_key = "source_table_full_name", "source_column_name"
        frontier_key, frontier_col_key = "target_table_full_name", "target_column_name"

    table_literal = f"'{escape_sql_string_literal(table)}'"
    depth_predicate = f"e.depth < {int(depth)} AND " if depth is not None else ""

    if isinstance(column_seed, InlineColumnSeeds):
        seed_in = ", ".join(f"'{escape_sql_string_literal(column)}'" for column in column_seed.columns)
        anchor_col_filter = f"{anchor_col_key} IN ({seed_in})"
        revisit_guard = ""
    else:
        failed_in_subquery = f"SELECT col_name FROM {column_seed.view_name}"
        anchor_col_filter = f"{anchor_col_key} IN ({failed_in_subquery})"
        revisit_guard = (
            f"    AND NOT (t.{frontier_key} = {table_literal} "
            f"             AND t.{frontier_col_key} IN ({failed_in_subquery})) "
        )

    # nosec B608: identifiers + validated ints only; the anchor table name and every
    # *InlineColumnSeeds* entry are escaped with *escape_sql_string_literal*. The *ViewColumnSeeds*
    # view name is a caller-owned internal identifier (UUID-suffixed when minted by
    # DQX actions). *depth* (when set), *lookback_days*, and *max_nodes* are expected
    # to be Pydantic-validated ints (>= 1) interpolated as bare constants.
    # ORDER BY before each LIMIT makes truncation deterministic — without it Spark picks
    # arbitrary rows when the result set exceeds *max_nodes*, and two runs can produce
    # different lineage subsets for the same inputs.
    query = (
        "WITH RECURSIVE edges("
        "frontier_table, frontier_column, predecessor, "
        "source_column, target_column, depth, path) AS ( "
        "("
        f" SELECT DISTINCT {frontier_key} AS frontier_table, "
        f"        {frontier_col_key} AS frontier_column, "
        f"        {table_literal} AS predecessor, "
        f"        source_column_name AS source_column, "
        f"        target_column_name AS target_column, "
        f"        1 AS depth, "
        f"        array(array({anchor_key}, {anchor_col_key}), array({frontier_key}, {frontier_col_key})) AS path "
        f" FROM {SYSTEM_ACCESS_COLUMN_LINEAGE} "
        f" WHERE {anchor_key} = {table_literal} "
        f"   AND {anchor_col_filter} "
        f"   AND {frontier_key} IS NOT NULL "
        f"   AND {frontier_col_key} IS NOT NULL "
        f"   AND ({frontier_key} <> {anchor_key} OR {frontier_col_key} <> {anchor_col_key}) "
        f"   AND event_time >= current_timestamp() - INTERVAL {int(lookback_days)} DAYS "
        f" ORDER BY frontier_table, frontier_column, source_column, target_column "
        f" LIMIT {int(max_nodes)} "
        ") UNION ALL ("
        f" SELECT DISTINCT t.{frontier_key} AS frontier_table, t.{frontier_col_key} AS frontier_column, "
        f"        e.frontier_table AS predecessor, "
        f"        t.source_column_name AS source_column, "
        f"        t.target_column_name AS target_column, "
        f"        e.depth + 1 AS depth, "
        f"        array_append(e.path, array(t.{frontier_key}, t.{frontier_col_key})) AS path "
        f" FROM edges e JOIN {SYSTEM_ACCESS_COLUMN_LINEAGE} t "
        f"   ON t.{anchor_key} = e.frontier_table "
        f"  AND t.{anchor_col_key} = e.frontier_column "
        f" WHERE {depth_predicate}t.{frontier_key} IS NOT NULL "
        f"   AND t.{frontier_col_key} IS NOT NULL "
        f"   AND NOT array_contains(e.path, array(t.{frontier_key}, t.{frontier_col_key})) "
        f"{revisit_guard}"
        f"   AND t.event_time >= current_timestamp() - INTERVAL {int(lookback_days)} DAYS "
        f" ORDER BY predecessor, frontier_table, frontier_column, source_column, target_column "
        f" LIMIT {int(max_nodes)} "
        ") ) "
        "SELECT DISTINCT predecessor, frontier_table, frontier_column, "
        "source_column, target_column, depth "
        "FROM edges "
        "ORDER BY depth, predecessor, frontier_table, frontier_column, source_column, target_column "
        f"LIMIT {int(max_nodes)}"
    )
    return spark.sql(query)


__all__ = [
    "SYSTEM_ACCESS_TABLE_LINEAGE",
    "SYSTEM_ACCESS_COLUMN_LINEAGE",
    "InlineColumnSeeds",
    "ViewColumnSeeds",
    "ColumnLineageSeed",
    "walk_table_lineage",
    "walk_column_lineage",
]
