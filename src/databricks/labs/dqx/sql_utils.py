"""SQL safety helpers: destructive-statement detection, read-only statement checks and identifier quoting.

This module has no dependencies on other DQX modules apart from *errors*, so any module that builds SQL
statements (including *table_manager*, which *utils* depends on) can import it without an import cycle.
"""

import re

from databricks.labs.dqx.errors import InvalidParameterError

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
# parser, so a closing quote is not detected prematurely (e.g. 'can\'t drop' is one literal, not two). Raw
# string literals (r'...') have no escapes, so r'C:\' ends at its second quote, as it does in Spark.
_SQL_COMMENT_OR_LITERAL_PATTERN = re.compile(
    # A line comment ends at \r or \n, and a backslash before a newline continues it, as in Spark's lexer.
    r"(?P<comment>--(?:\\\n|[^\r\n])*|/\*.*?\*/)"  # line or block comment
    # Raw string literals (r'...' / R"..."), in which Spark doesn't treat a backslash as an escape. The prefix must
    # start a token, as in Spark's lexer, where xr'...' is the identifier xr followed by an ordinary literal.
    r"|(?<![A-Za-z0-9_])[rR]'[^']*'"
    r"|(?<![A-Za-z0-9_])[rR]\"[^\"]*\""
    r"|'(?:[^'\\]|''|\\.)*'"  # single-quoted string literal ('' and \\ escapes)
    r"|\"(?:[^\"\\]|\"\"|\\.)*\""  # double-quoted string literal ('' and \\ escapes)
    r"|`(?:[^`]|``)*`",  # backtick-quoted identifier (with `` escapes)
    re.DOTALL,
)
# A single part of a table or view name: a bare name, or a backtick-quoted name in which an embedded backtick is
# escaped by doubling it (``), the form *quote_column_name* and *quote_unity_catalog_name* produce.
# Databricks permits leading digits in bare identifiers (e.g. 1abc is a valid table name; verified against a
# live workspace), so a bare part is [A-Za-z0-9_]+; special characters must be backtick-quoted. *config* builds
# its table-location patterns from this, so both use the same per-part grammar.
TABLE_NAME_PART = r"(?:[A-Za-z0-9_]+|`(?:[^`]|``)+`)"
_TABLE_NAME_PART_PATTERN = re.compile(TABLE_NAME_PART)
# One to three parts: view, schema.table or catalog.schema.table.
_TABLE_NAME_PATTERN = re.compile(rf"{TABLE_NAME_PART}(?:\.{TABLE_NAME_PART}){{0,2}}")


def _strip_literals_keep_comments(match: re.Match[str]) -> str:
    """Replace a quoted literal/identifier with a space, keeping comment text so its keywords are scanned."""
    return match.group() if match.group("comment") is not None else " "


def _strip_literals_and_comments(match: re.Match[str]) -> str:
    """Remove a comment entirely and replace a quoted literal/identifier with a space."""
    return "" if match.group("comment") is not None else " "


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


def is_bare_identifier(name: str) -> bool:
    """Return whether a single name is safe unquoted even with ANSI reserved keywords enabled."""
    return VALID_UNQUOTED_IDENTIFIER_PATTERN.fullmatch(name) is not None and name.lower() not in ANSI_RESERVED_KEYWORDS


def quote_identifier_if_needed(name: str) -> str:
    """Quote a single raw identifier when required, treating dots as literal characters."""
    return name if is_bare_identifier(name) else quote_column_name(name)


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


def quote_table_name(name: str) -> str:
    """
    Validates a table or view name and backtick-quotes each of its parts for use as a SQL identifier.

    Accepts one to three dot-separated parts (*view*, *schema.table* or *catalog.schema.table*). Each part is
    either a bare name of letters, digits and underscores, or a name that is already backtick-quoted (an
    embedded backtick doubled, as *quote_column_name* writes it), the same per-part grammar as
    *is_table_location*. Bare parts
    are quoted with *quote_column_name*; quoted parts are kept as they are. Anything else, such as a name that
    breaks out of the identifier with a semicolon, a quote or an unbalanced backtick, is rejected, so the name
    cannot inject SQL into the statement it is interpolated into.

    Args:
        name: Table or view name, e.g. "catalog.schema.table". Any part may already be backtick-quoted.

    Returns:
        The name with every part wrapped in backticks, joined by dots.

    Raises:
        InvalidParameterError: If *name* is not a valid one- to three-part table or view name.
    """
    if not _TABLE_NAME_PATTERN.fullmatch(name):
        raise InvalidParameterError(f"Invalid table or view name: {name!r}")
    return ".".join(
        part if part.startswith("`") else quote_column_name(part) for part in _TABLE_NAME_PART_PATTERN.findall(name)
    )


# A backtick-quoted identifier part, with an embedded backtick doubled (``).
_QUOTED_PART_PATTERN = re.compile(r"`((?:[^`]|``)*)`")


def unquote_table_name(name: str) -> str:
    """
    Removes the backtick quoting from each quoted part of a table name, for lookups by full name in the Unity
    Catalog API.

    Each backtick-quoted part loses its outer backticks and has its doubled backticks (``) turned back into one,
    so *`tick``name`* becomes *tick`name*. Unquoted parts are kept as they are, so a Unity Catalog name such as
    *my-catalog.sales.orders* is returned unchanged.

    Args:
        name: Table name, e.g. "catalog.`my-schema`.table". Any part may be backtick-quoted.

    Returns:
        The table name with every quoted part unquoted.
    """
    return _QUOTED_PART_PATTERN.sub(lambda match: match.group(1).replace("``", "`"), name)


def quote_unity_catalog_name(name: str) -> str:
    """
    Backtick-quotes each part of a dot-separated table name read from Unity Catalog (for example from the
    lineage system tables).

    Unity Catalog returns names unquoted, and their parts may contain characters such as hyphens that
    *quote_table_name* rejects in user-provided names. Every part is quoted with *quote_column_name*, which
    escapes embedded backticks, so each part stays a single identifier. Use *quote_table_name* for names that
    come from user input or configuration.

    Args:
        name: Unquoted table name as returned by Unity Catalog, e.g. "my-catalog.sales.orders".

    Returns:
        The name with every part wrapped in backticks, joined by dots.
    """
    return ".".join(quote_column_name(part) for part in name.split("."))


def _has_nested_block_comment(query: str) -> bool:
    """Whether *query* has a block comment that opens another block comment inside it.

    Spark nests block comments, while *_SQL_COMMENT_OR_LITERAL_PATTERN* ends a block comment at the first closing
    marker, so the two would disagree about where the comment ends and a statement could hide after it.
    """
    for match in _SQL_COMMENT_OR_LITERAL_PATTERN.finditer(query):
        text = match.group()
        if match.group("comment") is not None and text.startswith("/*") and "/*" in text[2:]:
            return True
    return False


def is_sql_query_safe(query: str) -> bool:
    """
    Returns True if the query contains no destructive SQL statement keyword, otherwise False.

    Quoted string literals and backtick-quoted identifiers are stripped before scanning so that a
    forbidden keyword appearing as data (e.g. *status = 'drop'*) or as a backtick-quoted column name
    is not mistaken for a statement. Comments are checked two ways so both a keyword *inside* a
    comment (e.g. a block comment around *delete*) and a keyword *split* by an empty block comment
    between its letters are caught. A query with a nested block comment is rejected, as Spark nests block
    comments and could read what follows one differently from this scan. *SELECT* is allowed: filters may
    legitimately use subqueries and are authored by trusted operators.

    Args:
        query: The SQL query or filter predicate to validate.

    Returns:
        True if the query is free of destructive statement keywords, False otherwise.
    """
    # Spark nests block comments but the pattern doesn't, so the two could disagree about what is a comment or a
    # literal after a nested one (e.g. a quote Spark reads as comment text), and the scan could miss a statement.
    if "/*" in query and _has_nested_block_comment(query):
        return False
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


# Statement types *is_read_only_sql_statement* accepts. An allowlist rather than a list of forbidden keywords:
# a statement type missing from the list is rejected, not run, and the check reads only the leading keyword,
# so column and function names such as *update* or *replace* don't matter.
_READ_ONLY_STATEMENT_KEYWORDS = frozenset({"select", "show", "describe", "desc"})
# The leading keyword, after any whitespace and opening parentheses (e.g. "(SELECT ...) UNION (SELECT ...)").
_LEADING_KEYWORD_PATTERN = re.compile(r"[\s(]*([A-Za-z_]+)")


def _has_comment(query: str) -> bool:
    """Whether *query* has a line or block comment outside string literals and quoted identifiers."""
    return any(match.group("comment") is not None for match in _SQL_COMMENT_OR_LITERAL_PATTERN.finditer(query))


def is_read_only_sql_statement(query: str) -> bool:
    """
    Returns True if *query* is a single read-only statement (*SELECT*, *SHOW*, *DESCRIBE* or a *WITH* query),
    otherwise False.

    The statement type is taken from the leading keyword, after whitespace and opening parentheses, and anything
    not on the allowlist is rejected, including statements with side effects such as *EXECUTE IMMEDIATE*,
    *VACUUM*, *RESTORE*, *COPY INTO*, *SET* or *CALL*. A semicolon outside literals is rejected, so a second
    statement can't follow the first. A query with a comment, including an optimizer hint, is rejected too:
    Spark's rules for where a comment ends (nested block comments, line comments ended by a carriage return or
    continued by a backslash) are easy to get wrong, and a statement could hide behind one.

    A *WITH* query is accepted only if *is_sql_query_safe* also passes, because a common table expression can
    precede *INSERT*, *MERGE*, *UPDATE* or *DELETE*. That check scans the whole query, so a *WITH* query that uses
    a function or column name that is also a SQL keyword, such as *replace* or *update*, is rejected; write it
    without the common table expression.

    Only the statement type is checked: a function called inside a *SELECT* is not.

    Args:
        query: The SQL statement to validate.

    Returns:
        True if the statement is read-only, False otherwise.
    """
    if _has_comment(query):
        return False
    statement = _SQL_COMMENT_OR_LITERAL_PATTERN.sub(_strip_literals_and_comments, query).strip()
    if ";" in statement.rstrip(";"):
        return False
    leading = _LEADING_KEYWORD_PATTERN.match(statement)
    if leading is None:
        return False
    keyword = leading.group(1).lower()
    if keyword == "with":
        return is_sql_query_safe(query)
    return keyword in _READ_ONLY_STATEMENT_KEYWORDS
