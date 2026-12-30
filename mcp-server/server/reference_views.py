"""Expose reference tables to the runner through full, OBO-created temporary views.

Checks reach DQX unchanged. The runner opts in to reading each check's *ref_table*
from reference DataFrames keyed by table name, so fingerprints and messages match a
direct DQX run. The submission layer owns creation tracking and cleanup.
"""

import re
from collections.abc import Callable

from server.utils import sanitize_for_log, validate_and_quote_table_name

# A single identifier part: bare (letters/digits/underscores) or backtick-quoted.
_PART = r"(?:[A-Za-z0-9_]+|`(?:[^`]|``)+`)"

# A fully-qualified three-part table reference: catalog.schema.table.
# Only three-part names are considered (the runner SP has no ambient catalog/schema,
# so a bare name or two-part name would be ambiguous or invalid anyway).
_FQN_PATTERN = re.compile(rf"({_PART}\.{_PART}\.{_PART})")

# SQL keywords that introduce a table reference in the FROM position.
_TABLE_INTRO_PATTERN = re.compile(
    r"\b(?:FROM|JOIN|INNER\s+JOIN|LEFT\s+(?:OUTER\s+)?JOIN|RIGHT\s+(?:OUTER\s+)?JOIN|CROSS\s+JOIN|FULL\s+(?:OUTER\s+)?JOIN)\s+",
    re.IGNORECASE,
)

# Strip SQL comments and quoted literals before scanning for table names, so a table
# name inside a string literal or comment is not mistakenly treated as a reference.
_COMMENT_OR_LITERAL = re.compile(
    r"--[^\r\n]*"  # line comment
    r"|/\*.*?\*/"  # block comment (non-nesting)
    r"|'(?:[^'\\]|''|\\.)*'"  # single-quoted string literal
    r'|"(?:[^"\\]|""|\\.)*"'  # double-quoted string literal
    r"|`(?:[^`]|``)*`",  # backtick-quoted identifier
    re.DOTALL,
)


def _strip_sql_literals(sql: str) -> str:
    """Remove comments and quoted literals from *sql*, leaving structure intact."""
    return _COMMENT_OR_LITERAL.sub(" ", sql)


def _fqn_tables_in_sql(sql: str) -> list[str]:
    """Return every three-part FQN that appears after a FROM/JOIN keyword in *sql*.

    Only three-part names are returned; shorter names are ambiguous without an
    active catalog/schema and are skipped (DQX validation handles them later).
    Comments and quoted literals are stripped first so a table name embedded in a
    string value is not mistaken for a reference.

    The returned list preserves first-occurrence order and contains no duplicates.
    """
    stripped = _strip_sql_literals(sql)
    seen: list[str] = []
    seen_lower: set[str] = set()
    for intro in _TABLE_INTRO_PATTERN.finditer(stripped):
        # Look at the text that follows the keyword for a potential FQN.
        rest = stripped[intro.end():]
        m = _FQN_PATTERN.match(rest)
        if m:
            name = m.group(1)
            # Remove any backtick quoting to get the plain identifier for deduplication.
            key = re.sub(r"`((?:[^`]|``)*)`", lambda x: x.group(1).replace("``", "`"), name).lower()
            if key not in seen_lower:
                seen.append(name)
                seen_lower.add(key)
    return seen


# SQL-bearing check arguments, keyed by check function name. Only arguments that
# contain a SQL fragment that may reference external tables need scanning.
_SQL_ARG_BY_FUNCTION: dict[str, str] = {
    "sql_expression": "expression",
    "sql_query": "query",
}


def _sql_bearing_tables(check: object) -> list[str]:
    """Return every three-part FQN referenced inside the check's SQL-bearing argument.

    Covers ``sql_expression`` (``expression`` argument) and ``sql_query`` (``query``
    argument). Both are runner-evaluated SQL, so table references in them bypass the
    normal OBO view channel and must be governed separately.
    """
    inner = check.get("check") if isinstance(check, dict) else None
    function = inner.get("function") if isinstance(inner, dict) else None
    arguments = inner.get("arguments") if isinstance(inner, dict) else None
    if not isinstance(function, str) or not isinstance(arguments, dict):
        return []
    arg_name = _SQL_ARG_BY_FUNCTION.get(function)
    if arg_name is None:
        return []
    sql = arguments.get(arg_name)
    if not isinstance(sql, str) or not sql.strip():
        return []
    return _fqn_tables_in_sql(sql)


def _reference_table(check: object) -> str | None:
    """Return the check's *ref_table*, or None when it names none for DQX to validate."""
    inner = check.get("check") if isinstance(check, dict) else None
    arguments = inner.get("arguments") if isinstance(inner, dict) else None
    ref = arguments.get("ref_table") if isinstance(arguments, dict) else None
    return ref if isinstance(ref, str) and ref.strip() else None


def build_reference_views(
    checks: list[dict[str, object]],
    create_view: Callable[[str], str],
    *,
    monitored_table_fqn: str | None = None,
    monitored_view_fqn: str | None = None,
    restricted_catalog: str | None = None,
    restricted_schema_prefix: str | None = None,
) -> dict[str, str]:
    """Create one full view per reference table the checks name.

    Covers both explicit *ref_table* arguments and tables referenced inside SQL-bearing
    check arguments (``sql_expression``/``sql_query``). Every view is created with the
    caller's OBO token, so Unity Catalog governance is enforced: a table the caller
    cannot SELECT is rejected before the runner job is submitted.

    Args:
        checks: DQX metadata. Never modified.
        create_view: Creates a full OBO view and records it for caller-owned
            cleanup. The caller must also clean up after partial failures.
        monitored_table_fqn: Already exposed monitored table, if available.
        monitored_view_fqn: Full monitored view, reused for self-references.
        restricted_catalog: Catalog in which *restricted_schema_prefix* applies.
            When set, a referenced table in this catalog whose schema starts with
            *restricted_schema_prefix* is rejected (the MCP app owns those schemas
            and no caller-supplied check should reach into them).
        restricted_schema_prefix: Schema-name prefix to block within
            *restricted_catalog*. Only used when *restricted_catalog* is also set.

    Returns:
        Each table-name spelling mapped to its view. Unity Catalog names are
        case-insensitive, so spellings that differ only by case share one view.

    Raises:
        ValueError: A reference name is not a supported fully qualified identifier,
            or it targets a restricted (MCP-owned) schema. The message identifies
            the check by position and never echoes the name.
        RuntimeError: A reference view cannot be created. The message identifies
            the validated reference table and retains the underlying cause.
    """
    ref_views: dict[str, str] = {}
    views_by_table: dict[str, str] = {}
    if monitored_table_fqn and monitored_view_fqn:
        views_by_table[monitored_table_fqn.lower()] = monitored_view_fqn

    def _ensure_view(table: str, index: int, source: str) -> None:
        """Validate *table*, check it is not in a restricted schema, and create a view."""
        try:
            validate_and_quote_table_name(table)
        except ValueError:
            guidance = "Use an unquoted catalog.schema.table name (letters, digits, and underscores)."
            raise ValueError(
                f"Invalid {source} table name in check at index {index}. {guidance}"
            ) from None

        # Block references that point into the MCP app's own schemas. Those schemas are
        # owned and written by the runner SP, not by any caller, so letting a caller read
        # through them could expose other users' outputs or the shared temp-view schema.
        if restricted_catalog and restricted_schema_prefix:
            parts = table.lower().split(".")
            if (
                len(parts) == 3
                and parts[0] == restricted_catalog.lower()
                and parts[1].startswith(restricted_schema_prefix.lower())
            ):
                raise ValueError(
                    f"Check at index {index} references a restricted MCP-owned schema. "
                    "Checks may not reference tables in the MCP app's private or temporary schemas."
                )

        table_key = table.lower()
        if table_key not in views_by_table:
            try:
                views_by_table[table_key] = create_view(table)
            except Exception as exc:
                guidance = "Check table existence, SELECT access, and SQL warehouse availability."
                raise RuntimeError(
                    f"Cannot create a temporary view over {source} table '{sanitize_for_log(table)}'. {guidance}"
                ) from exc
        ref_views[table] = views_by_table[table_key]

    for index, check in enumerate(checks):
        # Explicit ref_table argument.
        ref = _reference_table(check)
        if ref is not None and ref not in ref_views:
            _ensure_view(ref, index, "reference")

        # Tables embedded in SQL-bearing arguments (sql_expression / sql_query).
        for sql_table in _sql_bearing_tables(check):
            if sql_table not in ref_views:
                _ensure_view(sql_table, index, "SQL expression")

    return ref_views
