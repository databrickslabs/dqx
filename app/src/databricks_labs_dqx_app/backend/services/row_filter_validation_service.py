"""RowFilterValidationService — check a row filter against a table before it is saved.

A rule's row filter is a SQL WHERE predicate the task runner applies before the
check. A filter that Spark can't analyse fails the whole run, and the author used
to find out only then. This service runs the filter through Spark analysis on the
configured SQL warehouse, as the signed-in user (OBO), with
``SELECT 1 FROM <table> WHERE (<filter>) LIMIT 0``: Spark resolves every column
and function against the table's schema, and no row is read or returned.

The result never carries warehouse text, which can quote the filter's literals:
only the Spark error class (an identifier) and, for classes with a known fix, the
same hint the task runner adds to a failed run (:mod:`spark_error_hints`).
"""

import asyncio
import logging
import re
from dataclasses import dataclass
from typing import Literal

from databricks.labs.dqx.errors import UnsafeSqlQueryError
from databricks.labs.dqx.utils import is_sql_query_safe

from databricks_labs_dqx_app.backend.spark_error_hints import UNKNOWN_ERROR_CLASS, error_hint
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor, SqlStatementError
from databricks_labs_dqx_app.backend.sql_utils import quote_fqn, validate_fqn

logger = logging.getLogger(__name__)

RowFilterStatus = Literal["valid", "invalid", "unverified"]
RowFilterReason = Literal["analysis_error", "unresolved_placeholder", "table_unavailable"]

# The analysis-only probe returns no rows, but a cold warehouse can take a while to start.
_PROBE_TIMEOUT_SECONDS = 60
_PLACEHOLDER = re.compile(r"\{\{\s*[A-Za-z0-9_]+\s*\}\}")


@dataclass(frozen=True)
class RowFilterCheck:
    """The outcome of checking one row filter against one table.

    Attributes:
        status: *valid* when Spark analysed the filter against the table; *invalid* when it
            could not; *unverified* when the check couldn't run (see *reason*).
        reason: Why the filter is invalid or unverified, or None when it is valid.
        error_class: The Spark error class for an invalid filter (*UNKNOWN* when the
            warehouse named none), otherwise None.
        hint: The task runner's fix hint for *error_class*, or None.
    """

    status: RowFilterStatus
    reason: RowFilterReason | None = None
    error_class: str | None = None
    hint: str | None = None


def _is_filter_safe(row_filter: str) -> bool:
    # The task runner's gate, verbatim: the trailing newline ends a final line comment so
    # it can't swallow the closing parenthesis.
    return is_sql_query_safe(f"SELECT * FROM _t WHERE ({row_filter}\n)")


def substitute_column_mapping(row_filter: str, column_mapping: dict[str, str]) -> str:
    """Replace each mapped *{{slot}}* placeholder with its column, as the materializer does.

    Args:
        row_filter: The filter text, possibly holding *{{slot}}* placeholders.
        column_mapping: Slot name to the mapped column (a comma-separated list for a
            multi-column slot).

    Returns:
        The filter with every mapped placeholder replaced; unmapped placeholders are kept.
    """
    result = row_filter
    for slot, column in column_mapping.items():
        result = result.replace(f"{{{{{slot}}}}}", column)
    return result


class RowFilterValidationService:
    """Analyse row filters against Unity Catalog tables (OBO, configured warehouse)."""

    def __init__(self, sql: SqlExecutor) -> None:
        self._sql = sql

    async def validate(
        self,
        *,
        table_fqn: str,
        row_filter: str,
        column_mapping: dict[str, str] | None = None,
    ) -> RowFilterCheck:
        """Check that Spark can analyse *row_filter* against *table_fqn*.

        Args:
            table_fqn: The three-part name of the table the filter will run on.
            row_filter: The filter as stored: an applied rule's override, or the rule's
                default filter it inherits.
            column_mapping: The mapping group's slot-to-column mapping, used to replace
                *{{slot}}* placeholders the way the materializer does.

        Returns:
            The check's outcome. A filter whose mapped text still holds a placeholder is
            *unverified*; so is one on a table the caller can't read, since the table,
            not the filter, is then what fails.

        Raises:
            ValueError: *table_fqn* is not a three-part table name.
            UnsafeSqlQueryError: The filter failed the SQL safety check.
        """
        validate_fqn(table_fqn)
        if table_fqn.startswith("__sql_check__/"):
            raise ValueError("A row filter can only be checked against a table.")
        mapped = substitute_column_mapping(row_filter, column_mapping or {})
        if not _is_filter_safe(row_filter) or not _is_filter_safe(mapped):
            raise UnsafeSqlQueryError("The row filter contains prohibited SQL and cannot be used.")
        if _PLACEHOLDER.search(mapped):
            return RowFilterCheck(status="unverified", reason="unresolved_placeholder")

        table = quote_fqn(table_fqn)
        probe = f"SELECT 1 FROM {table} WHERE ({mapped}\n) LIMIT 0"
        if not is_sql_query_safe(probe):
            raise UnsafeSqlQueryError("The row filter contains prohibited SQL and cannot be used.")
        try:
            await asyncio.to_thread(self._sql.query, probe, timeout_seconds=_PROBE_TIMEOUT_SECONDS)
        except SqlStatementError as exc:
            error_class = exc.error_class or UNKNOWN_ERROR_CLASS
        else:
            return RowFilterCheck(status="valid")

        # The filter failed; make sure the table itself can be read before blaming the filter.
        if not await self._table_is_readable(table):
            return RowFilterCheck(status="unverified", reason="table_unavailable")
        return RowFilterCheck(
            status="invalid",
            reason="analysis_error",
            error_class=error_class,
            hint=error_hint(error_class),
        )

    async def _table_is_readable(self, quoted_table: str) -> bool:
        try:
            await asyncio.to_thread(
                self._sql.query, f"SELECT 1 FROM {quoted_table} LIMIT 0", timeout_seconds=_PROBE_TIMEOUT_SECONDS
            )
        except SqlStatementError as exc:
            # Only the error class is logged: the warehouse text can quote the filter's literals.
            logger.info(f"Row filter check: the table could not be read (Spark error: {exc.error_class})")
            return False
        return True
