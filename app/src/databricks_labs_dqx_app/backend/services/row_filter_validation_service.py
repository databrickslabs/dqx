"""RowFilterValidationService — check a row filter before it is saved.

A rule's row filter is a SQL WHERE predicate the task runner applies before the
check. A filter that Spark can't analyse fails the whole run, and the author used
to find out only then. This service runs the filter through Spark analysis on the
configured SQL warehouse, as the signed-in user (OBO), in an analysis-only probe
that reads and returns no rows:

- Against a table (an applied rule's filter):
  ``SELECT 1 FROM <table> WHERE (<filter>) LIMIT 0``. Spark resolves every column
  and function against the table's schema.
- Without a table (a registry rule's default filter): against a one-row subquery
  holding a typed NULL column per declared slot,
  ``SELECT 1 FROM (SELECT CAST(NULL AS <type>) AS `<slot>`, ...) AS dqx_slots
  WHERE (<filter>) LIMIT 0``. The types come from the slot families, so they only
  approximate the tables the rule will be applied to; callers treat a failure as
  a warning.

The result never carries warehouse text, which can quote the filter's literals:
only the Spark error class (an identifier) and, for classes with a known fix, the
same hint the task runner adds to a failed run (:mod:`spark_error_hints`).
"""

import asyncio
import logging
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from typing import Literal

from databricks.labs.dqx.errors import UnsafeSqlQueryError
from databricks.labs.dqx.utils import is_sql_query_safe

from databricks_labs_dqx_app.backend.rule_test_sql import sql_type_for_family, substitute_slots
from databricks_labs_dqx_app.backend.spark_error_hints import UNKNOWN_ERROR_CLASS, error_hint
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor, SqlStatementError
from databricks_labs_dqx_app.backend.registry_models import RuleDefinition, split_mapped_columns
from databricks_labs_dqx_app.backend.sql_utils import (
    is_simple_identifier,
    quote_fqn,
    quote_ident,
    validate_fqn,
    validate_identifier,
)

logger = logging.getLogger(__name__)

RowFilterStatus = Literal["valid", "invalid", "unverified"]
RowFilterReason = Literal[
    "unbalanced_parentheses",
    "analysis_error",
    "unresolved_placeholder",
    "table_unavailable",
    "undeclared_column",
    "not_applicable",
]

# The analysis-only probe returns no rows, but a cold warehouse can take a while to start.
_PROBE_TIMEOUT_SECONDS = 60
_PLACEHOLDER = re.compile(r"\{\{\s*([A-Za-z0-9_]+)\s*\}\}")
# Spark's class (and subclasses) for a column it cannot resolve. A rule-level filter may name a column the
# tables it is applied to have, so this class says nothing about the filter when there is no table.
_UNRESOLVED_COLUMN_CLASS = "UNRESOLVED_COLUMN"
# Alias of the typed-NULL subquery a rule-level filter is analysed against.
_SLOTS_ALIAS = "dqx_slots"
# String literals, quoted identifiers and line comments, whose parentheses are not SQL structure. Lexed as
# Spark does: a line comment ends at \r or \n, and a raw literal (r'...' / R"...") has no backslash escape.
# Copied from core's sql_utils, where the pattern is private (the app runs on the published DQX release).
# Block comments are matched by hand in _sql_structure, because Spark nests them.
_SQL_LITERAL_OR_LINE_COMMENT = re.compile(
    r"--(?:\\\n|[^\r\n])*"
    r"|(?<![A-Za-z0-9_])[rR]'[^']*'|(?<![A-Za-z0-9_])[rR]\"[^\"]*\""
    r"|'(?:[^'\\]|''|\\.)*'|\"(?:[^\"\\]|\"\"|\\.)*\"|`(?:[^`]|``)*`",
    re.DOTALL,
)


@dataclass(frozen=True)
class RowFilterCheck:
    """The outcome of checking one row filter.

    Attributes:
        status: *valid* when Spark analysed the filter; *invalid* when it could not;
            *unverified* when the check couldn't run (see *reason*).
        reason: Why the filter is invalid or unverified, or None when it is valid. A valid
            check is *not_applicable* when an applied rule runs with no filter to check.
        error_class: The Spark error class for an invalid filter (*UNKNOWN* when the
            warehouse named none), otherwise None.
        hint: The task runner's fix hint for *error_class*, or None.
    """

    status: RowFilterStatus
    reason: RowFilterReason | None = None
    error_class: str | None = None
    hint: str | None = None


# A filter whose parentheses don't pair up is not one expression; the runner rejects it.
_NOT_ONE_EXPRESSION = RowFilterCheck(status="invalid", reason="unbalanced_parentheses")
_NOT_APPLICABLE = RowFilterCheck(status="valid", reason="not_applicable")


@dataclass(frozen=True)
class FilterSlot:
    """A rule slot a rule-level filter may name as *{{name}}*, with its column family."""

    name: str
    family: str


def _is_filter_safe(row_filter: str) -> bool:
    # The task runner's gate, verbatim: the trailing newline ends a final line comment so
    # it can't swallow the closing parenthesis.
    return is_sql_query_safe(f"SELECT * FROM _t WHERE ({row_filter}\n)")


def _require_safe(*texts: str) -> None:
    if not all(_is_filter_safe(text) for text in texts):
        raise UnsafeSqlQueryError("The row filter contains prohibited SQL and cannot be used.")


def _sql_structure(text: str) -> str:
    """Return *text* with its literals, quoted identifiers and comments blanked out, read as Spark lexes it.

    A block comment nests (``/* /* */ */`` is one comment), and one left open runs to the end.
    """
    out: list[str] = []
    i = 0
    while i < len(text):
        if text.startswith("/*", i):
            depth, i = 1, i + 2
            while i < len(text) and depth:
                if text.startswith("/*", i):
                    depth, i = depth + 1, i + 2
                elif text.startswith("*/", i):
                    depth, i = depth - 1, i + 2
                else:
                    i += 1
            out.append(" ")
            continue
        match = _SQL_LITERAL_OR_LINE_COMMENT.match(text, i)
        if match:
            out.append(" ")
            i = match.end()
            continue
        out.append(text[i])
        i += 1
    return "".join(out)


def has_unbalanced_parentheses(row_filter: str) -> bool:
    """Return whether *row_filter*'s parentheses don't pair up.

    The task runner parses a filter as one expression, so such a filter always fails
    its run. The probe wraps the filter as *WHERE (<filter>)*, so a filter such as
    *1=1) OR (1=1* would close that wrapper early and still analyse. Parentheses
    inside string literals, quoted identifiers and comments are ignored.

    Args:
        row_filter: The filter text.

    Returns:
        True when the parenthesis depth drops below zero anywhere, or doesn't end at zero.
    """
    depth = 0
    for char in _sql_structure(row_filter):
        if char == "(":
            depth += 1
        elif char == ")":
            depth -= 1
            if depth < 0:
                return True
    return depth != 0


def applied_rule_probes(
    definition: RuleDefinition, row_filter: str | None, column_mappings: Sequence[Mapping[str, str]]
) -> tuple[str, list[dict[str, str]]]:
    """Return the filter an applied rule runs with and the distinct mappings to check it with.

    The filter is the table-level override, else the default of *definition*, as the
    materializer renders it. Groups that leave a slot the filter names unmapped are
    left out; groups that map the named slots the same way appear once.

    Args:
        definition: The definition of the rule version the application runs.
        row_filter: The application's table-level filter override, or None to inherit.
        column_mappings: The application's mapping groups, slot name to mapped column.

    Returns:
        The effective filter and the mappings to probe it with; no mappings when the rule
        runs with no filter or no complete mapping, so there is nothing to check.
    """
    effective = (row_filter or "").strip() or (definition.filter or "").strip()
    if not effective or (definition.slots and not column_mappings):
        return effective, []
    slot_names = {slot.name for slot in definition.slots}
    named = sorted({name for name in _PLACEHOLDER.findall(effective) if name in slot_names})
    mappings: list[dict[str, str]] = []
    for group in column_mappings if named else [{}]:
        mapping = {name: group[name] for name in named if group.get(name)}
        if len(mapping) == len(named) and mapping not in mappings:
            mappings.append(mapping)
    return effective, mappings


def _require_column_reference(column: str) -> None:
    """Reject a mapped column that is not a plain (optionally dotted) column reference.

    The materializer substitutes mapped columns into the filter as written, so only a
    plain reference reaches Spark unchanged; anything else could alter the SQL around it.

    Raises:
        ValueError: *column* is empty, has a disallowed character, or isn't a plain reference.
    """
    for part in column.split("."):
        validate_identifier(part)
        if not is_simple_identifier(part):
            raise ValueError("A mapped column must be a plain column reference.")


def _invalid(error_class: str) -> RowFilterCheck:
    return RowFilterCheck(
        status="invalid", reason="analysis_error", error_class=error_class, hint=error_hint(error_class)
    )


def substitute_column_mapping(row_filter: str, column_mapping: dict[str, str]) -> str:
    """Replace each mapped *{{slot}}* placeholder with its column, as the materializer does.

    Args:
        row_filter: The filter text, possibly holding *{{slot}}* placeholders.
        column_mapping: Slot name to the mapped column (a comma-separated list for a
            multi-column slot).

    Returns:
        The filter with every mapped placeholder replaced (a multi-column value as its
        columns joined by ", ", like the materializer); unmapped placeholders are kept.

    Raises:
        ValueError: A mapped column is not a plain column reference.
    """
    result = row_filter
    for slot, value in column_mapping.items():
        columns = split_mapped_columns(value)
        if not columns:
            raise ValueError("A mapped column must not be empty.")
        for column in columns:
            _require_column_reference(column)
        result = result.replace(f"{{{{{slot}}}}}", ", ".join(columns))
    return result


def build_slot_probe(row_filter: str, slots: Sequence[FilterSlot]) -> str:
    """Build the analysis-only probe for a rule-level filter, which has no table.

    Each slot becomes a typed NULL column of a one-row subquery, named after the slot,
    and each *{{slot}}* in the filter becomes a reference to that column.

    Args:
        row_filter: The rule's default filter, with *{{slot}}* placeholders.
        slots: The rule's declared slots.

    Returns:
        The probe SQL. Placeholders that name no slot (e.g. apply-time parameters) are kept.

    Raises:
        ValueError: A slot name can't be used as a column name.
    """
    columns = [
        f"CAST(NULL AS {sql_type_for_family(slot.family)}) AS {quote_ident(validate_identifier(slot.name))}"
        for slot in slots
    ]
    mapped = substitute_slots(row_filter, {slot.name: slot.name for slot in slots})
    projection = ", ".join(columns) if columns else "1"
    return f"SELECT 1 FROM (SELECT {projection}) AS {_SLOTS_ALIAS} WHERE ({mapped}\n) LIMIT 0"


class RowFilterValidationService:
    """Analyse row filters with Spark (OBO, configured warehouse)."""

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
        _require_safe(row_filter, mapped)
        if has_unbalanced_parentheses(mapped):
            return _NOT_ONE_EXPRESSION
        if _PLACEHOLDER.search(mapped):
            return RowFilterCheck(status="unverified", reason="unresolved_placeholder")

        table = quote_fqn(table_fqn)
        error_class = await self._analysis_failure(f"SELECT 1 FROM {table} WHERE ({mapped}\n) LIMIT 0")
        if error_class is None:
            return RowFilterCheck(status="valid")
        # The filter failed; make sure the table itself can be read before blaming the filter.
        if await self._analysis_failure(f"SELECT 1 FROM {table} LIMIT 0") is not None:
            return RowFilterCheck(status="unverified", reason="table_unavailable")
        return _invalid(error_class)

    async def validate_applied_rule(
        self,
        *,
        table_fqn: str,
        definition: RuleDefinition,
        row_filter: str | None,
        column_mappings: Sequence[Mapping[str, str]],
    ) -> RowFilterCheck:
        """Check the filter an applied rule runs with, once per mapping group that changes it.

        The filter is the table-level override, else the default of *definition*, which
        the caller resolves to the rule version the application runs (as the materializer
        does). Groups that leave a slot the filter names unmapped are skipped, as the
        Apply Rules card flags them already; groups that map the named slots the same way
        are checked once.

        Args:
            table_fqn: The three-part name of the table the rule is applied to.
            definition: The definition of the rule version the application runs.
            row_filter: The application's table-level filter override, or None to inherit.
            column_mappings: The application's mapping groups, slot name to mapped column.

        Returns:
            The first invalid check (or *table_unavailable*, which ends the scan), else the
            first unverified one, else valid. Valid with reason *not_applicable* when
            :func:`applied_rule_probes` finds nothing to check.

        Raises:
            ValueError: *table_fqn* or a mapped column is not a valid name.
            UnsafeSqlQueryError: The filter failed the SQL safety check.
        """
        effective, mappings = applied_rule_probes(definition, row_filter, column_mappings)
        first_unverified: RowFilterCheck | None = None
        for mapping in mappings:
            check = await self.validate(table_fqn=table_fqn, row_filter=effective, column_mapping=mapping)
            # An unreadable table fails every group alike, so there is no point probing the rest.
            if check.status == "invalid" or check.reason == "table_unavailable":
                return check
            if check.status == "unverified" and first_unverified is None:
                first_unverified = check
        if first_unverified is not None:
            return first_unverified
        return RowFilterCheck(status="valid") if mappings else _NOT_APPLICABLE

    async def validate_rule_filter(self, *, row_filter: str, slots: Sequence[FilterSlot]) -> RowFilterCheck:
        """Check that Spark can analyse a rule's default filter, which has no table yet.

        The filter is analysed against a typed NULL column per slot (see
        *build_slot_probe*). The slot families only approximate the real column types,
        so an *invalid* result means the filter may not run on the tables the rule is
        applied to, not that it can't.

        Args:
            row_filter: The rule's default filter, with *{{slot}}* placeholders.
            slots: The rule's declared slots.

        Returns:
            The check's outcome; *unverified* when a placeholder names no slot (an apply-time
            parameter has no value or type to stand in for it), or when the filter names a
            column that is not a slot: without a table there is no way to know whether the
            tables the rule is applied to have it.

        Raises:
            ValueError: A slot name can't be used as a column name.
            UnsafeSqlQueryError: The filter failed the SQL safety check.
        """
        mapped = substitute_slots(row_filter, {slot.name: slot.name for slot in slots})
        _require_safe(row_filter, mapped)
        if has_unbalanced_parentheses(mapped):
            return _NOT_ONE_EXPRESSION
        if _PLACEHOLDER.search(mapped):
            return RowFilterCheck(status="unverified", reason="unresolved_placeholder")
        error_class = await self._analysis_failure(build_slot_probe(row_filter, slots))
        if error_class is None:
            return RowFilterCheck(status="valid")
        if error_class.startswith(_UNRESOLVED_COLUMN_CLASS):
            return RowFilterCheck(status="unverified", reason="undeclared_column")
        return _invalid(error_class)

    async def _analysis_failure(self, probe: str) -> str | None:
        """Run an analysis-only *probe*; return None when it succeeds, else the Spark error class.

        Raises:
            UnsafeSqlQueryError: The assembled probe failed the SQL safety check.
        """
        if not is_sql_query_safe(probe):
            raise UnsafeSqlQueryError("The row filter contains prohibited SQL and cannot be used.")
        try:
            await asyncio.to_thread(self._sql.query, probe, timeout_seconds=_PROBE_TIMEOUT_SECONDS)
        except SqlStatementError as exc:
            # Only the error class is logged: the warehouse text can quote the filter's literals.
            logger.info(f"Row filter check failed analysis (Spark error: {exc.error_class})")
            return exc.error_class or UNKNOWN_ERROR_CLASS
        return None
