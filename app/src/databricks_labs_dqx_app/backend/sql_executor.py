"""Centralised SQL Statement Execution API wrapper.

Every service that needs to run SQL against a Databricks SQL Warehouse
should accept a ``SqlExecutor`` instance instead of constructing its own
``execute_statement`` calls.  This eliminates boilerplate duplication and
makes services testable via ``create_autospec(SqlExecutor)``.
"""

import logging
import re
import time
from collections.abc import Callable, Iterator, Sequence
from contextlib import AbstractContextManager, contextmanager
from typing import Any, Protocol, runtime_checkable

from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import Disposition, Format, StatementResponse, StatementState, StatementStatus

from databricks_labs_dqx_app.backend.sql_utils import escape_json_for_sql_string_literal, escape_sql_string

logger = logging.getLogger(__name__)

# INLINE results are chunked; walking more than this many extra chunks is a
# cycle or a runaway statement, not a legitimate download.
_MAX_RESULT_CHUNKS = 10_000


class SqlStatementError(RuntimeError):
    """SQL execution failure carrying a validated SQLSTATE diagnostic."""

    def __init__(self, message: str, sqlstate: str | None) -> None:
        """Preserve the existing error message and a safe structured diagnostic.

        Args:
            message: Existing SQL execution error message.
            sqlstate: SQLSTATE from the SDK statement status.
        """
        super().__init__(message)
        self.sqlstate = sqlstate if isinstance(sqlstate, str) and re.fullmatch(r"[0-9A-Z]{5}", sqlstate) else None


# ---------------------------------------------------------------------------
# OLTP executor protocol — the shared surface SqlExecutor and PgExecutor
# both implement.
# ---------------------------------------------------------------------------


@runtime_checkable
class OltpExecutorProtocol(Protocol):
    """Structural surface shared by Delta (:class:`SqlExecutor`) and Postgres
    (``backend.pg_executor.PgExecutor``) executors used by OLTP services.

    Why this exists
    ---------------
    The previous design used ``Union[SqlExecutor, PgExecutor]`` plus
    runtime ``cast(SqlExecutor, pg)`` calls at every OLTP boundary so
    services with ``sql: SqlExecutor`` signatures kept typechecking
    even though a :class:`PgExecutor` flowed through them at runtime.
    The casts silently muted the type-checker for every Postgres path
    — a method removed from :class:`PgExecutor` (or renamed only on
    one side) wouldn't surface until production.

    A structural Protocol replaces both:

    - Services and the scheduler annotate their executor parameter as
      :class:`OltpExecutorProtocol`. basedpyright then verifies every
      ``self._sql.foo()`` call exists on the Protocol — and therefore
      on both concrete classes — without any cast.
    - :func:`backend.dependencies.get_sp_oltp_executor` returns the
      Protocol so the FastAPI ``Depends`` graph stays type-honest.
    - :class:`backend.services.scheduler_service.SchedulerService`
      stores it as ``self._oltp_sql: OltpExecutorProtocol`` and drops
      the ``cast(SqlExecutor, oltp_sql)`` line that previously hid the
      Postgres path from type-checking.

    What the surface includes
    -------------------------
    The Protocol intentionally captures only what OLTP services use.
    Warehouse-specific affordances (``warehouse_id``, ``connection()``,
    ``close()``) stay on the concrete classes — services that need
    them keep their concrete-class annotations.

    ``@runtime_checkable``
    ----------------------
    Enables ``isinstance(executor, OltpExecutorProtocol)`` for tests
    and adapters. Cheap to add; note that the runtime check verifies
    method *presence* only, not signature compatibility.
    """

    # Routing identifier. ``"delta"`` on :class:`SqlExecutor`,
    # ``"postgres"`` on :class:`PgExecutor`. Services that need
    # dialect-specific SQL branch on this.
    dialect: str

    @property
    def catalog(self) -> str:
        """The catalog/database the executor operates against.

        Delta: Unity Catalog name. Postgres: the logical database
        (``PgExecutor.catalog`` aliases ``database`` so portable code
        works on both backends).
        """
        ...

    @property
    def schema(self) -> str:
        """The schema the executor operates against."""
        ...

    def fqn(self, table: str) -> str:
        """Build a backend-specific fully-qualified path for *table*.

        Three parts on Delta (``catalog.schema.table``), two on
        Postgres (``schema.table``). Always prefer this over
        hand-rolled ``f"{x.catalog}.{x.schema}.{t}"`` so the dialect
        branch stays in one place.
        """
        ...

    def q(self, identifier: str) -> str:
        """Dialect-aware identifier quoter (backticks on Delta, ANSI ``"`` on Postgres).

        Doubles the internal quoting character so reserved words and
        identifiers containing the dialect's quote character (e.g.
        a hyphenated UC catalog like ``team-data``) survive
        interpolation into DDL.
        """
        ...

    def json_literal_expr(self, json_str: str) -> str:
        """Render *json_str* as a backend-native JSON literal expression.

        Delta wraps with :func:`parse_json`; Postgres uses ``::jsonb``.
        Always returns a safe-to-inline expression (escaping baked in).
        """
        ...

    def ts_text(self, col: str) -> str:
        """Project a timestamp column as an ISO-string-safe expression.

        Delta wraps in ``CAST(... AS STRING)``; Postgres returns the
        column verbatim because :func:`backend.pg_executor._to_text`
        ISO-formats it during row coercion.
        """
        ...

    def transaction(self) -> AbstractContextManager[None]:
        """Group ordinary executor calls into one unit of work.

        Postgres commits or rolls back at the outermost boundary. Delta's
        Statement Execution API has no multi-statement transaction, so its
        implementation is a compatibility no-op; callers must not claim
        atomicity on that fallback backend.
        """
        ...

    def execute(self, sql: str, *, timeout_seconds: int = 120) -> None:
        """Run a non-returning statement and commit it."""

    def execute_no_schema(self, sql: str) -> None:
        """Run DDL with catalog-only context (no default schema).

        Used for bootstrap DDL that must run before the target schema
        exists. On Postgres this delegates to :meth:`execute`.
        """

    def query(self, sql: str, *, timeout_seconds: int = 120) -> list[list[str]]:
        """Run a query and return rows as lists of stringified cells.

        Cells are strings (or ``None`` for NULL) to mirror the
        Statement Execution API's ``JSON_ARRAY`` serialisation, so
        services that ``json.loads`` JSON columns work on both
        backends without dialect branches.
        """
        ...

    def query_dicts(self, sql: str, *, timeout_seconds: int = 120) -> list[dict[str, str | None]]:
        """Like :meth:`query` but rows are column-name-keyed dicts."""
        ...

    def insert(
        self,
        table: str,
        *,
        values: dict[str, Any],
        timeout_seconds: int = 120,
    ) -> None:
        """Insert a single row: ``INSERT INTO <table> (<cols>) VALUES (<vals>)``.

        The CRUD-builder counterpart to :meth:`upsert` for callers that
        want plain INSERT semantics (no ON CONFLICT / MERGE clause).
        See :meth:`update` for the value-encoding rules.

        Raises :class:`ValueError` if *values* is empty — a
        column-less INSERT is a caller bug, not a legitimate use case.
        """

    def update(
        self,
        table: str,
        *,
        updates: dict[str, Any],
        where: dict[str, Any],
        timeout_seconds: int = 120,
    ) -> None:
        """Update rows: ``UPDATE <table> SET <updates> WHERE <where>``.

        Reviewer-requested CRUD helper that removes the f-string
        ``UPDATE {tbl} SET {col} = {val} WHERE {key} = '{id}'`` shape
        from every service. Value encoding is the same as
        :meth:`upsert` — see :class:`RawSql` for verbatim SQL
        expressions (``RawSql("now()")``, etc.) and :class:`WhereIn`
        for ``col IN (...)`` predicates.

        Safety
        ------
        Both *updates* and *where* MUST be non-empty; a full-table
        UPDATE without a predicate is refused with :class:`ValueError`.
        Callers that genuinely want to touch every row must fall back
        to :meth:`execute` explicitly.
        """

    def delete(
        self,
        table: str,
        *,
        where: dict[str, Any],
        timeout_seconds: int = 120,
    ) -> None:
        """Delete rows: ``DELETE FROM <table> WHERE <where>``.

        Same safety contract as :meth:`update` — *where* MUST be
        non-empty. Values in *where* obey the standard encoding
        (see :meth:`update`); ``None`` in a WHERE clause becomes
        ``IS NULL`` rather than ``= NULL`` (which never matches
        in SQL).
        """

    def count(
        self,
        table: str,
        *,
        where: dict[str, Any] | None = None,
        timeout_seconds: int = 120,
    ) -> int:
        """Row count: ``SELECT COUNT(*) FROM <table> [WHERE <where>]``.

        Returns 0 when the query yields no rows (which shouldn't
        happen for a COUNT — it's defensive).
        """
        ...

    def select_rows(
        self,
        table: str,
        columns: Sequence[str],
        *,
        where: dict[str, Any] | None = None,
        timeout_seconds: int = 120,
    ) -> list[list[str]]:
        """``SELECT <columns> FROM <table> [WHERE <where>]`` → list-of-list rows.

        Simple projection helper for the "give me these columns from
        this one table, optionally filtered" pattern. Complex reads
        (JOINs, GROUP BY, ORDER BY, subqueries, aggregation) still
        go through :meth:`query`.

        See :meth:`update` for value encoding rules; ``None`` in
        *where* renders as ``IS NULL``.
        """
        ...

    def select_dicts(
        self,
        table: str,
        columns: Sequence[str],
        *,
        where: dict[str, Any] | None = None,
        timeout_seconds: int = 120,
    ) -> list[dict[str, str | None]]:
        """``SELECT <columns> FROM <table> [WHERE <where>]`` → column-keyed dicts.

        Same shape and constraints as :meth:`select_rows` but returns
        column-name-keyed dicts (mirrors :meth:`query_dicts`).
        """
        ...

    def upsert(
        self,
        table: str,
        key_cols: dict[str, Any],
        value_cols: dict[str, Any],
        *,
        timeout_seconds: int = 120,
    ) -> None:
        """Idempotently insert-or-update a single row keyed by *key_cols*.

        Delta uses ``MERGE INTO``; Postgres uses
        ``INSERT ... ON CONFLICT ... DO UPDATE``. The signature is
        identical so services don't need a dialect branch.
        """

    def upsert_with_audit(
        self,
        table: str,
        key_cols: dict[str, Any],
        value_cols: dict[str, Any],
        *,
        preserve_created: bool = True,
        increment_on_update: str | None = None,
        timeout_seconds: int = 120,
    ) -> None:
        """Audit-aware variant of :meth:`upsert` for tables with audit columns.

        Exists so service code stops branching on ``self._sql.dialect``
        to write ``MERGE INTO ...`` (Delta) or ``INSERT ... ON CONFLICT
        ... DO UPDATE`` (Postgres) by hand. The two patterns are
        equivalent — both upsert with audit semantics — so the dialect
        choice lives on the executor, not on every caller.

        Behaves like :meth:`upsert` (single-row INSERT-or-UPDATE keyed
        by *key_cols*) with two added knobs:

        - ``preserve_created`` (default True): any column in
          *value_cols* whose name starts with ``created_`` is set on
          INSERT but NOT touched on UPDATE. Mirrors the universal
          audit convention: ``created_by`` and ``created_at`` are
          immutable; ``updated_by`` / ``updated_at`` move on every
          write.
        - ``increment_on_update``: a column name. The column's
          *initial value* on INSERT comes from *value_cols* (use
          ``{"version": 1}`` for the conventional starting point);
          on UPDATE the executor rewrites that column to ``existing
          + 1`` using the dialect-appropriate self-reference syntax
          (``target.col + 1`` on Delta MERGE, bare ``col + 1`` on
          Postgres ON CONFLICT). Use for monotonic version counters
          on history-tracked rows.
        """

    def select_json_text(self, col: str) -> str:
        """Project a JSON-typed column as JSON-text on this backend.

        Delta's VARIANT column comes back as a non-string object via
        the JSON_ARRAY response format, so callers that want to
        ``json.loads`` need a ``to_json(col)`` wrapper. Postgres'
        JSONB cells are coerced to JSON strings by
        :func:`backend.pg_executor._to_text` during row conversion,
        so the same projection just selects the column verbatim.

        Always prefer this over hand-writing ``to_json(col)`` —
        scattering the wrapper across service code reintroduces
        the dialect branch the executor is supposed to absorb.
        """
        ...

    def interval_days_expr(self, days: int) -> str:
        """Render an INTERVAL literal equivalent to *days* days.

        Composes into DATE/TIMESTAMP arithmetic — e.g.
        ``CURRENT_TIMESTAMP - executor.interval_days_expr(90)`` is
        "ninety days ago" on both backends.

        Delta speaks ``INTERVAL 90 DAY`` (no quotes, uppercase
        singular); Postgres speaks ``INTERVAL '90 days'`` (single-
        quoted literal, lowercase plural). The two are mutually
        unparseable — Postgres throws ``syntax error at or near
        "DAY"`` on the Delta form, and Delta throws on the quoted
        form — so callers must never hand-build either.
        """
        ...


_TERMINAL_STATES = {StatementState.SUCCEEDED, StatementState.FAILED, StatementState.CANCELED, StatementState.CLOSED}


# Sentinel value for raw SQL expressions in upsert() — anything wrapped with
# ``RawSql("current_timestamp()")`` is interpolated verbatim instead of being
# escaped as a string literal.
class RawSql:
    """Marker that wraps a raw SQL expression so :meth:`SqlExecutor.upsert` does not escape it."""

    __slots__ = ("expr",)

    def __init__(self, expr: str) -> None:
        self.expr = expr


class WhereIn:
    """Marker for ``WHERE <col> IN (<v1>, <v2>, ...)`` predicates.

    Used as a value inside the ``where=`` dict on :meth:`update`,
    :meth:`delete`, and :meth:`count`. Wrapping is required because
    a plain ``list`` value would be indistinguishable from a scalar
    to :func:`_build_where` — Python's iteration surface is too broad
    to safely infer intent.

    Empty ``values`` render as ``FALSE`` (matches no rows). Delta and
    Postgres both reject the bare ``IN ()`` form so a sentinel is
    required either way; ``FALSE`` keeps the SQL syntactically valid
    without introducing any hidden "match everything" surprise.
    """

    __slots__ = ("values",)

    def __init__(self, values: Sequence[Any]) -> None:
        # Materialise once so we can render deterministically even if
        # the caller passes a generator or a set (unordered).
        self.values = list(values)


def _render_value(value: Any) -> str:
    """Convert a Python value to a SQL literal or raw expression.

    Strings are wrapped in single quotes and ANSI-escaped (`'` → `''`).
    ``None`` becomes ``NULL``. Booleans are rendered as ``TRUE``/``FALSE``.
    Numerics pass through. :class:`RawSql` is returned verbatim — this is
    how callers inject ``current_timestamp()``, ``parse_json('...')``, etc.
    """
    if isinstance(value, RawSql):
        return value.expr
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "TRUE" if value else "FALSE"
    if isinstance(value, (int, float)):
        return repr(value)
    return f"'{escape_sql_string(str(value))}'"


# ---------------------------------------------------------------------------
# CRUD-builder helpers
# ---------------------------------------------------------------------------
#
# Reviewer-requested query-builder that removes the f-string
# ``UPDATE {tbl} SET {col} = {val} WHERE {key} = '{escaped}'`` pattern
# from every service.
#
# Design contract
# ---------------
# 1. **Identifier quoting is centralised** — every column name is routed
#    through the ``quote`` callback (``executor.q``) so reserved words
#    like ``check`` / ``order`` and hyphenated identifiers survive.
# 2. **Value rendering is dialect-injected** — the ``render`` callback
#    is :func:`_render_value` on Delta and :func:`_pg_render_value` on
#    Postgres (which translates ``RawSql("current_timestamp()")`` to
#    Postgres' ``CURRENT_TIMESTAMP``).  Both encode strings/booleans/
#    None the same way.
# 3. **NULL in WHERE becomes ``IS NULL``** — SQL's three-valued logic
#    makes ``= NULL`` never match. This is the one place where WHERE
#    rendering differs from SET rendering.
# 4. **Empty updates / where are refused** — a full-table UPDATE
#    without WHERE, or a column-less INSERT, is almost always a caller
#    bug. Callers that genuinely need those shapes must fall back to
#    :meth:`execute` explicitly, which is auditable at review time.
#
# Why free functions rather than mixin methods
# --------------------------------------------
# :class:`SqlExecutor` and :class:`PgExecutor` share NO base class
# today, and adding one just for this would drag every attribute of
# both classes into a common ancestor (auth surface, pool surface,
# statement-execution surface). Extracting a mixin risks conflating
# unrelated concerns. Free functions injected with the dialect-
# specific callbacks keep the shared logic in one place without
# entangling the class hierarchies.


def _build_where(
    where: dict[str, Any],
    quote: Callable[[str], str],
    render: Callable[[Any], str],
) -> str:
    """Render ``WHERE`` predicates from a ``{col: value}`` dict.

    Values follow the standard encoding (see :func:`_render_value`)
    with two WHERE-specific rules:

    - ``None`` becomes ``IS NULL`` (SQL's three-valued logic makes
      ``= NULL`` never match, which is almost always a caller bug).
    - :class:`WhereIn` wrappers expand to ``col IN (v1, v2, ...)``,
      or ``FALSE`` when the value list is empty.

    Predicates are AND-joined; OR / nested composition is deliberately
    out of scope for the builder. Callers that need OR fall back to
    :meth:`OltpExecutorProtocol.execute`.
    """
    if not where:
        raise ValueError("WHERE clause required — refusing to build a predicate-less statement")
    parts: list[str] = []
    for col, value in where.items():
        qcol = quote(col)
        if isinstance(value, WhereIn):
            if not value.values:
                # ``IN ()`` is a parse error on both dialects; ``FALSE``
                # matches nothing and keeps the statement well-formed.
                parts.append("FALSE")
            else:
                inner = ", ".join(render(v) for v in value.values)
                parts.append(f"{qcol} IN ({inner})")
        elif value is None:
            parts.append(f"{qcol} IS NULL")
        else:
            parts.append(f"{qcol} = {render(value)}")
    return " AND ".join(parts)


def _build_insert(
    table: str,
    values: dict[str, Any],
    quote: Callable[[str], str],
    render: Callable[[Any], str],
) -> str:
    """Render ``INSERT INTO <table> (<cols>) VALUES (<vals>)``."""
    if not values:
        raise ValueError("insert requires at least one column")
    cols = ", ".join(quote(c) for c in values)
    vals = ", ".join(render(v) for v in values.values())
    return f"INSERT INTO {table} ({cols}) VALUES ({vals})"


def _build_update(
    table: str,
    updates: dict[str, Any],
    where: dict[str, Any],
    quote: Callable[[str], str],
    render: Callable[[Any], str],
) -> str:
    """Render ``UPDATE <table> SET <updates> WHERE <where>``.

    Refuses an empty *updates* (nothing to change) or an empty *where*
    (would touch every row).
    """
    if not updates:
        raise ValueError("update requires at least one column in `updates`")
    set_clause = ", ".join(f"{quote(col)} = {render(v)}" for col, v in updates.items())
    where_clause = _build_where(where, quote, render)
    return f"UPDATE {table} SET {set_clause} WHERE {where_clause}"


def _build_delete(
    table: str,
    where: dict[str, Any],
    quote: Callable[[str], str],
    render: Callable[[Any], str],
) -> str:
    """Render ``DELETE FROM <table> WHERE <where>``.

    Refuses an empty *where* — callers that genuinely need a full-
    table wipe must go through :meth:`OltpExecutorProtocol.execute`.
    """
    where_clause = _build_where(where, quote, render)
    return f"DELETE FROM {table} WHERE {where_clause}"


def _build_count(
    table: str,
    where: dict[str, Any] | None,
    quote: Callable[[str], str],
    render: Callable[[Any], str],
) -> str:
    """Render ``SELECT COUNT(*) FROM <table> [WHERE <where>]``."""
    if where:
        return f"SELECT COUNT(*) FROM {table} WHERE {_build_where(where, quote, render)}"
    return f"SELECT COUNT(*) FROM {table}"


def _build_select(
    table: str,
    columns: Sequence[str],
    where: dict[str, Any] | None,
    quote: Callable[[str], str],
    render: Callable[[Any], str],
) -> str:
    """Render ``SELECT <columns> FROM <table> [WHERE <where>]``.

    Each column name is routed through ``quote`` so reserved words
    survive interpolation into the projection list. Refuses an empty
    *columns* list (a projection-less SELECT is a caller bug).
    """
    if not columns:
        raise ValueError("select requires at least one column")
    projection = ", ".join(quote(c) for c in columns)
    if where:
        return f"SELECT {projection} FROM {table} WHERE {_build_where(where, quote, render)}"
    return f"SELECT {projection} FROM {table}"


class SqlExecutor:
    """Thin wrapper around the Databricks Statement Execution API.

    Provides ``execute``, ``query``, ``query_dicts``, and
    ``execute_no_schema`` covering all usage patterns in the DQX Studio
    backend.

    The class also exposes a tiny dialect surface (:attr:`dialect`,
    :meth:`q`, :meth:`json_literal_expr`) so that services which can
    target either Delta or Lakebase Postgres can share the same SQL
    while staying portable.  See :class:`PgExecutor` for the Postgres
    implementation.
    """

    # Cheap identifier for routing decisions in shared service code.
    dialect: str = "delta"

    def __init__(
        self,
        ws: WorkspaceClient,
        warehouse_id: str,
        catalog: str,
        schema: str,
    ) -> None:
        self._ws = ws
        self._warehouse_id = warehouse_id
        self._catalog = catalog
        self._schema = schema

    @property
    def warehouse_id(self) -> str:
        return self._warehouse_id

    @property
    def catalog(self) -> str:
        return self._catalog

    @property
    def schema(self) -> str:
        return self._schema

    # ------------------------------------------------------------------
    # Dialect helpers — kept identical-named on every executor so callers
    # can hand-write portable SQL without an "if dialect" branch.
    # ------------------------------------------------------------------
    def fqn(self, table: str) -> str:
        """Return the fully-qualified path for *table* on this backend.

        Delta uses three-part names (``catalog.schema.table``) because
        Unity Catalog organises tables under a catalog. Postgres has
        only one catalog per connection so :class:`PgExecutor.fqn` drops
        the catalog component and returns ``schema.table``. Services
        that just need an addressable table identifier should call this
        instead of inlining ``f"{sql.catalog}.{sql.schema}.{table}"`` —
        the dialect branch lives here once instead of being repeated at
        every call site.
        """
        return f"{self._catalog}.{self._schema}.{table}"

    def q(self, identifier: str) -> str:
        """Quote an identifier for this dialect.

        Delta uses backticks (``` `check` ```); Postgres uses double
        quotes (``"check"``).  Always quote columns/tables/catalogs/
        schemas that share a name with a reserved word (``check``,
        ``user``, ``order``…) **or** that contain characters outside
        ``[A-Za-z0-9_]`` — Databricks catalog names in particular are
        commonly hyphenated (``prod-east``, ``team-data-platform``)
        and would otherwise emit a parse error when interpolated raw
        into DDL.

        Internal backticks in *identifier* are doubled per Databricks
        SQL convention so a name like ``` weird`name ``` becomes
        ``` `weird``name` ``` rather than producing two adjacent
        terminators. This mirrors :meth:`PgExecutor.q` which doubles
        internal double-quotes for the same reason.
        """
        return "`" + identifier.replace("`", "``") + "`"

    def json_literal_expr(self, json_str: str) -> str:
        """Return the SQL expression that turns *json_str* into a JSON value.

        Delta uses :func:`parse_json`; Postgres uses ``::jsonb``. The
        returned expression is safe to inline into a larger statement
        as it already includes the proper escaping.
        """
        return f"parse_json('{escape_json_for_sql_string_literal(json_str)}')"

    def ts_text(self, col: str) -> str:
        """Project a timestamp column as an ISO-formatted string.

        Delta wraps the column in ``CAST(... AS STRING)`` because the
        Statement Execution API otherwise returns timestamps as their
        Spark string repr (which uses a space separator instead of
        ``T``).  On Postgres the column is selected verbatim and the
        :class:`PgExecutor` row converter ISO-formats it on the way
        out.
        """
        return f"CAST({col} AS STRING)"

    @contextmanager
    def transaction(self) -> Iterator[None]:
        """Provide the shared unit-of-work surface; Delta statements still commit individually."""
        yield

    def execute(self, sql: str, *, timeout_seconds: int = 120) -> None:
        """Execute a SQL statement that does not return rows.

        Polls for completion when the warehouse is cold-starting.
        Raises ``RuntimeError`` on failure.
        """
        resp = self._ws.statement_execution.execute_statement(
            warehouse_id=self._warehouse_id,
            statement=sql,
            catalog=self._catalog,
            schema=self._schema,
            disposition=Disposition.INLINE,
            format=Format.JSON_ARRAY,
            wait_timeout="30s",
        )
        if not resp.status:
            raise RuntimeError(f"SQL statement returned no status\nSQL: {sql}")

        status = resp.status
        state = status.state
        sid = resp.statement_id

        if state not in _TERMINAL_STATES and sid:
            status = self._wait_for_completion(sid, timeout_seconds)
            state = status.state

        if state == StatementState.SUCCEEDED:
            return
        if state == StatementState.FAILED:
            msg = status.error.message if status.error else "Unknown error"
            raise SqlStatementError(f"SQL execution failed: {msg}\nSQL: {sql}", getattr(status, "sql_state", None))
        raise RuntimeError(f"SQL statement ended in unexpected state {state}\nSQL: {sql}")

    def execute_no_schema(self, sql: str) -> None:
        """Execute DDL with catalog-only context (no default schema).

        Used for ``CREATE SCHEMA`` and other bootstrap DDL that must run
        before the target schema exists.
        """
        resp = self._ws.statement_execution.execute_statement(
            warehouse_id=self._warehouse_id,
            statement=sql,
            catalog=self._catalog,
            disposition=Disposition.INLINE,
            format=Format.JSON_ARRAY,
            wait_timeout="30s",
        )
        if not resp.status:
            raise RuntimeError(f"SQL statement returned no status\nSQL: {sql}")

        status = resp.status
        state = status.state
        sid = resp.statement_id

        if state not in _TERMINAL_STATES and sid:
            status = self._wait_for_completion(sid, 120)
            state = status.state

        if state == StatementState.SUCCEEDED:
            return
        if state == StatementState.FAILED:
            msg = status.error.message if status.error else "Unknown error"
            raise SqlStatementError(f"SQL execution failed: {msg}\nSQL: {sql}", getattr(status, "sql_state", None))
        raise RuntimeError(f"SQL statement ended in unexpected state {state}\nSQL: {sql}")

    def _collect_statement_rows(self, resp: Any) -> list[list[str]]:
        """Read every INLINE result chunk, not only the first.

        ``execute_statement`` / ``get_statement`` return the first chunk
        only (INLINE is capped around 25 MiB). Wide JSON from uniqueness
        quarantine commonly fills that first chunk well before SQL LIMIT,
        so callers that only read ``result.data_array`` silently drop the
        rest of the set. Follow ``next_chunk_index`` the same way the
        complete-result path does.
        """
        chunk = resp.result
        statement_id = resp.statement_id
        rows: list[list[str]] = []
        seen: set[int] = set()
        if getattr(getattr(resp, "manifest", None), "truncated", False):
            logger.warning(
                "SQL result marked truncated by the warehouse INLINE cap (statement_id=%s)",
                statement_id,
            )
        while chunk is not None:
            if chunk.data_array:
                rows.extend(chunk.data_array)
            next_index = chunk.next_chunk_index
            if next_index is None or not statement_id:
                break
            if next_index in seen or len(seen) >= _MAX_RESULT_CHUNKS:
                logger.warning(
                    "Stopping SQL result chunk walk at index %s (statement_id=%s, chunks=%s)",
                    next_index,
                    statement_id,
                    len(seen),
                )
                break
            seen.add(next_index)
            chunk = self._ws.statement_execution.get_statement_result_chunk_n(statement_id, next_index)
        return rows

    def query(self, sql: str, *, timeout_seconds: int = 120) -> list[list[str]]:
        """Execute a SQL query and return rows as lists of strings.

        Polls for completion when the warehouse is cold-starting.
        """
        resp = self._ws.statement_execution.execute_statement(
            warehouse_id=self._warehouse_id,
            statement=sql,
            catalog=self._catalog,
            schema=self._schema,
            disposition=Disposition.INLINE,
            format=Format.JSON_ARRAY,
            wait_timeout="30s",
        )
        if not resp.status:
            raise RuntimeError(f"SQL query returned no status\nSQL: {sql}")

        status = resp.status
        state = status.state
        sid = resp.statement_id

        if state not in _TERMINAL_STATES and sid:
            status = self._wait_for_completion(sid, timeout_seconds)
            state = status.state
            if state == StatementState.SUCCEEDED and sid:
                resp = self._ws.statement_execution.get_statement(sid)

        if state == StatementState.FAILED:
            msg = status.error.message if status.error else "Unknown error"
            raise SqlStatementError(f"SQL query failed: {msg}\nSQL: {sql}", getattr(status, "sql_state", None))
        if state != StatementState.SUCCEEDED:
            raise RuntimeError(f"SQL query ended in unexpected state {state}\nSQL: {sql}")

        return self._collect_statement_rows(resp)

    def query_dicts(
        self,
        sql: str,
        *,
        timeout_seconds: int = 120,
        require_complete: bool = False,
        follow_chunks: bool = False,
    ) -> list[dict[str, str | None]]:
        """Execute a SQL query and return rows as column-name-keyed dicts.

        Column names are extracted from the response manifest.

        Args:
            sql: SQL query to execute.
            timeout_seconds: Maximum time to wait for statement completion.
            require_complete: Validate the result schema and read every data
                chunk, rejecting incomplete or ambiguous results. When false
                (the default), every INLINE chunk is still collected; a
                warehouse-truncated result is logged rather than rejected.
            follow_chunks: Reject a truncated or short result.

        Raises:
            RuntimeError: The query fails or complete results cannot be verified.
                Complete-result failures use sanitized guidance without SQL or
                upstream error details.
        """
        if not require_complete:
            return self._query_dicts(sql, timeout_seconds=timeout_seconds, follow_chunks=follow_chunks)
        try:
            return self._query_dicts(sql, timeout_seconds=timeout_seconds, require_complete=True)
        except Exception:
            # SDK, polling, and response-validation failures must not expose
            # query text or upstream diagnostics during metadata inspection.
            raise RuntimeError(
                "Could not verify complete SQL results. Confirm the SQL warehouse is available, "
                "CAN_USE is granted, and the caller can inspect the requested metadata, then retry."
            ) from None

    def _query_dicts(
        self,
        sql: str,
        *,
        timeout_seconds: int = 120,
        require_complete: bool = False,
        follow_chunks: bool = False,
    ) -> list[dict[str, str | None]]:
        """Execute a query with optional complete-result validation."""
        resp = self._ws.statement_execution.execute_statement(
            warehouse_id=self._warehouse_id,
            statement=sql,
            catalog=self._catalog,
            schema=self._schema,
            disposition=Disposition.INLINE,
            format=Format.JSON_ARRAY,
            wait_timeout="30s",
        )
        if not resp.status:
            raise RuntimeError(f"SQL query returned no status\nSQL: {sql}")

        status = resp.status
        state = status.state
        sid = resp.statement_id

        if state not in _TERMINAL_STATES and sid:
            status = self._wait_for_completion(sid, timeout_seconds)
            state = status.state
            if state == StatementState.SUCCEEDED and sid:
                resp = self._ws.statement_execution.get_statement(sid)

        if state == StatementState.FAILED:
            msg = status.error.message if status.error else "Unknown error"
            raise SqlStatementError(f"SQL query failed: {msg}\nSQL: {sql}", getattr(status, "sql_state", None))
        if state != StatementState.SUCCEEDED:
            raise RuntimeError(f"SQL query ended in unexpected state {state}\nSQL: {sql}")

        if require_complete:
            if (
                not resp.status
                or resp.status.state != StatementState.SUCCEEDED
                or not resp.manifest
                or not resp.manifest.schema
                or resp.manifest.truncated
                or not resp.result
            ):
                raise RuntimeError("Incomplete SQL query result.")
            columns = [col.name or "" for col in resp.manifest.schema.columns or []]
            if (
                not columns
                or any(not name.strip() for name in columns)
                or len({name.casefold() for name in columns}) != len(columns)
            ):
                raise RuntimeError("Unknown SQL query result schema.")
            manifest = resp.manifest
            chunk_metadata = {info.chunk_index: info for info in manifest.chunks or []}
            if len(chunk_metadata) != len(manifest.chunks or []) or any(
                index is None or index < 0 for index in chunk_metadata
            ):
                raise RuntimeError("Ambiguous SQL query chunk metadata.")
            rows: list[dict[str, str | None]] = []
            chunk = resp.result
            chunk_index = chunk.chunk_index if chunk.chunk_index is not None else 0
            seen = {chunk_index}
            while True:
                if chunk.chunk_index is not None and chunk.chunk_index != chunk_index:
                    raise RuntimeError("Unexpected SQL query result chunk.")
                metadata = chunk_metadata.get(chunk_index)
                declared_counts = [
                    count for count in (chunk.row_count, metadata.row_count if metadata else None) if count is not None
                ]
                payload = chunk.data_array
                if payload is None:
                    if not (
                        0 in declared_counts
                        or manifest.total_row_count == 0
                        or manifest.total_chunk_count == 0
                        or manifest.chunks == []
                    ):
                        raise RuntimeError("Missing SQL query result payload.")
                    payload = []
                if any(count != len(payload) for count in declared_counts):
                    raise RuntimeError("Incomplete SQL query chunk rows.")
                for row in payload:
                    if len(row) != len(columns):
                        raise RuntimeError("Malformed SQL query result row.")
                    rows.append(dict(zip(columns, row)))
                index = chunk.next_chunk_index
                if index is None:
                    if manifest.total_row_count is not None and len(rows) != manifest.total_row_count:
                        raise RuntimeError("Incomplete SQL query result rows.")
                    # An explicitly empty result can have a placeholder ResultData
                    # even when the manifest declares no actual data chunks.
                    observed = (
                        set()
                        if not rows and seen == {0} and (manifest.total_chunk_count == 0 or manifest.chunks == [])
                        else seen
                    )
                    if manifest.total_chunk_count is not None and (
                        len(observed) != manifest.total_chunk_count
                        or any(not 0 <= value < manifest.total_chunk_count for value in observed)
                    ):
                        raise RuntimeError("Incomplete SQL query result chunks.")
                    if manifest.chunks is not None and observed != set(chunk_metadata):
                        raise RuntimeError("Incomplete SQL query manifest chunks.")
                    return rows
                if index < 0 or index in seen or not resp.statement_id:
                    raise RuntimeError("Incomplete SQL query result chunks.")
                seen.add(index)
                chunk = self._ws.statement_execution.get_statement_result_chunk_n(resp.statement_id, index)
                chunk_index = index

        columns = [
            col.name or ""
            for col in ((resp.manifest.schema.columns if resp.manifest and resp.manifest.schema else None) or [])
        ]
        if follow_chunks:
            return self._read_all_chunks(resp, columns)

        collected = self._collect_statement_rows(resp)
        if not collected:
            return []
        return [dict(zip(columns, row)) for row in collected]

    def _read_all_chunks(self, resp: StatementResponse, columns: list[str]) -> list[dict[str, str | None]]:
        """Read all result chunks of a succeeded statement."""
        manifest = resp.manifest
        if manifest and manifest.truncated:
            raise RuntimeError("Incomplete SQL query result.")
        chunk = resp.result
        rows: list[dict[str, str | None]] = [
            dict(zip(columns, row)) for row in (chunk.data_array if chunk else None) or []
        ]
        seen = {chunk.chunk_index if chunk and chunk.chunk_index is not None else 0}
        index = chunk.next_chunk_index if chunk else None
        while index is not None:
            if index in seen or not resp.statement_id:
                raise RuntimeError("Incomplete SQL query result.")
            seen.add(index)
            chunk = self._ws.statement_execution.get_statement_result_chunk_n(resp.statement_id, index)
            rows.extend(dict(zip(columns, row)) for row in chunk.data_array or [])
            index = chunk.next_chunk_index
        if manifest and manifest.total_row_count is not None and manifest.total_row_count != len(rows):
            raise RuntimeError("Incomplete SQL query result.")
        return rows

    # ------------------------------------------------------------------
    # CRUD-builder shortcuts (Protocol contract)
    # ------------------------------------------------------------------

    def insert(
        self,
        table: str,
        *,
        values: dict[str, Any],
        timeout_seconds: int = 120,
    ) -> None:
        """Delta ``INSERT INTO <table> (<cols>) VALUES (<vals>)``.

        See :meth:`OltpExecutorProtocol.insert` for the contract.
        """
        self.execute(
            _build_insert(table, values, self.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    def update(
        self,
        table: str,
        *,
        updates: dict[str, Any],
        where: dict[str, Any],
        timeout_seconds: int = 120,
    ) -> None:
        """Delta ``UPDATE <table> SET <updates> WHERE <where>``.

        See :meth:`OltpExecutorProtocol.update` for the contract.
        """
        self.execute(
            _build_update(table, updates, where, self.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    def delete(
        self,
        table: str,
        *,
        where: dict[str, Any],
        timeout_seconds: int = 120,
    ) -> None:
        """Delta ``DELETE FROM <table> WHERE <where>``.

        See :meth:`OltpExecutorProtocol.delete` for the contract.
        """
        self.execute(
            _build_delete(table, where, self.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    def count(
        self,
        table: str,
        *,
        where: dict[str, Any] | None = None,
        timeout_seconds: int = 120,
    ) -> int:
        """Delta ``SELECT COUNT(*) FROM <table> [WHERE <where>]``.

        See :meth:`OltpExecutorProtocol.count` for the contract.
        """
        rows = self.query(
            _build_count(table, where, self.q, _render_value),
            timeout_seconds=timeout_seconds,
        )
        if rows and rows[0] and rows[0][0] is not None:
            return int(rows[0][0])
        return 0

    def select_rows(
        self,
        table: str,
        columns: Sequence[str],
        *,
        where: dict[str, Any] | None = None,
        timeout_seconds: int = 120,
    ) -> list[list[str]]:
        """Delta simple SELECT — see :meth:`OltpExecutorProtocol.select_rows`."""
        return self.query(
            _build_select(table, columns, where, self.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    def select_dicts(
        self,
        table: str,
        columns: Sequence[str],
        *,
        where: dict[str, Any] | None = None,
        timeout_seconds: int = 120,
    ) -> list[dict[str, str | None]]:
        """Delta simple SELECT — see :meth:`OltpExecutorProtocol.select_dicts`."""
        return self.query_dicts(
            _build_select(table, columns, where, self.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    def upsert(
        self,
        table: str,
        key_cols: dict[str, Any],
        value_cols: dict[str, Any],
        *,
        timeout_seconds: int = 120,
    ) -> None:
        """Idempotently insert-or-update one row identified by *key_cols*.

        Centralises the ``MERGE INTO ... USING (SELECT)`` pattern that
        otherwise gets duplicated across every service.  *key_cols* are
        the natural-key columns used in the ON clause; *value_cols* are
        the non-key columns set on update / inserted on miss.

        Each value can be one of:
        - ``str`` / ``int`` / ``float`` / ``bool`` / ``None`` — bound as
          a SQL literal (strings are ANSI-escaped).
        - :class:`RawSql` — interpolated verbatim, e.g.
          ``RawSql("current_timestamp()")``.

        The full row written on insert is the union of *key_cols* and
        *value_cols*.  Updates only touch *value_cols* (the keys are
        immutable by definition of the merge predicate).
        """
        if not key_cols:
            raise ValueError("upsert requires at least one key column")

        # Every column-name position is routed through :meth:`q` so a
        # future audit column whose name is a Delta reserved word
        # (``check``, ``order``, ``group``, …) survives interpolation
        # into the MERGE. Mirrors the same quoting strategy that
        # :meth:`PgExecutor.upsert` already applies on the Postgres
        # side so the two backends stay symmetric — without this the
        # Postgres path accepts a reserved-word column and Delta
        # raises a parse error.
        on_clause = " AND ".join(f"target.{self.q(k)} = source.{self.q(k)}" for k in key_cols)
        source_select = ", ".join(f"{_render_value(v)} AS {self.q(k)}" for k, v in key_cols.items())
        update_set = ", ".join(f"{self.q(k)} = {_render_value(v)}" for k, v in value_cols.items())
        all_cols = list(key_cols.keys()) + list(value_cols.keys())
        all_vals = [_render_value(v) for v in list(key_cols.values()) + list(value_cols.values())]
        insert_cols = ", ".join(self.q(c) for c in all_cols)
        insert_vals = ", ".join(all_vals)

        sql = (
            f"MERGE INTO {table} AS target "
            f"USING (SELECT {source_select}) AS source ON {on_clause} "
            f"WHEN MATCHED THEN UPDATE SET {update_set} "
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
        )
        self.execute(sql, timeout_seconds=timeout_seconds)

    def upsert_with_audit(
        self,
        table: str,
        key_cols: dict[str, Any],
        value_cols: dict[str, Any],
        *,
        preserve_created: bool = True,
        increment_on_update: str | None = None,
        timeout_seconds: int = 120,
    ) -> None:
        """Delta MERGE INTO with audit semantics.

        See :meth:`OltpExecutorProtocol.upsert_with_audit` for the
        contract. ``target`` is the alias used in the MERGE so the
        increment self-reference renders as ``target.<col> + 1``.
        """
        if not key_cols:
            raise ValueError("upsert_with_audit requires at least one key column")
        if increment_on_update is not None and increment_on_update not in value_cols:
            raise ValueError(
                f"increment_on_update={increment_on_update!r} must be present in value_cols "
                "with its initial INSERT value (e.g. {'version': 1})"
            )

        # Every column-name position is routed through :meth:`q` so a
        # future audit column whose name is a Delta reserved word
        # (``check``, ``order``, ``group``, …) survives interpolation
        # into the MERGE. Mirrors the same quoting strategy that
        # :meth:`PgExecutor.upsert_with_audit` already applies on the
        # Postgres side so the two backends stay symmetric — without
        # this the Postgres path accepts a reserved-word audit column
        # and Delta raises a parse error.
        on_clause = " AND ".join(f"target.{self.q(k)} = source.{self.q(k)}" for k in key_cols)
        source_select = ", ".join(f"{_render_value(v)} AS {self.q(k)}" for k, v in key_cols.items())

        # UPDATE SET excludes created_* columns when preserve_created;
        # the increment column (if any) gets the dialect-specific
        # self-reference form instead of the literal value.
        update_pairs: list[str] = []
        for col, val in value_cols.items():
            if preserve_created and col.startswith("created_"):
                continue
            qcol = self.q(col)
            if col == increment_on_update:
                # Delta MERGE — qualify with the ``target`` alias to
                # disambiguate from the source row.
                update_pairs.append(f"{qcol} = target.{qcol} + 1")
            else:
                update_pairs.append(f"{qcol} = {_render_value(val)}")
        update_set = ", ".join(update_pairs)

        all_cols = list(key_cols.keys()) + list(value_cols.keys())
        all_vals = [_render_value(v) for v in list(key_cols.values()) + list(value_cols.values())]
        insert_cols = ", ".join(self.q(c) for c in all_cols)
        insert_vals = ", ".join(all_vals)

        sql = (
            f"MERGE INTO {table} AS target "
            f"USING (SELECT {source_select}) AS source ON {on_clause} "
            f"WHEN MATCHED THEN UPDATE SET {update_set} "
            f"WHEN NOT MATCHED THEN INSERT ({insert_cols}) VALUES ({insert_vals})"
        )
        self.execute(sql, timeout_seconds=timeout_seconds)

    def select_json_text(self, col: str) -> str:
        """Delta needs ``to_json`` to serialise VARIANT through JSON_ARRAY."""
        return f"to_json({col})"

    def interval_days_expr(self, days: int) -> str:
        """Delta interval literal — bare integer, uppercase ``DAY`` (singular)."""
        return f"INTERVAL {int(days)} DAY"

    def _wait_for_completion(self, statement_id: str, timeout_seconds: int) -> StatementStatus:
        """Poll statement status until it reaches a terminal state."""
        start = time.time()
        poll_interval = 2.0
        while time.time() - start < timeout_seconds:
            status = self._ws.statement_execution.get_statement(statement_id)
            state = status.status.state if status.status else None
            if status.status is not None and state in _TERMINAL_STATES:
                return status.status
            time.sleep(poll_interval)
        raise RuntimeError(f"SQL statement {statement_id} timed out after {timeout_seconds}s")
