"""Shared pytest fixtures and config for the DQX Studio backend.

These tests are pure unit tests — no live Databricks workspace,
no SQL warehouse. Anything that talks to a remote service is replaced
with a ``unittest.mock.MagicMock`` (or ``create_autospec``) so the
suite runs offline in <1s.
"""

import json
import os
import re

from collections.abc import Iterator, MutableMapping
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock, create_autospec

import pytest


def pytest_addoption(parser: pytest.Parser) -> None:
    """Require deliberate CLI consent before running live Studio fixtures."""
    parser.addoption("--studio-integration", action="store_true", default=False)


def pytest_collection_modifyitems(config: pytest.Config, items: list[pytest.Item]) -> None:
    """Skip live resource tests before fixtures unless the CLI opt-in is set."""
    if config.getoption("studio_integration"):
        return
    integration_dir = Path(__file__).parent / "integration"
    for item in items:
        if item.path.is_relative_to(integration_dir):
            item.add_marker(pytest.mark.skip(reason="Use make app-integration PROFILE=<profile> for live tests."))


# ---------------------------------------------------------------------------
# Module-level env shim: ensure the AppConfig import has predictable values.
# pydantic-settings honours real env vars over defaults, so we want to land
# at a known-good baseline before ``backend.config`` is imported by anything
# under test. Each test that needs different values can monkeypatch.
# ---------------------------------------------------------------------------

os.environ.setdefault("DQX_CATALOG", "dqx_test")
os.environ.setdefault("DQX_SCHEMA", "dqx_app_test")
os.environ.setdefault("DQX_TMP_SCHEMA", "dqx_app_test_tmp")
os.environ.setdefault("DQX_GENIE_SCHEMA", "dqx_app_test_genie")
os.environ.setdefault("DQX_DEMO_SCHEMA", "dqx_app_test_demo")
os.environ.setdefault("DQX_ADMIN_GROUP", "test-admins")
os.environ.setdefault("DQX_JOB_ID", "")
os.environ.setdefault("DATABRICKS_WAREHOUSE_ID", "test-warehouse")


@pytest.fixture
def debug_env() -> MutableMapping[str, str]:
    """Stand in for pytester's *debug_env*: the offline suite reads the process environment as-is."""
    return os.environ


@pytest.fixture(autouse=True)
def _activate_test_runtime_resources() -> Iterator[None]:
    """Supply activated installation resources to unit tests that bypass lifespan."""
    from databricks_labs_dqx_app.backend.config import conf
    from databricks_labs_dqx_app.backend.runtime import rt
    from databricks_labs_dqx_app.backend.setup.resources import ActiveResources, LakebaseConnection, VolumeLocation
    from databricks_labs_dqx_app.backend.setup.audience import resolve_audience

    previous_resources = rt.resources
    audience_groups = conf.user_groups or ["data-team"]
    resources = ActiveResources(
        volume=VolumeLocation(
            conf.catalog,
            conf.schema_name,
            "wheels",
            f"/Volumes/{conf.catalog}/{conf.schema_name}/wheels",
        ),
        lakebase=LakebaseConnection(
            endpoint="projects/test/branches/test/endpoints/primary",
            host=None,
            port=5432,
            database="databricks_postgres",
            username=None,
            password=None,
            schema=conf.lakebase_schema_name,
        ),
        warehouse_id="test-warehouse",
        job_id="1",
        tmp_schema=conf.tmp_schema_name,
        genie_schema=conf.genie_schema_name,
        demo_schema=conf.demo_schema_name,
        audience=resolve_audience(audience_groups, conf.admin_group, allow_broad=False),
    )
    rt.activate(resources)
    try:
        yield
    finally:
        if previous_resources is None:
            rt.deactivate()
        else:
            rt.activate(previous_resources)


# ---------------------------------------------------------------------------
# Async-cache reset — the module-level ``app_cache`` is a process singleton.
# Without resetting between tests, the OBO/SP caches pollute each other.
# ---------------------------------------------------------------------------


@pytest.fixture(autouse=True)
async def _reset_app_cache():
    from databricks_labs_dqx_app.backend.cache import app_cache

    await app_cache.clear()
    yield
    await app_cache.clear()


# ---------------------------------------------------------------------------
# Common mocks
# ---------------------------------------------------------------------------


def wire_crud_builder_methods(mock: MagicMock, *, dialect: str = "delta") -> MagicMock:
    """Wire the CRUD-builder shortcuts on *mock* to delegate to ``execute``/``query``.

    Every service that once emitted raw f-string SQL now goes through
    :meth:`OltpExecutorProtocol.insert` / ``update`` / ``delete`` /
    ``count`` / ``select_rows`` / ``select_dicts``. In a
    :func:`create_autospec` mock those methods are independent
    :class:`MagicMock` attributes by default, so a test that asserts on
    ``sql.execute.call_args_list`` would see an empty list — the calls
    now land on the CRUD-shortcut mocks instead.

    This helper wires each shortcut to build the SQL string via the
    same free-function builders the real executor uses
    (:func:`_build_insert` etc.) and forward to the mocked
    ``execute``/``query``/``query_dicts``. Tests keep asserting on
    ``sql.execute.call_args`` — the migration is transparent to them.

    *dialect* selects the identifier-quoting flavour: ``"delta"``
    (backticks, matches :meth:`SqlExecutor.q`) or ``"postgres"``
    (ANSI double-quotes, matches :meth:`PgExecutor.q`). Delta is the
    default because the vast majority of tests today mock
    :class:`SqlExecutor`.
    """
    from databricks_labs_dqx_app.backend.sql_executor import (
        _build_count,
        _build_delete,
        _build_insert,
        _build_select,
        _build_update,
        _render_value,
    )

    def _quote_ansi(ident: str) -> str:
        return '"' + ident.replace('"', '""') + '"'

    def _quote_delta(ident: str) -> str:
        return "`" + ident.replace("`", "``") + "`"

    quote = _quote_ansi if dialect == "postgres" else _quote_delta
    # Only replace ``q``'s behaviour when the test hasn't already set
    # one — a couple of legacy fixtures (``test_run_sets._mock_sql``)
    # attach their own quote lambdas.
    if not getattr(mock.q, "side_effect", None):
        mock.q.side_effect = quote

    def _insert(table, *, values, timeout_seconds=120):
        mock.execute(
            _build_insert(table, values, mock.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    def _update(table, *, updates, where, timeout_seconds=120):
        mock.execute(
            _build_update(table, updates, where, mock.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    def _delete(table, *, where, timeout_seconds=120):
        mock.execute(
            _build_delete(table, where, mock.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    def _count(table, *, where=None, timeout_seconds=120):
        rows = mock.query(
            _build_count(table, where, mock.q, _render_value),
            timeout_seconds=timeout_seconds,
        )
        if rows and rows[0] and rows[0][0] is not None:
            return int(rows[0][0])
        return 0

    def _select_rows(table, columns, *, where=None, timeout_seconds=120):
        return mock.query(
            _build_select(table, columns, where, mock.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    def _select_dicts(table, columns, *, where=None, timeout_seconds=120):
        return mock.query_dicts(
            _build_select(table, columns, where, mock.q, _render_value),
            timeout_seconds=timeout_seconds,
        )

    mock.insert.side_effect = _insert
    mock.update.side_effect = _update
    mock.delete.side_effect = _delete
    mock.count.side_effect = _count
    mock.select_rows.side_effect = _select_rows
    mock.select_dicts.side_effect = _select_dicts
    return mock


def make_spec_sql_executor_mock() -> MagicMock:
    """Build a spec-bound ``SqlExecutor`` mock with the CRUD shortcuts wired.

    Backs the :func:`sql_executor_mock` fixture; call it directly when a test
    needs more than one independent executor (e.g. two services that each own
    their own tables).
    """
    from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor

    mock = create_autospec(SqlExecutor, instance=True)
    mock.catalog = "dqx_test"
    mock.schema = "dqx_app_test"
    mock.warehouse_id = "test-warehouse"
    mock.dialect = "delta"
    wire_crud_builder_methods(mock)
    return mock


@pytest.fixture
def sql_executor_mock() -> MagicMock:
    """Spec-bound mock of ``SqlExecutor`` so misuse fails loudly."""
    return make_spec_sql_executor_mock()


class InMemoryResolvedRules:
    """Stateful in-memory ``dq_resolved_rules`` behind a spec-bound executor mock.

    Answers the SELECTs ``RulesCatalogService`` issues (by *rule_id* and by
    *table_fqn*, optionally narrowed by status) and applies its optimistic
    ``UPDATE ... SET status`` writes, so status transitions — and the
    duplicate-pending guard that reads sibling rows — run for real without a
    warehouse. Any other statement (history inserts) is accepted and ignored.
    """

    _BY_RULE_ID = re.compile(r"WHERE rule_id = '([^']*)'")
    _BY_TABLE = re.compile(r"WHERE table_fqn = '([^']*)'(?: AND status = '([^']*)')?")
    _STATUS_UPDATE = re.compile(
        r"^UPDATE .+? SET\s+status = '([^']*)'.*WHERE rule_id = '([^']*)' AND version = (\d+)",
        re.DOTALL,
    )

    def __init__(self, mock: MagicMock) -> None:
        self.rows: dict[str, dict[str, Any]] = {}
        mock.query.side_effect = self._query
        mock.execute.side_effect = self._execute

    def add(
        self,
        rule_id: str,
        check: dict[str, Any],
        *,
        table_fqn: str = "cat.schema.tbl",
        status: str = "draft",
        source: str = "registry",
    ) -> None:
        """Seed one materialized row."""
        self.rows[rule_id] = {
            "table_fqn": table_fqn,
            "check": check,
            "version": 1,
            "status": status,
            "source": source,
        }

    def statuses(self) -> list[tuple[str, str]]:
        """Return ``(rule_id, status)`` pairs, shaped like ``list_materialized_rule_statuses``."""
        return [(rule_id, row["status"]) for rule_id, row in self.rows.items()]

    def _as_select_row(self, rule_id: str) -> list[str]:
        row = self.rows[rule_id]
        return [
            row["table_fqn"],
            json.dumps(row["check"]),
            str(row["version"]),
            row["status"],
            "author@x",
            "2026-01-01T00:00:00+00:00",
            "author@x",
            "2026-01-01T00:00:00+00:00",
            row["source"],
            rule_id,
        ]

    def _query(self, sql: str, **_kwargs: Any) -> list[list[str]]:
        by_id = self._BY_RULE_ID.search(sql)
        if by_id:
            return [self._as_select_row(by_id.group(1))] if by_id.group(1) in self.rows else []
        by_table = self._BY_TABLE.search(sql)
        if by_table:
            table_fqn, status = by_table.group(1), by_table.group(2)
            return [
                self._as_select_row(rule_id)
                for rule_id, row in self.rows.items()
                if row["table_fqn"] == table_fqn and (status is None or row["status"] == status)
            ]
        return []

    def _execute(self, sql: str, **_kwargs: Any) -> None:
        update = self._STATUS_UPDATE.search(sql)
        if not update:
            return
        status, rule_id, version = update.group(1), update.group(2), int(update.group(3))
        row = self.rows.get(rule_id)
        if row is not None and row["version"] == version:
            row["status"] = status


@pytest.fixture
def resolved_rules_store(sql_executor_mock: MagicMock) -> InMemoryResolvedRules:
    """In-memory ``dq_resolved_rules`` wired onto :func:`sql_executor_mock`."""
    return InMemoryResolvedRules(sql_executor_mock)


@pytest.fixture
def workspace_client_mock() -> MagicMock:
    """A flexible WorkspaceClient mock — most tests only need a couple of attrs."""
    return MagicMock(name="WorkspaceClient")


@pytest.fixture
def app_config():
    """Return the live AppConfig singleton (driven by the env shim above)."""
    from databricks_labs_dqx_app.backend.config import conf

    return conf


@pytest.fixture
def make_user_factory():
    """Build a SCIM-shaped user object compatible with ``WorkspaceClient.current_user.me()``.

    Usage:
        user = make_user_factory(email="alice@example.com", groups=["data-eng", "admins"])
    """

    def _make(email: str = "user@example.com", groups: list[str] | None = None) -> Any:
        user = MagicMock()
        user.user_name = email
        user.id = "u-" + email.split("@")[0]
        user.groups = [MagicMock(display=g) for g in (groups or [])]
        return user

    return _make


@pytest.fixture
def make_scheduler():
    """Factory that constructs a real :class:`SchedulerService` for tests.

    Why this exists
    ---------------
    Earlier scheduler tests skipped ``__init__`` via
    ``SchedulerService.__new__(SchedulerService)`` and hand-attached
    private attributes (``_sql``, ``_oltp_sql``, ``_settings_table``,
    ``_catalog``, ...). That pattern couples the test suite to internal
    field names: a refactor of ``_oltp_sql`` → ``_oltp_executor`` would
    silently turn every fixture into AttributeError at access time
    rather than a loud TypeError at construction.

    This factory routes through the real public constructor instead.
    The constructor parameter ``oltp_sql=`` IS the seam — renaming it
    fails fast in CI; renaming the resulting ``_oltp_sql`` private
    attribute only matters for the one test that introspects Delta-side
    ``execute`` calls separately (which we document explicitly via the
    ``distinct_sql`` opt-in).

    The constructor and ``SqlExecutor.__init__`` are both pure
    attribute-assignment — no IO, no warehouse calls, no event-loop
    binding — so wrapping them in a unit test is safe.

    Returns
    -------
    A callable that builds a ``(service, mocks)`` pair. ``mocks.oltp``
    is the OLTP executor passed via the public ``oltp_sql=`` parameter;
    ``mocks.sql`` is the analytical Delta executor. With
    ``distinct_sql=True``, ``mocks.sql`` is a fresh ``MagicMock``
    swapped onto the service so tests can distinguish Delta DELETE
    calls from OLTP ones. With ``distinct_sql=False`` (the default,
    matching legacy single-backend deployments), ``mocks.sql`` aliases
    the constructor-built ``SqlExecutor`` — tests in that mode only
    interact with ``mocks.oltp``.

    Usage::

        svc, mocks = make_scheduler(oltp_dialect="postgres")
        mocks.oltp.query.return_value = [("90",)]
        assert svc._resolve_retention_days() == 90
    """
    from types import SimpleNamespace

    def _make(
        *,
        oltp_dialect: str = "delta",
        oltp_query_return: list[tuple[Any, ...]] | None = None,
        catalog: str = "dqx",
        schema: str = "public",
        tmp_schema: str | None = None,
        distinct_sql: bool = False,
        distinct_tmp_sql: bool = False,
        oltp_spec: list[str] | None = None,
        data_product_service: Any | None = None,
        binding_run_service: Any | None = None,
        score_cache_service: Any | None = None,
        monitored_table_service: Any | None = None,
        tag_reconcile_service: Any | None = None,
        reconcile_scores_on_start: bool = False,
        job_id: str = "test-job-0",
        wake_marker: Any | None = None,
        wake_check_seconds: float = 5.0,
        wake_min_tick_gap_seconds: float = 0.0,
    ) -> tuple[Any, SimpleNamespace]:
        from databricks_labs_dqx_app.backend.services.scheduler_service import SchedulerService

        if oltp_spec is not None:
            # spec-bound mock — used by tests that need attribute
            # access on the mock to be restricted (so any code path
            # that touches an unlisted attribute fails loudly). The
            # spec list MUST cover every attribute the constructor +
            # tested method touches: ``fqn``, ``query``, ``execute``
            # at minimum.
            oltp = MagicMock(spec=oltp_spec, name="oltp_sql")
        else:
            oltp = MagicMock(name="oltp_sql")
            oltp.dialect = oltp_dialect

        # Production-realistic FQN shape: the constructor calls
        # ``oltp_sql.fqn("dq_app_settings")`` etc., so a side_effect
        # that returns ``catalog.schema.<name>`` produces a meaningful
        # ``_settings_table`` for tests that later inspect it.
        oltp.fqn.side_effect = lambda t: f"{catalog}.{schema}.{t}"
        oltp.query.return_value = [] if oltp_query_return is None else oltp_query_return

        # ``OltpExecutorProtocol`` methods that services depend on for
        # dialect-agnostic SQL — wire concrete side_effects matching
        # the real implementations so tests that assert on rendered
        # SQL (e.g. retention's INTERVAL literal) see real strings,
        # not MagicMock reprs. Only attached when the spec permits.
        if oltp_spec is None or "interval_days_expr" in oltp_spec:
            if oltp_dialect == "postgres":
                oltp.interval_days_expr.side_effect = lambda d: f"INTERVAL '{int(d)} days'"
            else:
                oltp.interval_days_expr.side_effect = lambda d: f"INTERVAL {int(d)} DAY"
        if oltp_spec is None or "select_json_text" in oltp_spec:
            if oltp_dialect == "postgres":
                oltp.select_json_text.side_effect = lambda c: c
            else:
                oltp.select_json_text.side_effect = lambda c: f"to_json({c})"

        ws = MagicMock(name="WorkspaceClient")
        svc = SchedulerService(
            ws=ws,
            warehouse_id="test-wh",
            catalog=catalog,
            schema=schema,
            tmp_schema=tmp_schema if tmp_schema is not None else f"{schema}_tmp",
            job_id=job_id,
            oltp_sql=oltp,
            data_product_service=data_product_service,
            binding_run_service=binding_run_service,
            score_cache_service=score_cache_service,
            monitored_table_service=monitored_table_service,
            tag_reconcile_service=tag_reconcile_service,
            reconcile_scores_on_start=reconcile_scores_on_start,
            wake_marker=wake_marker,
            wake_check_seconds=wake_check_seconds,
            wake_min_tick_gap_seconds=wake_min_tick_gap_seconds,
        )

        mocks = SimpleNamespace(oltp=oltp, ws=ws)
        # The analytical and tmp executors have no constructor seam
        # today (the constructor builds them from ``ws + warehouse_id +
        # {schema,tmp_schema}``). Tests that need to assert on their
        # calls swap them here explicitly. These two attribute writes
        # are the entire remaining internal-name surface — collapsing
        # them into one helper means a future rename of either field
        # fails in one place rather than scattered across the suite.
        if distinct_sql:
            delta = MagicMock(name="delta_sql")
            svc._sql = delta  # noqa: SLF001 - see helper docstring
            mocks.sql = delta
        else:
            mocks.sql = svc._sql  # noqa: SLF001 - alias for legacy single-backend tests
        if distinct_tmp_sql:
            tmp = MagicMock(name="tmp_sql")
            svc._tmp_sql = tmp  # noqa: SLF001 - see helper docstring
            mocks.tmp = tmp
        else:
            mocks.tmp = svc._tmp_sql  # noqa: SLF001

        return svc, mocks

    return _make
