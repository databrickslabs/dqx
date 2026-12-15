"""Unit tests for the Unity Catalog object-tag reader and the monitored-table tags dependency."""

import asyncio
from unittest.mock import create_autospec

from databricks.sdk import WorkspaceClient
from starlette.requests import Request

from databricks_labs_dqx_app.backend.dependencies import (
    get_monitored_table_uc_tags,
    get_table_uc_tags,
    get_table_uc_tags_for_tag_filter,
)
from databricks_labs_dqx_app.backend.services.discovery import DiscoveryService, read_object_tags
from databricks_labs_dqx_app.backend.services.monitored_table_service import MonitoredTableService, TableUniverseRow
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor
from databricks_labs_dqx_app.backend.tag_ids import CurrentTableTags


def _sql(rows_by_catalog: dict[str, list[list[str | None]]]) -> SqlExecutor:
    """A SqlExecutor whose query answers with the rows of the catalog the statement reads."""
    sql = create_autospec(SqlExecutor, instance=True)

    def query(statement: str) -> list[list[str | None]]:
        for catalog, rows in rows_by_catalog.items():
            if f"`{catalog}`.information_schema" in statement:
                return rows
        raise RuntimeError("permission denied")

    sql.query.side_effect = query
    return sql


def _visible(schema: str, table: str) -> list[str | None]:
    """A row saying the caller can see *schema*.*table* (from information_schema.tables)."""
    return ["visible_table", schema, table, None, None, None]


def test_assigns_each_level_to_the_tables_under_it() -> None:
    sql = _sql(
        {
            "main": [
                _visible("sales", "orders"),
                _visible("sales", "items"),
                _visible("hr", "people"),
                ["catalog", None, None, None, "env", "prod"],
                ["schema", "sales", None, None, "pii", None],
                ["table", "sales", "orders", None, "tier", "gold"],
                ["table", "sales", "other_table", None, "tier", "bronze"],
                ["column", "sales", "orders", "email", "pii", "email"],
                ["column", "sales", "orders", "id", "class.key", None],
                ["column", "hr", "orders", "email", "pii", "email"],
            ]
        }
    )
    tags = read_object_tags(sql, ["main.sales.orders", "main.sales.items", "main.hr.people"])
    assert tags == {
        "main.sales.orders": CurrentTableTags(
            object_tags={"catalog:env": "prod", "schema:pii": "", "table:tier": "gold"},
            column_tags={"email": {"column:pii": "email"}, "id": {"column:class.key": ""}},
        ),
        "main.sales.items": CurrentTableTags(object_tags={"catalog:env": "prod", "schema:pii": ""}),
        "main.hr.people": CurrentTableTags(object_tags={"catalog:env": "prod"}),
    }
    statement = sql.query.call_args[0][0]
    assert "information_schema.column_tags" in statement
    assert "information_schema.tables" in statement


def test_leaves_out_a_table_the_caller_cannot_see_under_a_visible_catalog() -> None:
    sql = _sql(
        {
            "main": [
                _visible("sales", "orders"),
                ["catalog", None, None, None, "env", "prod"],
                ["schema", "sales", None, None, "pii", None],
            ]
        }
    )
    tags = read_object_tags(sql, ["main.sales.orders", "main.sales.secret"])
    assert tags == {"main.sales.orders": CurrentTableTags(object_tags={"catalog:env": "prod", "schema:pii": ""})}


def test_leaves_out_every_table_of_a_catalog_the_caller_cannot_read() -> None:
    sql = _sql({"main": [_visible("sales", "orders")], "empty": []})
    tags = read_object_tags(sql, ["main.sales.orders", "locked.sales.orders", "empty.sales.orders"])
    assert tags == {"main.sales.orders": CurrentTableTags()}


def test_runs_one_query_per_catalog_and_skips_a_failing_catalog() -> None:
    sql = _sql({"main": [_visible("sales", "orders"), ["table", "sales", "orders", None, "tier", "gold"]]})
    tags = read_object_tags(sql, ["main.sales.orders", "locked.sales.orders"])
    assert tags == {"main.sales.orders": CurrentTableTags(object_tags={"table:tier": "gold"})}
    assert sql.query.call_count == 2


def test_skips_invalid_fqns_and_escapes_names() -> None:
    sql = _sql({"main": [_visible("o'brien", "orders")]})
    tags = read_object_tags(sql, ["not-an-fqn", "main.o'brien.orders"])
    assert tags == {"main.o'brien.orders": CurrentTableTags()}
    statement = sql.query.call_args[0][0]
    assert "'o''brien'" in statement


def test_skips_cross_table_sql_check_keys_and_still_reads_the_real_tables() -> None:
    sql = _sql({"main": [_visible("sales", "orders"), ["table", "sales", "orders", None, "tier", "gold"]]})
    tags = read_object_tags(sql, ["__sql_check__/orders_vs_payments", "main.sales.orders"])
    assert tags == {"main.sales.orders": CurrentTableTags(object_tags={"table:tier": "gold"})}


async def test_object_tag_reads_are_cached_per_user_and_table_set() -> None:
    sql = _sql({"main": [_visible("sales", "orders")]})
    ws = create_autospec(WorkspaceClient, instance=True)
    alice = DiscoveryService(ws=ws, user_id="alice", sql=sql)
    fqns = ("main.sales.orders",)
    first = await alice.list_object_tags_async(fqns)
    await asyncio.sleep(0)  # let the background cache write finish
    assert await alice.list_object_tags_async(fqns) == first
    assert sql.query.call_count == 1
    await DiscoveryService(ws=ws, user_id="bob", sql=sql).list_object_tags_async(fqns)
    assert sql.query.call_count == 2


def _universe(*fqns: str) -> list[TableUniverseRow]:
    return [
        TableUniverseRow(
            binding_id=f"b{i}", table_fqn=fqn, owner=None, owner_display_name=None, created_by=None, score=None
        )
        for i, fqn in enumerate(fqns)
    ]


async def test_monitored_table_uc_tags_caches_the_list_of_monitored_tables() -> None:
    monitored = create_autospec(MonitoredTableService, instance=True)
    monitored.list_table_universe.return_value = _universe("main.sales.orders")
    discovery = create_autospec(DiscoveryService, instance=True)
    discovery.list_object_tags_async.return_value = {}
    await get_monitored_table_uc_tags(discovery, monitored)
    await asyncio.sleep(0)  # let the background cache write finish
    await get_monitored_table_uc_tags(discovery, monitored)
    assert monitored.list_table_universe.call_count == 1
    assert discovery.list_object_tags_async.await_count == 2


async def test_table_uc_tags_read_only_the_one_table() -> None:
    discovery = create_autospec(DiscoveryService, instance=True)
    gold = CurrentTableTags(object_tags={"table:tier": "gold"})
    discovery.list_object_tags_async.return_value = {"main.sales.orders": gold}
    assert await get_table_uc_tags("main.sales.orders", discovery) == gold
    discovery.list_object_tags_async.assert_awaited_once_with(("main.sales.orders",))


async def test_table_uc_tags_are_empty_for_a_table_the_caller_cannot_see_or_on_failure() -> None:
    discovery = create_autospec(DiscoveryService, instance=True)
    discovery.list_object_tags_async.return_value = {}
    assert await get_table_uc_tags("main.sales.secret", discovery) == CurrentTableTags()
    discovery.list_object_tags_async.side_effect = RuntimeError("warehouse down")
    assert await get_table_uc_tags("main.sales.orders", discovery) == CurrentTableTags()


def _request(query: bytes) -> Request:
    return Request({"type": "http", "method": "GET", "path": "/", "headers": [], "query_string": query})


async def test_table_uc_tags_for_tag_filter_read_nothing_without_a_tag_filter() -> None:
    discovery = create_autospec(DiscoveryService, instance=True)
    assert await get_table_uc_tags_for_tag_filter("main.sales.orders", _request(b"rule=c1"), discovery) == (
        CurrentTableTags()
    )
    discovery.list_object_tags_async.assert_not_awaited()


async def test_table_uc_tags_for_tag_filter_read_the_table_with_a_tag_filter() -> None:
    discovery = create_autospec(DiscoveryService, instance=True)
    gold = CurrentTableTags(object_tags={"table:tier": "gold"})
    discovery.list_object_tags_async.return_value = {"main.sales.orders": gold}
    request = _request(b"tag=table%3Atier%3Dgold")
    assert await get_table_uc_tags_for_tag_filter("main.sales.orders", request, discovery) == gold


async def test_monitored_table_uc_tags_reads_every_monitored_table_once() -> None:
    monitored = create_autospec(MonitoredTableService, instance=True)
    monitored.list_table_universe.return_value = _universe("main.sales.orders", "main.sales.items", "main.sales.orders")
    discovery = create_autospec(DiscoveryService, instance=True)
    gold = CurrentTableTags(object_tags={"table:tier": "gold"})
    discovery.list_object_tags_async.return_value = {"main.sales.orders": gold}
    tags = await get_monitored_table_uc_tags(discovery, monitored)
    assert tags == {"main.sales.orders": gold}
    discovery.list_object_tags_async.assert_awaited_once_with(("main.sales.items", "main.sales.orders"))


async def test_monitored_table_uc_tags_degrade_to_none_on_failure() -> None:
    monitored = create_autospec(MonitoredTableService, instance=True)
    monitored.list_table_universe.side_effect = RuntimeError("lakebase down")
    discovery = create_autospec(DiscoveryService, instance=True)
    assert await get_monitored_table_uc_tags(discovery, monitored) == {}
