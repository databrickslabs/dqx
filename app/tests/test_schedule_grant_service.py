"""Schedule authorization regressions through public APIs and SDK boundaries."""

import re
from collections.abc import Callable
from unittest.mock import create_autospec, patch

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound, PermissionDenied
from databricks.sdk.service.catalog import (
    CatalogInfo,
    CatalogType,
    CatalogsAPI,
    EffectivePermissionsList,
    EffectivePrivilege,
    EffectivePrivilegeAssignment,
    GrantsAPI,
    Privilege,
    SchemaInfo,
    SchemasAPI,
    TableInfo,
    TablesAPI,
)
from databricks.sdk.service.iam import ComplexValue, CurrentUserAPI, ServicePrincipal, ServicePrincipalsAPI, User
from databricks.sdk.service.jobs import Job, JobSettings, JobsAPI, JobRunAs
from databricks.sdk.service.sql import (
    ColumnInfo,
    ResultData,
    ResultManifest,
    ResultSchema,
    ServiceError,
    StatementExecutionAPI,
    StatementResponse,
    StatementState,
    StatementStatus,
)

from databricks_labs_dqx_app.backend.services.schedule_grant_service import (
    CannotManageError,
    PrivilegeInspectionError,
    ScheduleGrantService,
    StatementFailedError,
    WarehouseUnavailableError,
    inspection_failure_detail,
    inspection_failure_reason,
    manage_block_detail,
    reference_table_fqns,
)
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor

FQN = "cat.sch.tbl"
GRANT_COLUMNS = ("principal", "actionType", "objectType", "objectKey")
GRANT_COLUMN_CASES = [
    GRANT_COLUMNS,
    ("principal", "actiontype", "objecttype", "objectkey"),
    ("PRINCIPAL", "ACTIONTYPE", "OBJECTTYPE", "OBJECTKEY"),
    ("Principal", "ActionType", "ObjectType", "ObjectKey"),
]


def sql_response(
    state: StatementState = StatementState.SUCCEEDED,
    rows: list[list[str]] | None = None,
    columns: tuple[str, ...] = GRANT_COLUMNS,
) -> StatementResponse:
    return StatementResponse(
        statement_id="statement-1",
        status=StatementStatus(
            state=state, error=ServiceError(message="rejected") if state == StatementState.FAILED else None
        ),
        manifest=ResultManifest(schema=ResultSchema(columns=[ColumnInfo(name=n) for n in columns])),
        result=ResultData(data_array=rows or []),
    )


def effective(principal: str, privileges: list[Privilege]) -> EffectivePermissionsList:
    return EffectivePermissionsList(
        privilege_assignments=[
            EffectivePrivilegeAssignment(
                principal=principal, privileges=[EffectivePrivilege(privilege=p) for p in privileges]
            )
        ]
    )


@pytest.fixture
def obo() -> WorkspaceClient:
    ws = create_autospec(WorkspaceClient, instance=True)
    ws.current_user = create_autospec(CurrentUserAPI, instance=True)
    ws.current_user.me.return_value = User(user_name="alice@example.com")
    ws.tables = create_autospec(TablesAPI, instance=True)
    ws.schemas = create_autospec(SchemasAPI, instance=True)
    ws.catalogs = create_autospec(CatalogsAPI, instance=True)
    ws.tables.get.return_value = TableInfo()
    ws.schemas.get.return_value = SchemaInfo()
    ws.catalogs.get.return_value = CatalogInfo()
    ws.grants = create_autospec(GrantsAPI, instance=True)
    ws.grants.get_effective.side_effect = PermissionDenied("OBO scope excludes grants REST")
    ws.statement_execution = create_autospec(StatementExecutionAPI, instance=True)
    ws.statement_execution.execute_statement.return_value = sql_response()
    return ws


@pytest.fixture
def sp() -> WorkspaceClient:
    ws = create_autospec(WorkspaceClient, instance=True)
    ws.jobs = create_autospec(JobsAPI, instance=True)
    ws.jobs.get.return_value = Job(settings=JobSettings(run_as=JobRunAs(service_principal_name="runner-sp")))
    ws.current_user = create_autospec(CurrentUserAPI, instance=True)
    ws.current_user.me.return_value = User(user_name="app-sp")
    ws.service_principals = create_autospec(ServicePrincipalsAPI, instance=True)
    ws.service_principals.list.side_effect = lambda *, filter: iter(
        [ServicePrincipal(application_id=filter.split('"')[1], groups=[])]
    )
    ws.grants = create_autospec(GrantsAPI, instance=True)
    ws.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(
        principal, [Privilege.USE_CATALOG] if kind == "catalog" else [Privilege.USE_SCHEMA]
    )
    ws.tables = create_autospec(TablesAPI, instance=True)
    ws.schemas = create_autospec(SchemasAPI, instance=True)
    ws.catalogs = create_autospec(CatalogsAPI, instance=True)
    ws.tables.get.return_value = TableInfo()
    ws.schemas.get.return_value = SchemaInfo()
    ws.catalogs.get.return_value = CatalogInfo()
    ws.statement_execution = create_autospec(StatementExecutionAPI, instance=True)
    ws.statement_execution.execute_statement.return_value = sql_response(StatementState.FAILED)
    return ws


@pytest.fixture
def service(obo: WorkspaceClient, sp: WorkspaceClient, monkeypatch: pytest.MonkeyPatch) -> ScheduleGrantService:
    monkeypatch.delenv("DATABRICKS_CLIENT_ID", raising=False)
    return ScheduleGrantService(obo, sp, "123", warehouse_id="warehouse-1")


@pytest.mark.parametrize("principal", ["alice@example.com", "DATA-ENG", "group-id"])
def test_manage_via_show_grants(service: ScheduleGrantService, obo: WorkspaceClient, principal: str) -> None:
    obo.current_user.me.return_value = User(
        user_name="alice@example.com", groups=[ComplexValue(display="data-eng", value="group-id")]
    )
    obo.statement_execution.execute_statement.return_value = sql_response(rows=[[principal, "MANAGE", "TABLE", FQN]])
    assert service.user_can_manage(FQN)
    obo.grants.get_effective.assert_not_called()
    assert any(
        c.kwargs["statement"] == "SHOW GRANTS ON TABLE `cat`.`sch`.`tbl`" and c.kwargs["warehouse_id"] == "warehouse-1"
        for c in obo.statement_execution.execute_statement.call_args_list
    )


@pytest.mark.parametrize("action", ["SELECT", "ALL PRIVILEGES", "MANAGE"])
def test_other_principal_or_all_privileges_never_confers_manage(
    service: ScheduleGrantService, obo: WorkspaceClient, action: str
) -> None:
    principal = "bob@example.com" if action == "MANAGE" else "alice@example.com"
    obo.statement_execution.execute_statement.side_effect = _caller_sql({"TABLE": [[principal, action, "TABLE", FQN]]})
    assert not service.user_can_manage(FQN)


@pytest.mark.parametrize("kind", ["tables", "schemas", "catalogs"])
def test_group_owner_can_manage(service: ScheduleGrantService, obo: WorkspaceClient, kind: str) -> None:
    obo.current_user.me.return_value = User(user_name="alice@example.com", groups=[ComplexValue(display="data-eng")])
    api = getattr(obo, kind)
    info = {"tables": TableInfo, "schemas": SchemaInfo, "catalogs": CatalogInfo}[kind]
    api.get.return_value = info(owner="data-eng")
    assert service.user_can_manage(FQN)


@pytest.mark.parametrize("columns", GRANT_COLUMN_CASES)
def test_manage_on_later_sql_chunk(
    service: ScheduleGrantService, obo: WorkspaceClient, columns: tuple[str, ...]
) -> None:
    response = sql_response(rows=[["bob@example.com", "SELECT", "TABLE", FQN]], columns=columns)
    response.result.next_chunk_index = 1
    obo.statement_execution.execute_statement.return_value = response
    obo.statement_execution.get_statement_result_chunk_n.return_value = ResultData(
        data_array=[["alice@example.com", "MANAGE", "TABLE", FQN]]
    )
    assert service.user_can_manage(FQN)
    assert service.manage_holders(FQN) == [{"principal": "alice@example.com", "type": "user"}]


@pytest.mark.parametrize(
    "columns",
    [
        ("unknown", "actionType", "objectType", "objectKey"),
        ("principal", "unknown", "objectType", "objectKey"),
        ("principal", "actionType", "PRINCIPAL", "objectKey"),
        ("principal", "actionType", "ACTIONTYPE", "objectKey"),
    ],
)
def test_unknown_or_ambiguous_grant_columns_fail_closed(
    service: ScheduleGrantService, obo: WorkspaceClient, columns: tuple[str, ...]
) -> None:
    obo.statement_execution.execute_statement.return_value = sql_response(
        rows=[["alice@example.com", "MANAGE", "TABLE", FQN]], columns=columns
    )
    with pytest.raises(WarehouseUnavailableError):
        service.user_can_manage(FQN)


@pytest.mark.parametrize("failure", [PermissionDenied("no metadata"), TimeoutError("unavailable")])
def test_inspection_failure_is_unknown_not_missing(
    service: ScheduleGrantService, obo: WorkspaceClient, failure: Exception
) -> None:
    obo.statement_execution.execute_statement.side_effect = failure
    with pytest.raises(WarehouseUnavailableError):
        service.user_can_manage(FQN)
    result = service.preflight([FQN])
    assert result[0].access_unverified
    assert not result[0].can_manage


def test_unresolved_caller_is_unknown(service: ScheduleGrantService, obo: WorkspaceClient) -> None:
    obo.current_user.me.side_effect = PermissionDenied("no identity")
    with pytest.raises(WarehouseUnavailableError):
        service.user_can_manage(FQN)


@pytest.mark.parametrize("missing_principal", ["app-sp", "runner-sp"])
@pytest.mark.parametrize("kind,privilege", [("catalog", "USE_CATALOG"), ("schema", "USE_SCHEMA")])
def test_missing_source_parent_blocks_even_table_owner(
    service: ScheduleGrantService,
    obo: WorkspaceClient,
    sp: WorkspaceClient,
    missing_principal: str,
    kind: str,
    privilege: str,
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")

    def grants(securable: str, name: str, *, principal: str, page_token: str | None = None) -> EffectivePermissionsList:
        if securable == kind and principal == missing_principal:
            return EffectivePermissionsList(privilege_assignments=[])
        return effective(principal, [Privilege.ALL_PRIVILEGES])

    sp.grants.get_effective.side_effect = grants
    assert not service.can_schedule(FQN)
    preflight = service.preflight([FQN])[0]
    assert not preflight.can_manage
    assert not preflight.access_unverified
    detail = manage_block_detail([(FQN, service.manage_holders(FQN))])
    assert f"GRANT {privilege}" in str(detail)
    assert f"TO `{missing_principal}`" in str(detail)
    with pytest.raises(CannotManageError):
        service.grant_select_precleared(FQN)
    assert not any(
        c.kwargs["statement"].startswith("GRANT") for c in obo.statement_execution.execute_statement.call_args_list
    )


def test_parent_inspection_unknown_blocks_owner(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    sp.grants.get_effective.side_effect = PermissionDenied("not visible")
    obo.statement_execution.execute_statement.return_value = sql_response(StatementState.FAILED)
    result = service.preflight([FQN, "cat.sch.other"])
    assert all(r.access_unverified and not r.can_manage for r in result)
    assert all(r.unverified_reason == "permissions" for r in result)
    assert sp.grants.get_effective.call_count == 1
    sp.catalogs.get.assert_called_once_with("cat")
    obo.catalogs.get.assert_called_once_with("cat")
    with pytest.raises(WarehouseUnavailableError):
        service.grant_select_precleared(FQN)


@pytest.mark.parametrize("columns", GRANT_COLUMN_CASES)
def test_parent_sql_fallback_is_caller_scoped(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, columns: tuple[str, ...]
) -> None:
    sp.grants.get_effective.side_effect = PermissionDenied("not visible")

    def sql(*, statement: str, **kwargs: object) -> StatementResponse:
        if statement.startswith("SHOW GRANTS"):
            principal = "runner-sp" if "`runner-sp`" in statement else "app-sp"
            action = "USE CATALOG" if "ON CATALOG" in statement else "USE SCHEMA"
            return sql_response(rows=[[principal, action, "SCHEMA", "cat.sch"]], columns=columns)
        return sql_response()

    obo.statement_execution.execute_statement.side_effect = sql
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    result = service.preflight([FQN, "cat.sch.other"])
    assert all(r.can_manage and not r.access_unverified for r in result)
    assert sp.grants.get_effective.call_count == 4
    assert (
        sum(
            c.kwargs["statement"].startswith("SHOW GRANTS")
            for c in obo.statement_execution.execute_statement.call_args_list
        )
        == 4
    )
    assert service.grant_select_precleared(FQN) == ["app-sp", "runner-sp"]
    assert sp.grants.get_effective.call_count == 4
    obo.grants.get_effective.assert_not_called()


def test_parent_owner_and_all_privileges_satisfy_usage(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: (
        EffectivePermissionsList(privilege_assignments=[])
        if principal == "runner-sp"
        else effective(principal, [Privilege.ALL_PRIVILEGES])
    )
    sp.catalogs.get.return_value = CatalogInfo(owner="runner-sp")
    sp.schemas.get.return_value = SchemaInfo(owner="runner-sp")
    result = service.preflight([FQN, "cat.sch.other"])
    assert all(r.can_manage and not r.access_unverified for r in result)
    assert sp.grants.get_effective.call_count == 4


def test_failed_effective_pagination_is_unknown(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    first = effective("app-sp", [Privilege.USE_CATALOG])
    first.next_page_token = "page-2"
    sp.grants.get_effective.side_effect = [first, PermissionDenied("page failed")]
    obo.statement_execution.execute_statement.return_value = sql_response(StatementState.FAILED)
    assert service.preflight([FQN])[0].access_unverified


def test_effective_parent_usage_uses_lowercase_rest_types_and_all_pages(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    obo.statement_execution.execute_statement.return_value = sql_response(StatementState.FAILED)

    def grants(securable: str, name: str, *, principal: str, page_token: str | None = None) -> EffectivePermissionsList:
        if securable not in ("catalog", "schema"):
            raise PermissionDenied("Unsupported REST path type")
        if page_token is None:
            return EffectivePermissionsList(privilege_assignments=[], next_page_token="page-2")
        assert page_token == "page-2"
        return effective(principal, [Privilege.USE_CATALOG if securable == "catalog" else Privilege.USE_SCHEMA])

    sp.grants.get_effective.side_effect = grants
    result = service.preflight([FQN, "cat.sch.other"])
    assert all(r.can_manage and not r.access_unverified for r in result)
    assert sp.grants.get_effective.call_count == 8
    assert {
        (c.args, c.kwargs["principal"], c.kwargs["page_token"]) for c in sp.grants.get_effective.call_args_list
    } == {
        (("catalog", "cat"), "app-sp", None),
        (("catalog", "cat"), "app-sp", "page-2"),
        (("schema", "cat.sch"), "app-sp", None),
        (("schema", "cat.sch"), "app-sp", "page-2"),
        (("catalog", "cat"), "runner-sp", None),
        (("catalog", "cat"), "runner-sp", "page-2"),
        (("schema", "cat.sch"), "runner-sp", None),
        (("schema", "cat.sch"), "runner-sp", "page-2"),
    }
    assert not any(
        c.kwargs["statement"].startswith("SHOW GRANTS")
        for c in obo.statement_execution.execute_statement.call_args_list
    )


@pytest.mark.parametrize("run_as", [None, JobRunAs(user_name="someone@example.com"), JobRunAs()])
def test_missing_runner_identity_fails_closed(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, run_as: JobRunAs | None
) -> None:
    sp.jobs.get.return_value = Job(settings=JobSettings(run_as=run_as))
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    with pytest.raises(WarehouseUnavailableError):
        service.grant_select_precleared(FQN)
    assert service.preflight([FQN])[0].access_unverified


def test_failed_runner_select_propagates(service: ScheduleGrantService, obo: WorkspaceClient) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")

    def sql(*, statement: str, **kwargs: object) -> StatementResponse:
        return sql_response(StatementState.FAILED if statement.endswith("TO `runner-sp`") else StatementState.SUCCEEDED)

    obo.statement_execution.execute_statement.side_effect = sql
    with pytest.raises(StatementFailedError):
        service.grant_select_precleared(FQN)


async def test_grants_only_select_to_resolved_principals(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    assert await service.grant_select_precleared_async(FQN) == ["app-sp", "runner-sp"]
    assert [c.kwargs["statement"] for c in obo.statement_execution.execute_statement.call_args_list] == [
        "GRANT SELECT ON TABLE `cat`.`sch`.`tbl` TO `app-sp`",
        "GRANT SELECT ON TABLE `cat`.`sch`.`tbl` TO `runner-sp`",
    ]
    assert sp.jobs.get.call_count == 1


def test_same_runner_readable_shortcut(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp.jobs.get.return_value = Job(settings=JobSettings(run_as=JobRunAs(service_principal_name="app-sp")))
    sp.statement_execution.execute_statement.return_value = sql_response()
    assert service.can_schedule(FQN)
    assert service.grant_select_to_schedulers(FQN) == []


def test_group_select_counts_when_runner_has_direct_usage_and_rest_is_unavailable(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    """A direct USE SCHEMA must not hide a SELECT the runner gets through a group on the schema."""
    sp.grants.get_effective.side_effect = PermissionDenied("not visible")
    sp.service_principals.list.side_effect = lambda *, filter: iter(
        [ServicePrincipal(application_id=filter.split('"')[1], groups=[ComplexValue(display="data-eng")])]
    )
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    grants = {
        ("runner-sp", "CATALOG"): [["runner-sp", "USE CATALOG", "CATALOG", "cat"]],
        ("runner-sp", "SCHEMA"): [["runner-sp", "USE SCHEMA", "SCHEMA", "cat.sch"]],
        (None, "SCHEMA"): [["data-eng", "SELECT", "SCHEMA", "cat.sch"]],
    }

    def sql(*, statement: str, **kwargs: object) -> StatementResponse:
        if not statement.startswith("SHOW GRANTS"):
            return sql_response()
        kind = next(k for k in ("CATALOG", "SCHEMA", "TABLE") if f" ON {k} " in statement)
        principal = "runner-sp" if "`runner-sp`" in statement else None
        return sql_response(rows=grants.get((principal, kind), []))

    obo.statement_execution.execute_statement.side_effect = sql
    result = service.reference_preflight([FQN])[0]
    assert not result.access_unverified
    assert result.missing_grants == []


def test_runner_group_grants_count_when_its_groups_are_not_visible_and_rest_is_unavailable(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    """A non-admin app SP can't read the runner's groups, but a principal-filtered SHOW GRANTS
    already returns the grants the runner holds through groups, named after the group."""
    sp.grants.get_effective.side_effect = PermissionDenied("not visible")
    sp.service_principals.list.side_effect = lambda *, filter: iter(
        [ServicePrincipal(application_id=filter.split('"')[1])]
    )
    sp.tables.get.return_value = TableInfo(owner="someone-else@example.com")
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    grants = {
        "CATALOG": [["schedulers", "USE CATALOG", "CATALOG", "cat"]],
        "SCHEMA": [["schedulers", "USE SCHEMA", "SCHEMA", "cat.sch"], ["schedulers", "SELECT", "SCHEMA", "cat.sch"]],
        "TABLE": [["schedulers", "SELECT", "SCHEMA", "cat.sch"]],
    }

    def sql(*, statement: str, **kwargs: object) -> StatementResponse:
        if not statement.startswith("SHOW GRANTS"):
            return sql_response()
        kind = next(k for k in ("CATALOG", "SCHEMA", "TABLE") if f" ON {k} " in statement)
        return sql_response(rows=grants[kind] if "`runner-sp`" in statement else [])

    obo.statement_execution.execute_statement.side_effect = sql
    result = service.reference_preflight([FQN])[0]
    assert not result.access_unverified
    assert result.missing_grants == []


def test_runner_without_grants_still_needs_them_when_rest_is_unavailable(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp.grants.get_effective.side_effect = PermissionDenied("not visible")
    sp.service_principals.list.side_effect = lambda *, filter: iter(
        [ServicePrincipal(application_id=filter.split('"')[1])]
    )
    sp.tables.get.return_value = TableInfo(owner="someone-else@example.com")
    sp.schemas.get.return_value = SchemaInfo(owner="someone-else@example.com")
    sp.catalogs.get.return_value = CatalogInfo(owner="someone-else@example.com")
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    obo.schemas.get.return_value = SchemaInfo(owner="someone-else@example.com")
    obo.catalogs.get.return_value = CatalogInfo(owner="someone-else@example.com")
    obo.statement_execution.execute_statement.return_value = sql_response(rows=[])
    result = service.reference_preflight([FQN])[0]
    assert [g["privilege"] for g in result.missing_grants] == ["USE_CATALOG", "USE_SCHEMA", "SELECT"]


@pytest.mark.parametrize("securable", ["table", "schema"])
def test_runner_owning_the_table_or_schema_counts_as_readable(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, securable: str
) -> None:
    sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(
        principal, [] if kind == securable else [Privilege.USE_CATALOG if kind == "catalog" else Privilege.USE_SCHEMA]
    )
    owned = {"owner": "runner-sp"}
    if securable == "table":
        sp.tables.get.return_value = TableInfo(**owned)
    else:
        sp.schemas.get.return_value = SchemaInfo(**owned)
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    result = service.reference_preflight([FQN])[0]
    assert result.missing_grants == []


def test_runner_not_owning_the_table_still_needs_select(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(
        principal, [] if kind == "table" else [Privilege.USE_CATALOG if kind == "catalog" else Privilege.USE_SCHEMA]
    )
    sp.tables.get.return_value = TableInfo(owner="someone-else@example.com")
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    result = service.reference_preflight([FQN])[0]
    assert [g["privilege"] for g in result.missing_grants] == ["SELECT"]


def test_runner_privileges_held_through_a_group_count(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    # A principal-filtered effective-grants response names the group that holds each
    # privilege, not the principal asked about.
    privileges = {"catalog": [Privilege.USE_CATALOG], "schema": [Privilege.USE_SCHEMA, Privilege.SELECT], "table": []}
    sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(
        "schedulers-group", privileges[kind]
    )
    sp.tables.get.return_value = TableInfo(owner="someone-else@example.com")
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    result = service.reference_preflight([FQN])[0]
    assert not result.access_unverified
    assert result.missing_grants == []


def test_polling_via_public_read_probe(service: ScheduleGrantService, obo: WorkspaceClient) -> None:
    obo.statement_execution.execute_statement.return_value = StatementResponse(statement_id="statement-1")
    obo.statement_execution.get_statement.return_value = sql_response()
    assert service.user_can_read(FQN)


def test_preflight_deduplicates_and_skips_synthetic(service: ScheduleGrantService) -> None:
    result = service.preflight(["", "__sql_check__/x", "__sql_check__/x", "invalid"])
    assert [(r.fqn, r.can_manage) for r in result] == [("__sql_check__/x", True), ("invalid", False)]
    assert service.grant_select_precleared("__sql_check__/x") == []


@pytest.mark.parametrize("parent_usage_via_ownership", [False, True])
def test_preflight_reuses_parent_owner_metadata(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, parent_usage_via_ownership: bool
) -> None:
    obo.catalogs.get.return_value = CatalogInfo(owner="alice@example.com")
    obo.schemas.get.return_value = SchemaInfo(owner="alice@example.com")
    if parent_usage_via_ownership:
        sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(principal, [])
        sp.catalogs.get.return_value = CatalogInfo(owner="scheduler-group")
        sp.schemas.get.return_value = SchemaInfo(owner="scheduler-group")
        sp.service_principals.list.side_effect = lambda *, filter: iter(
            [ServicePrincipal(application_id=filter.split('"')[1], groups=[ComplexValue(display="scheduler-group")])]
        )

    result = service.preflight([FQN, "cat.sch.other"])
    assert all(r.can_manage and not r.access_unverified for r in result)
    assert sp.grants.get_effective.call_count == 4
    obo.catalogs.get.assert_called_once_with("cat")
    obo.schemas.get.assert_called_once_with("cat.sch")
    assert obo.tables.get.call_count == 2
    if parent_usage_via_ownership:
        sp.catalogs.get.assert_called_once_with("cat")
        sp.schemas.get.assert_called_once_with("cat.sch")
        assert sp.service_principals.list.call_count == 2


def test_parent_cache_separates_securables_and_principals(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")

    def grants(securable: str, name: str, *, principal: str, page_token: str | None = None) -> EffectivePermissionsList:
        privileges = [] if name == "cat.sch" and principal == "runner-sp" else [Privilege.ALL_PRIVILEGES]
        return effective(principal, privileges)

    sp.grants.get_effective.side_effect = grants
    result = service.preflight([FQN, "cat.sch.other", "cat.other.tbl", "other.sch.tbl"])
    assert [(r.can_manage, r.access_unverified) for r in result] == [
        (False, False),
        (False, False),
        (True, False),
        (True, False),
    ]
    assert result[0].manage_holders == result[1].manage_holders == []
    assert (
        [g["remediation"] for g in result[0].missing_grants]
        == [g["remediation"] for g in result[1].missing_grants]
        == ["GRANT USE_SCHEMA ON SCHEMA `cat`.`sch` TO `runner-sp`;"]
    )
    assert sp.grants.get_effective.call_count == 10


@pytest.mark.parametrize("parent_usage_via_ownership", [False, True])
@pytest.mark.parametrize("inspection_unknown", [False, True])
def test_new_request_rechecks_revoked_parent_access(
    service: ScheduleGrantService,
    obo: WorkspaceClient,
    sp: WorkspaceClient,
    parent_usage_via_ownership: bool,
    inspection_unknown: bool,
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    if parent_usage_via_ownership:
        sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(principal, [])
        sp.catalogs.get.return_value = CatalogInfo(owner="scheduler-group")
        sp.schemas.get.return_value = SchemaInfo(owner="scheduler-group")
        sp.service_principals.list.side_effect = lambda *, filter: iter(
            [ServicePrincipal(application_id=filter.split('"')[1], groups=[ComplexValue(display="scheduler-group")])]
        )
    assert service.preflight([FQN])[0].can_manage

    sp.catalogs.get.return_value = CatalogInfo()
    sp.schemas.get.return_value = SchemaInfo()
    if inspection_unknown:
        sp.grants.get_effective.side_effect = PermissionDenied("not visible")
        obo.statement_execution.execute_statement.return_value = sql_response(StatementState.FAILED)
    else:
        sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(principal, [])

    next_request = ScheduleGrantService(obo, sp, "123", warehouse_id="warehouse-1")
    result = next_request.preflight([FQN])[0]
    assert not result.can_manage
    assert result.access_unverified is inspection_unknown


def test_manage_holders_are_owners_and_managers(service: ScheduleGrantService, obo: WorkspaceClient) -> None:
    obo.tables.get.return_value = TableInfo(owner="data-eng")
    obo.statement_execution.execute_statement.return_value = sql_response(
        rows=[
            ["bob@example.com", "MANAGE", "TABLE", FQN],
            ["reader@example.com", "SELECT", "TABLE", FQN],
            ["37f263d6-1794-4873-8347-1f919b834fff", "MANAGE", "TABLE", FQN],
        ]
    )
    assert {h["principal"]: h["type"] for h in service.manage_holders(FQN)} == {
        "data-eng": "group",
        "bob@example.com": "user",
        "37f263d6-1794-4873-8347-1f919b834fff": "service_principal",
    }


def test_parent_ownership_proves_usage_when_grants_unavailable(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp.jobs.get.return_value = Job(settings=JobSettings(run_as=JobRunAs(service_principal_name="app-sp")))
    sp.grants.get_effective.side_effect = PermissionDenied("not visible")
    sp.catalogs.get.return_value = CatalogInfo(owner="app-sp")
    sp.schemas.get.return_value = SchemaInfo(owner="app-sp")
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    obo.statement_execution.execute_statement.return_value = sql_response(StatementState.FAILED)
    assert service.can_schedule(FQN)


def test_group_owned_parents_satisfy_usage_without_impersonation(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(principal, [])
    sp.service_principals.list.side_effect = lambda *, filter: iter(
        [ServicePrincipal(application_id=filter.split('"')[1], groups=[ComplexValue(display="scheduler-group")])]
    )
    sp.catalogs.get.return_value = CatalogInfo(owner="scheduler-group")
    sp.schemas.get.return_value = SchemaInfo(owner="scheduler-group")
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    assert service.can_schedule(FQN)


def test_sql_fallback_preserves_group_parent_usage(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp.grants.get_effective.side_effect = PermissionDenied("not visible")
    sp.service_principals.list.side_effect = lambda *, filter: iter(
        [ServicePrincipal(application_id=filter.split('"')[1], groups=[ComplexValue(display="scheduler-group")])]
    )

    def sql(*, statement: str, **kwargs: object) -> StatementResponse:
        action = "USE CATALOG" if "ON CATALOG" in statement else "USE SCHEMA"
        return sql_response(rows=[["scheduler-group", action, "CATALOG", "cat"]])

    obo.statement_execution.execute_statement.side_effect = sql
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    assert service.can_schedule(FQN)


def test_truncated_sql_grants_are_unknown(service: ScheduleGrantService, obo: WorkspaceClient) -> None:
    response = sql_response(rows=[["alice@example.com", "MANAGE", "TABLE", FQN]])
    response.manifest.truncated = True
    obo.statement_execution.execute_statement.return_value = response
    with pytest.raises(WarehouseUnavailableError):
        service.user_can_manage(FQN)


def test_partial_grants_never_authorize(service: ScheduleGrantService, obo: WorkspaceClient) -> None:
    response = sql_response(rows=[["alice@example.com", "MANAGE", "TABLE", FQN]])
    response.result.next_chunk_index = 1
    obo.statement_execution.execute_statement.return_value = response
    obo.statement_execution.get_statement_result_chunk_n.side_effect = PermissionDenied("chunk unavailable")
    with pytest.raises(WarehouseUnavailableError):
        service.user_can_manage(FQN)


def test_readable_app_cannot_bypass_missing_parent(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp.jobs.get.return_value = Job(settings=JobSettings(run_as=JobRunAs(service_principal_name="app-sp")))
    sp.statement_execution.execute_statement.return_value = sql_response()
    sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(principal, [])
    assert not service.can_schedule(FQN)
    with pytest.raises(CannotManageError):
        service.grant_select_to_schedulers(FQN)


def _named_service_principals(sp: WorkspaceClient, names: dict[str, str]) -> None:
    sp.service_principals.list.side_effect = lambda *, filter: iter(
        [ServicePrincipal(application_id=filter.split('"')[1], display_name=names.get(filter.split('"')[1]), groups=[])]
    )


def test_builtin_sample_tables_need_no_grant(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp.catalogs.get.return_value = CatalogInfo(name="samples", catalog_type=CatalogType.SYSTEM_CATALOG)
    fqn = "samples.bakehouse.sales_customers"
    result = service.preflight([fqn])
    assert [(r.can_manage, r.access_unverified, r.missing_grants) for r in result] == [(True, False, [])]
    assert service.grant_select_to_schedulers(fqn) == []
    obo.statement_execution.execute_statement.assert_not_called()
    sp.grants.get_effective.assert_not_called()


@pytest.mark.parametrize("catalog_lookup", ["managed", "unreadable"])
def test_catalog_named_samples_is_checked_like_any_other(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, catalog_lookup: str
) -> None:
    if catalog_lookup == "managed":
        sp.catalogs.get.return_value = CatalogInfo(name="samples", catalog_type=CatalogType.MANAGED_CATALOG)
    else:
        sp.catalogs.get.side_effect = PermissionDenied("no access")
    result = service.preflight(["samples.hr.salaries"])[0]
    assert not result.can_manage
    assert any(
        c.kwargs["statement"].startswith("SHOW GRANTS")
        for c in obo.statement_execution.execute_statement.call_args_list
    )


def test_missing_parent_grants_are_reported_with_display_names(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(principal, [])
    _named_service_principals(sp, {"app-sp": "dqx-studio app", "runner-sp": "dqx-task-runner-sp"})

    result = service.preflight([FQN])[0]

    assert not result.can_manage
    assert not result.access_unverified
    assert result.manage_holders == []
    assert [
        (g["display_name"], g["privilege"], g["securable_type"], g["securable"], g["remediation"])
        for g in result.missing_grants
    ] == [
        ("dqx-studio app", "USE_CATALOG", "CATALOG", "cat", "GRANT USE_CATALOG ON CATALOG `cat` TO `app-sp`;"),
        ("dqx-studio app", "USE_SCHEMA", "SCHEMA", "cat.sch", "GRANT USE_SCHEMA ON SCHEMA `cat`.`sch` TO `app-sp`;"),
        ("dqx-task-runner-sp", "USE_CATALOG", "CATALOG", "cat", "GRANT USE_CATALOG ON CATALOG `cat` TO `runner-sp`;"),
        (
            "dqx-task-runner-sp",
            "USE_SCHEMA",
            "SCHEMA",
            "cat.sch",
            "GRANT USE_SCHEMA ON SCHEMA `cat`.`sch` TO `runner-sp`;",
        ),
    ]


def test_preflight_names_service_principal_holders_without_extra_scim_calls(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp_id = "37f263d6-1794-4873-8347-1f919b834fff"
    _named_service_principals(sp, {sp_id: "dqx-task-runner-sp"})
    obo.statement_execution.execute_statement.return_value = sql_response(rows=[[sp_id, "MANAGE", "TABLE", FQN]])
    holders = service.preflight([FQN])[0].manage_holders
    assert holders == [{"principal": sp_id, "type": "service_principal", "display_name": "dqx-task-runner-sp"}]
    assert sp.service_principals.list.call_count == 1


def test_save_path_never_looks_up_display_names(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(principal, [])
    assert not service.can_schedule(FQN)
    with pytest.raises(CannotManageError):
        service.grant_select_precleared(FQN)
    sp.service_principals.list.assert_not_called()


def test_scheduler_membership_and_display_name_share_one_lookup(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient
) -> None:
    # Parent grants unreadable via REST and SQL, parents owned by a group: membership is
    # resolved for both scheduler principals, then reused for the display names.
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    sp.grants.get_effective.side_effect = lambda kind, name, *, principal, page_token=None: effective(principal, [])
    sp.catalogs.get.return_value = CatalogInfo(owner="other-group")
    sp.schemas.get.return_value = SchemaInfo(owner="other-group")
    _named_service_principals(sp, {"app-sp": "dqx-studio app", "runner-sp": "dqx-task-runner-sp"})
    result = service.preflight([FQN])[0]
    assert {g["display_name"] for g in result.missing_grants} == {"dqx-studio app", "dqx-task-runner-sp"}
    assert sp.service_principals.list.call_count == 2


def test_unreadable_service_principal_name_falls_back_to_id(service: ScheduleGrantService, sp: WorkspaceClient) -> None:
    sp.service_principals.list.side_effect = PermissionDenied("no SCIM")
    assert service.service_principal_name("runner-sp") == "runner-sp"


@pytest.mark.parametrize(
    "outcome,reason",
    [
        (sql_response(StatementState.CANCELED), "warehouse"),
        (RuntimeError("503 TEMPORARILY_UNAVAILABLE"), "warehouse"),
        (sql_response(StatementState.FAILED), "permissions"),
        (PermissionDenied("no READ METADATA"), "permissions"),
    ],
)
def test_unverified_reason_separates_warehouse_from_permissions(
    service: ScheduleGrantService, obo: WorkspaceClient, outcome: object, reason: str
) -> None:
    if isinstance(outcome, Exception):
        obo.statement_execution.execute_statement.side_effect = outcome
    else:
        obo.statement_execution.execute_statement.return_value = outcome
    result = service.preflight([FQN])[0]
    assert result.access_unverified
    assert not result.can_manage
    assert result.unverified_reason == reason


def test_unresolvable_task_runner_is_a_configuration_problem(
    service: ScheduleGrantService, sp: WorkspaceClient
) -> None:
    sp.jobs.get.side_effect = RuntimeError("job not found")
    result = service.preflight([FQN, "cat.sch.other"])
    assert [(r.access_unverified, r.unverified_reason) for r in result] == [(True, "configuration")] * 2


def test_cold_warehouse_is_not_waited_out_again_for_each_table(
    service: ScheduleGrantService, obo: WorkspaceClient
) -> None:
    obo.statement_execution.execute_statement.return_value = sql_response(StatementState.CANCELED)
    result = service.preflight([FQN, "cat.sch.other", "cat.sch.third"])
    assert [r.unverified_reason for r in result] == ["warehouse"] * 3
    assert obo.statement_execution.execute_statement.call_count == 1


@pytest.mark.parametrize(
    "error,expected",
    [
        (WarehouseUnavailableError("cold"), "starting up"),
        (PrivilegeInspectionError("unreadable"), "owner"),
        (PrivilegeInspectionError("no runner", reason="configuration"), "administrator"),
    ],
)
def test_inspection_failure_detail_names_who_can_fix_it(error: WarehouseUnavailableError, expected: str) -> None:
    assert expected in inspection_failure_detail(error)


# ----------------------------------------------------------------------
# Applying the missing scheduler grants as the signed-in user
# ----------------------------------------------------------------------

_PARENT_GRANTS = [
    "GRANT USE_CATALOG ON CATALOG `cat` TO `app-sp`",
    "GRANT USE_SCHEMA ON SCHEMA `cat`.`sch` TO `app-sp`",
    "GRANT USE_CATALOG ON CATALOG `cat` TO `runner-sp`",
    "GRANT USE_SCHEMA ON SCHEMA `cat`.`sch` TO `runner-sp`",
]


def _grants_follow_executed_statements(sp: WorkspaceClient, executor: SqlExecutor) -> list[str]:
    """Scheduler parent usage is missing until the matching GRANT has run through *executor*."""
    executed: list[str] = []

    def run(statement: str) -> None:
        executed.append(statement)

    def grants(kind: str, name: str, *, principal: str, page_token: str | None = None) -> EffectivePermissionsList:
        privilege = "USE_CATALOG" if kind == "catalog" else "USE_SCHEMA"
        quoted = "`" + "`.`".join(name.split(".")) + "`"
        granted = f"GRANT {privilege} ON {kind.upper()} {quoted} TO `{principal}`" in executed
        return effective(principal, [Privilege(privilege)] if granted else [])

    executor.execute_no_schema.side_effect = run
    sp.grants.get_effective.side_effect = grants
    return executed


@pytest.fixture
def obo_sql() -> SqlExecutor:
    return create_autospec(SqlExecutor, instance=True)


def test_apply_runs_exactly_the_preflight_parent_grants_through_the_signed_in_users_executor(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, obo_sql: SqlExecutor
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    executed = _grants_follow_executed_statements(sp, obo_sql)

    result = service.apply_missing_grants([FQN, "cat.sch.other"], obo_sql)

    # The two tables share a catalog and schema, so each statement runs once.
    assert executed == _PARENT_GRANTS
    assert (result.applied, result.total, result.failed) == (4, 4, ())
    assert [(t.fqn, t.missing_grants, t.can_manage) for t in result.preflight] == [
        (FQN, [], True),
        ("cat.sch.other", [], True),
    ]
    # Nothing runs as the app service principal.
    assert not any(
        c.kwargs["statement"].startswith("GRANT") for c in sp.statement_execution.execute_statement.call_args_list
    )


def test_apply_continues_past_a_failed_grant_and_reports_it(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, obo_sql: SqlExecutor
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    executed = _grants_follow_executed_statements(sp, obo_sql)
    record = obo_sql.execute_no_schema.side_effect

    def run(statement: str) -> None:
        if statement == _PARENT_GRANTS[1]:
            raise PermissionDenied("User alice lacks MANAGE on schema cat.sch (secret detail)")
        record(statement)

    obo_sql.execute_no_schema.side_effect = run

    result = service.apply_missing_grants([FQN], obo_sql)

    assert obo_sql.execute_no_schema.call_count == 4
    assert executed == [_PARENT_GRANTS[0], *_PARENT_GRANTS[2:]]
    assert (result.applied, result.total) == (3, 4)
    assert [(f.fqn, f.statement, f.error_code) for f in result.failed] == [
        (FQN, _PARENT_GRANTS[1] + ";", "permission_denied")
    ]
    assert "secret detail" not in repr(result)
    # A fresh check shows only the grant that is still missing.
    assert [g["remediation"] for g in result.preflight[0].missing_grants] == [_PARENT_GRANTS[1] + ";"]


def test_apply_runs_nothing_for_tables_that_need_no_grant(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, obo_sql: SqlExecutor
) -> None:
    sp.catalogs.get.return_value = CatalogInfo(name="samples", catalog_type=CatalogType.SYSTEM_CATALOG)

    result = service.apply_missing_grants(["samples.bakehouse.sales_customers"], obo_sql)

    obo_sql.execute_no_schema.assert_not_called()
    assert (result.applied, result.total, result.failed) == (0, 0, ())
    assert [(t.can_manage, t.missing_grants) for t in result.preflight] == [(True, [])]
    assert not result.recheck_failed


def test_apply_says_the_warehouse_is_unavailable_when_the_check_before_it_could_not_run(
    service: ScheduleGrantService, obo: WorkspaceClient, obo_sql: SqlExecutor
) -> None:
    obo.statement_execution.execute_statement.return_value = sql_response(StatementState.CANCELED)

    with pytest.raises(WarehouseUnavailableError) as raised:
        service.apply_missing_grants([FQN], obo_sql)

    obo_sql.execute_no_schema.assert_not_called()
    assert inspection_failure_reason(raised.value) == "warehouse"


def test_clearing_the_caches_makes_the_next_check_see_new_grants(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, obo_sql: SqlExecutor
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    executed = _grants_follow_executed_statements(sp, obo_sql)
    assert service.preflight([FQN])[0].missing_grants
    executed.extend(_PARENT_GRANTS)

    # The same instance remembers what it saw until its caches are cleared.
    assert service.preflight([FQN])[0].missing_grants
    service.clear_caches()

    assert service.preflight([FQN])[0].missing_grants == []


@pytest.mark.parametrize("failure", [WarehouseUnavailableError("cold"), RuntimeError("boom (secret detail)")])
def test_apply_still_reports_the_grants_that_ran_when_the_recheck_fails(
    service: ScheduleGrantService, obo: WorkspaceClient, sp: WorkspaceClient, obo_sql: SqlExecutor, failure: Exception
) -> None:
    obo.tables.get.return_value = TableInfo(owner="alice@example.com")
    executed = _grants_follow_executed_statements(sp, obo_sql)
    before = service.preflight([FQN])
    # Preflight turns every SDK failure into an unverified table, so no workspace response
    # can make the check after the grants fail; only the check itself is replaced here.
    with patch.object(service, "preflight", side_effect=[before, failure]):
        result = service.apply_missing_grants([FQN], obo_sql)

    assert executed == _PARENT_GRANTS
    assert (result.applied, result.total, result.failed) == (4, 4, ())
    assert result.recheck_failed
    # The check taken before the grants is returned, so the commands stay on screen.
    assert [g["remediation"] for g in result.preflight[0].missing_grants] == [g + ";" for g in _PARENT_GRANTS]
    assert "secret detail" not in repr(result)


# --- Joined (reference) tables: the task-runner SP must read every table a rule joins -----

RUNNER = "runner-sp"
REF_FQN = "cat.ref.customers"


def _grants_by_kind(privileges: dict[str, list[Privilege]]):
    """Effective-grants stub: the same privileges for every principal, per securable kind."""

    def get_effective(kind, name, *, principal, page_token=None):
        return effective(principal, privileges.get(kind, []))

    return get_effective


def _runner_ready() -> dict[str, list[Privilege]]:
    return {"catalog": [Privilege.USE_CATALOG], "schema": [Privilege.USE_SCHEMA], "table": [Privilege.SELECT]}


class TestReferenceTableFqns:
    def test_extracts_joined_tables_from_raw_sql_and_skips_the_input_view_and_ctes(self) -> None:
        sql = (
            "WITH recent AS (SELECT * FROM cat.ref.orders) "
            "SELECT i.id FROM {{input_view}} i "
            "LEFT JOIN cat.ref.customers c ON i.id = c.id "
            "-- JOIN cat.ref.commented_out x ON 1=1\n"
            "JOIN recent r ON r.id = i.id"
        )

        assert reference_table_fqns([], sql, None) == ["cat.ref.orders", "cat.ref.customers"]

    def test_excludes_the_source_table_and_deduplicates_case_insensitively(self) -> None:
        sql = "SELECT * FROM {{input_view}} i JOIN CAT.REF.Customers c ON 1=1 JOIN cat.src.events e ON 1=1"

        assert reference_table_fqns(["cat.ref.customers"], sql, "cat.src.events") == ["cat.ref.customers"]

    def test_two_part_and_invalid_names_are_not_checked(self) -> None:
        sql = "SELECT * FROM ref.customers c JOIN cat.ref.lookup l ON 1=1"

        assert reference_table_fqns(["not a table"], sql, None) == ["cat.ref.lookup"]

    def test_plain_predicate_without_joins_yields_nothing(self) -> None:
        assert reference_table_fqns([], "amount > 0", None) == []


class TestReferencePreflight:
    def test_table_the_runner_can_read_needs_no_grant(self, service, sp) -> None:
        sp.grants.get_effective.side_effect = _grants_by_kind(_runner_ready())

        (table,) = service.reference_preflight([REF_FQN])

        assert table.fqn == REF_FQN
        assert table.can_manage is True
        assert table.missing_grants == []
        assert table.access_unverified is False

    def test_missing_select_is_a_one_click_grant_when_caller_can_manage(self, service, sp, obo) -> None:
        privileges = _runner_ready() | {"table": []}
        sp.grants.get_effective.side_effect = _grants_by_kind(privileges)
        obo.statement_execution.execute_statement.return_value = sql_response(
            rows=[["alice@example.com", "MANAGE", "TABLE", REF_FQN]]
        )

        (table,) = service.reference_preflight([REF_FQN])

        assert table.can_manage is True
        assert [
            (g["principal"], g["privilege"], g["securable_type"], g["securable"]) for g in table.missing_grants
        ] == [(RUNNER, "SELECT", "TABLE", REF_FQN)]
        assert table.missing_grants[0]["remediation"].startswith("GRANT SELECT ON TABLE ")
        assert table.manage_holders == []

    def test_missing_select_the_caller_cannot_grant_blocks_and_names_holders(self, service, sp, obo) -> None:
        sp.grants.get_effective.side_effect = _grants_by_kind(_runner_ready() | {"table": []})
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["data-eng", "MANAGE", "TABLE", REF_FQN]]}
        )

        (table,) = service.reference_preflight([REF_FQN])

        assert table.can_manage is False
        assert table.missing_grants == []
        assert [h["principal"] for h in table.manage_holders] == ["data-eng"]

    def test_missing_usage_on_the_schema_is_listed_for_the_runner_only(self, service, sp, obo) -> None:
        privileges = _runner_ready() | {"schema": []}
        sp.grants.get_effective.side_effect = _grants_by_kind(privileges)
        obo.statement_execution.execute_statement.return_value = sql_response(
            rows=[["alice@example.com", "MANAGE", "TABLE", REF_FQN]]
        )

        (table,) = service.reference_preflight([REF_FQN])

        assert [(g["principal"], g["privilege"]) for g in table.missing_grants] == [(RUNNER, "USE_SCHEMA")]

    def test_missing_usage_and_an_ungrantable_select_are_both_reported(self, service, sp, obo) -> None:
        """The author sees the usage grant to run and who can grant SELECT, before running anything."""
        sp.grants.get_effective.side_effect = _grants_by_kind(_runner_ready() | {"schema": [], "table": []})
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["data-eng", "MANAGE", "TABLE", REF_FQN]]}
        )

        (table,) = service.reference_preflight([REF_FQN])

        assert table.can_manage is False
        assert [(g["principal"], g["privilege"]) for g in table.missing_grants] == [(RUNNER, "USE_SCHEMA")]
        assert [h["principal"] for h in table.manage_holders] == ["data-eng"]

    @pytest.mark.parametrize("parent", ["schema", "catalog"])
    def test_select_inherited_from_a_parent_needs_no_table_grant(self, service, sp, parent) -> None:
        privileges = _runner_ready() | {"table": []}
        privileges[parent] = [*privileges[parent], Privilege.SELECT]
        sp.grants.get_effective.side_effect = _grants_by_kind(privileges)

        (table,) = service.reference_preflight([REF_FQN])

        assert table.can_manage is True
        assert table.missing_grants == []

    def test_builtin_samples_table_is_never_checked(self, service, sp) -> None:
        sp.catalogs.get.return_value = CatalogInfo(catalog_type=CatalogType.SYSTEM_CATALOG)

        (table,) = service.reference_preflight(["samples.nyctaxi.trips"])

        assert table.can_manage is True
        assert table.missing_grants == []

    def test_unreadable_permissions_are_unverified_not_a_denial(self, service, sp, obo) -> None:
        sp.grants.get_effective.side_effect = PermissionDenied("no grants REST")
        obo.statement_execution.execute_statement.side_effect = TimeoutError("warehouse cold")

        (table,) = service.reference_preflight([REF_FQN])

        assert table.access_unverified is True
        assert table.unverified_reason == "warehouse"
        assert table.missing_grants == []

    def test_table_that_does_not_exist_is_unverified_instead_of_failing_the_request(self, service, sp, obo) -> None:
        sp.grants.get_effective.side_effect = NotFound("TABLE_OR_VIEW_NOT_FOUND")
        obo.statement_execution.execute_statement.side_effect = NotFound("TABLE_OR_VIEW_NOT_FOUND")

        (table,) = service.reference_preflight([REF_FQN])

        assert table.fqn == REF_FQN
        assert table.access_unverified is True
        assert table.unverified_reason == "permissions"
        assert table.missing_grants == []


class TestApplyReferenceGrants:
    def test_runs_the_select_grant_through_the_callers_executor(self, service, sp, obo) -> None:
        sp.grants.get_effective.side_effect = _grants_by_kind(_runner_ready() | {"table": []})
        obo.statement_execution.execute_statement.return_value = sql_response(
            rows=[["alice@example.com", "MANAGE", "TABLE", REF_FQN]]
        )
        executor = create_autospec(SqlExecutor, instance=True)

        result = service.apply_reference_grants([REF_FQN], executor)

        executor.execute_no_schema.assert_called_once()
        (statement,) = executor.execute_no_schema.call_args.args
        assert statement.startswith("GRANT SELECT ON TABLE ")
        assert result.applied == 1
        assert result.total == 1
        assert result.failed == ()


# --- Group-based grant authority: parent MANAGE, nested groups, pre-granted schedulers -----

_MEMBERSHIP_RE = re.compile(r"is_account_group_member\('((?:[^']|'')*)'\)")


def _caller_sql(
    grants: dict[str, list[list[str]]] | None = None,
    member_of: frozenset[str] = frozenset(),
    failing: frozenset[str] = frozenset(),
) -> Callable[..., StatementResponse]:
    """OBO warehouse stub: SHOW GRANTS rows per securable kind, account-group membership, readable probes.

    *failing* names statement kinds the warehouse rejects: a securable kind, or ``MEMBERSHIP``.
    """
    grants = grants or {}

    def sql(*, statement: str, **kwargs: object) -> StatementResponse:
        if statement.startswith("SHOW GRANTS"):
            kind = next(k for k in ("CATALOG", "SCHEMA", "TABLE") if f" ON {k} " in statement)
            if kind in failing:
                return sql_response(StatementState.FAILED)
            return sql_response(rows=grants.get(kind, []))
        if "is_account_group_member" in statement:
            if "MEMBERSHIP" in failing:
                return sql_response(StatementState.FAILED)
            names = [n.replace("''", "'") for n in _MEMBERSHIP_RE.findall(statement)]
            return sql_response(
                rows=[["true" if n in member_of else "false" for n in names]],
                columns=tuple(f"m{i}" for i in range(len(names))),
            )
        return sql_response()

    return sql


def _statements(ws: WorkspaceClient) -> list[str]:
    return [c.kwargs["statement"] for c in ws.statement_execution.execute_statement.call_args_list]


class TestManageInheritedFromParents:
    @pytest.mark.parametrize(("kind", "key"), [("SCHEMA", "cat.sch"), ("CATALOG", "cat")])
    def test_group_manage_on_the_schema_or_catalog_lets_the_caller_grant(self, service, obo, kind, key) -> None:
        obo.current_user.me.return_value = User(
            user_name="alice@example.com", groups=[ComplexValue(display="data-stewards")]
        )
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {kind: [["data-stewards", "MANAGE", kind, key]]}
        )

        assert service.user_can_manage(FQN)

    def test_parent_manage_held_by_someone_else_does_not_count_and_names_them(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"SCHEMA": [["bob@example.com", "MANAGE", "SCHEMA", "cat.sch"]]}
        )

        assert not service.user_can_manage(FQN)
        assert {"principal": "bob@example.com", "type": "user"} in service.manage_holders(FQN)

    def test_unreadable_parent_grants_fall_back_to_the_table_grants(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["alice@example.com", "MANAGE", "TABLE", FQN]]}, failing=frozenset({"SCHEMA", "CATALOG"})
        )

        assert service.user_can_manage(FQN)

    def test_unreadable_parent_grants_without_table_manage_is_a_denial(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(failing=frozenset({"SCHEMA", "CATALOG"}))

        assert not service.user_can_manage(FQN)


class TestNestedGroupMembership:
    def test_manage_through_a_nested_group_counts(self, service, obo) -> None:
        # SCIM lists direct groups only, so the caller's own group list never names the parent group.
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["platform-admins", "MANAGE", "TABLE", FQN]]}, member_of=frozenset({"platform-admins"})
        )

        assert service.user_can_manage(FQN)
        assert "SELECT is_account_group_member('platform-admins') AS m0" in _statements(obo)

    def test_ownership_through_a_nested_group_counts(self, service, obo) -> None:
        obo.schemas.get.return_value = SchemaInfo(owner="platform-admins")
        obo.statement_execution.execute_statement.side_effect = _caller_sql(member_of=frozenset({"platform-admins"}))

        assert service.user_can_manage(FQN)

    def test_a_group_the_caller_is_not_in_does_not_count(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"SCHEMA": [["platform-admins", "MANAGE", "SCHEMA", "cat.sch"]]}
        )

        assert not service.user_can_manage(FQN)

    def test_group_names_are_escaped_in_the_membership_check(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["o'brien-team", "MANAGE", "TABLE", FQN]]}, member_of=frozenset({"o'brien-team"})
        )

        assert service.user_can_manage(FQN)
        assert any("is_account_group_member('o''brien-team')" in s for s in _statements(obo))

    def test_a_failed_membership_check_is_unverified_not_a_denial(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["platform-admins", "MANAGE", "TABLE", FQN]]}, failing=frozenset({"MEMBERSHIP"})
        )

        with pytest.raises(PrivilegeInspectionError):
            service.user_can_manage(FQN)

    @pytest.mark.parametrize(
        ("error", "reason"), [(PermissionDenied("denied"), "permissions"), (ConnectionError("reset"), "warehouse")]
    )
    def test_an_sdk_error_from_the_membership_check_leaves_the_table_unverified(
        self, service, obo, error, reason
    ) -> None:
        stub = _caller_sql({"TABLE": [["platform-admins", "MANAGE", "TABLE", FQN]]})

        def sql(*, statement: str, **kwargs: object) -> StatementResponse:
            if "is_account_group_member" in statement:
                raise error
            return stub(statement=statement, **kwargs)

        obo.statement_execution.execute_statement.side_effect = sql

        (table,) = service.preflight([FQN])

        assert table.access_unverified
        assert table.unverified_reason == reason
        assert not table.can_manage

    def test_group_names_keep_their_case_in_the_membership_check(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"SCHEMA": [["Platform-Admins", "MANAGE", "SCHEMA", "cat.sch"]]}, member_of=frozenset({"Platform-Admins"})
        )

        assert service.user_can_manage(FQN)

    def test_truncated_parent_grants_are_a_denial_not_an_approval(self, service, obo) -> None:
        stub = _caller_sql()

        def sql(*, statement: str, **kwargs: object) -> StatementResponse:
            if statement.startswith("SHOW GRANTS ON SCHEMA"):
                response = sql_response(rows=[["alice@example.com", "MANAGE", "SCHEMA", "cat.sch"]])
                response.manifest.truncated = True
                return response
            return stub(statement=statement, **kwargs)

        obo.statement_execution.execute_statement.side_effect = sql

        assert not service.user_can_manage(FQN)

    def test_service_principals_are_never_checked_as_groups(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["01234567-89ab-cdef-0123-456789abcdef", "MANAGE", "TABLE", FQN]]}
        )

        assert not service.user_can_manage(FQN)
        assert not any("is_account_group_member" in s for s in _statements(obo))

    def test_manage_through_an_email_shaped_group_counts(self, service, obo) -> None:
        # Account groups can have email-shaped names; the grant listing can't tell them from users.
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["data-team@example.com", "MANAGE", "TABLE", FQN]]},
            member_of=frozenset({"data-team@example.com"}),
        )

        assert service.user_can_manage(FQN)

    def test_another_users_manage_does_not_count(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["bob@example.com", "MANAGE", "TABLE", FQN]]}
        )

        assert not service.user_can_manage(FQN)

    def test_a_holder_name_that_cant_be_checked_leaves_access_unverified(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["team`ops", "MANAGE", "TABLE", FQN], ["platform-admins", "MANAGE", "TABLE", FQN]]}
        )

        with pytest.raises(PrivilegeInspectionError):
            service.user_can_manage(FQN)
        assert not any("team`ops" in s for s in _statements(obo))

    def test_an_unchecked_holder_name_doesnt_matter_once_another_group_matches(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["team`ops", "MANAGE", "TABLE", FQN], ["platform-admins", "MANAGE", "TABLE", FQN]]},
            member_of=frozenset({"platform-admins"}),
        )

        assert service.user_can_manage(FQN)

    def test_holders_past_the_membership_check_limit_leave_access_unverified(self, service, obo) -> None:
        holders = [[f"user{i}@example.com", "MANAGE", "TABLE", FQN] for i in range(150)]
        obo.statement_execution.execute_statement.side_effect = _caller_sql({"TABLE": holders})

        with pytest.raises(PrivilegeInspectionError):
            service.user_can_manage(FQN)

    def test_an_unchecked_holder_name_shows_the_table_as_unverified(self, service, obo) -> None:
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["team`ops", "MANAGE", "TABLE", FQN]]}
        )

        (table,) = service.preflight([FQN])

        assert table.access_unverified
        assert table.unverified_reason == "permissions"

    def test_email_shaped_names_never_crowd_plain_groups_out_of_the_check(self, service, obo) -> None:
        holders = [[f"user{i}@example.com", "MANAGE", "TABLE", FQN] for i in range(150)]
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [*holders, ["platform-admins", "MANAGE", "TABLE", FQN]]},
            member_of=frozenset({"platform-admins"}),
        )

        assert service.user_can_manage(FQN)


class TestPreGrantedSchedulers:
    """An administrator can grant both scheduler SPs read access up front, so readers schedule without MANAGE."""

    @pytest.fixture(autouse=True)
    def app_sp_can_read(self, sp) -> None:
        sp.statement_execution.execute_statement.return_value = sql_response()

    def test_reader_schedules_a_pre_granted_table_without_manage_or_new_grants(self, service, obo, sp) -> None:
        sp.grants.get_effective.side_effect = _grants_by_kind(_runner_ready())
        obo.statement_execution.execute_statement.side_effect = _caller_sql()

        assert service.can_schedule(FQN)
        assert service.grant_select_precleared(FQN) == []
        assert not any(s.startswith("GRANT") for s in _statements(obo))

    @pytest.mark.parametrize("parent", ["schema", "catalog"])
    def test_runner_select_inherited_from_a_parent_counts(self, service, obo, sp, parent) -> None:
        privileges = _runner_ready() | {"table": []}
        privileges[parent] = [*privileges[parent], Privilege.SELECT]
        sp.grants.get_effective.side_effect = _grants_by_kind(privileges)
        obo.statement_execution.execute_statement.side_effect = _caller_sql()

        assert service.can_schedule(FQN)

    def test_runner_without_select_still_needs_a_caller_who_can_grant(self, service, obo, sp) -> None:
        sp.grants.get_effective.side_effect = _grants_by_kind(_runner_ready() | {"table": []})
        obo.statement_execution.execute_statement.side_effect = _caller_sql()

        assert not service.can_schedule(FQN)

    def test_only_the_scheduler_that_cannot_read_is_granted(self, service, obo, sp) -> None:
        sp.grants.get_effective.side_effect = _grants_by_kind(_runner_ready() | {"table": []})
        obo.statement_execution.execute_statement.side_effect = _caller_sql(
            {"TABLE": [["alice@example.com", "MANAGE", "TABLE", FQN]]}
        )

        assert service.can_schedule(FQN)
        assert service.grant_select_precleared(FQN) == ["runner-sp"]
        assert [s for s in _statements(obo) if s.startswith("GRANT")] == [
            "GRANT SELECT ON TABLE `cat`.`sch`.`tbl` TO `runner-sp`"
        ]
