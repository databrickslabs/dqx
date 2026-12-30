"""Row-filter validation: the service's Spark-analysis probe and the route's error mapping.

The probe runs on a spec-bound SqlExecutor mock; Spark's answer is simulated by the
SqlStatementError the executor raises for a failed statement.
"""

from unittest.mock import MagicMock, create_autospec

import pytest
from databricks.labs.dqx.errors import UnsafeSqlQueryError
from fastapi import HTTPException
from pydantic import ValidationError

from databricks_labs_dqx_app.backend.models import RowFilterSlotIn, RowFilterValidationIn
from databricks_labs_dqx_app.backend.registry_models import RegistryRule, RuleDefinition, RuleVersion
from databricks_labs_dqx_app.backend.routes.v1.row_filters import validate_row_filter
from databricks_labs_dqx_app.backend.services.app_settings_service import AppSettingsService
from databricks_labs_dqx_app.backend.services.materializer import render_check
from databricks_labs_dqx_app.backend.services.registry_service import RegistryService
from databricks_labs_dqx_app.backend.services.row_filter_validation_service import (
    FilterSlot,
    RowFilterCheck,
    RowFilterValidationService,
    build_slot_probe,
    has_unbalanced_parentheses,
    substitute_column_mapping,
)
from databricks_labs_dqx_app.backend.spark_error_hints import DATETIME_UNIT_HINT
from databricks_labs_dqx_app.backend.sql_executor import SqlStatementError

_TABLE = "main.sales.orders"
# Warehouse messages quote the statement's literals; none of this may reach a response.
_SECRET_LITERAL = "customer-4711"


def _analysis_error(error_class: str | None) -> SqlStatementError:
    prefix = f"[{error_class}] " if error_class else ""
    return SqlStatementError(
        f"SQL query failed: {prefix}cannot analyse '{_SECRET_LITERAL}'\nSQL: SELECT 1",
        "42703",
        error_class=error_class,
    )


@pytest.fixture
def service(sql_executor_mock: MagicMock) -> RowFilterValidationService:
    return RowFilterValidationService(sql=sql_executor_mock)


class TestService:
    @pytest.mark.asyncio
    async def test_filter_spark_can_analyse_is_valid(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.return_value = []

        check = await service.validate(table_fqn=_TABLE, row_filter="region = 'EU'")

        assert check == RowFilterCheck(status="valid")
        probe = sql_executor_mock.query.call_args.args[0]
        assert probe == "SELECT 1 FROM `main`.`sales`.`orders` WHERE (region = 'EU'\n) LIMIT 0"

    @pytest.mark.asyncio
    async def test_quoted_date_unit_is_invalid_with_the_runner_hint(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        # The filter probe fails; the table-only probe that follows succeeds.
        sql_executor_mock.query.side_effect = [_analysis_error("INVALID_PARAMETER_VALUE.DATETIME_UNIT"), []]

        check = await service.validate(table_fqn=_TABLE, row_filter="order_date >= dateadd('year', -3, current_date())")

        assert check == RowFilterCheck(
            status="invalid",
            reason="analysis_error",
            error_class="INVALID_PARAMETER_VALUE.DATETIME_UNIT",
            hint=DATETIME_UNIT_HINT,
        )

    @pytest.mark.asyncio
    async def test_missing_column_is_invalid_without_a_hint(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.side_effect = [_analysis_error("UNRESOLVED_COLUMN.WITH_SUGGESTION"), []]

        check = await service.validate(table_fqn=_TABLE, row_filter="regon = 'EU'")

        assert check.status == "invalid"
        assert check.error_class == "UNRESOLVED_COLUMN.WITH_SUGGESTION"
        assert check.hint is None

    @pytest.mark.asyncio
    async def test_failure_without_an_error_class_is_unknown(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.side_effect = [_analysis_error(None), []]

        check = await service.validate(table_fqn=_TABLE, row_filter="region = 'EU'")

        assert check.status == "invalid"
        assert check.error_class == "UNKNOWN"

    @pytest.mark.asyncio
    async def test_unreadable_table_leaves_the_filter_unverified(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.side_effect = [
            _analysis_error("TABLE_OR_VIEW_NOT_FOUND"),
            _analysis_error("TABLE_OR_VIEW_NOT_FOUND"),
        ]

        check = await service.validate(table_fqn=_TABLE, row_filter="region = 'EU'")

        assert check == RowFilterCheck(status="unverified", reason="table_unavailable")
        assert sql_executor_mock.query.call_args.args[0] == "SELECT 1 FROM `main`.`sales`.`orders` LIMIT 0"

    @pytest.mark.asyncio
    async def test_slot_placeholders_are_replaced_by_the_mapped_columns(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.return_value = []

        await service.validate(
            table_fqn=_TABLE, row_filter="{{region_col}} = 'EU'", column_mapping={"region_col": "ship_region"}
        )

        assert "(ship_region = 'EU'\n)" in sql_executor_mock.query.call_args.args[0]

    @pytest.mark.asyncio
    async def test_unmapped_placeholder_is_unverified_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        check = await service.validate(table_fqn=_TABLE, row_filter="{{region_col}} = 'EU'")

        assert check == RowFilterCheck(status="unverified", reason="unresolved_placeholder")
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("row_filter", ["1 = 1) OR (DROP TABLE x", "region = 'EU' /* delete */"])
    async def test_unsafe_filter_is_rejected_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock, row_filter: str
    ) -> None:
        with pytest.raises(UnsafeSqlQueryError):
            await service.validate(table_fqn=_TABLE, row_filter=row_filter)
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    async def test_unsafe_mapped_column_is_rejected_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        # Not a plain column reference, so it is rejected before the SQL safety gate even runs.
        with pytest.raises(ValueError):
            await service.validate(
                table_fqn=_TABLE, row_filter="{{c}} > 0", column_mapping={"c": "x) OR (TRUNCATE TABLE y"}
            )
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("table_fqn", ["orders", "main.sales.or`ders", "__sql_check__/cross_table"])
    async def test_non_table_name_is_rejected_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock, table_fqn: str
    ) -> None:
        with pytest.raises(ValueError):
            await service.validate(table_fqn=table_fqn, row_filter="region = 'EU'")
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    async def test_warehouse_failure_propagates(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.side_effect = RuntimeError("SQL query ended in unexpected state CANCELED")

        with pytest.raises(RuntimeError):
            await service.validate(table_fqn=_TABLE, row_filter="region = 'EU'")


class TestRuleFilter:
    """A rule's default filter has no table: it is analysed against a typed NULL column per slot."""

    @pytest.mark.asyncio
    async def test_slots_become_typed_null_columns_named_after_the_slot(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.return_value = []

        check = await service.validate_rule_filter(
            row_filter="{{amount}} > 0 AND {{placed_at}} >= dateadd(YEAR, -1, current_date())",
            slots=[FilterSlot("amount", "numeric"), FilterSlot("placed_at", "temporal")],
        )

        assert check == RowFilterCheck(status="valid")
        assert sql_executor_mock.query.call_args.args[0] == (
            "SELECT 1 FROM (SELECT CAST(NULL AS DOUBLE) AS `amount`, CAST(NULL AS TIMESTAMP) AS `placed_at`)"
            " AS dqx_slots WHERE (`amount` > 0 AND `placed_at` >= dateadd(YEAR, -1, current_date())\n) LIMIT 0"
        )

    @pytest.mark.parametrize(
        ("family", "sql_type"),
        [
            ("numeric", "DOUBLE"),
            ("text", "STRING"),
            ("temporal", "TIMESTAMP"),
            ("boolean", "BOOLEAN"),
            ("any", "STRING"),
        ],
    )
    def test_each_family_has_its_sql_type(self, family: str, sql_type: str) -> None:
        probe = build_slot_probe("{{c}} IS NOT NULL", [FilterSlot("c", family)])

        expected_columns = f"(SELECT CAST(NULL AS {sql_type}) AS `c`) AS dqx_slots"
        assert probe == f"SELECT 1 FROM {expected_columns} WHERE (`c` IS NOT NULL\n) LIMIT 0"

    def test_filter_without_slots_runs_over_one_row(self) -> None:
        assert build_slot_probe("current_date() > DATE'2020-01-01'", []) == (
            "SELECT 1 FROM (SELECT 1) AS dqx_slots WHERE (current_date() > DATE'2020-01-01'\n) LIMIT 0"
        )

    @pytest.mark.asyncio
    async def test_quoted_date_unit_is_invalid_with_the_runner_hint(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.side_effect = _analysis_error("INVALID_PARAMETER_VALUE.DATETIME_UNIT")

        check = await service.validate_rule_filter(
            row_filter="{{d}} >= dateadd('year', -3, current_date())", slots=[FilterSlot("d", "temporal")]
        )

        assert check == RowFilterCheck(
            status="invalid",
            reason="analysis_error",
            error_class="INVALID_PARAMETER_VALUE.DATETIME_UNIT",
            hint=DATETIME_UNIT_HINT,
        )
        # No table to fall back on: only the one probe runs.
        sql_executor_mock.query.assert_called_once()

    @pytest.mark.asyncio
    async def test_unknown_function_is_invalid_without_a_hint(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.side_effect = _analysis_error("UNRESOLVED_ROUTINE")

        check = await service.validate_rule_filter(row_filter="no_such_fn({{c}})", slots=[FilterSlot("c", "text")])

        assert check == RowFilterCheck(status="invalid", reason="analysis_error", error_class="UNRESOLVED_ROUTINE")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("error_class", ["UNRESOLVED_COLUMN", "UNRESOLVED_COLUMN.WITH_SUGGESTION"])
    async def test_column_that_is_not_a_slot_is_unverified_not_invalid(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock, error_class: str
    ) -> None:
        # A rule may filter on a column its tables have; with no table, that can't be judged.
        sql_executor_mock.query.side_effect = _analysis_error(error_class)

        check = await service.validate_rule_filter(
            row_filter="is_active AND {{c}} > 0", slots=[FilterSlot("c", "numeric")]
        )

        assert check == RowFilterCheck(status="unverified", reason="undeclared_column")

    @pytest.mark.asyncio
    async def test_unbound_parameter_is_unverified_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        check = await service.validate_rule_filter(
            row_filter="{{c}} > {{min_value}}", slots=[FilterSlot("c", "numeric")]
        )

        assert check == RowFilterCheck(status="unverified", reason="unresolved_placeholder")
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    async def test_unsafe_filter_is_rejected_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        with pytest.raises(UnsafeSqlQueryError):
            await service.validate_rule_filter(row_filter="{{c}} = 1) OR (DROP TABLE x", slots=[FilterSlot("c", "any")])
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("slot_name", ["bad`name", "line\nbreak"])
    async def test_unusable_slot_name_is_rejected_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock, slot_name: str
    ) -> None:
        with pytest.raises(ValueError):
            await service.validate_rule_filter(row_filter="{{c}} > 0", slots=[FilterSlot(slot_name, "any")])
        sql_executor_mock.query.assert_not_called()


def test_substitution_keeps_unmapped_placeholders() -> None:
    assert substitute_column_mapping("{{a}} > {{b}}", {"a": "amount"}) == "amount > {{b}}"


def test_multi_column_mapping_substitutes_like_the_materializer() -> None:
    row_filter = "coalesce({{cols}}) IS NOT NULL"
    group = {"cols": " ship_region ,  bill_region ,"}
    version = RuleVersion(
        rule_id="r1",
        version=1,
        definition=RuleDefinition.model_validate(
            {
                "body": {"predicate": "{{cols}} IS NOT NULL"},
                "slots": [{"name": "cols", "family": "any", "position": 0, "cardinality": "many"}],
                "filter": row_filter,
            }
        ),
        user_metadata={},
    )
    settings = create_autospec(AppSettingsService, instance=True)
    settings.get_label_definitions.return_value = []
    settings.get_pass_threshold_enabled.return_value = False
    materialized, _ = render_check(
        mode="sql",
        version=version,
        group=group,
        effective_severity="High",
        per_application_tags={},
        registry_rule_id="r1",
        registry_version=1,
        applied_rule_id="ar1",
        app_settings=settings,
    )

    assert substitute_column_mapping(row_filter, group) == "coalesce(ship_region, bill_region) IS NOT NULL"
    assert substitute_column_mapping(row_filter, group) == materialized["filter"]


@pytest.mark.parametrize(
    "column",
    ["a) OR (1=1", "a OR 1=1", "x -- comment", "order date", "1st", "`quoted`", "a.", ""],
)
def test_mapped_column_that_is_not_a_plain_reference_is_rejected(column: str) -> None:
    with pytest.raises(ValueError):
        substitute_column_mapping("{{c}} > 0", {"c": column})


def test_dotted_mapped_column_is_kept() -> None:
    assert substitute_column_mapping("{{c}} > 0", {"c": "address.zip_code"}) == "address.zip_code > 0"


@pytest.mark.parametrize(
    "row_filter",
    [
        "region = 'a)b'",
        "region = 'it''s (open'",
        "`odd)name` = 1",
        "region = 'EU' -- closes ) in a comment",
        "region = 'EU' /* ) */",
        "(a = 1) AND (b = 2)",
        "(region = '(open') AND coalesce(a, 0) > 1",
        # Spark nests block comments, so all of this after "a = 1" is one comment.
        "a = 1 /* /* */ ) OR (1=1 */",
    ],
)
def test_parentheses_inside_literals_identifiers_and_comments_are_ignored(row_filter: str) -> None:
    assert has_unbalanced_parentheses(row_filter) is False


@pytest.mark.parametrize(
    "row_filter",
    [
        "1=1) OR (1=1",
        "a = 1)",
        ") OR (",
        "(a = 1)) OR ((b = 2)",
        # A raw literal has no backslash escape, so r'\' ends at its second quote, as in Spark.
        r"x = r'\' ) OR (1=1 -- '",
        r'x = R"\" ) OR (1=1 -- "',
        # Spark ends a line comment at a carriage return.
        "a = 1 -- note\r) OR (1=1",
        # A parenthesis left open can't parse either.
        "({{col}} > 0",
        "(a = 1",
        "((a = 1)",
        "a IN (1, 2 -- )",
        # The ")" sits inside a nested block comment, so the "(" stays open.
        "(a = 1 /* /* */ ) */",
    ],
)
def test_unbalanced_parentheses_are_detected(row_filter: str) -> None:
    assert has_unbalanced_parentheses(row_filter) is True


class TestSingleExpression:
    """The runner parses a filter as one expression; one whose parentheses don't pair up is not."""

    @pytest.mark.asyncio
    async def test_table_filter_closing_the_wrapper_is_invalid_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        check = await service.validate(table_fqn=_TABLE, row_filter="1=1) OR (1=1")

        assert check == RowFilterCheck(status="invalid", reason="unbalanced_parentheses")
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("row_filter", ["{{c}} = 1) OR (1=1", "({{c}} > 0"])
    async def test_rule_filter_with_unbalanced_parentheses_is_invalid_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock, row_filter: str
    ) -> None:
        check = await service.validate_rule_filter(row_filter=row_filter, slots=[FilterSlot("c", "any")])

        assert check == RowFilterCheck(status="invalid", reason="unbalanced_parentheses")
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    @pytest.mark.parametrize("row_filter", ["region = 'a) OR (b'", "`a)b` = 1"])
    async def test_parenthesis_in_a_literal_or_quoted_name_still_probes(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock, row_filter: str
    ) -> None:
        sql_executor_mock.query.return_value = []

        check = await service.validate(table_fqn=_TABLE, row_filter=row_filter)

        assert check == RowFilterCheck(status="valid")
        sql_executor_mock.query.assert_called_once()

    @pytest.mark.asyncio
    async def test_mapped_column_that_breaks_out_is_rejected_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        with pytest.raises(ValueError):
            await service.validate(table_fqn=_TABLE, row_filter="{{c}} > 0", column_mapping={"c": "a) OR (1=1"})
        sql_executor_mock.query.assert_not_called()


@pytest.fixture
def validation_service() -> MagicMock:
    return create_autospec(RowFilterValidationService, instance=True)


@pytest.fixture
def app_settings() -> MagicMock:
    settings = create_autospec(AppSettingsService, instance=True)
    settings.get_sql_warehouse_id.return_value = "wh-1"
    return settings


@pytest.fixture
def registry() -> MagicMock:
    return _registry_with_versions(1, {1: ("{{r}} = 'EU'", ("r",))})


def _body(row_filter: str | None = None) -> RowFilterValidationIn:
    return RowFilterValidationIn(
        table_fqn=_TABLE, rule_id="r1", row_filter=row_filter, column_mappings=[{"r": "region"}]
    )


class TestRoute:
    @pytest.mark.asyncio
    async def test_valid_filter(
        self, validation_service: MagicMock, app_settings: MagicMock, registry: MagicMock
    ) -> None:
        validation_service.validate_applied_rule.return_value = RowFilterCheck(status="valid")

        out = await validate_row_filter(_body(), validation_service, app_settings, registry)

        assert out.status == "valid"
        assert out.error_class is None

    @pytest.mark.asyncio
    async def test_invalid_filter_returns_class_and_hint_only(
        self, validation_service: MagicMock, app_settings: MagicMock, registry: MagicMock
    ) -> None:
        validation_service.validate_applied_rule.return_value = RowFilterCheck(
            status="invalid",
            reason="analysis_error",
            error_class="INVALID_PARAMETER_VALUE.DATETIME_UNIT",
            hint=DATETIME_UNIT_HINT,
        )

        out = await validate_row_filter(_body(f"id = '{_SECRET_LITERAL}'"), validation_service, app_settings, registry)

        assert out.status == "invalid"
        assert out.reason == "analysis_error"
        assert out.error_class == "INVALID_PARAMETER_VALUE.DATETIME_UNIT"
        assert out.hint == DATETIME_UNIT_HINT
        assert _SECRET_LITERAL not in out.model_dump_json()

    @pytest.mark.asyncio
    async def test_unverified_filter(
        self, validation_service: MagicMock, app_settings: MagicMock, registry: MagicMock
    ) -> None:
        validation_service.validate_applied_rule.return_value = RowFilterCheck(
            status="unverified", reason="table_unavailable"
        )

        out = await validate_row_filter(_body(), validation_service, app_settings, registry)

        assert out.status == "unverified"
        assert out.reason == "table_unavailable"

    @pytest.mark.asyncio
    async def test_unsafe_filter_is_reported_invalid(
        self, validation_service: MagicMock, app_settings: MagicMock, registry: MagicMock
    ) -> None:
        validation_service.validate_applied_rule.side_effect = UnsafeSqlQueryError("prohibited")

        out = await validate_row_filter(_body(), validation_service, app_settings, registry)

        assert out.status == "invalid"
        assert out.reason == "unsafe_sql"
        assert out.error_class is None

    @pytest.mark.asyncio
    async def test_bad_table_name_is_400_without_echoing_it(
        self, validation_service: MagicMock, app_settings: MagicMock, registry: MagicMock
    ) -> None:
        validation_service.validate_applied_rule.side_effect = ValueError("Invalid fully qualified name: 'evil'")

        with pytest.raises(HTTPException) as exc:
            await validate_row_filter(_body(), validation_service, app_settings, registry)

        assert exc.value.status_code == 400
        assert "evil" not in exc.value.detail

    @pytest.mark.asyncio
    async def test_warehouse_failure_is_502_without_raw_text(
        self, validation_service: MagicMock, app_settings: MagicMock, registry: MagicMock
    ) -> None:
        validation_service.validate_applied_rule.side_effect = RuntimeError(f"timed out on '{_SECRET_LITERAL}'")

        with pytest.raises(HTTPException) as exc:
            await validate_row_filter(_body(), validation_service, app_settings, registry)

        assert exc.value.status_code == 502
        assert _SECRET_LITERAL not in exc.value.detail

    @pytest.mark.asyncio
    async def test_no_warehouse_is_503_without_a_check(
        self,
        validation_service: MagicMock,
        app_settings: MagicMock,
        registry: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        app_settings.get_sql_warehouse_id.return_value = ""
        monkeypatch.delenv("DATABRICKS_WAREHOUSE_ID", raising=False)
        monkeypatch.delenv("DATABRICKS_SQL_WAREHOUSE_ID", raising=False)

        with pytest.raises(HTTPException) as exc:
            await validate_row_filter(_body(), validation_service, app_settings, registry)

        assert exc.value.status_code == 503
        validation_service.validate_applied_rule.assert_not_called()

    @pytest.mark.asyncio
    async def test_a_rule_with_no_filter_is_not_applicable_even_without_a_warehouse(
        self,
        validation_service: MagicMock,
        app_settings: MagicMock,
        monkeypatch: pytest.MonkeyPatch,
    ) -> None:
        app_settings.get_sql_warehouse_id.return_value = ""
        monkeypatch.delenv("DATABRICKS_WAREHOUSE_ID", raising=False)
        monkeypatch.delenv("DATABRICKS_SQL_WAREHOUSE_ID", raising=False)
        registry = _registry_with_versions(1, {1: ("", ())})

        out = await validate_row_filter(_body(), validation_service, app_settings, registry)

        assert (out.status, out.reason) == ("valid", "not_applicable")
        validation_service.validate_applied_rule.assert_not_called()

    @pytest.mark.asyncio
    async def test_without_a_table_the_rule_filter_is_checked_against_its_slots(
        self, validation_service: MagicMock, app_settings: MagicMock, registry: MagicMock
    ) -> None:
        validation_service.validate_rule_filter.return_value = RowFilterCheck(
            status="invalid",
            reason="analysis_error",
            error_class="INVALID_PARAMETER_VALUE.DATETIME_UNIT",
            hint=DATETIME_UNIT_HINT,
        )
        body = RowFilterValidationIn(
            row_filter=f"{{{{d}}}} > dateadd('year', -1, DATE'{_SECRET_LITERAL}')",
            slots=[RowFilterSlotIn(name="d", family="temporal")],
        )

        out = await validate_row_filter(body, validation_service, app_settings, registry)

        assert out.status == "invalid"
        assert out.error_class == "INVALID_PARAMETER_VALUE.DATETIME_UNIT"
        assert out.hint == DATETIME_UNIT_HINT
        assert _SECRET_LITERAL not in out.model_dump_json()
        validation_service.validate_applied_rule.assert_not_called()
        validation_service.validate_rule_filter.assert_awaited_once_with(
            row_filter=body.row_filter, slots=[FilterSlot(name="d", family="temporal")]
        )

    @pytest.mark.asyncio
    async def test_unsafe_rule_filter_is_reported_invalid(
        self, validation_service: MagicMock, app_settings: MagicMock, registry: MagicMock
    ) -> None:
        validation_service.validate_rule_filter.side_effect = UnsafeSqlQueryError("prohibited")

        out = await validate_row_filter(
            RowFilterValidationIn(row_filter="x"), validation_service, app_settings, registry
        )

        assert (out.status, out.reason) == ("invalid", "unsafe_sql")

    @pytest.mark.asyncio
    async def test_bad_slot_name_is_400_without_echoing_it(
        self, validation_service: MagicMock, app_settings: MagicMock, registry: MagicMock
    ) -> None:
        validation_service.validate_rule_filter.side_effect = ValueError("Invalid identifier: 'evil'")

        with pytest.raises(HTTPException) as exc:
            await validate_row_filter(RowFilterValidationIn(row_filter="x"), validation_service, app_settings, registry)

        assert exc.value.status_code == 400
        assert "evil" not in exc.value.detail

    @pytest.mark.asyncio
    async def test_mapped_column_that_breaks_out_is_400_and_never_queried(
        self,
        service: RowFilterValidationService,
        sql_executor_mock: MagicMock,
        app_settings: MagicMock,
        registry: MagicMock,
    ) -> None:
        registry = _registry_with_versions(1, {1: ("{{c}} > 0", ("c",))})
        body = RowFilterValidationIn(table_fqn=_TABLE, rule_id="r1", column_mappings=[{"c": "a) OR (1=1"}])

        with pytest.raises(HTTPException) as exc:
            await validate_row_filter(body, service, app_settings, registry)

        assert exc.value.status_code == 400
        assert "1=1" not in exc.value.detail
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    async def test_filter_closing_the_wrapper_is_reported_as_unbalanced(
        self,
        service: RowFilterValidationService,
        sql_executor_mock: MagicMock,
        app_settings: MagicMock,
        registry: MagicMock,
    ) -> None:
        out = await validate_row_filter(_body("1=1) OR (1=1"), service, app_settings, registry)

        assert (out.status, out.reason, out.error_class) == ("invalid", "unbalanced_parentheses", None)
        sql_executor_mock.query.assert_not_called()

    def test_mapping_groups_are_capped(self) -> None:
        with pytest.raises(ValidationError):
            RowFilterValidationIn(table_fqn=_TABLE, rule_id="r1", column_mappings=[{f"s{i}": "c" for i in range(201)}])
        with pytest.raises(ValidationError):
            RowFilterValidationIn(table_fqn=_TABLE, rule_id="r1", column_mappings=[{"s": "c"}] * 201)


def _definition(row_filter: str | None, slots: tuple[str, ...] = ()) -> RuleDefinition:
    return RuleDefinition.model_validate(
        {
            "body": {"predicate": "1 = 1"},
            "slots": [{"name": n, "family": "any", "position": i, "cardinality": "one"} for i, n in enumerate(slots)],
            "filter": row_filter,
        }
    )


class TestAppliedRule:
    """An applied rule's filter is checked as the materializer renders it: its override, else the version's."""

    @pytest.mark.asyncio
    async def test_the_given_versions_filter_is_checked_when_inherited(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.return_value = []

        check = await service.validate_applied_rule(
            table_fqn=_TABLE, definition=_definition("year > 2000"), row_filter=None, column_mappings=[]
        )

        assert check == RowFilterCheck(status="valid")
        assert "(year > 2000\n)" in sql_executor_mock.query.call_args.args[0]

    @pytest.mark.asyncio
    async def test_the_override_wins_over_the_versions_filter(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.return_value = []

        await service.validate_applied_rule(
            table_fqn=_TABLE, definition=_definition("year > 2000"), row_filter="region = 'EU'", column_mappings=[]
        )

        assert "(region = 'EU'\n)" in sql_executor_mock.query.call_args.args[0]

    @pytest.mark.asyncio
    async def test_no_filter_is_not_applicable_without_a_query(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        check = await service.validate_applied_rule(
            table_fqn=_TABLE, definition=_definition(None), row_filter=None, column_mappings=[]
        )

        assert check == RowFilterCheck(status="valid", reason="not_applicable")
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    async def test_groups_mapping_the_named_slots_alike_are_checked_once(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.return_value = []
        groups = [{"r": "region", "c": "amount"}, {"r": "region", "c": "price"}, {"c": "qty"}]

        check = await service.validate_applied_rule(
            table_fqn=_TABLE,
            definition=_definition("{{r}} = 'EU'", ("r", "c")),
            row_filter=None,
            column_mappings=groups,
        )

        assert check == RowFilterCheck(status="valid")
        sql_executor_mock.query.assert_called_once()
        assert "(region = 'EU'\n)" in sql_executor_mock.query.call_args.args[0]

    @pytest.mark.asyncio
    async def test_a_rule_with_slots_and_no_mapping_is_not_applicable(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        check = await service.validate_applied_rule(
            table_fqn=_TABLE, definition=_definition("{{r}} = 'EU'", ("r",)), row_filter=None, column_mappings=[]
        )

        assert check == RowFilterCheck(status="valid", reason="not_applicable")
        sql_executor_mock.query.assert_not_called()

    @pytest.mark.asyncio
    async def test_the_first_invalid_group_is_reported(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.side_effect = [[], _analysis_error("UNRESOLVED_COLUMN.WITH_SUGGESTION"), []]

        check = await service.validate_applied_rule(
            table_fqn=_TABLE,
            definition=_definition("{{r}} = 'EU'", ("r",)),
            row_filter=None,
            column_mappings=[{"r": "region"}, {"r": "regoin"}],
        )

        assert (check.status, check.error_class) == ("invalid", "UNRESOLVED_COLUMN.WITH_SUGGESTION")

    @pytest.mark.asyncio
    async def test_an_unreadable_table_stops_after_the_first_group(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        sql_executor_mock.query.side_effect = [_analysis_error("TABLE_OR_VIEW_NOT_FOUND"), _analysis_error(None)]

        check = await service.validate_applied_rule(
            table_fqn=_TABLE,
            definition=_definition("{{r}} = 'EU'", ("r",)),
            row_filter=None,
            column_mappings=[{"r": "region"}, {"r": "zone"}, {"r": "area"}],
        )

        assert check == RowFilterCheck(status="unverified", reason="table_unavailable")
        # The filter probe and the bare-table probe for the first group only.
        assert sql_executor_mock.query.call_count == 2

    @pytest.mark.asyncio
    async def test_unbalanced_parentheses_in_the_versions_filter_are_invalid(
        self, service: RowFilterValidationService, sql_executor_mock: MagicMock
    ) -> None:
        check = await service.validate_applied_rule(
            table_fqn=_TABLE, definition=_definition("(year > 2000"), row_filter=None, column_mappings=[]
        )

        assert check == RowFilterCheck(status="invalid", reason="unbalanced_parentheses")
        sql_executor_mock.query.assert_not_called()


def _registry_with_versions(live_version: int, versions: dict[int, tuple[str, tuple[str, ...]]]) -> MagicMock:
    """A registry whose rule r1 is at *live_version*, with a (filter, slots) snapshot per published version."""
    registry = create_autospec(RegistryService, instance=True)
    registry.get_rule.return_value = RegistryRule(
        rule_id="r1",
        mode="dqx_native",
        status="approved",
        version=live_version,
        # The live definition can differ from every snapshot: an approved rule is edited in place.
        definition=_definition("live_edit = 1"),
        user_metadata={},
    )
    registry.get_version.side_effect = lambda rule_id, version: (
        RuleVersion(rule_id=rule_id, version=version, definition=_definition(*versions[version]))
        if version in versions
        else None
    )
    return registry


class TestAppliedRuleRoute:
    """The route resolves the version an application runs, as the materializer does, before checking it."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("pinned_version", "expected_predicate"),
        [(1, "(amount > 0\n)"), (2, "(price < 9\n)"), (None, "(price < 9\n)")],
    )
    async def test_the_pinned_or_current_versions_filter_and_slots_are_probed(
        self,
        service: RowFilterValidationService,
        sql_executor_mock: MagicMock,
        app_settings: MagicMock,
        pinned_version: int | None,
        expected_predicate: str,
    ) -> None:
        sql_executor_mock.query.return_value = []
        # v1 and v2 differ in both filter and slots; the rule's live definition differs from both.
        registry = _registry_with_versions(2, {1: ("{{a}} > 0", ("a",)), 2: ("{{b}} < 9", ("b",))})
        body = RowFilterValidationIn(
            table_fqn=_TABLE,
            rule_id="r1",
            pinned_version=pinned_version,
            column_mappings=[{"a": "amount", "b": "price"}],
        )

        out = await validate_row_filter(body, service, app_settings, registry)

        assert out.status == "valid"
        sql_executor_mock.query.assert_called_once()
        assert expected_predicate in sql_executor_mock.query.call_args.args[0]

    @pytest.mark.asyncio
    async def test_a_missing_version_is_404_and_never_checked(
        self, validation_service: MagicMock, app_settings: MagicMock
    ) -> None:
        registry = _registry_with_versions(2, {2: ("year > 2020", ())})
        body = RowFilterValidationIn(table_fqn=_TABLE, rule_id="r1", pinned_version=1)

        with pytest.raises(HTTPException) as exc:
            await validate_row_filter(body, validation_service, app_settings, registry)

        assert exc.value.status_code == 404
        validation_service.validate_applied_rule.assert_not_called()

    @pytest.mark.asyncio
    async def test_not_applicable_is_valid_with_its_own_message(
        self, validation_service: MagicMock, app_settings: MagicMock
    ) -> None:
        validation_service.validate_applied_rule.return_value = RowFilterCheck(status="valid", reason="not_applicable")
        registry = _registry_with_versions(1, {1: ("year > 2000", ())})

        out = await validate_row_filter(
            RowFilterValidationIn(table_fqn=_TABLE, rule_id="r1"), validation_service, app_settings, registry
        )

        assert (out.status, out.reason) == ("valid", "not_applicable")
        assert "no filter" in out.message


@pytest.mark.parametrize(
    "fields",
    [{"rule_id": "r1"}, {"table_fqn": _TABLE}, {"table_fqn": _TABLE, "rule_id": "r1", "pinned_version": 0}],
)
def test_request_needs_a_filter_source(fields: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        RowFilterValidationIn.model_validate(fields)
