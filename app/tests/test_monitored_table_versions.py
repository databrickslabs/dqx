"""Tests for :class:`MonitoredTableVersionService` — the Data Products Task 2
version freeze service.

Drives the service against a spec-bound ``SqlExecutor`` mock (dialect
helpers wired like the materializer's ``sql`` fixture, ``query`` given a
per-test dispatcher keyed on the emitted SQL) plus mocked
``MonitoredTableService`` / ``RulesCatalogService`` / ``Materializer`` so no
Spark or workspace is needed. Asserts the freeze/re-freeze SQL and —
critically — that a frozen snapshot references ONLY the binding's own
approved rows (scoped by ``applied_rule_id``), excluding directly-authored
non-registry approved rules on the same ``table_fqn``.

The snapshot is REFERENCE-based: freeze stores ``state_json.rule_refs``
(applied-rule id + RESOLVED registry version + mapping) rather than a copy
of the rendered rule set, and :meth:`get_checks` reconstructs the runner
payload by re-rendering those references through the ``Materializer``.
"""

import json
from unittest.mock import create_autospec

import pytest

from databricks_labs_dqx_app.backend.registry_models import AppliedRule, MonitoredTable
from databricks_labs_dqx_app.backend.services.materializer import Materializer
from databricks_labs_dqx_app.backend.services.monitored_table_service import (
    AppliedRuleSummary,
    MonitoredTableDetail,
    MonitoredTableService,
)
from databricks_labs_dqx_app.backend.services.monitored_table_versions import (
    MonitoredTableVersionService,
    compare_checks,
)
from databricks_labs_dqx_app.backend.services.rules_catalog_service import RulesCatalogService

_TABLES = "dqx_test.dqx_app_test.dq_monitored_tables"
_VERSIONS = "dqx_test.dqx_app_test.dq_monitored_table_versions"
_APPLIED = "dqx_test.dqx_app_test.dq_applied_rules"
_QUALITY = "dqx_test.dqx_app_test.dq_resolved_rules"


@pytest.fixture
def sql(sql_executor_mock):
    sql_executor_mock.dialect = "delta"
    sql_executor_mock.fqn.side_effect = lambda t: f"dqx_test.dqx_app_test.{t}"
    sql_executor_mock.q.side_effect = lambda i: f"`{i}`"
    sql_executor_mock.json_literal_expr.side_effect = lambda j: f"parse_json('{j}')"
    sql_executor_mock.select_json_text.side_effect = lambda c: f"to_json({c})"
    sql_executor_mock.ts_text.side_effect = lambda c: f"CAST({c} AS STRING)"
    sql_executor_mock.query.return_value = []
    return sql_executor_mock


@pytest.fixture
def monitored_tables():
    return create_autospec(MonitoredTableService, instance=True)


@pytest.fixture
def rules_catalog():
    return create_autospec(RulesCatalogService, instance=True)


@pytest.fixture
def materializer():
    return create_autospec(Materializer, instance=True)


@pytest.fixture
def service(sql, monitored_tables, rules_catalog, materializer):
    return MonitoredTableVersionService(
        sql=sql,
        monitored_tables=monitored_tables,
        rules_catalog=rules_catalog,
        materializer=materializer,
    )


def _check(applied_rule_id: str | None, column: str, registry_version: str = "1") -> dict:
    """A materialized check dict shaped like ``get_approved_checks_for_table`` output."""
    user_metadata: dict[str, str] = {"registry_rule_id": "r1", "registry_version": registry_version}
    if applied_rule_id is not None:
        user_metadata["applied_rule_id"] = applied_rule_id
    return {
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": column}},
        "user_metadata": user_metadata,
    }


def _detail(
    applied_ids: list[str], table_fqn: str = "cat.schema.customers", status: str = "approved"
) -> MonitoredTableDetail:
    table = MonitoredTable(binding_id="b1", table_fqn=table_fqn, status=status)
    summaries = [
        AppliedRuleSummary(
            applied_rule=AppliedRule(id=aid, binding_id="b1", rule_id="r1", column_mapping=[{"column": aid}]),
            rule_name="Not Null",
            rule_dimension="Completeness",
            rule_severity="High",
        )
        for aid in applied_ids
    ]
    return MonitoredTableDetail(table=table, applied_rules=summaries)


def _dispatch(sql, mapping: dict[str, list]):
    """Wire ``sql.query`` to return the first mapping entry whose key is a SQL substring."""

    def _fn(query: str, **_kwargs):
        for needle, result in mapping.items():
            if needle in query:
                return result
        return []

    sql.query.side_effect = _fn


# ---------------------------------------------------------------------------
# freeze_new_version
# ---------------------------------------------------------------------------


class TestFreezeNewVersion:
    def test_bumps_version_and_freezes_scoped_refs(self, service, sql, monitored_tables, rules_catalog):
        monitored_tables.get.return_value = _detail(["ar1", "ar2"])
        # Table's approved rows include a directly-authored (non-registry) rule
        # on the same table_fqn — it must NOT be referenced by the snapshot.
        rules_catalog.get_approved_checks_for_table.return_value = [
            _check("ar1", "id"),
            _check("ar2", "name"),
            _check(None, "hand_authored"),  # direct rule, no applied_rule_id
        ]
        # The dispatch keys used to spell out the exact projection — but the
        # ``version`` column is now identifier-quoted (\`version\` on Delta) by
        # the CRUD-builder shortcuts. Match on the FROM clause instead so
        # dialect-specific quoting doesn't leak into the test contract.
        _dispatch(sql, {f"FROM {_TABLES}": [["1"]]})

        new_version = service.freeze_new_version("b1", "alice@x")

        assert new_version == 2
        exec_sqls = [c.args[0] for c in sql.execute.call_args_list]
        assert any(f"UPDATE {_TABLES} SET" in s and "= 2" in s and "`version`" in s for s in exec_sqls)
        assert any(f"INSERT INTO {_VERSIONS}" in s and "checks_json" not in s for s in exec_sqls)
        # frozen state carries references to ONLY the binding's own applied rules
        state = json.loads(sql.json_literal_expr.call_args_list[0].args[0])
        ref_ids = {r["applied_rule_id"] for r in state["rule_refs"]}
        assert ref_ids == {"ar1", "ar2"}
        assert all(r["registry_version"] == 1 for r in state["rule_refs"])
        # cached rendered count = the scoped approved checks (excludes the direct rule)
        assert state["check_count"] == 2

    def test_ref_carries_per_rule_pass_threshold(self, service, sql, monitored_tables, rules_catalog):
        # The frozen ref must record pass_threshold (incl. a literal 0) so an
        # approved-version run re-renders with the intended per-rule threshold
        # rather than the admin default. Pair with
        # TestGetChecks.test_pass_threshold_zero_round_trips_through_ref.
        detail = _detail(["ar1"])
        detail.applied_rules[0].applied_rule.pass_threshold = 0
        monitored_tables.get.return_value = detail
        rules_catalog.get_approved_checks_for_table.return_value = [_check("ar1", "id")]
        _dispatch(sql, {f"FROM {_TABLES}": [["0"]]})

        service.freeze_new_version("b1", "alice@x")

        state = json.loads(sql.json_literal_expr.call_args_list[0].args[0])
        assert state["rule_refs"][0]["pass_threshold"] == 0

    def test_ref_carries_per_application_row_filter(self, service, sql, monitored_tables, rules_catalog):
        # The applied row filter replaces the rule's default filter at render time, so the
        # frozen ref must record it; otherwise an approved-version run re-renders with the default.
        detail = _detail(["ar1", "ar2"])
        detail.applied_rules[0].applied_rule.row_filter = "region = 'EU'"
        monitored_tables.get.return_value = detail
        rules_catalog.get_approved_checks_for_table.return_value = [_check("ar1", "id"), _check("ar2", "name")]
        _dispatch(sql, {f"FROM {_TABLES}": [["0"]]})

        service.freeze_new_version("b1", "alice@x")

        refs = {
            r["applied_rule_id"]: r for r in json.loads(sql.json_literal_expr.call_args_list[0].args[0])["rule_refs"]
        }
        assert refs["ar1"]["row_filter"] == "region = 'EU'"
        assert refs["ar2"]["row_filter"] is None

    def test_state_json_carries_applied_rule_display_metadata(self, service, sql, monitored_tables, rules_catalog):
        monitored_tables.get.return_value = _detail(["ar1"])
        rules_catalog.get_approved_checks_for_table.return_value = [_check("ar1", "id")]
        _dispatch(sql, {f"FROM {_TABLES}": [["0"]]})

        service.freeze_new_version("b1", "alice@x")

        state = json.loads(sql.json_literal_expr.call_args_list[0].args[0])
        assert len(state["applied_rules"]) == 1
        entry = state["applied_rules"][0]
        assert entry["applied_rule_id"] == "ar1"
        assert entry["rule_id"] == "r1"
        assert entry["rule_name"] == "Not Null"
        assert entry["registry_version"] == 1
        assert entry["column_mapping"] == [{"column": "ar1"}]

    def test_first_approval_freezes_v1(self, service, sql, monitored_tables, rules_catalog):
        monitored_tables.get.return_value = _detail(["ar1"])
        rules_catalog.get_approved_checks_for_table.return_value = [_check("ar1", "id")]
        _dispatch(sql, {f"FROM {_TABLES}": [["0"]]})
        assert service.freeze_new_version("b1", "alice@x") == 1

    def test_missing_binding_raises_lookup_error(self, service, monitored_tables):
        monitored_tables.get.return_value = None
        with pytest.raises(LookupError):
            service.freeze_new_version("missing", "alice@x")


# ---------------------------------------------------------------------------
# refreeze_current
# ---------------------------------------------------------------------------


class TestRefreezeCurrent:
    def test_rewrites_in_place_and_stamps_refrozen_at(self, service, sql, monitored_tables, rules_catalog):
        monitored_tables.get.return_value = _detail(["ar1"])
        rules_catalog.get_approved_checks_for_table.return_value = [_check("ar1", "id")]
        _dispatch(sql, {f"FROM {_TABLES}": [["3"]]})

        service.refreeze_current("b1")

        exec_sqls = [c.args[0] for c in sql.execute.call_args_list]
        # version stays 3, refrozen_at stamped, no INSERT / no version bump on the table.
        # The identifier is now backtick-quoted by the CRUD-builder helpers, so we
        # match on the FROM/SET structure instead of a bare column reference.
        assert any(
            f"UPDATE {_VERSIONS} SET" in s and "`refrozen_at` = now()" in s and "`version` = 3" in s for s in exec_sqls
        )
        assert not any(f"INSERT INTO {_VERSIONS}" in s for s in exec_sqls)
        assert not any(f"UPDATE {_TABLES} SET" in s and "`version`" in s for s in exec_sqls)

    def test_version_zero_is_a_noop(self, service, sql, monitored_tables):
        _dispatch(sql, {f"FROM {_TABLES}": [["0"]]})
        service.refreeze_current("b1")
        sql.execute.assert_not_called()
        monitored_tables.get.assert_not_called()

    def test_refuses_to_overwrite_nonempty_snapshot_with_empty(self, service, sql, monitored_tables, rules_catalog):
        # DATA-LOSS GUARD (B2-27): the binding's approved rows momentarily
        # resolve to nothing (e.g. an upstream re-materialization couldn't
        # re-render a rule against a new version). The re-freeze must KEEP the
        # previous non-empty snapshot rather than emptying its references.
        monitored_tables.get.return_value = _detail(["ar1"])
        rules_catalog.get_approved_checks_for_table.return_value = []  # newly-computed set is empty
        _dispatch(
            sql,
            {
                f"FROM {_TABLES}": [["3"]],
                # previous snapshot has NON-empty references
                f"FROM {_VERSIONS}": [[json.dumps({"rule_refs": [{"applied_rule_id": "ar1"}]})]],
            },
        )

        service.refreeze_current("b1")

        exec_sqls = [c.args[0] for c in sql.execute.call_args_list]
        assert not any(f"UPDATE {_VERSIONS} SET" in s for s in exec_sqls)

    def test_overwrites_when_previous_snapshot_also_empty(self, service, sql, monitored_tables, rules_catalog):
        # The guard is narrow: an empty->empty re-freeze is harmless and must
        # still run (it stamps refrozen_at and refreshes state_json).
        monitored_tables.get.return_value = _detail(["ar1"])
        rules_catalog.get_approved_checks_for_table.return_value = []
        _dispatch(
            sql,
            {
                f"FROM {_TABLES}": [["3"]],
                f"FROM {_VERSIONS}": [[json.dumps({"rule_refs": []})]],  # previous snapshot already empty
            },
        )

        service.refreeze_current("b1")

        exec_sqls = [c.args[0] for c in sql.execute.call_args_list]
        assert any(f"UPDATE {_VERSIONS} SET" in s and "`refrozen_at` = now()" in s for s in exec_sqls)


# ---------------------------------------------------------------------------
# refreeze_for_quality_rule (per-rule approve/reject hook)
# ---------------------------------------------------------------------------


class TestRefreezeForQualityRule:
    def test_resolves_binding_and_refreezes(self, service, sql, monitored_tables, rules_catalog):
        monitored_tables.get.return_value = _detail(["ar1"])
        rules_catalog.get_approved_checks_for_table.return_value = [_check("ar1", "id")]
        _dispatch(
            sql,
            {
                f"FROM {_QUALITY}": [["ar1"]],
                f"FROM {_APPLIED}": [["b1"]],
                f"FROM {_TABLES}": [["2"]],
            },
        )

        assert service.refreeze_for_quality_rule("ar1-0") == "b1"
        exec_sqls = [c.args[0] for c in sql.execute.call_args_list]
        assert any(f"UPDATE {_VERSIONS} SET" in s and "`refrozen_at` = now()" in s for s in exec_sqls)

    def test_direct_rule_without_applied_id_is_skipped(self, service, sql):
        _dispatch(sql, {f"FROM {_QUALITY}": [[None]]})
        assert service.refreeze_for_quality_rule("hand-authored") is None
        sql.execute.assert_not_called()

    def test_unresolvable_binding_is_skipped(self, service, sql):
        _dispatch(
            sql,
            {
                f"FROM {_QUALITY}": [["ar1"]],
                f"FROM {_APPLIED}": [],
            },
        )
        assert service.refreeze_for_quality_rule("ar1-0") is None
        sql.execute.assert_not_called()


# ---------------------------------------------------------------------------
# get_checks / list_versions
# ---------------------------------------------------------------------------


class TestGetChecks:
    def test_reconstructs_checks_from_refs(self, service, sql, materializer):
        state = {
            "rule_refs": [
                {
                    "applied_rule_id": "ar1",
                    "rule_id": "r1",
                    "registry_version": 2,
                    "column_mapping": [{"column": "id"}],
                }
            ],
            "check_count": 1,
        }
        _dispatch(
            sql,
            {
                f"FROM {_VERSIONS}": [[json.dumps(state)]],
                f"FROM {_TABLES}": [["cat.schema.customers"]],
            },
        )
        rendered = [_check("ar1", "id", registry_version="2")]
        materializer.render_applied_checks.return_value = rendered

        result = service.get_checks("b1", 1)

        assert result == rendered
        # re-rendered from the frozen ref, pinned to the RESOLVED registry version
        args = materializer.render_applied_checks.call_args
        assert args.args[0] == "cat.schema.customers"
        applied = args.args[1]
        assert applied[0].id == "ar1"
        assert applied[0].pinned_version == 2

    def test_pass_threshold_zero_round_trips_through_ref(self, service, sql, materializer):
        # Regression: a per-rule pass_threshold of 0 ("never warn") must survive
        # the freeze->reconstruct round-trip. Previously rule_refs omitted
        # pass_threshold and _ref_to_applied never restored it, so an
        # approved-version run re-rendered with pass_threshold=None and the
        # resolver fell through to the admin default (e.g. 70) — silently
        # re-freezing 0% rules at the default on every approved run.
        state = {
            "rule_refs": [
                {
                    "applied_rule_id": "ar1",
                    "rule_id": "r1",
                    "registry_version": 2,
                    "pass_threshold": 0,
                    "column_mapping": [{"column": "id"}],
                }
            ],
            "check_count": 1,
        }
        _dispatch(
            sql,
            {
                f"FROM {_VERSIONS}": [[json.dumps(state)]],
                f"FROM {_TABLES}": [["cat.schema.customers"]],
            },
        )
        materializer.render_applied_checks.return_value = []

        service.get_checks("b1", 1)

        applied = materializer.render_applied_checks.call_args.args[1]
        # literal 0 preserved, not coerced to None (which would resolve to admin default)
        assert applied[0].pass_threshold == 0

    def test_row_filter_round_trips_through_a_freeze(self, service, sql, monitored_tables, rules_catalog, materializer):
        # Regression: the row filter set on an applied rule overrides the rule's default filter, but
        # the frozen snapshot never recorded it, so every run of the approved version used the
        # default filter (a wrong or different filter entered on the table had no effect at all).
        detail = _detail(["ar1"])
        detail.applied_rules[0].applied_rule.row_filter = "order_ts < dateadd(YEAR, -3, current_date())"
        monitored_tables.get.return_value = detail
        rules_catalog.get_approved_checks_for_table.return_value = [_check("ar1", "id")]
        _dispatch(sql, {f"FROM {_TABLES}": [["0"]]})
        service.freeze_new_version("b1", "alice@x")
        frozen_state = json.loads(sql.json_literal_expr.call_args_list[0].args[0])

        _dispatch(
            sql,
            {
                f"FROM {_VERSIONS}": [[json.dumps(frozen_state)]],
                f"FROM {_TABLES}": [["cat.schema.customers"]],
            },
        )
        materializer.render_applied_checks.return_value = []
        service.get_checks("b1", 1)

        applied = materializer.render_applied_checks.call_args.args[1]
        assert applied[0].row_filter == "order_ts < dateadd(YEAR, -3, current_date())"

    @pytest.mark.parametrize("stored", [None, "", "   "])
    def test_no_row_filter_in_ref_is_none(self, service, sql, materializer, stored):
        # A legacy snapshot (no key) or a blank filter reconstructs as None, so the rule's
        # default filter applies.
        ref = {"applied_rule_id": "ar1", "rule_id": "r1", "registry_version": 2, "column_mapping": [{"column": "id"}]}
        if stored is not None:
            ref["row_filter"] = stored
        _dispatch(
            sql,
            {
                f"FROM {_VERSIONS}": [[json.dumps({"rule_refs": [ref]})]],
                f"FROM {_TABLES}": [["cat.schema.customers"]],
            },
        )
        materializer.render_applied_checks.return_value = []

        service.get_checks("b1", 1)

        assert materializer.render_applied_checks.call_args.args[1][0].row_filter is None

    def test_missing_pass_threshold_in_legacy_ref_is_none(self, service, sql, materializer):
        # Snapshots frozen before pass_threshold was recorded carry no such key;
        # reconstruct as None so the resolver falls back to registry/admin default.
        state = {
            "rule_refs": [
                {
                    "applied_rule_id": "ar1",
                    "rule_id": "r1",
                    "registry_version": 2,
                    "column_mapping": [{"column": "id"}],
                }
            ],
        }
        _dispatch(
            sql,
            {
                f"FROM {_VERSIONS}": [[json.dumps(state)]],
                f"FROM {_TABLES}": [["cat.schema.customers"]],
            },
        )
        materializer.render_applied_checks.return_value = []

        service.get_checks("b1", 1)

        applied = materializer.render_applied_checks.call_args.args[1]
        assert applied[0].pass_threshold is None

    def test_missing_snapshot_raises_lookup_error(self, service, sql):
        _dispatch(sql, {f"FROM {_VERSIONS}": []})
        with pytest.raises(LookupError):
            service.get_checks("b1", 9)

    def test_empty_refs_returns_empty_without_rendering(self, service, sql, materializer):
        _dispatch(sql, {f"FROM {_VERSIONS}": [[json.dumps({"rule_refs": []})]]})
        assert service.get_checks("b1", 1) == []
        materializer.render_applied_checks.assert_not_called()


class TestListVersions:
    def test_maps_rows_newest_first_without_checks(self, service, sql):
        _dispatch(
            sql,
            {
                f"FROM {_VERSIONS}": [
                    [
                        "v2",
                        "b1",
                        "2",
                        json.dumps({"applied_rules": []}),
                        "alice@x",
                        "2026-07-07T00:00:00",
                        "2026-07-07T01:00:00",
                    ],
                    ["v1", "b1", "1", json.dumps({"applied_rules": []}), "alice@x", "2026-07-06T00:00:00", None],
                ]
            },
        )
        versions = service.list_versions("b1")
        assert [v.version for v in versions] == [2, 1]
        assert versions[0].checks_json == []  # omitted by the listing
        assert versions[0].refrozen_at is not None
        assert versions[1].refrozen_at is None


class TestBindingsRunningRule:
    """Which tables' served approved versions (current, or pinned by a collection) still run a rule."""

    def test_current_and_pinned_versions_that_reference_the_rule(self, service, sql):
        sql.query.side_effect = [
            # Each table's current version; b3 was never approved.
            [["b1", "2"], ["b2", "1"], ["b3", "0"]],
            # The served versions' snapshots.
            [
                ["b1", "2", json.dumps({"rule_refs": [{"rule_id": "r1"}, {"rule_id": "r2"}]})],
                ["b2", "1", json.dumps({"rule_refs": [{"rule_id": "r2"}]})],
                ["b4", "1", json.dumps({"rule_refs": [{"rule_id": "r1"}]})],  # pinned by a collection
            ],
        ]

        assert service.bindings_running_rule("r1", {("b4", 1)}) == ["b1", "b4"]

        tables_stmt, states_stmt = (c.args[0] for c in sql.query.call_args_list)
        assert f"FROM {_TABLES}" in tables_stmt
        assert "(binding_id = 'b1' AND version = 2)" in states_stmt
        assert "(binding_id = 'b4' AND version = 1)" in states_stmt
        # Only served versions are read: never-approved b3 isn't.
        assert "binding_id = 'b3'" not in states_stmt

    def test_no_served_versions_reads_no_snapshots(self, service, sql):
        sql.query.side_effect = [[]]
        assert service.bindings_running_rule("r1", set()) == []
        assert sql.query.call_count == 1


class TestSnapshotCountsMany:
    def test_resolves_all_pins_in_one_query(self, service, sql):
        sql.query.return_value = [
            [
                "b1",
                "1",
                json.dumps({"rule_refs": [{"applied_rule_id": "ar1"}], "check_count": 2}),
            ],
            [
                "b2",
                "3",
                json.dumps({"rule_refs": [{"applied_rule_id": "ar9"}, {"applied_rule_id": "ar10"}], "check_count": 1}),
            ],
        ]
        result = service.snapshot_counts_many([("b1", 1), ("b2", 3)])
        assert result == {("b1", 1): (1, 2), ("b2", 3): (2, 1)}
        assert sql.query.call_count == 1
        stmt = sql.query.call_args[0][0]
        assert f"FROM {_VERSIONS}" in stmt
        assert "(binding_id = 'b1' AND version = 1)" in stmt
        assert "(binding_id = 'b2' AND version = 3)" in stmt

    def test_missing_snapshot_is_absent_from_result(self, service, sql):
        sql.query.return_value = []
        assert service.snapshot_counts_many([("b1", 9)]) == {}

    def test_empty_pins_short_circuits_without_sql(self, service, sql):
        assert service.snapshot_counts_many([]) == {}
        sql.query.assert_not_called()

    def test_duplicate_pins_are_deduplicated_in_the_predicate(self, service, sql):
        sql.query.return_value = []
        service.snapshot_counts_many([("b1", 1), ("b1", 1)])
        stmt = sql.query.call_args[0][0]
        assert stmt.count("binding_id = 'b1'") == 1


# ---------------------------------------------------------------------------
# changed_since_version
# ---------------------------------------------------------------------------


def _applied(aid: str, **overrides: object) -> AppliedRule:
    fields: dict = {"id": aid, "binding_id": "b1", "rule_id": "r1", "column_mapping": [{"column": aid}]}
    fields.update(overrides)
    return AppliedRule(**fields)


def _frozen_state(applied: list[AppliedRule], *, legacy: bool = False) -> dict:
    """The state_json a freeze writes for *applied* (legacy: no pass_threshold / row_filter / pins recorded)."""
    refs, display = [], []
    for a in applied:
        ref = {
            "applied_rule_id": a.id,
            "rule_id": a.rule_id,
            "registry_version": 1,
            "severity_override": a.severity_override,
            "pass_threshold": a.pass_threshold,
            "row_filter": a.row_filter,
            "column_mapping": a.column_mapping,
            "user_metadata": a.user_metadata,
        }
        entry = {"applied_rule_id": a.id, "rule_id": a.rule_id, "pinned_version": a.pinned_version}
        if legacy:
            ref.pop("pass_threshold")
            ref.pop("row_filter")
            entry.pop("pinned_version")
        refs.append(ref)
        display.append(entry)
    return {"rule_refs": refs, "applied_rules": display, "check_count": len(refs)}


def _live(monitored_tables, applied: list[AppliedRule]) -> None:
    monitored_tables.get.return_value = MonitoredTableDetail(
        table=MonitoredTable(binding_id="b1", table_fqn="cat.schema.customers", status="approved", version=3),
        applied_rules=[
            AppliedRuleSummary(
                applied_rule=a, rule_name="Not Null", rule_dimension="Completeness", rule_severity="High"
            )
            for a in applied
        ],
    )


class TestChangedSinceVersion:
    """A saved edit on an approved table must be detectable even when no check is pending."""

    FROZEN = [_applied("ar1"), _applied("ar2", severity_override="High", pass_threshold=0, pinned_version=2)]

    def _compare(self, service, sql, monitored_tables, live: list[AppliedRule], *, legacy: bool = False) -> bool:
        return self._compare_with(service, sql, monitored_tables, _frozen_state(self.FROZEN, legacy=legacy), live)

    @staticmethod
    def _compare_with(service, sql, monitored_tables, frozen_state: dict, live: list[AppliedRule]) -> bool:
        _dispatch(sql, {f"FROM {_VERSIONS}": [[json.dumps(frozen_state)]]})
        _live(monitored_tables, live)
        return service.changed_since_version("b1", 3)

    def test_unchanged_rules_are_not_a_change(self, service, sql, monitored_tables):
        assert not self._compare(service, sql, monitored_tables, list(self.FROZEN))

    def test_a_removed_rule_is_a_change(self, service, sql, monitored_tables):
        assert self._compare(service, sql, monitored_tables, [self.FROZEN[0]])

    def test_an_added_rule_that_renders_a_check_is_a_change(self, service, sql, monitored_tables, materializer):
        added = _applied("ar3")
        materializer.render_applied_check_rows.return_value = [("ar3-0", "cat.schema.customers", _check("ar3", "ar3"))]
        assert self._compare(service, sql, monitored_tables, [*self.FROZEN, added])
        materializer.render_applied_check_rows.assert_called_once_with("cat.schema.customers", [added])

    @pytest.mark.parametrize(
        ("materialized", "changed"),
        [
            # Added and saved, not submitted: saving doesn't materialize, so no row yet.
            ([], True),
            ([("ar3-0", "pending_approval")], True),
            ([("ar3-0", "draft")], True),
            # Approved with the table: never frozen (it runs on its own), so it must
            # not keep the table reading as edited.
            ([("ar3-0", "approved")], False),
        ],
    )
    def test_a_cross_table_rule_is_a_change_until_its_check_is_approved(
        self, service, sql, monitored_tables, materializer, materialized, changed
    ):
        materializer.render_applied_check_rows.return_value = [
            ("ar3-0", "__sql_check__/orders-count", _check("ar3", "ar3"))
        ]
        monitored_tables.list_materialized_rule_statuses.return_value = materialized
        added = _applied("ar3", column_mapping=[{}])
        assert self._compare(service, sql, monitored_tables, [*self.FROZEN, added]) is changed

    def test_an_applied_rule_that_renders_no_check_is_not_a_change(self, service, sql, monitored_tables, materializer):
        """A version freezes only the rules that produced approved checks. A rule that
        renders none (unpublished or missing registry rule, no column mapping) is in no
        version, so it must not keep the table reading as edited."""
        materializer.render_applied_check_rows.return_value = []
        assert not self._compare(service, sql, monitored_tables, [*self.FROZEN, _applied("ar3", column_mapping=[])])

    def test_nothing_is_rendered_when_every_applied_rule_is_frozen(self, service, sql, monitored_tables, materializer):
        assert not self._compare(service, sql, monitored_tables, list(self.FROZEN))
        materializer.render_applied_check_rows.assert_not_called()

    @pytest.mark.parametrize("entries", ["rule_refs", "applied_rules"])
    @pytest.mark.parametrize(
        "damage",
        [
            lambda items: items.append(dict(items[0])),  # the same applied rule twice
            lambda items: items[0].pop("applied_rule_id"),  # an entry with no id
            lambda items: items.append("ar9"),  # an entry that isn't an object
        ],
        ids=["repeated-id", "missing-id", "not-an-object"],
    )
    def test_a_malformed_snapshot_is_a_change(self, service, sql, monitored_tables, entries, damage):
        """Indexing such a snapshot by applied rule would silently drop entries, hiding a real difference."""
        state = _frozen_state(self.FROZEN)
        damage(state[entries])
        assert self._compare_with(service, sql, monitored_tables, state, list(self.FROZEN))

    @pytest.mark.parametrize("entries", ["rule_refs", "applied_rules"])
    def test_a_snapshot_whose_lists_name_different_rules_is_a_change(self, service, sql, monitored_tables, entries):
        """Without its pin entry, a rule's changed version pin would go unnoticed."""
        state = _frozen_state(self.FROZEN)
        state[entries].pop()
        assert self._compare_with(service, sql, monitored_tables, state, list(self.FROZEN))

    def test_a_legacy_snapshot_without_the_pin_list_is_compared_by_its_references(self, service, sql, monitored_tables):
        state = _frozen_state(self.FROZEN)
        del state["applied_rules"]
        assert not self._compare_with(service, sql, monitored_tables, state, list(self.FROZEN))
        assert self._compare_with(service, sql, monitored_tables, state, [self.FROZEN[0]])

    def test_a_snapshot_whose_entries_are_not_a_list_is_a_change(self, service, sql, monitored_tables):
        state = _frozen_state(self.FROZEN) | {"rule_refs": {"ar1": {}}}
        assert self._compare_with(service, sql, monitored_tables, state, list(self.FROZEN))

    def test_a_version_as_frozen_matches_the_rules_it_was_frozen_from(
        self, service, sql, monitored_tables, rules_catalog
    ):
        """What the freeze writes is what the comparison reads: a table compared with
        the version just frozen from it is unchanged, and editing any field the freeze
        recorded is a change."""
        _live(monitored_tables, list(self.FROZEN))
        rules_catalog.get_approved_checks_for_table.return_value = [_check(a.id, "c") for a in self.FROZEN]
        _dispatch(sql, {f"FROM {_TABLES}": [["2"]]})
        service.freeze_new_version("b1", "alice@x")
        frozen_state = json.loads(sql.json_literal_expr.call_args_list[0].args[0])

        assert not self._compare_with(service, sql, monitored_tables, frozen_state, list(self.FROZEN))
        recorded = set(frozen_state["rule_refs"][0]) - {"applied_rule_id", "registry_version"}
        edits = {
            "rule_id": "r2",
            "severity_override": "Low",
            "pass_threshold": 50,
            "row_filter": "region = 'EU'",
            "column_mapping": [{"column": "other"}],
            "user_metadata": {"monitor_only": "true"},
        }
        assert recorded == set(edits)
        for field, value in edits.items():
            edited = self.FROZEN[0].model_copy(update={field: value})
            assert self._compare_with(service, sql, monitored_tables, frozen_state, [edited, self.FROZEN[1]]), field

    @pytest.mark.parametrize(
        "edit",
        [
            {"column_mapping": [{"column": "other"}]},
            {"severity_override": "Low"},
            {"pass_threshold": None},  # 0 ("never warn") -> admin default is a real change
            {"row_filter": "region = 'EU'"},
            {"user_metadata": {"monitor_only": "true"}},
            {"pinned_version": None},
            {"rule_id": "r2"},
        ],
    )
    def test_an_edited_application_is_a_change(self, service, sql, monitored_tables, edit):
        edited = self.FROZEN[1].model_copy(update=edit)
        assert self._compare(service, sql, monitored_tables, [self.FROZEN[0], edited])

    def test_fields_a_legacy_snapshot_did_not_record_are_not_compared(self, service, sql, monitored_tables):
        edited = self.FROZEN[1].model_copy(update={"pass_threshold": 50, "pinned_version": None})
        assert not self._compare(service, sql, monitored_tables, [self.FROZEN[0], edited], legacy=True)

    def test_clearing_a_row_filter_is_a_change(self, service, sql, monitored_tables):
        frozen = [_applied("ar1", row_filter="region = 'EU'")]
        _dispatch(sql, {f"FROM {_VERSIONS}": [[json.dumps(_frozen_state(frozen))]]})
        _live(monitored_tables, [_applied("ar1")])
        assert service.changed_since_version("b1", 3)

    def test_a_row_filter_on_a_legacy_snapshot_that_ran_without_one_is_a_change(self, service, sql, monitored_tables):
        # Approved before row_filter was recorded: those runs used no table-level filter, so a
        # filter on the live rule differs from what runs, and the owner must be able to resubmit.
        edited = self.FROZEN[0].model_copy(update={"row_filter": "region = 'EU'"})
        assert self._compare(service, sql, monitored_tables, [edited, self.FROZEN[1]], legacy=True)

    def test_no_row_filter_matches_a_legacy_snapshot(self, service, sql, monitored_tables):
        assert not self._compare(service, sql, monitored_tables, list(self.FROZEN), legacy=True)

    def test_empty_tags_match_missing_tags(self, service, sql, monitored_tables):
        _dispatch(sql, {f"FROM {_VERSIONS}": [[json.dumps(_frozen_state([_applied("ar1", user_metadata={})]))]]})
        _live(monitored_tables, [_applied("ar1")])
        assert not service.changed_since_version("b1", 3)

    def test_a_table_the_caller_already_loaded_is_not_read_again(self, service, sql, monitored_tables):
        _dispatch(sql, {f"FROM {_VERSIONS}": [[json.dumps(_frozen_state(self.FROZEN))]]})
        _live(monitored_tables, list(self.FROZEN))
        detail = monitored_tables.get.return_value
        monitored_tables.get.reset_mock()

        assert not service.changed_since_version("b1", 3, detail)
        monitored_tables.get.assert_not_called()

    def test_no_approved_version_is_not_a_change(self, service, monitored_tables):
        _live(monitored_tables, [_applied("ar1")])
        assert not service.changed_since_version("b1", 0)

    def test_an_approved_version_without_a_snapshot_is_a_change(self, service, sql, monitored_tables):
        """There is nothing to compare with, so the user must still be able to submit."""
        _live(monitored_tables, [_applied("ar1")])
        sql.query.return_value = []
        assert service.changed_since_version("b1", 3)

    def test_a_missing_table_is_not_a_change(self, service, monitored_tables):
        monitored_tables.get.return_value = None
        assert not service.changed_since_version("b1", 3)


# ---------------------------------------------------------------------------
# compare / compare_checks — the View changes dialog's per-rule diff
# ---------------------------------------------------------------------------


def _rule_check(aid: str, name: str, column: str = "id", **meta: str) -> dict:
    return {
        "name": f"{name}_{column}",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": column}},
        "user_metadata": {"applied_rule_id": aid, "name": name, **meta},
    }


class TestCompareChecks:
    def test_rules_are_paired_by_applied_rule_and_classified(self):
        before = [_rule_check("a1", "Keep"), _rule_check("a2", "Drop"), _rule_check("a3", "Edit", column="x")]
        after = [_rule_check("a1", "Keep"), _rule_check("a3", "Edit", column="y"), _rule_check("a4", "New")]

        changes = {c.key: c for c in compare_checks(before, after)}

        assert {k: c.status for k, c in changes.items()} == {
            "a1": "unchanged",
            "a3": "modified",
            "a4": "added",
            "a2": "removed",
        }
        assert changes["a2"].rule_name == "Drop"
        assert changes["a2"].after == [] and len(changes["a2"].before) == 1

    def test_removed_rules_come_after_the_proposed_side(self):
        changes = compare_checks([_rule_check("a1", "Gone"), _rule_check("a2", "Stay")], [_rule_check("a2", "Stay")])
        assert [c.key for c in changes] == ["a2", "a1"]

    def test_a_reordered_rule_is_not_a_change(self):
        before = [_rule_check("a1", "One"), _rule_check("a2", "Two")]
        changes = compare_checks(before, list(reversed(before)))
        assert {c.status for c in changes} == {"unchanged"}

    def test_a_rule_reapplied_with_another_column_is_one_modified_rule(self):
        before = [
            _rule_check("old", "Present", column="a", registry_rule_id="r1"),
            _rule_check("old", "Present", column="b", registry_rule_id="r1"),
        ]
        after = [
            _rule_check("new", "Present", column="a", registry_rule_id="r1"),
            _rule_check("new", "Present", column="b", registry_rule_id="r1"),
            _rule_check("new", "Present", column="c", registry_rule_id="r1"),
        ]
        [change] = compare_checks(before, after)
        assert change.key == "new"
        assert change.status == "modified"
        assert [c["check"]["arguments"]["column"] for c in change.after] == ["a", "b", "c"]
        # The application id changed with the re-apply; it is identity, not content.
        assert all("applied_rule_id" not in c["user_metadata"] for c in change.before + change.after)

    def test_a_rule_reapplied_unchanged_is_unchanged(self):
        [change] = compare_checks(
            [_rule_check("old", "Present", registry_rule_id="r1")],
            [_rule_check("new", "Present", registry_rule_id="r1")],
        )
        assert change.status == "unchanged"

    def test_reapplied_rules_pair_one_to_one(self):
        before = [
            _rule_check("o1", "P", registry_rule_id="r1"),
            _rule_check("o2", "P", column="x", registry_rule_id="r1"),
        ]
        after = [_rule_check("n1", "P", registry_rule_id="r1")]
        changes = compare_checks(before, after)
        assert [(c.key, c.status) for c in changes] == [("n1", "unchanged"), ("o2", "removed")]

    def test_reapplications_pair_by_shared_mapped_columns_before_order(self):
        def app(aid: str, column: str) -> dict:
            return _rule_check(aid, "P", column=column, registry_rule_id="r1", mapped_columns=f'["{column}"]')

        changes = compare_checks([app("o_a", "a"), app("o_b", "b")], [app("n_b", "b"), app("n_c", "c")])
        by_key = {c.key: c.status for c in changes}
        # b stays b (unchanged); a -> c is the one modified application.
        assert by_key == {"n_b": "unchanged", "n_c": "modified"}

    def test_different_registry_rules_are_not_paired(self):
        changes = compare_checks(
            [_rule_check("old", "A", registry_rule_id="r1")], [_rule_check("new", "B", registry_rule_id="r2")]
        )
        assert sorted(c.status for c in changes) == ["added", "removed"]

    def test_reordered_checks_within_a_rule_are_not_a_change(self):
        first = _rule_check("a1", "One")
        second = {**_rule_check("a1", "One"), "name": "one_second_mapping"}
        [change] = compare_checks([first, second], [second, first])
        assert change.status == "unchanged"

    def test_run_stamps_are_not_a_change(self):
        stamped = _rule_check("a1", "One", run_mode="published", binding_version="7")
        [change] = compare_checks([_rule_check("a1", "One")], [stamped])
        assert change.status == "unchanged"
        assert "run_mode" not in change.after[0]["user_metadata"]

    def test_a_new_rule_version_is_a_change(self):
        [change] = compare_checks(
            [_rule_check("a1", "One", registry_version="2")], [_rule_check("a1", "One", registry_version="3")]
        )
        assert change.status == "modified"


class TestCompare:
    def test_proposed_side_renders_the_current_rules(self, service, sql, materializer):
        state = {"rule_refs": [{"applied_rule_id": "a1", "rule_id": "r1", "registry_version": 1}]}
        _dispatch(sql, {f"FROM {_VERSIONS}": [[json.dumps(state)]], f"FROM {_TABLES}": [["cat.schema.customers"]]})
        materializer.render_applied_checks.return_value = [_rule_check("a1", "Gone")]
        materializer.render_binding_checks.return_value = []

        [change] = service.compare("b1", 3, None)

        materializer.render_binding_checks.assert_called_once_with("b1")
        assert change.status == "removed"

    def test_version_zero_or_missing_snapshot_is_an_empty_side(self, service, sql, materializer):
        materializer.render_binding_checks.return_value = [_rule_check("a1", "New")]
        sql.query.return_value = []

        [change] = service.compare("b1", 0, None)
        assert change.status == "added"
        assert service.compare("b1", 2, 3) == []
