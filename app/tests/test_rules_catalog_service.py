"""Tests for ``RulesCatalogService`` — pure helpers + the rule signature/dup logic.

The service hits a Delta table for most operations, so we focus on the
deterministic helpers (``_normalize_weight``, ``_check_signature``,
``_validate_sql_checks``) and the SQL-driven ``find_duplicates`` /
``set_status`` paths with a stubbed ``SqlExecutor``.
"""

import json

import pytest

from databricks_labs_dqx_app.backend.services.rules_catalog_service import (
    RuleCatalogEntry,
    RulesCatalogService,
)


@pytest.fixture
def svc(sql_executor_mock):
    return RulesCatalogService(sql=sql_executor_mock)


# ---------------------------------------------------------------------------
# _normalize_weight — top-level weight folds into user_metadata
# ---------------------------------------------------------------------------


class TestNormalizeWeight:
    def test_no_weight_passes_through(self):
        checks = [{"check": {"function": "is_not_null", "arguments": {"column": "x"}}}]
        assert RulesCatalogService._normalize_weight(checks) == checks

    def test_top_level_weight_int_moves_into_user_metadata(self):
        checks = [{"check": {"function": "is_not_null"}, "weight": 3}]
        out = RulesCatalogService._normalize_weight(checks)
        assert "weight" not in out[0]
        assert out[0]["user_metadata"] == {"weight": "3"}

    def test_top_level_weight_float_stringified(self):
        checks = [{"check": {"function": "is_not_null"}, "weight": 1.5}]
        out = RulesCatalogService._normalize_weight(checks)
        assert out[0]["user_metadata"] == {"weight": "1.5"}

    def test_existing_user_metadata_weight_takes_precedence(self):
        # user_metadata.weight is the source of truth — the legacy top-level
        # weight should *not* clobber an explicit user_metadata.weight.
        checks = [
            {
                "check": {"function": "is_not_null"},
                "weight": 9,
                "user_metadata": {"weight": "5", "team": "data"},
            }
        ]
        out = RulesCatalogService._normalize_weight(checks)
        md = out[0]["user_metadata"]
        assert md["weight"] == "5"
        assert md["team"] == "data"

    def test_non_numeric_weight_dropped(self):
        # Strings/unknown types are dropped silently — the catalog only stores
        # numeric weights via user_metadata.
        checks = [{"check": {"function": "is_not_null"}, "weight": "high"}]
        out = RulesCatalogService._normalize_weight(checks)
        assert "weight" not in out[0]
        assert "user_metadata" not in out[0]

    def test_non_dict_user_metadata_replaced_with_clean_dict(self):
        # If user_metadata is malformed (not a dict), we still produce a
        # well-shaped {weight: "..."} dict rather than crashing.
        checks = [{"check": {"function": "is_not_null"}, "weight": 2, "user_metadata": "bogus"}]
        out = RulesCatalogService._normalize_weight(checks)
        assert out[0]["user_metadata"] == {"weight": "2"}

    def test_does_not_mutate_input(self):
        checks = [{"check": {"function": "is_not_null"}, "weight": 3}]
        before = json.dumps(checks)
        RulesCatalogService._normalize_weight(checks)
        assert json.dumps(checks) == before


# ---------------------------------------------------------------------------
# _check_signature — duplicate-detection identity
# ---------------------------------------------------------------------------


class TestCheckSignature:
    def test_only_identity_args_count(self):
        a = {"check": {"function": "is_not_null", "arguments": {"column": "id", "name": "rule-a"}}}
        b = {"check": {"function": "is_not_null", "arguments": {"column": "id", "name": "rule-b"}}}
        # Different `name` → still same signature, since `name` is not in
        # _IDENTITY_ARGS. This is the whole point of the helper.
        assert RulesCatalogService._check_signature(a) == RulesCatalogService._check_signature(b)

    def test_weight_does_not_affect_signature(self):
        a = {"check": {"function": "is_not_null", "arguments": {"column": "id", "weight": 3}}}
        b = {"check": {"function": "is_not_null", "arguments": {"column": "id", "weight": 99}}}
        assert RulesCatalogService._check_signature(a) == RulesCatalogService._check_signature(b)

    def test_criticality_does_not_affect_signature(self):
        a = {
            "check": {
                "function": "is_not_null",
                "arguments": {"column": "id", "criticality": "error"},
            }
        }
        b = {
            "check": {
                "function": "is_not_null",
                "arguments": {"column": "id", "criticality": "warn"},
            }
        }
        assert RulesCatalogService._check_signature(a) == RulesCatalogService._check_signature(b)

    def test_different_function_yields_different_signature(self):
        a = {"check": {"function": "is_not_null", "arguments": {"column": "id"}}}
        b = {"check": {"function": "is_unique", "arguments": {"column": "id"}}}
        assert RulesCatalogService._check_signature(a) != RulesCatalogService._check_signature(b)

    def test_different_column_yields_different_signature(self):
        a = {"check": {"function": "is_not_null", "arguments": {"column": "id"}}}
        b = {"check": {"function": "is_not_null", "arguments": {"column": "name"}}}
        assert RulesCatalogService._check_signature(a) != RulesCatalogService._check_signature(b)

    def test_case_insensitive(self):
        a = {"check": {"function": "is_not_null", "arguments": {"column": "ID"}}}
        b = {"check": {"function": "Is_Not_Null", "arguments": {"column": "id"}}}
        assert RulesCatalogService._check_signature(a) == RulesCatalogService._check_signature(b)

    def test_argument_order_independent(self):
        a = {
            "check": {
                "function": "is_in_range",
                "arguments": {"column": "x", "min_limit": 0, "max_limit": 10},
            }
        }
        b = {
            "check": {
                "function": "is_in_range",
                "arguments": {"max_limit": 10, "column": "x", "min_limit": 0},
            }
        }
        assert RulesCatalogService._check_signature(a) == RulesCatalogService._check_signature(b)

    def test_accepts_check_at_top_level(self):
        # Some callers pass the inner ``check`` body directly rather than
        # wrapping in {"check": ...}.
        wrapped = {"check": {"function": "is_not_null", "arguments": {"column": "x"}}}
        unwrapped = {"function": "is_not_null", "arguments": {"column": "x"}}
        assert RulesCatalogService._check_signature(wrapped) == RulesCatalogService._check_signature(unwrapped)


# ---------------------------------------------------------------------------
# _validate_sql_checks
# ---------------------------------------------------------------------------


class TestValidateSqlChecks:
    def test_safe_select_query_is_accepted(self):
        checks = [
            {
                "check": {
                    "function": "sql_query",
                    "arguments": {
                        "query": "SELECT * FROM main.default.t WHERE x > 0",
                        "condition": "row_count > 0",
                    },
                }
            }
        ]
        # Should not raise.
        RulesCatalogService._validate_sql_checks(checks)

    def test_drop_statement_is_rejected(self):
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        checks = [
            {
                "check": {
                    "function": "sql_query",
                    "arguments": {"query": "DROP TABLE main.default.t"},
                }
            }
        ]
        with pytest.raises(UnsafeSqlQueryError):
            RulesCatalogService._validate_sql_checks(checks)

    def test_non_sql_check_is_ignored(self):
        # Only sql_query checks are validated — is_not_null with a query-shaped
        # argument should pass through.
        checks = [
            {
                "check": {
                    "function": "is_not_null",
                    "arguments": {"column": "DROP TABLE x"},
                }
            }
        ]
        RulesCatalogService._validate_sql_checks(checks)

    def test_empty_query_is_skipped(self):
        # A missing/empty `query` arg does not get sent through is_sql_query_safe.
        checks = [{"check": {"function": "sql_query", "arguments": {"query": ""}}}]
        RulesCatalogService._validate_sql_checks(checks)


# ---------------------------------------------------------------------------
# find_duplicates — uses _check_signature against existing rules
# ---------------------------------------------------------------------------


class TestFindDuplicates:
    def test_returns_empty_when_table_has_no_rules(self, svc, sql_executor_mock):
        sql_executor_mock.query.return_value = []
        new = [{"check": {"function": "is_not_null", "arguments": {"column": "x"}}}]
        assert svc.find_duplicates("a.b.c", new) == []

    def test_detects_existing_match(self, svc, sql_executor_mock):
        existing_check = {"check": {"function": "is_not_null", "arguments": {"column": "x"}}}
        # _row_to_entry expects 10 columns from _SELECT_COLS — emulate that.
        # Column 1 is to_json(`check`): a bare check object, not an array.
        sql_executor_mock.query.return_value = [
            (
                "a.b.c",
                json.dumps(existing_check),
                1,
                "draft",
                "u@x",
                "2024-01-01T00:00:00+00:00",
                "u@x",
                "2024-01-01T00:00:00+00:00",
                "ui",
                "rule-1",
            )
        ]
        new = [{"check": {"function": "is_not_null", "arguments": {"column": "x", "name": "different"}}}]
        dups = svc.find_duplicates("a.b.c", new)
        assert dups == new  # the new rule is a duplicate

    def test_rejected_rules_do_not_count(self, svc, sql_executor_mock):
        existing_check = {"check": {"function": "is_not_null", "arguments": {"column": "x"}}}
        sql_executor_mock.query.return_value = [
            (
                "a.b.c",
                json.dumps(existing_check),
                1,
                "rejected",  # rejected → not a duplicate
                "u@x",
                "2024-01-01T00:00:00+00:00",
                "u@x",
                "2024-01-01T00:00:00+00:00",
                "ui",
                "rule-1",
            )
        ]
        assert svc.find_duplicates("a.b.c", [existing_check]) == []

    def test_exclude_rule_id_skips_self(self, svc, sql_executor_mock):
        existing_check = {"check": {"function": "is_not_null", "arguments": {"column": "x"}}}
        sql_executor_mock.query.return_value = [
            (
                "a.b.c",
                json.dumps(existing_check),
                1,
                "approved",
                "u@x",
                "2024-01-01T00:00:00+00:00",
                "u@x",
                "2024-01-01T00:00:00+00:00",
                "ui",
                "self-rule",
            )
        ]
        # Excluding the rule's own id → it shouldn't be considered a dup.
        dups = svc.find_duplicates("a.b.c", [existing_check], exclude_rule_id="self-rule")
        assert dups == []


# ---------------------------------------------------------------------------
# Status transition validation surface
# ---------------------------------------------------------------------------


class TestStatusTransitions:
    @pytest.mark.parametrize(
        "from_status,to_status,allowed",
        [
            ("draft", "pending_approval", True),
            ("draft", "approved", False),
            ("pending_approval", "approved", True),
            ("pending_approval", "rejected", True),
            ("pending_approval", "draft", True),
            ("approved", "draft", True),
            ("approved", "rejected", False),
            ("rejected", "draft", True),
            ("rejected", "pending_approval", False),
        ],
    )
    def test_transition_table(self, from_status, to_status, allowed):
        valid = RulesCatalogService.VALID_TRANSITIONS.get(from_status, set())
        assert (to_status in valid) is allowed


def _not_null_amount(*, filter_expr: str | None = None, registry_rule_id: str | None = None) -> dict:
    """A materialized ``is_not_null(amount)`` check, optionally rule-filtered / registry-sourced."""
    check: dict = {
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "amount"}},
    }
    if filter_expr is not None:
        check["filter"] = filter_expr
    if registry_rule_id is not None:
        check["user_metadata"] = {"registry_rule_id": registry_rule_id, "applied_rule_id": f"ar-{registry_rule_id}"}
    return check


class TestSubmitDuplicateGuard:
    """``set_status(..., 'pending_approval')`` rejects true duplicates only."""

    def test_registry_rules_differing_only_by_filter_both_submit(self, svc, resolved_rules_store):
        resolved_rules_store.add("q-all", _not_null_amount(registry_rule_id="rr-all"))
        resolved_rules_store.add("q-eu", _not_null_amount(filter_expr="region = 'EU'", registry_rule_id="rr-eu"))

        svc.set_status("q-all", "pending_approval", "alice@x")
        svc.set_status("q-eu", "pending_approval", "alice@x")

        assert dict(resolved_rules_store.statuses()) == {"q-all": "pending_approval", "q-eu": "pending_approval"}

    def test_different_registry_rules_with_identical_check_both_submit(self, svc, resolved_rules_store):
        # Two distinct registry rules rendering the same check on one column are
        # separate applications (unique per binding/rule/mapping) and must coexist.
        resolved_rules_store.add("q-a", _not_null_amount(registry_rule_id="rr-a"))
        resolved_rules_store.add("q-b", _not_null_amount(registry_rule_id="rr-b"))

        svc.set_status("q-a", "pending_approval", "alice@x")
        svc.set_status("q-b", "pending_approval", "alice@x")

        assert dict(resolved_rules_store.statuses()) == {"q-a": "pending_approval", "q-b": "pending_approval"}

    def test_authored_rules_differing_only_by_filter_both_submit(self, svc, resolved_rules_store):
        resolved_rules_store.add("u-all", _not_null_amount(), source="ui")
        resolved_rules_store.add("u-eu", _not_null_amount(filter_expr="region = 'EU'"), source="ui")

        svc.set_status("u-all", "pending_approval", "alice@x")
        svc.set_status("u-eu", "pending_approval", "alice@x")

        assert dict(resolved_rules_store.statuses()) == {"u-all": "pending_approval", "u-eu": "pending_approval"}

    @pytest.mark.parametrize("filter_expr", [None, "region = 'EU'"])
    def test_authored_rules_with_identical_check_and_filter_still_raise(self, svc, resolved_rules_store, filter_expr):
        resolved_rules_store.add("u-1", _not_null_amount(filter_expr=filter_expr), source="ui", status="approved")
        resolved_rules_store.add("u-2", _not_null_amount(filter_expr=filter_expr), source="ui")

        with pytest.raises(ValueError, match="duplicate"):
            svc.set_status("u-2", "pending_approval", "alice@x")

        assert dict(resolved_rules_store.statuses())["u-2"] == "draft"

    def test_blank_filter_is_treated_as_no_filter(self, svc, resolved_rules_store):
        resolved_rules_store.add("u-1", _not_null_amount(), source="ui", status="approved")
        resolved_rules_store.add("u-2", _not_null_amount(filter_expr="  "), source="ui")

        with pytest.raises(ValueError, match="duplicate"):
            svc.set_status("u-2", "pending_approval", "alice@x")


# ---------------------------------------------------------------------------
# RuleCatalogEntry constructor sanity
# ---------------------------------------------------------------------------


class TestRuleCatalogEntry:
    def test_defaults(self):
        e = RuleCatalogEntry(table_fqn="a.b.c", checks=[])
        assert e.version == 1
        assert e.status == "draft"
        assert e.source == "ui"
        assert e.rule_id is None

    def test_round_trip_fields(self):
        e = RuleCatalogEntry(
            table_fqn="a.b.c",
            checks=[{"x": 1}],
            version=4,
            status="approved",
            rule_id="abc123",
        )
        assert e.version == 4
        assert e.status == "approved"
        assert e.rule_id == "abc123"


# ---------------------------------------------------------------------------
# rule_fingerprint — stored on every write so the dq_rules_core view (and thus
# DQEngine.load_checks) can read a dqx-core-compatible fingerprint.
# ---------------------------------------------------------------------------


class TestRuleFingerprintPersisted:
    def test_save_writes_the_dqx_core_fingerprint(self, svc, sql_executor_mock):
        from databricks.labs.dqx.rule import compute_rule_fingerprint

        # find_duplicates issues one SELECT; no existing rows -> nothing skipped.
        sql_executor_mock.query.return_value = []
        check = {
            "name": "id_not_null",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        }
        svc.save("main.sales.orders", [check], user_email="a@b.com")

        insert_sql = sql_executor_mock.execute.call_args_list[0].args[0]
        assert "rule_fingerprint" in insert_sql
        # The stored value is exactly what dqx-core would compute for the check.
        assert compute_rule_fingerprint(check) in insert_sql

    def test_update_rewrites_the_fingerprint(self, svc, sql_executor_mock):
        from databricks.labs.dqx.rule import compute_rule_fingerprint

        old_check = {
            "name": "r",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        }
        # get_by_rule_id row layout: [table_fqn, check_json, version, status,
        # created_by, created_at, updated_by, updated_at, source, rule_id].
        sql_executor_mock.query.return_value = [
            ["main.sales.orders", json.dumps(old_check), "1", "approved", "a@b.com", "t", "a@b.com", "t", "ui", "rid1"]
        ]
        new_check = {
            "name": "r",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "email"}},
        }
        svc.update_rule("rid1", [new_check], user_email="a@b.com")

        update_sql = next(c.args[0] for c in sql_executor_mock.execute.call_args_list if c.args[0].startswith("UPDATE"))
        assert f"rule_fingerprint = '{compute_rule_fingerprint(new_check)}'" in update_sql


# ---------------------------------------------------------------------------
# refresh_fingerprints — startup backfill after dqx-core began hashing user_metadata
# ---------------------------------------------------------------------------


class TestRefreshFingerprints:
    _CHECK_WITH_METADATA = {
        "name": "id_not_null",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        "user_metadata": {"registry_rule_id": "rule-a", "weight": "3"},
    }

    @staticmethod
    def _old_fingerprint(check: dict) -> str:
        from databricks.labs.dqx.rule import compute_rule_fingerprint

        return compute_rule_fingerprint({k: v for k, v in check.items() if k != "user_metadata"})

    def _row(self, rule_id: str, check: dict, fingerprint: str) -> list[str]:
        return [rule_id, json.dumps(check), fingerprint]

    def test_rewrites_a_stale_fingerprint_to_the_current_algorithm(self, svc, sql_executor_mock):
        from databricks.labs.dqx.rule import compute_rule_fingerprint

        stale = self._old_fingerprint(self._CHECK_WITH_METADATA)
        sql_executor_mock.query.return_value = [self._row("r1", self._CHECK_WITH_METADATA, stale)]

        assert svc.refresh_fingerprints() == 1

        (update_sql,), _ = sql_executor_mock.execute.call_args
        assert f"SET rule_fingerprint = '{compute_rule_fingerprint(self._CHECK_WITH_METADATA)}'" in update_sql
        assert f"SET rule_fingerprint = '{stale}'" not in update_sql
        assert "rule_id = 'r1'" in update_sql

    def test_is_idempotent_when_fingerprints_are_current(self, svc, sql_executor_mock):
        from databricks.labs.dqx.rule import compute_rule_fingerprint

        current = compute_rule_fingerprint(self._CHECK_WITH_METADATA)
        sql_executor_mock.query.return_value = [self._row("r1", self._CHECK_WITH_METADATA, current)]

        assert svc.refresh_fingerprints() == 0
        sql_executor_mock.execute.assert_not_called()

    def test_rules_without_user_metadata_keep_their_fingerprint(self, svc, sql_executor_mock):
        check = {"name": "n", "check": {"function": "is_not_null", "arguments": {"column": "id"}}}
        sql_executor_mock.query.return_value = [self._row("r1", check, self._old_fingerprint(check))]

        assert svc.refresh_fingerprints() == 0
        sql_executor_mock.execute.assert_not_called()

    def test_skips_rows_with_unreadable_check_json(self, svc, sql_executor_mock):
        sql_executor_mock.query.return_value = [
            ["bad-json", "{not json", "fp"],
            ["empty", "", "fp"],
            ["not-a-dict", "[1, 2]", "fp"],
        ]

        assert svc.refresh_fingerprints() == 0
        sql_executor_mock.execute.assert_not_called()

    def test_updates_only_the_stale_rows(self, svc, sql_executor_mock):
        from databricks.labs.dqx.rule import compute_rule_fingerprint

        plain = {"name": "n", "check": {"function": "is_not_null", "arguments": {"column": "id"}}}
        sql_executor_mock.query.return_value = [
            self._row("stale", self._CHECK_WITH_METADATA, self._old_fingerprint(self._CHECK_WITH_METADATA)),
            self._row("current", plain, compute_rule_fingerprint(plain)),
        ]

        assert svc.refresh_fingerprints() == 1
        assert sql_executor_mock.execute.call_count == 1

    def test_one_failing_row_does_not_stop_the_rest(self, svc, sql_executor_mock):
        from databricks.labs.dqx.rule import compute_rule_fingerprint

        stale = self._old_fingerprint(self._CHECK_WITH_METADATA)
        sql_executor_mock.query.return_value = [
            self._row("broken", self._CHECK_WITH_METADATA, stale),
            self._row("healthy", self._CHECK_WITH_METADATA, stale),
        ]
        sql_executor_mock.execute.side_effect = [RuntimeError("concurrent update"), None]

        assert svc.refresh_fingerprints() == 1

        assert sql_executor_mock.execute.call_count == 2
        (healthy_sql,), _ = sql_executor_mock.execute.call_args
        assert "rule_id = 'healthy'" in healthy_sql
        assert compute_rule_fingerprint(self._CHECK_WITH_METADATA) in healthy_sql

    def test_update_only_applies_while_the_stored_fingerprint_is_unchanged(self, svc, sql_executor_mock):
        stale = self._old_fingerprint(self._CHECK_WITH_METADATA)
        sql_executor_mock.query.return_value = [self._row("r1", self._CHECK_WITH_METADATA, stale)]

        svc.refresh_fingerprints()

        (update_sql,), _ = sql_executor_mock.execute.call_args
        assert f"AND rule_fingerprint = '{stale}'" in update_sql
