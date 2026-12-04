"""Tests for ``RegistryService`` — the Rules Registry CRUD + approval gate.

Follows the same testing shape as ``test_rules_catalog_service.py``: a
spec-bound ``create_autospec(SqlExecutor)`` mock with dialect-helper
side effects wired to their real Delta-flavoured behaviour, so assertions
read real SQL/JSON rather than MagicMock reprs.
"""

import json
from unittest.mock import MagicMock

import pytest

from databricks_labs_dqx_app.backend.registry_models import RuleDefinition
from databricks_labs_dqx_app.backend.services.registry_service import RegistryService


def _history_steps(sql) -> list[dict]:
    """The lifecycle history rows the service wrote, in order."""
    return [
        c.kwargs["values"]
        for c in sql.insert.call_args_list
        if c.args and str(c.args[0]).endswith("dq_lifecycle_history")
    ]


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
def app_settings():
    settings = MagicMock()
    settings.get_label_definitions.return_value = []
    return settings


@pytest.fixture
def svc(sql, app_settings):
    return RegistryService(sql=sql, app_settings=app_settings)


def _native_definition(column: str = "id") -> RuleDefinition:
    return RuleDefinition.model_validate(
        {
            "body": {"function": "is_not_null", "arguments": {"column": "{{column}}"}},
            "slots": [{"name": "column", "family": "any", "position": 0, "cardinality": "one"}],
            "parameters": [],
        }
    )


def _row_for(
    rule,
    *,
    status: str | None = None,
    version: int | None = None,
    owner_display_name: str | None = None,
    pending_rationale: str | None = None,
    last_decision_rationale: str | None = None,
) -> list[str]:
    """Build a SELECT row matching ``RegistryService._build_select_cols`` order."""
    return [
        rule.rule_id,
        rule.mode,
        status if status is not None else rule.status,
        str(version if version is not None else rule.version),
        rule.polarity,
        rule.author_kind,
        json.dumps(rule.definition.model_dump(mode="json")),
        json.dumps(rule.user_metadata),
        rule.fingerprint,
        rule.owner,
        "true" if rule.is_builtin else "false",
        rule.source,
        rule.created_by,
        "2026-07-02T00:00:00+00:00",
        rule.updated_by,
        "2026-07-02T00:00:00+00:00",
        owner_display_name if owner_display_name is not None else rule.owner_display_name,
        pending_rationale if pending_rationale is not None else rule.pending_rationale,
        last_decision_rationale if last_decision_rationale is not None else rule.last_decision_rationale,
    ]


def _cas_confirm_row(rule, *, approver: str) -> list[str]:
    """The row ``approve()``'s optimistic-lock re-read must observe.

    ``_update_approve_cas`` issues a conditional UPDATE and — since executors
    expose no portable rowcount — confirms it landed by re-reading the rule.
    A mock that replays the pre-update row therefore reads as a lost race, so
    every approve test has to queue this committed row as the follow-up SELECT.
    """
    published = rule.model_copy(update={"status": "approved", "version": rule.version + 1, "updated_by": approver})
    return _row_for(published)


# ---------------------------------------------------------------------------
# create_rule
# ---------------------------------------------------------------------------


class TestCreateRule:
    def test_create_rule_keeps_custom_tags(self, svc):
        # Interactive create/update keep tags; batch import strips them instead.
        rule, _ = svc.create_rule(
            mode="dqx_native",
            definition=_native_definition(),
            user_email="alice@x",
            user_metadata={"name": "Amount present", "businessTerm": "GGR", "owner_team": "risk"},
        )
        assert rule.user_metadata["businessTerm"] == "GGR"
        assert rule.user_metadata["owner_team"] == "risk"

    def test_update_draft_keeps_custom_tags(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(
            rule_id="r1",
            mode="dqx_native",
            status="draft",
            version=0,
            definition=_native_definition(),
            user_metadata={"name": "Amount present"},
        )
        sql.query.return_value = [_row_for(draft)]
        updated = svc.update_draft(
            "r1",
            user_email="alice@x",
            user_metadata={"name": "Amount present", "businessTerm": "GGR"},
        )
        assert updated.user_metadata["businessTerm"] == "GGR"

    def test_creates_draft_rule_with_fingerprint(self, svc, sql):
        rule, warning = svc.create_rule(
            mode="dqx_native",
            definition=_native_definition(),
            user_email="alice@x",
        )
        assert rule.status == "draft"
        assert rule.version == 0
        assert rule.fingerprint
        assert warning is None
        inserted_sql = sql.execute.call_args_list[0].args[0]
        assert "INSERT INTO dqx_test.dqx_app_test.dq_rules" in inserted_sql

    def test_create_multiline_sql_query_doubles_json_backslashes_for_delta(self, svc, sql):
        """Multiline sql_query rules must survive parse_json() on Delta."""
        from databricks_labs_dqx_app.backend.sql_utils import escape_json_for_sql_string_literal

        sql.json_literal_expr.side_effect = lambda j: f"parse_json('{escape_json_for_sql_string_literal(j)}')"
        definition = RuleDefinition.model_validate(
            {
                "body": {
                    "sql_query": (
                        "SELECT f.city\nFROM samples.bakehouse.sales_franchises f\nGROUP BY f.city\nHAVING COUNT(*) = 0"
                    )
                },
                "slots": [],
                "parameters": [],
            }
        )
        svc.create_rule(mode="sql", definition=definition, user_email="alice@x", source="import")
        inserted_sql = sql.execute.call_args_list[0].args[0]
        assert "parse_json(" in inserted_sql
        assert "\\\\n" in inserted_sql
        assert "\nFROM samples" not in inserted_sql.split("parse_json(", 1)[1]

    def test_defaults_owner_to_creator_when_unset(self, svc):
        # No owner supplied -> the creator becomes the accountable owner.
        rule, _ = svc.create_rule(mode="dqx_native", definition=_native_definition(), user_email="alice@x")
        assert rule.owner == "alice@x"

    def test_explicit_owner_wins_over_creator(self, svc):
        rule, _ = svc.create_rule(
            mode="dqx_native", definition=_native_definition(), user_email="alice@x", owner="bob@x"
        )
        assert rule.owner == "bob@x"

    def test_resolves_owner_display_name_at_write_time(self, sql):
        # A stub SP client whose users.list returns a display name → the
        # persisted row carries the resolved owner_display_name.
        from unittest.mock import create_autospec

        from databricks.sdk import WorkspaceClient
        from databricks.sdk.service.iam import User
        from databricks_labs_dqx_app.backend.services import owner_display_name_service

        owner_display_name_service._resolve_cache.clear()
        u = User()
        u.user_name = "bob@x"
        u.display_name = "Bob Jones"
        sp_ws = create_autospec(WorkspaceClient, instance=True)
        sp_ws.users.list.return_value = iter([u])
        svc = RegistryService(sql=sql, sp_ws=sp_ws)

        rule, _ = svc.create_rule(
            mode="dqx_native", definition=_native_definition(), user_email="alice@x", owner="bob@x"
        )
        assert rule.owner_display_name == "Bob Jones"

    def test_supplied_display_name_not_clobbered_by_resolution(self, sql):
        # The picker path supplies both owner + owner_display_name; the
        # service must NOT re-resolve and overwrite it (SCIM is never called).
        from unittest.mock import create_autospec

        from databricks.sdk import WorkspaceClient
        from databricks_labs_dqx_app.backend.services import owner_display_name_service

        owner_display_name_service._resolve_cache.clear()
        sp_ws = create_autospec(WorkspaceClient, instance=True)
        svc = RegistryService(sql=sql, sp_ws=sp_ws)

        rule, _ = svc.create_rule(
            mode="dqx_native",
            definition=_native_definition(),
            user_email="alice@x",
            owner="bob@x",
            owner_display_name="Robert Jones",
        )
        assert rule.owner_display_name == "Robert Jones"
        sp_ws.users.list.assert_not_called()

    def test_group_owner_stores_null_display_name(self, sql):
        # A group owner has no SCIM user match → display name stays NULL and
        # the write never raises.
        from unittest.mock import create_autospec

        from databricks.sdk import WorkspaceClient
        from databricks_labs_dqx_app.backend.services import owner_display_name_service

        owner_display_name_service._resolve_cache.clear()
        sp_ws = create_autospec(WorkspaceClient, instance=True)
        sp_ws.users.list.return_value = iter([])
        svc = RegistryService(sql=sql, sp_ws=sp_ws)

        rule, _ = svc.create_rule(
            mode="dqx_native", definition=_native_definition(), user_email="alice@x", owner="data-stewards"
        )
        assert rule.owner_display_name is None

    def test_error_message_persists_through_create(self, svc, sql):
        """Phase 7C-a: optional custom failure message threads through create
        as part of the ``definition`` jsonb blob (no separate column)."""
        definition = _native_definition()
        definition.error_message = "Column {{column}} must not be null"
        rule, _ = svc.create_rule(mode="dqx_native", definition=definition, user_email="alice@x")
        assert rule.definition.error_message == "Column {{column}} must not be null"
        inserted_sql = sql.execute.call_args_list[0].args[0]
        start = inserted_sql.index("parse_json('") + len("parse_json('")
        end = inserted_sql.index("')", start)
        stored_definition = json.loads(inserted_sql[start:end])
        assert stored_definition["error_message"] == "Column {{column}} must not be null"

    def test_records_history_on_create(self, svc, sql):
        svc.create_rule(mode="dqx_native", definition=_native_definition(), user_email="alice@x")
        # execute called twice: once for dq_rules insert, once for history
        (step,) = _history_steps(sql)
        assert (step["object_type"], step["action"], step["new_status"], step["changed_by"]) == (
            "registry_rule",
            "create",
            "draft",
            "alice@x",
        )

    def test_dedup_blocks_when_published_rule_shares_fingerprint(self, svc, sql):
        existing_definition = _native_definition()
        published = None

        def fake_query(query_sql):
            nonlocal published
            if "fingerprint" in query_sql and "approved" in query_sql:
                assert published is not None
                return [_row_for(published)]
            return []

        # First create a rule to compute its real fingerprint shape, then
        # simulate that an *existing* published rule shares it.
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule
        from databricks_labs_dqx_app.backend.registry_fingerprint import compute_registry_rule_fingerprint
        from databricks_labs_dqx_app.backend.services.registry_service import DuplicateRegistryRuleError

        published = RegistryRule(
            rule_id="existing1",
            mode="dqx_native",
            status="approved",
            version=1,
            definition=existing_definition,
            user_metadata={"name": "Existing Rule"},
        )
        published.fingerprint = compute_registry_rule_fingerprint(published)

        sql.query.side_effect = fake_query
        with pytest.raises(DuplicateRegistryRuleError) as exc_info:
            svc.create_rule(mode="dqx_native", definition=existing_definition, user_email="bob@x")
        assert "existing1" in str(exc_info.value)
        assert exc_info.value.existing_rule_id == "existing1"
        # Nothing inserted when blocked.
        assert sql.execute.call_count == 0

    def test_dedup_allowed_when_allow_duplicate_true(self, svc, sql):
        existing_definition = _native_definition()
        published = None

        def fake_query(query_sql):
            nonlocal published
            if "fingerprint" in query_sql and "approved" in query_sql:
                assert published is not None
                return [_row_for(published)]
            return []

        from databricks_labs_dqx_app.backend.registry_models import RegistryRule
        from databricks_labs_dqx_app.backend.registry_fingerprint import compute_registry_rule_fingerprint

        published = RegistryRule(
            rule_id="existing1",
            mode="dqx_native",
            status="approved",
            version=1,
            definition=existing_definition,
            user_metadata={"name": "Existing Rule"},
        )
        published.fingerprint = compute_registry_rule_fingerprint(published)

        sql.query.side_effect = fake_query
        rule, warning = svc.create_rule(
            mode="dqx_native",
            definition=existing_definition,
            user_email="bob@x",
            allow_duplicate=True,
        )
        assert warning is not None
        assert "existing1" in warning
        assert rule.status == "draft"

    def test_clones_non_draft_rule_into_editable_draft(self, svc, sql):
        """Regression test for the "can't edit an existing rule" bug: an
        approved (or pending/rejected/deprecated) rule can't be edited
        in-place via ``update_draft`` (see
        ``TestUpdateDraft.test_rejects_editing_non_draft_rule``), so the
        Studio UI's "Edit as new draft" action instead clones the rule's
        mode/definition/user_metadata/owner/author_kind through
        ``create_rule`` — exactly like authoring a brand-new rule. This
        must always succeed (dedup warning aside) and produce an
        independent, freshly-editable draft rather than mutating the
        frozen original."""
        approved_definition = _native_definition()
        approved_metadata = {"name": "Is not null", "dimension": "Completeness", "severity": "Medium"}

        clone, warning = svc.create_rule(
            mode="dqx_native",
            definition=approved_definition,
            user_email="alice@x",
            polarity=None,
            author_kind="human",
            user_metadata=approved_metadata,
            owner="system",
        )

        # Creation always succeeds — a dedup warning may fire (the clone
        # shares its fingerprint with the rule it was cloned from) but must
        # never block it, and it must never touch the frozen original.
        assert clone.status == "draft"
        assert clone.version == 0
        assert clone.definition == approved_definition
        assert clone.user_metadata == approved_metadata
        assert clone.owner == "system"

    def test_rejects_unsafe_sql_predicate(self, svc, sql):
        """The 'save as new draft' clone path for editing a non-draft rule
        goes through ``create_rule``, not ``update_draft`` — so the same
        SQL-safety gate must apply here too, or unsafe SQL could be
        persisted via that path. Mirrors
        ``TestUpdateDraft.test_rejects_unsafe_sql_predicate``."""
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        unsafe_definition = RuleDefinition.model_validate(
            {"body": {"predicate": "1=1; DROP TABLE users"}, "slots": [], "parameters": []}
        )
        with pytest.raises(UnsafeSqlQueryError):
            svc.create_rule(mode="sql", definition=unsafe_definition, user_email="alice@x")

    def test_rejects_unsafe_sql_query_in_native_mode(self, svc, sql):
        """Mirrors ``TestUpdateDraft.test_rejects_unsafe_sql_query_in_native_mode``:
        a ``dqx_native`` check routed through ``sql_query`` must have its
        ``query`` argument validated on create too."""
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        unsafe_definition = RuleDefinition.model_validate(
            {
                "body": {"function": "sql_query", "arguments": {"query": "DROP TABLE users", "negate": False}},
                "slots": [],
                "parameters": [],
            }
        )
        with pytest.raises(UnsafeSqlQueryError):
            svc.create_rule(mode="dqx_native", definition=unsafe_definition, user_email="alice@x")

    def test_accepts_safe_sql_predicate(self, svc, sql):
        safe_definition = RuleDefinition.model_validate(
            {"body": {"predicate": "{{column}} IS NOT NULL"}, "slots": [], "parameters": []}
        )
        rule, _ = svc.create_rule(mode="sql", definition=safe_definition, user_email="alice@x")
        assert rule.definition.body["predicate"] == "{{column}} IS NOT NULL"

    def test_create_rule_seeds_default_grants(self, sql):
        """create_rule seeds default grants via the injected PermissionsService."""
        from unittest.mock import create_autospec
        from databricks_labs_dqx_app.backend.common.permissions import ObjectType
        from databricks_labs_dqx_app.backend.services.permissions_service import PermissionsService

        perms = create_autospec(PermissionsService, instance=True)
        svc = RegistryService(sql=sql, permissions=perms)
        rule, _ = svc.create_rule(
            mode="dqx_native",
            definition=_native_definition(),
            user_email="alice@x",
        )
        perms.seed_default_grants.assert_called_once_with(
            ObjectType.REGISTRY_RULE.value,
            rule.rule_id,
            owner_email="alice@x",
            grantor="alice@x",
        )

    def test_create_rule_skips_seeding_when_no_permissions_service(self, svc, sql):
        """create_rule is safe with no PermissionsService injected (None default)."""
        rule, _ = svc.create_rule(
            mode="dqx_native",
            definition=_native_definition(),
            user_email="alice@x",
        )
        assert rule.status == "draft"


# ---------------------------------------------------------------------------
# update_draft
# ---------------------------------------------------------------------------


class TestUpdateDraft:
    @pytest.mark.parametrize(("clear_polarity", "expected"), [(True, None), (False, "pass")])
    def test_switching_a_sql_rule_to_a_function_without_negate(self, svc, sql, clear_polarity, expected):
        """A SQL rule stored with "pass" and switched to is_not_in_list keeps that
        polarity only if the caller doesn't ask to clear it."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(
            rule_id="r1",
            mode="sql",
            status="draft",
            version=0,
            polarity="pass",
            definition=RuleDefinition.model_validate(
                {"body": {"predicate": "{{column}} IS NOT NULL"}, "slots": _native_definition().slots}
            ),
        )
        sql.query.return_value = [_row_for(draft)]
        not_in_list = RuleDefinition.model_validate(
            {
                "body": {"function": "is_not_in_list", "arguments": {"column": "{{column}}", "forbidden": ["x"]}},
                "slots": _native_definition().slots,
                "parameters": [],
            }
        )
        updated = svc.update_draft(
            "r1", user_email="alice@x", mode="dqx_native", definition=not_in_list, clear_polarity=clear_polarity
        )
        assert updated.polarity == expected

    def test_updates_draft_rule(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(
            rule_id="r1", mode="dqx_native", status="draft", version=0, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(draft)]
        updated = svc.update_draft("r1", user_email="alice@x", user_metadata={"name": "Renamed"})
        assert updated.user_metadata["name"] == "Renamed"

    def test_updates_draft_missing_dimension_and_severity_tags(self, svc, sql):
        """A draft created before ``dimension``/``severity`` became required
        registry tags (e.g. imported from plain DQX YAML, which has no such
        concept) must still be editable in place — the completeness gate
        that later blocks the *frontend* Save buttons until those tags are
        filled in is purely a UI concern; the backend never required them
        and must accept the update once the caller supplies them."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(
            rule_id="r1",
            mode="dqx_native",
            status="draft",
            version=0,
            definition=_native_definition(),
            user_metadata={"name": "Legacy import"},
        )
        sql.query.return_value = [_row_for(draft)]
        updated = svc.update_draft(
            "r1",
            user_email="alice@x",
            user_metadata={"name": "Legacy import", "dimension": "Completeness", "severity": "High"},
        )
        assert updated.user_metadata["dimension"] == "Completeness"
        assert updated.user_metadata["severity"] == "High"

    def test_metadata_only_edit_persists_on_incomplete_draft(self, svc, sql):
        """P17-A regression: a draft that is INCOMPLETE by the frontend's
        submit-completeness standards — required function parameters still
        null, no ``dimension``/``severity`` tags — must accept a plain
        metadata edit (e.g. changing the description) without requiring the
        caller to complete the rule first. Drafts are allowed to be
        incomplete; completeness is enforced at submit/approve time, not at
        save time. The incomplete definition must round-trip unchanged."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        incomplete_definition = RuleDefinition.model_validate(
            {
                "body": {"function": "has_no_aggr_outliers", "arguments": {"column": "{{column}}"}},
                "slots": [
                    {"name": "column", "family": "any", "position": 0, "cardinality": "one", "arg_key": "column"}
                ],
                # ``time_column`` is a required parameter of the function —
                # still unset on this draft, exactly like a rule created
                # before required-parameter gating existed.
                "parameters": [{"name": "time_column", "type": "string", "value": None}],
            }
        )
        draft = RegistryRule(
            rule_id="r1",
            mode="dqx_native",
            status="draft",
            version=0,
            definition=incomplete_definition,
            user_metadata={"name": "test"},  # no dimension / severity
        )
        sql.query.return_value = [_row_for(draft)]

        updated = svc.update_draft(
            "r1",
            user_email="alice@x",
            definition=incomplete_definition,
            user_metadata={"name": "test", "description": "edited description"},
        )

        assert updated.user_metadata["description"] == "edited description"
        assert updated.definition.parameters[0].value is None
        update_sql = next(c.args[0] for c in sql.execute.call_args_list if c.args[0].startswith("UPDATE"))
        assert "edited description" in update_sql
        assert '"value": null' in update_sql

    def test_edits_approved_rule_in_place_without_bumping_version(self, svc, sql):
        """Edit-in-place revision path: an ``approved`` rule is editable, its
        live definition/tags change, but its ``version`` stays N (no new
        snapshot) until the revision is re-submitted and re-approved."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        approved = RegistryRule(
            rule_id="r1", mode="dqx_native", status="approved", version=1, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(approved)]
        updated = svc.update_draft("r1", user_email="alice@x", user_metadata={"name": "renamed"})
        assert updated.status == "approved"
        assert updated.version == 1
        assert updated.user_metadata == {"name": "renamed"}
        update_sql = next(c.args[0] for c in sql.execute.call_args_list if c.args[0].startswith("UPDATE"))
        assert "dq_rule_versions" not in update_sql

    def test_edits_pending_approval_rule_in_place_without_leaving_the_queue(self, svc, sql):
        """An approver can correct a pending rule; it stays pending until approve."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        pending = RegistryRule(
            rule_id="r1",
            mode="dqx_native",
            status="pending_approval",
            version=1,
            definition=_native_definition(),
        )
        sql.query.return_value = [_row_for(pending)]
        from databricks_labs_dqx_app.backend.common.authorization import UserRole

        updated = svc.update_draft(
            "r1",
            user_email="approver@x",
            user_metadata={"name": "corrected"},
            editor_role=UserRole.RULE_APPROVER,
        )
        assert updated.status == "pending_approval"
        assert updated.version == 1
        assert updated.user_metadata == {"name": "corrected"}
        update_sql = next(c.args[0] for c in sql.execute.call_args_list if c.args[0].startswith("UPDATE"))
        assert "dq_rule_versions" not in update_sql

    def test_authors_cannot_edit_pending_approval_rules(self, svc, sql):
        from databricks_labs_dqx_app.backend.common.authorization import UserRole
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        pending = RegistryRule(
            rule_id="r1",
            mode="dqx_native",
            status="pending_approval",
            version=1,
            definition=_native_definition(),
        )
        sql.query.return_value = [_row_for(pending)]
        with pytest.raises(ValueError, match="approver or admin"):
            svc.update_draft(
                "r1",
                user_email="alice@x",
                user_metadata={"name": "sneak"},
                editor_role=UserRole.RULE_AUTHOR,
            )

    @pytest.mark.parametrize("status", ["rejected", "deprecated"])
    def test_rejects_editing_non_editable_status(self, svc, sql, status):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        rule = RegistryRule(rule_id="r1", mode="dqx_native", status=status, version=1, definition=_native_definition())
        sql.query.return_value = [_row_for(rule)]
        with pytest.raises(ValueError, match="can be"):
            svc.update_draft("r1", user_email="alice@x", user_metadata={"name": "x"})

    def test_missing_rule_raises(self, svc, sql):
        sql.query.return_value = []
        with pytest.raises(RuntimeError, match="not found"):
            svc.update_draft("missing", user_email="alice@x")

    def test_author_kind_is_updated_and_persisted(self, svc, sql):
        """AI provenance stamped during an edit-in-place session (e.g. a
        human accepts an AI-suggested field on an otherwise human-authored
        draft) must persist on update — both on the returned domain object
        and in the ``UPDATE`` SQL sent to the store."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(
            rule_id="r1",
            mode="dqx_native",
            status="draft",
            version=0,
            author_kind="human",
            definition=_native_definition(),
        )
        sql.query.return_value = [_row_for(draft)]
        updated = svc.update_draft("r1", user_email="alice@x", author_kind="ai_assisted")

        assert updated.author_kind == "ai_assisted"
        update_sql = next(c.args[0] for c in sql.execute.call_args_list if c.args[0].startswith("UPDATE"))
        assert "author_kind = 'ai_assisted'" in update_sql

    def test_author_kind_untouched_when_not_provided(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(
            rule_id="r1",
            mode="dqx_native",
            status="draft",
            version=0,
            author_kind="human",
            definition=_native_definition(),
        )
        sql.query.return_value = [_row_for(draft)]
        updated = svc.update_draft("r1", user_email="alice@x", user_metadata={"name": "x"})
        assert updated.author_kind == "human"

    def test_rejects_unsafe_sql_predicate(self, svc, sql):
        """A 'sql' mode definition whose predicate fails ``is_sql_query_safe``
        must be rejected at save time (mirrors the check
        ``materializer.render_check`` already applies at materialization),
        not persisted."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(rule_id="r1", mode="sql", status="draft", version=0, definition=_native_definition())
        sql.query.return_value = [_row_for(draft)]
        unsafe_definition = RuleDefinition.model_validate(
            {"body": {"predicate": "1=1; DROP TABLE users"}, "slots": [], "parameters": []}
        )
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        with pytest.raises(UnsafeSqlQueryError):
            svc.update_draft("r1", user_email="alice@x", mode="sql", definition=unsafe_definition)

    def test_rejects_unsafe_sql_query_in_native_mode(self, svc, sql):
        """A ``dqx_native`` check routed through the ``sql_query`` function
        must have its ``query`` argument validated too, not just genuine
        'sql'/'lowcode' mode bodies."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        draft = RegistryRule(
            rule_id="r1", mode="dqx_native", status="draft", version=0, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(draft)]
        unsafe_definition = RuleDefinition.model_validate(
            {
                "body": {"function": "sql_query", "arguments": {"query": "DROP TABLE users", "negate": False}},
                "slots": [],
                "parameters": [],
            }
        )
        with pytest.raises(UnsafeSqlQueryError):
            svc.update_draft("r1", user_email="alice@x", definition=unsafe_definition)

    def test_accepts_safe_sql_predicate(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(rule_id="r1", mode="sql", status="draft", version=0, definition=_native_definition())
        sql.query.return_value = [_row_for(draft)]
        safe_definition = RuleDefinition.model_validate(
            {"body": {"predicate": "{{column}} IS NOT NULL"}, "slots": [], "parameters": []}
        )
        updated = svc.update_draft("r1", user_email="alice@x", mode="sql", definition=safe_definition)
        assert updated.definition.body["predicate"] == "{{column}} IS NOT NULL"


# ---------------------------------------------------------------------------
# Lifecycle transitions
# ---------------------------------------------------------------------------


class TestLifecycle:
    def _rule(self, status: str, version: int = 0):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        return RegistryRule(
            rule_id="r1", mode="dqx_native", status=status, version=version, definition=_native_definition()
        )

    def test_submit_draft_to_pending(self, svc, sql):
        sql.query.return_value = [_row_for(self._rule("draft"))]
        updated = svc.submit("r1", "alice@x")
        assert updated.status == "pending_approval"

    def test_submit_approved_revision_to_pending_keeps_version(self, svc, sql):
        """Re-submitting an EDITED approved rule sends it back through the
        gate (approved -> pending_approval) WITHOUT bumping version — vN keeps
        serving until the revision is approved as vN+1."""
        published_def = RuleDefinition.model_validate(
            {"body": {"function": "is_not_empty", "arguments": {"column": "{{column}}"}}, "slots": [], "parameters": []}
        )
        sql.query.side_effect = [
            [_row_for(self._rule("approved", version=1))],  # submit._get (live, differs)
            [_version_row("r1", 1, published_def, {})],  # submit._get_version (snapshot differs -> modified)
            [_row_for(self._rule("approved", version=1))],  # _transition._get
        ]
        updated = svc.submit("r1", "alice@x")
        assert updated.status == "pending_approval"
        assert updated.version == 1

    def test_submit_unchanged_approved_raises_no_changes(self, svc, sql):
        """Submitting an approved rule with NO unpublished edits is rejected
        (would only mint an identical, empty vN+1)."""
        live = self._rule("approved", version=1)
        sql.query.side_effect = [
            [_row_for(live)],  # submit._get
            [_version_row("r1", 1, live.definition, {})],  # submit._get_version (snapshot matches live)
        ]
        with pytest.raises(ValueError, match="No changes to submit"):
            svc.submit("r1", "alice@x")

    def test_submit_rejects_invalid_transition(self, svc, sql):
        sql.query.return_value = [_row_for(self._rule("deprecated", version=1))]
        with pytest.raises(ValueError, match="Cannot transition"):
            svc.submit("r1", "alice@x")

    def test_submit_rejects_missing_required_tag(self, sql, app_settings):
        app_settings.get_label_definitions.return_value = [{"key": "owner_group", "values": ["a"], "required": True}]
        sql.query.return_value = [_row_for(self._rule("draft"))]
        svc = RegistryService(sql=sql, app_settings=app_settings)
        with pytest.raises(ValueError, match="owner_group"):
            svc.submit("r1", "alice@x")
        sql.execute.assert_not_called()

    def test_submit_fails_closed_when_label_definitions_are_unavailable(self, sql, app_settings):
        from databricks_labs_dqx_app.backend.services.registry_service import LabelDefinitionsUnavailableError

        app_settings.get_label_definitions.side_effect = RuntimeError("settings unavailable")
        sql.query.return_value = [_row_for(self._rule("draft"))]
        svc = RegistryService(sql=sql, app_settings=app_settings)
        with pytest.raises(LabelDefinitionsUnavailableError, match="tag definitions"):
            svc.submit("r1", "alice@x")
        sql.execute.assert_not_called()

    def test_submit_fails_closed_when_label_definitions_are_malformed(self, sql, app_settings):
        from databricks_labs_dqx_app.backend.services.registry_service import LabelDefinitionsUnavailableError

        def read_definitions(*, strict: bool = False) -> list[dict]:
            # Mirrors AppSettingsService: a malformed value degrades to [] unless strict.
            if strict:
                raise ValueError("label_definitions setting is not a list")
            return []

        app_settings.get_label_definitions.side_effect = read_definitions
        sql.query.return_value = [_row_for(self._rule("draft"))]
        svc = RegistryService(sql=sql, app_settings=app_settings)
        with pytest.raises(LabelDefinitionsUnavailableError, match="tag definitions"):
            svc.submit("r1", "alice@x")
        sql.execute.assert_not_called()

    def test_submit_reads_fresh_label_definitions_per_submission(self, sql, app_settings):
        first = self._rule("draft")
        second = self._rule("draft").model_copy(update={"rule_id": "r2"})
        sql.query.side_effect = [
            [_row_for(first)],
            [_row_for(first)],
            [_row_for(second)],
            [_row_for(second)],
        ]
        svc = RegistryService(sql=sql, app_settings=app_settings)
        svc.submit("r1", "alice@x")
        svc.submit("r2", "alice@x")
        assert app_settings.get_label_definitions.call_count == 2
        assert sql.query.call_count == 4

    def test_batch_submit_shares_label_definitions_without_duplicate_rule_reads(self, sql, app_settings):
        first = self._rule("draft")
        second = self._rule("draft").model_copy(update={"rule_id": "r2"})
        sql.query.side_effect = [
            [_row_for(first)],
            [_row_for(first)],
            [_row_for(second)],
            [_row_for(second)],
        ]
        svc = RegistryService(sql=sql, app_settings=app_settings)
        svc.submit("r1", "alice@x", label_definitions=[])
        svc.submit("r2", "alice@x", label_definitions=[])
        app_settings.get_label_definitions.assert_not_called()
        assert sql.query.call_count == 4

    def test_reject_first_draft_is_terminal(self, svc, sql):
        """Rejecting a first-time draft's review (version 0) is terminal."""
        sql.query.return_value = [_row_for(self._rule("pending_approval", version=0))]
        updated = svc.reject("r1", "approver@x")
        assert updated.status == "rejected"

    def test_reject_published_revision_returns_to_approved(self, svc, sql):
        """Rejecting a REVISION of an already-published rule (version >= 1)
        returns it to approved-at-vN with the live edits retained."""
        sql.query.return_value = [_row_for(self._rule("pending_approval", version=1))]
        updated = svc.reject("r1", "approver@x")
        assert updated.status == "approved"
        assert updated.version == 1

    def test_approve_bumps_version_and_writes_snapshot(self, svc, sql):
        pending = self._rule("pending_approval")
        sql.query.side_effect = [[_row_for(pending)], [_cas_confirm_row(pending, approver="approver@x")]]
        updated = svc.approve("r1", "approver@x")
        assert updated.status == "approved"
        assert updated.version == 1
        calls = [c.args[0] for c in sql.execute.call_args_list]
        assert any("dq_rule_versions" in c for c in calls)

    def test_approve_freezes_mode_into_snapshot(self, svc, sql):
        """Publishing freezes the rule's authoring mode into the
        dq_rule_versions snapshot so a later in-place mode switch can't corrupt
        the served vN's rendering."""
        rule = self._rule("pending_approval")
        rule.mode = "sql"
        sql.query.side_effect = [[_row_for(rule)], [_cas_confirm_row(rule, approver="approver@x")]]
        svc.approve("r1", "approver@x")
        snapshot_insert = next(
            c.args[0]
            for c in sql.execute.call_args_list
            if "INSERT INTO" in c.args[0] and "dq_rule_versions" in c.args[0]
        )
        assert "mode" in snapshot_insert
        assert "'sql'" in snapshot_insert

    def test_reapprove_after_second_submit_bumps_to_v2(self, svc, sql):
        pending = self._rule("pending_approval", version=1)
        sql.query.side_effect = [[_row_for(pending)], [_cas_confirm_row(pending, approver="approver@x")]]
        updated = svc.approve("r1", "approver@x")
        assert updated.version == 2

    def test_concurrent_approve_race_raises_error(self, svc, sql):
        """Two concurrent approvals of the same pending rule: the second one should fail.

        Simulates:
        1. Approver A reads rule at version=N, status=pending_approval
        2. Approver B reads rule at version=N, status=pending_approval
        3. Approver A succeeds in updating to version=N+1, status=approved
        4. Approver B attempts the update but the WHERE clause fails (version already N+1)
        5. Approver B's re-read sees version=N+1 but updated_by!=approver_b
        6. CAS returns False and RuntimeError is raised
        """
        pending = self._rule("pending_approval")
        # When Approver B calls approve(), they first read the rule (still at version=0, pending)
        # Then the UPDATE WHERE version=0 AND status=pending fails because Approver A already changed it
        # The re-read sees version=1, status=approved, updated_by=alice (not bob)
        sql.query.side_effect = [
            [_row_for(pending)],  # approve._get reads pending at version=0
            [_row_for(pending.model_copy(update={"version": 1, "status": "approved", "updated_by": "alice@x"}))],
            # CAS re-read sees it's already been updated by Alice
        ]

        with pytest.raises(RuntimeError, match="Concurrent modification"):
            svc.approve("r1", "bob@x")

    def test_reject_pending(self, svc, sql):
        sql.query.return_value = [_row_for(self._rule("pending_approval"))]
        updated = svc.reject("r1", "approver@x")
        assert updated.status == "rejected"

    def test_revoke_first_submission_returns_to_draft(self, svc, sql):
        sql.query.return_value = [_row_for(self._rule("pending_approval", version=0))]
        updated = svc.revoke("r1", "author@x")
        assert updated.status == "draft"

    def test_revoke_revision_returns_to_approved(self, svc, sql):
        sql.query.return_value = [_row_for(self._rule("pending_approval", version=1))]
        updated = svc.revoke("r1", "author@x")
        assert updated.status == "approved"

    @pytest.mark.parametrize("version", [0, 1])
    def test_reject_records_a_reject_in_the_history(self, svc, sql, version):
        """Rejecting a published rule's review and withdrawing it both return it to
        approved, so the history names each instead of the status they land on."""
        sql.query.return_value = [_row_for(self._rule("pending_approval", version=version))]
        svc.reject("r1", "approver@x", rationale="too broad")
        (step,) = _history_steps(sql)
        assert (step["action"], step["rationale"]) == ("reject", "too broad")

    @pytest.mark.parametrize("version", [0, 1])
    def test_revoke_records_a_withdraw_in_the_history(self, svc, sql, version):
        sql.query.return_value = [_row_for(self._rule("pending_approval", version=version))]
        svc.revoke("r1", "author@x")
        (step,) = _history_steps(sql)
        assert step["action"] == "withdraw"

    @pytest.mark.parametrize(
        ("status", "transition", "expected"),
        [
            ("draft", "submit", ("submit", "draft", "pending_approval")),
            ("approved", "deprecate", ("deprecate", "approved", "deprecated")),
            ("deprecated", "undeprecate", ("reinstate", "deprecated", "approved")),
        ],
    )
    def test_each_transition_records_its_lifecycle_step(self, svc, sql, status, transition, expected):
        sql.query.return_value = [_row_for(self._rule(status, version=1 if status != "draft" else 0))]
        getattr(svc, transition)("r1", "alice@x")
        (step,) = _history_steps(sql)
        assert (step["action"], step["prev_status"], step["new_status"]) == expected
        assert step["object_type"] == "registry_rule"

    def test_an_auto_approval_is_recorded_as_automatic(self, svc, sql):
        pending = self._rule("pending_approval")
        sql.query.side_effect = [[_row_for(pending)], [_cas_confirm_row(pending, approver="bob@x (auto)")]]
        svc.approve("r1", "bob@x (auto)")
        steps = _history_steps(sql)
        assert [(s["action"], s["changed_by"], s["is_automatic"]) for s in steps] == [("approve", "bob@x", True)]

    def test_cannot_revoke_non_pending(self, svc, sql):
        sql.query.return_value = [_row_for(self._rule("draft"))]
        with pytest.raises(ValueError, match="not pending approval"):
            svc.revoke("r1", "author@x")

    def test_deprecate_approved(self, svc, sql):
        sql.query.return_value = [_row_for(self._rule("approved", version=1))]
        updated = svc.deprecate("r1", "approver@x")
        assert updated.status == "deprecated"

    def test_undeprecate_does_not_bump_version(self, svc, sql):
        sql.query.return_value = [_row_for(self._rule("deprecated", version=2))]
        updated = svc.undeprecate("r1", "approver@x")
        assert updated.status == "approved"
        assert updated.version == 2

    def test_cannot_deprecate_draft(self, svc, sql):
        sql.query.return_value = [_row_for(self._rule("draft"))]
        with pytest.raises(ValueError):
            svc.deprecate("r1", "approver@x")

    def test_transition_missing_rule_raises(self, svc, sql):
        sql.query.return_value = []
        with pytest.raises(RuntimeError, match="not found"):
            svc.submit("missing", "alice@x")


# ---------------------------------------------------------------------------
# Delete
# ---------------------------------------------------------------------------


class TestDelete:
    def test_delete_removes_row_and_records_history(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        rule = RegistryRule(rule_id="r1", mode="dqx_native", status="draft", version=0, definition=_native_definition())
        sql.query.return_value = [_row_for(rule)]
        svc.delete("r1", "alice@x")
        calls = [c.args[0] for c in sql.execute.call_args_list]
        assert any(c.startswith("DELETE FROM") and "dq_rules" in c for c in calls)
        assert [step["action"] for step in _history_steps(sql)] == ["delete"]

    def test_delete_missing_rule_raises(self, svc, sql):
        sql.query.return_value = []
        with pytest.raises(RuntimeError, match="not found"):
            svc.delete("missing", "alice@x")


class TestDeleteBuiltinRules:
    def test_deletes_builtin_rows_and_versions_returns_count(self, svc, sql):
        sql.query.return_value = [["b1"], ["b2"]]
        deleted = svc.delete_builtin_rules()
        assert deleted == 2
        calls = [c.args[0] for c in sql.execute.call_args_list]
        versions_delete = next(c for c in calls if c.startswith("DELETE FROM") and "dq_rule_versions" in c)
        assert "'b1'" in versions_delete and "'b2'" in versions_delete
        rules_delete = next(
            c for c in calls if c.startswith("DELETE FROM") and "dq_rules " in c and "dq_rule_versions" not in c
        )
        # CRUD-builder shortcut identifier-quotes the column.
        assert "`is_builtin` = TRUE" in rules_delete

    def test_no_builtins_is_noop(self, svc, sql):
        sql.query.return_value = []
        deleted = svc.delete_builtin_rules()
        assert deleted == 0
        sql.execute.assert_not_called()


# ---------------------------------------------------------------------------
# list_rules / get_rule
# ---------------------------------------------------------------------------


class TestFillOwnerDisplayNames:
    def test_delegates_to_the_shared_helper_for_the_rules_table(self, svc, sql, monkeypatch):
        import databricks_labs_dqx_app.backend.services.registry_service as mod

        calls: list = []
        monkeypatch.setattr(mod, "fill_owner_display_names_from_cache", lambda *a, **kw: calls.append((a, kw)))
        objects, defer, mark = [object()], object(), object()

        svc.fill_owner_display_names(objects, defer=defer, mark_unverified=mark)

        [(args, kwargs)] = calls
        assert args[0] is objects
        assert args[2] is sql
        assert "dq_rules" in args[3]
        assert kwargs == {"defer": defer, "mark_unverified": mark}


class TestListAndGet:
    def test_list_filters_by_status_in_sql(self, svc, sql):
        sql.query.return_value = []
        svc.list_rules(status="approved")
        called_sql = sql.query.call_args[0][0]
        assert "status = 'approved'" in called_sql

    def test_list_filters_by_dimension_in_python(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        a = RegistryRule(
            rule_id="a",
            mode="dqx_native",
            status="approved",
            version=1,
            definition=_native_definition(),
            user_metadata={"dimension": "Validity"},
        )
        b = RegistryRule(
            rule_id="b",
            mode="dqx_native",
            status="approved",
            version=1,
            definition=_native_definition(),
            user_metadata={"dimension": "Completeness"},
        )
        # First query: the list itself; second: the modified-snapshot batch
        # for the filtered (published) rules — empty here (no modified state
        # under test).
        sql.query.side_effect = [[_row_for(a), _row_for(b)], []]
        result = svc.list_rules(dimension="Validity")
        assert [r.rule_id for r in result] == ["a"]

    def test_list_filters_by_rule_ids_in_python(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        a = RegistryRule(rule_id="a", mode="dqx_native", status="approved", version=1, definition=_native_definition())
        b = RegistryRule(rule_id="b", mode="dqx_native", status="approved", version=1, definition=_native_definition())
        c = RegistryRule(rule_id="c", mode="dqx_native", status="approved", version=1, definition=_native_definition())
        # First query: the list; second: the modified-snapshot batch (empty).
        sql.query.side_effect = [[_row_for(a), _row_for(b), _row_for(c)], []]
        result = svc.list_rules(rule_ids=["a", "c"])
        assert {r.rule_id for r in result} == {"a", "c"}

    def test_get_rule_returns_none_when_missing(self, svc, sql):
        sql.query.return_value = []
        assert svc.get_rule("missing") is None

    def test_get_rule_with_version_none_for_unpublished(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(
            rule_id="r1", mode="dqx_native", status="draft", version=0, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(draft)]
        result = svc.get_rule_with_version("r1")
        assert result is not None
        rule, version = result
        assert version is None

    def test_get_rule_by_fingerprint_found(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule
        from databricks_labs_dqx_app.backend.registry_fingerprint import compute_registry_rule_fingerprint

        rule = RegistryRule(
            rule_id="r1", mode="dqx_native", status="approved", version=1, definition=_native_definition()
        )
        rule.fingerprint = compute_registry_rule_fingerprint(rule)
        sql.query.return_value = [_row_for(rule)]
        found = svc.get_rule_by_fingerprint(rule.fingerprint)
        assert found is not None
        assert found.rule_id == "r1"
        called_sql = sql.query.call_args[0][0]
        assert "fingerprint = " in called_sql

    def test_get_rule_by_fingerprint_not_found(self, svc, sql):
        sql.query.return_value = []
        assert svc.get_rule_by_fingerprint("deadbeef") is None

    def test_get_active_rule_by_fingerprint_scopes_to_active_and_prefers_approved(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        rule = RegistryRule(
            rule_id="r1", mode="dqx_native", status="approved", version=1, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(rule)]
        found = svc.get_active_rule_by_fingerprint("fp1")
        assert found is not None and found.rule_id == "r1"
        called_sql = sql.query.call_args[0][0]
        # Only active statuses are eligible; rejected/deprecated re-imports recreate.
        assert "status IN ('draft', 'pending_approval', 'approved')" in called_sql
        # An approved match wins over a draft/pending one so it can apply immediately.
        assert "WHEN 'approved' THEN 0" in called_sql

    def test_get_active_rule_by_fingerprint_not_found(self, svc, sql):
        sql.query.return_value = []
        assert svc.get_active_rule_by_fingerprint("deadbeef") is None

    def test_compute_definition_fingerprint_matches_created_rule(self, svc):
        # The unsaved-triple fingerprint must equal what create_rule would store,
        # otherwise dedup would never match a freshly-imported rule.
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule
        from databricks_labs_dqx_app.backend.registry_fingerprint import compute_registry_rule_fingerprint

        definition = _native_definition()
        expected = compute_registry_rule_fingerprint(
            RegistryRule(rule_id="x", mode="dqx_native", status="draft", version=0, definition=definition)
        )
        assert svc.compute_definition_fingerprint("dqx_native", definition) == expected


class TestGetRulesMany:
    """``get_rules_many`` — batched ``get_rule`` for the list-view count path (B2-141)."""

    def test_resolves_many_rules_in_one_query(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        r1 = RegistryRule(
            rule_id="r1", mode="dqx_native", status="approved", version=1, definition=_native_definition()
        )
        r2 = RegistryRule(rule_id="r2", mode="dqx_native", status="draft", version=0, definition=_native_definition())
        sql.query.return_value = [_row_for(r1), _row_for(r2)]
        result = svc.get_rules_many(["r1", "r2", "r1"])  # duplicate collapses
        assert set(result) == {"r1", "r2"}
        assert result["r1"].rule_id == "r1"
        # ONE query for all ids — not one per id.
        assert sql.query.call_count == 1
        called_sql = sql.query.call_args[0][0]
        assert "rule_id IN (" in called_sql

    def test_empty_input_issues_no_query(self, svc, sql):
        assert svc.get_rules_many([]) == {}
        sql.query.assert_not_called()

    def test_missing_ids_absent_from_result(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        r1 = RegistryRule(
            rule_id="r1", mode="dqx_native", status="approved", version=1, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(r1)]
        result = svc.get_rules_many(["r1", "gone"])
        assert set(result) == {"r1"}

    def test_parity_with_get_rule(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        r1 = RegistryRule(
            rule_id="r1", mode="dqx_native", status="approved", version=1, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(r1)]
        single = svc.get_rule("r1")
        sql.query.return_value = [_row_for(r1)]
        batched = svc.get_rules_many(["r1"])["r1"]
        assert batched.model_dump() == single.model_dump()


class TestGetVersionsMany:
    """``get_versions_many`` — batched ``get_version`` for the list-view count path (B2-141)."""

    def test_resolves_many_pairs_in_one_query(self, svc, sql):
        sql.query.return_value = [
            _version_row("r1", 1, _native_definition(), {"name": "v1"}),
            _version_row("r2", 3, _native_definition(), {"name": "v2"}),
        ]
        result = svc.get_versions_many([("r1", 1), ("r2", 3), ("r1", 1)])  # dup collapses
        assert set(result) == {("r1", 1), ("r2", 3)}
        assert result[("r1", 1)].version == 1
        assert sql.query.call_count == 1
        called_sql = sql.query.call_args[0][0]
        assert " OR " in called_sql or "rule_id = " in called_sql

    def test_empty_input_issues_no_query(self, svc, sql):
        assert svc.get_versions_many([]) == {}
        sql.query.assert_not_called()

    def test_parity_with_get_version(self, svc, sql):
        sql.query.return_value = [_version_row("r1", 1, _native_definition(), {"name": "v1"})]
        single = svc.get_version("r1", 1)
        sql.query.return_value = [_version_row("r1", 1, _native_definition(), {"name": "v1"})]
        batched = svc.get_versions_many([("r1", 1)])[("r1", 1)]
        assert single is not None
        assert batched.model_dump() == single.model_dump()


# ---------------------------------------------------------------------------
# seed_builtin_rule (Phase 2C)
# ---------------------------------------------------------------------------


class TestSeedBuiltinRule:
    def test_creates_approved_v1_rule_with_snapshot(self, svc, sql):
        rule = svc.seed_builtin_rule(
            definition=_native_definition(),
            user_metadata={"name": "Is not null", "dimension": "Completeness", "severity": "Medium"},
        )
        assert rule.status == "approved"
        assert rule.version == 1
        assert rule.is_builtin is True
        assert rule.source == "builtin"
        assert rule.fingerprint
        # Regression guard: seeded built-in (OOTB) rules must always be
        # dqx_native — never lowcode/sql — per "Don't auto-create OOTB DQX
        # low-code rules."
        assert rule.mode == "dqx_native"
        calls = [c.args[0] for c in sql.execute.call_args_list]
        assert any("INSERT INTO dqx_test.dqx_app_test.dq_rules " in c for c in calls)
        assert any("dq_rule_versions" in c for c in calls)
        assert [(step["action"], step["new_status"]) for step in _history_steps(sql)] == [("create", "approved")]

    def test_uses_provided_owner_and_user_email(self, svc, sql):
        rule = svc.seed_builtin_rule(
            definition=_native_definition(),
            user_metadata={},
            user_email="system",
            owner="system",
        )
        assert rule.created_by == "system"
        assert rule.owner == "system"

    def test_rejects_unsafe_sql_definition(self, svc, sql):
        """seed_builtin_rule applies the same SQL-safety gate as create_rule and update_draft.

        Unsafe SQL definitions must be rejected at save time, not persisted at
        status='approved'. This ensures seeded built-in rules can never carry
        prohibited statements.
        """
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        unsafe_definition = RuleDefinition.model_validate(
            {
                "body": {"function": "sql_query", "arguments": {"query": "DROP TABLE users", "negate": False}},
                "slots": [],
                "parameters": [],
            }
        )
        with pytest.raises(UnsafeSqlQueryError):
            svc.seed_builtin_rule(definition=unsafe_definition, user_metadata={})


# ---------------------------------------------------------------------------
# Modified-since-publish detection + version history
# ---------------------------------------------------------------------------


def _version_row(rule_id, version, definition, user_metadata, polarity=None, mode="dqx_native"):
    """Build a SELECT row matching ``RegistryService._row_to_version`` order."""
    return [
        rule_id,
        str(version),
        json.dumps(definition.model_dump(mode="json")),
        polarity,
        json.dumps(user_metadata),
        "author@x",
        "2026-07-02T00:00:00+00:00",
        mode,
    ]


class TestModifiedSincePublish:
    def _approved(self, definition, metadata):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        return RegistryRule(
            rule_id="r1",
            mode="dqx_native",
            status="approved",
            version=1,
            definition=definition,
            user_metadata=metadata,
        )

    def test_not_modified_when_live_matches_snapshot(self, svc, sql):
        definition = _native_definition()
        metadata = {"name": "n"}
        rule = self._approved(definition, metadata)
        sql.query.side_effect = [
            [_row_for(rule)],  # _get
            [_version_row("r1", 1, definition, metadata)],  # _get_version
        ]
        result = svc.get_rule_with_version("r1")
        assert result is not None
        got_rule, _ = result
        assert got_rule.modified_since_publish is False

    def test_modified_when_definition_differs(self, svc, sql):
        live_def = RuleDefinition.model_validate(
            {"body": {"function": "is_not_null", "arguments": {"column": "{{column}}"}}, "slots": [], "parameters": []}
        )
        published_def = RuleDefinition.model_validate(
            {"body": {"function": "is_not_empty", "arguments": {"column": "{{column}}"}}, "slots": [], "parameters": []}
        )
        rule = self._approved(live_def, {"name": "n"})
        sql.query.side_effect = [
            [_row_for(rule)],
            [_version_row("r1", 1, published_def, {"name": "n"})],
        ]
        got_rule, _ = svc.get_rule_with_version("r1")
        assert got_rule.modified_since_publish is True

    def test_modified_when_metadata_differs(self, svc, sql):
        definition = _native_definition()
        rule = self._approved(definition, {"name": "new", "severity": "High"})
        sql.query.side_effect = [
            [_row_for(rule)],
            [_version_row("r1", 1, definition, {"name": "old", "severity": "High"})],
        ]
        got_rule, _ = svc.get_rule_with_version("r1")
        assert got_rule.modified_since_publish is True

    def test_list_attaches_modified_flag(self, svc, sql):
        definition = _native_definition()
        rule = self._approved(definition, {"name": "live"})
        # ``_attach_modified`` selects a 6-column batch row
        # (rule_id, version, definition, polarity, user_metadata, mode).
        attach_row = [
            "r1",
            "1",
            json.dumps(definition.model_dump(mode="json")),
            None,
            json.dumps({"name": "published"}),
            "dqx_native",
        ]
        sql.query.side_effect = [
            [_row_for(rule)],  # list query
            [attach_row],  # _attach_modified batch
        ]
        rules = svc.list_rules()
        assert len(rules) == 1
        assert rules[0].modified_since_publish is True

    def test_modified_when_mode_differs(self, svc, sql):
        """A mode switch on the live approved rule (e.g. native -> sql) is
        flagged as modified even when the definition/tags are unchanged."""
        definition = _native_definition()
        rule = self._approved(definition, {"name": "n"})
        rule.mode = "sql"  # live edited in place
        sql.query.side_effect = [
            [_row_for(rule)],
            [_version_row("r1", 1, definition, {"name": "n"}, mode="dqx_native")],
        ]
        got_rule, _ = svc.get_rule_with_version("r1")
        assert got_rule.modified_since_publish is True

    def test_list_no_snapshot_query_when_all_unpublished(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(
            rule_id="d1", mode="dqx_native", status="draft", version=0, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(draft)]
        rules = svc.list_rules()
        assert rules[0].modified_since_publish is False
        # Only the list query itself runs — no snapshot batch for unpublished rules.
        assert sql.query.call_count == 1


class TestListVersions:
    def test_lists_versions_newest_first(self, svc, sql):
        definition = _native_definition()
        sql.query.return_value = [
            _version_row("r1", 2, definition, {"name": "v2"}),
            _version_row("r1", 1, definition, {"name": "v1"}),
        ]
        versions = svc.list_versions("r1")
        assert [v.version for v in versions] == [2, 1]
        called_sql = sql.query.call_args[0][0]
        assert "ORDER BY version DESC" in called_sql

    def test_empty_when_no_versions(self, svc, sql):
        sql.query.return_value = []
        assert svc.list_versions("r1") == []


class TestMatchOrCreateApprovedRule:
    """The profiling match-or-create-and-approve primitive (idempotent by fingerprint)."""

    def _approved(self):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        rule = RegistryRule(
            rule_id="approved1",
            mode="dqx_native",
            status="approved",
            version=1,
            definition=_native_definition(),
            user_metadata={"name": "Is not null"},
        )
        rule.fingerprint = "fp-existing"
        return rule

    def test_reuses_existing_approved_rule_without_creating(self, svc, sql):
        approved = self._approved()
        sql.query.return_value = [_row_for(approved)]

        rule, created = svc.match_or_create_approved_rule(_native_definition(), {"name": "x"}, "alice@x")

        assert created is False
        assert rule is not None
        assert rule.rule_id == "approved1"
        # No INSERT into dq_rules — the existing approved rule was reused.
        assert not any("INSERT INTO dqx_test.dqx_app_test.dq_rules " in c.args[0] for c in sql.execute.call_args_list)

    def test_idempotent_on_rerun(self, svc, sql):
        # A second suggest run finds the rule the first run created (same
        # fingerprint) and reuses it — never a duplicate.
        approved = self._approved()
        sql.query.return_value = [_row_for(approved)]

        first, first_created = svc.match_or_create_approved_rule(_native_definition(), {}, "alice@x")
        second, second_created = svc.match_or_create_approved_rule(_native_definition(), {}, "alice@x")

        assert first_created is False and second_created is False
        assert first.rule_id == second.rule_id == "approved1"

    def test_skips_when_non_approved_duplicate_exists(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        draft = RegistryRule(
            rule_id="draft1", mode="dqx_native", status="draft", version=0, definition=_native_definition()
        )
        # get_approved -> none; get_rule_by_fingerprint -> a draft (foreign work).
        sql.query.side_effect = [[], [_row_for(draft)]]

        rule, created = svc.match_or_create_approved_rule(_native_definition(), {}, "alice@x")

        assert rule is None
        assert created is False
        # Neither duplicated nor auto-approved someone else's draft.
        assert not sql.execute.called

    def test_creates_and_approves_when_absent(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        # Query order: get_approved([]), get_rule_by_fingerprint([]),
        # create_rule._dedup_warning([]), submit._get(draft), _transition._get(draft),
        # approve._get(pending), approve's CAS re-read(approved).
        def draft_row():
            r = RegistryRule(
                rule_id="new1", mode="dqx_native", status="draft", version=0, definition=_native_definition()
            )
            return _row_for(r)

        pending = RegistryRule(
            rule_id="new1", mode="dqx_native", status="pending_approval", version=0, definition=_native_definition()
        )

        sql.query.side_effect = [
            [],
            [],
            [],
            [draft_row()],
            [draft_row()],
            [_row_for(pending)],
            [_cas_confirm_row(pending, approver="alice@x")],
        ]

        rule, created = svc.match_or_create_approved_rule(
            _native_definition(), {"name": "Is not null", "dimension": "Completeness"}, "alice@x"
        )

        assert created is True
        assert rule is not None
        assert rule.status == "approved"
        assert rule.version == 1
        executed = [c.args[0] for c in sql.execute.call_args_list]
        # A new dq_rules row was inserted and a frozen version snapshot written
        # (i.e. it was published/approved, not left as a draft).
        assert any("INSERT INTO dqx_test.dqx_app_test.dq_rules " in s for s in executed)
        assert any("INSERT INTO dqx_test.dqx_app_test.dq_rule_versions" in s for s in executed)

    def test_match_or_create_rejects_missing_required_tag_before_creating(self, sql, app_settings):
        from databricks_labs_dqx_app.backend.services.registry_service import MissingRequiredTagsError

        app_settings.get_label_definitions.return_value = [{"key": "owner_group", "values": ["a"], "required": True}]
        sql.query.side_effect = [[], []]
        svc = RegistryService(sql=sql, app_settings=app_settings)
        with pytest.raises(MissingRequiredTagsError, match="owner_group") as excinfo:
            svc.match_or_create_approved_rule(_native_definition(), {}, "alice@x")
        assert excinfo.value.missing == ["owner_group"]
        # No draft is created, so a later retry (after a default is set) isn't
        # blocked by a stuck same-fingerprint draft.
        sql.execute.assert_not_called()

    def test_match_or_create_applies_mandatory_tag_default(self, sql, app_settings):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        app_settings.get_label_definitions.return_value = [
            {"key": "owner_group", "values": ["core", "edge"], "required": True, "default_value": "core"}
        ]
        draft = RegistryRule(
            rule_id="new1",
            mode="dqx_native",
            status="draft",
            version=0,
            definition=_native_definition(),
            user_metadata={"owner_group": "core"},
        )
        pending = draft.model_copy(update={"status": "pending_approval"})
        sql.query.side_effect = [
            [],
            [],
            [],
            [_row_for(draft)],
            [_row_for(draft)],
            [_row_for(pending)],
            [_cas_confirm_row(pending, approver="alice@x")],
        ]
        svc = RegistryService(sql=sql, app_settings=app_settings)
        rule, created = svc.match_or_create_approved_rule(_native_definition(), {"name": "Is not null"}, "alice@x")
        assert created is True
        assert rule is not None
        assert rule.status == "approved"
        inserts = [
            c.args[0] for c in sql.execute.call_args_list if "INSERT INTO dqx_test.dqx_app_test.dq_rules " in c.args[0]
        ]
        assert len(inserts) == 1
        assert '"owner_group": "core"' in inserts[0]

    def test_new_rule_attributed_to_profiling(self, svc, sql):
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        def draft_row():
            r = RegistryRule(
                rule_id="new1", mode="dqx_native", status="draft", version=0, definition=_native_definition()
            )
            return _row_for(r)

        pending = RegistryRule(
            rule_id="new1", mode="dqx_native", status="pending_approval", version=0, definition=_native_definition()
        )

        sql.query.side_effect = [
            [],
            [],
            [],
            [draft_row()],
            [draft_row()],
            [_row_for(pending)],
            [_cas_confirm_row(pending, approver="alice@x")],
        ]

        svc.match_or_create_approved_rule(_native_definition(), {}, "alice@x")

        insert = next(
            c.args[0] for c in sql.execute.call_args_list if "INSERT INTO dqx_test.dqx_app_test.dq_rules " in c.args[0]
        )
        # source='profiling' + author_kind='ai_assisted' ("Co-authored with AI")
        # make the auto-created rule auditable.
        assert "'profiling'" in insert
        assert "'ai_assisted'" in insert

    def test_match_or_create_seeds_grants_on_create(self, sql, app_settings):
        """match_or_create_approved_rule seeds grants when it creates a new rule (created=True).

        Since match_or_create_approved_rule delegates to create_rule, the seeding
        happens inside create_rule and is covered by test_create_rule_seeds_default_grants.
        This test pins that seeding fires exactly once per created rule via the whole path.
        """
        from unittest.mock import create_autospec
        from databricks_labs_dqx_app.backend.common.permissions import ObjectType
        from databricks_labs_dqx_app.backend.registry_fingerprint import compute_registry_rule_fingerprint
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule
        from databricks_labs_dqx_app.backend.services.permissions_service import PermissionsService

        perms = create_autospec(PermissionsService, instance=True)
        svc = RegistryService(sql=sql, permissions=perms, app_settings=app_settings)

        # Build rows for the newly created rule at different lifecycle stages
        defn = _native_definition()

        def _draft_row() -> list:
            r = RegistryRule(
                rule_id="new-profiling-rule",
                mode="dqx_native",
                status="draft",
                version=0,
                definition=defn,
            )
            r.fingerprint = compute_registry_rule_fingerprint(r)
            return _row_for(r, status="draft", version=0)

        pending = RegistryRule(
            rule_id="new-profiling-rule",
            mode="dqx_native",
            status="pending_approval",
            version=0,
            definition=defn,
        )
        pending.fingerprint = compute_registry_rule_fingerprint(pending)

        # 7 query calls matching the existing test_new_rule_attributed_to_profiling pattern:
        # 1: find_approved_rule_for_definition → empty
        # 2: get_rule_by_fingerprint (any-status check) → empty
        # 3: _dedup_warning in create_rule → empty
        # 4: submit→_get → draft row
        # 5: submit→_transition→_get → draft row
        # 6: approve→_get → pending row
        # 7: approve→_update_approve_cas re-read → committed approved row
        sql.query.side_effect = [
            [],
            [],
            [],
            [_draft_row()],
            [_draft_row()],
            [_row_for(pending)],
            [_cas_confirm_row(pending, approver="alice@x")],
        ]
        rule, created = svc.match_or_create_approved_rule(defn, {"name": "x"}, "alice@x")
        assert created is True
        # seeding fires exactly once (from create_rule); the seeded rule_id is the
        # internally generated UUID (not the mock row's id), so we check call count
        # and object_type/owner rather than the exact id.
        assert perms.seed_default_grants.call_count == 1
        call_args = perms.seed_default_grants.call_args
        assert call_args.args[0] == ObjectType.REGISTRY_RULE.value
        assert call_args.kwargs["owner_email"] == "alice@x"
        assert call_args.kwargs["grantor"] == "alice@x"

    def test_match_or_create_does_not_seed_on_match(self, sql, app_settings):
        """match_or_create_approved_rule does NOT seed when it matches an existing rule."""
        from unittest.mock import create_autospec
        from databricks_labs_dqx_app.backend.registry_fingerprint import compute_registry_rule_fingerprint
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule
        from databricks_labs_dqx_app.backend.services.permissions_service import PermissionsService

        perms = create_autospec(PermissionsService, instance=True)
        svc = RegistryService(sql=sql, permissions=perms, app_settings=app_settings)

        defn = _native_definition()
        existing = RegistryRule(rule_id="existing-r1", mode="dqx_native", status="approved", version=1, definition=defn)
        existing.fingerprint = compute_registry_rule_fingerprint(existing)
        sql.query.return_value = [_row_for(existing, status="approved", version=1)]
        rule, created = svc.match_or_create_approved_rule(defn, {}, "alice@x")
        assert created is False
        perms.seed_default_grants.assert_not_called()


# ---------------------------------------------------------------------------
# filter field on RuleDefinition (Task 5)
# ---------------------------------------------------------------------------


class TestFilterFieldOnCreateRule:
    def test_safe_filter_persists_on_definition(self, svc, sql):
        """A safe SQL filter on RuleDefinition threads through create_rule
        and is stored in the definition blob."""
        definition = _native_definition()
        definition.filter = "amount > 0"
        rule, _ = svc.create_rule(mode="dqx_native", definition=definition, user_email="alice@x")
        assert rule.definition.filter == "amount > 0"

    def test_safe_filter_freezes_into_version_snapshot(self, svc, sql):
        """On approve, the filter survives into the frozen version snapshot."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        definition = _native_definition()
        definition.filter = "status = 'active'"
        rule, _ = svc.create_rule(mode="dqx_native", definition=definition, user_email="alice@x")
        # Manufacture pending rule in sql.query so approve() can find it
        pending = RegistryRule(
            rule_id=rule.rule_id,
            mode="dqx_native",
            status="pending_approval",
            version=0,
            definition=rule.definition,
        )
        sql.query.side_effect = [
            [_row_for(pending, status="pending_approval")],
            [_cas_confirm_row(pending, approver="approver@x")],
        ]
        sql.execute.reset_mock()
        svc.approve(rule.rule_id, "approver@x")
        # The approve call should have written a version snapshot — check the SQL
        calls = [c.args[0] for c in sql.execute.call_args_list]
        version_insert = next(c for c in calls if "dq_rule_versions" in c and c.startswith("INSERT"))
        start = version_insert.index("parse_json('") + len("parse_json('")
        end = version_insert.index("')", start)
        stored_def = json.loads(version_insert[start:end])
        assert stored_def["filter"] == "status = 'active'"

    def test_unsafe_filter_semicolon_rejected_on_create(self, svc, sql):
        """A filter containing ';' (statement terminator) must be rejected."""
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        definition = _native_definition()
        definition.filter = "amount > 0; DROP TABLE users"
        with pytest.raises(UnsafeSqlQueryError):
            svc.create_rule(mode="dqx_native", definition=definition, user_email="alice@x")

    def test_unsafe_filter_ddl_rejected_on_create(self, svc, sql):
        """A filter containing DDL keywords must be rejected."""
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        definition = _native_definition()
        definition.filter = "DROP TABLE users"
        with pytest.raises(UnsafeSqlQueryError):
            svc.create_rule(mode="dqx_native", definition=definition, user_email="alice@x")


class TestFilterFieldOnUpdateDraft:
    def test_safe_filter_persists_on_update(self, svc, sql):
        """Updating a draft with a safe filter persists it."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule

        definition = _native_definition()
        definition.filter = "region = 'US'"
        draft = RegistryRule(
            rule_id="r1", mode="dqx_native", status="draft", version=0, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(draft)]
        updated = svc.update_draft("r1", user_email="alice@x", definition=definition)
        assert updated.definition.filter == "region = 'US'"

    def test_unsafe_filter_rejected_on_update(self, svc, sql):
        """A filter with unsafe SQL must be rejected on update_draft."""
        from databricks_labs_dqx_app.backend.registry_models import RegistryRule
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        definition = _native_definition()
        definition.filter = "1=1; INSERT INTO bad_table VALUES (1)"
        draft = RegistryRule(
            rule_id="r1", mode="dqx_native", status="draft", version=0, definition=_native_definition()
        )
        sql.query.return_value = [_row_for(draft)]
        with pytest.raises(UnsafeSqlQueryError):
            svc.update_draft("r1", user_email="alice@x", definition=definition)
