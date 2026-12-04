"""Tests for the ``/registry-rules`` route handlers.

Follows ``test_rules_routes.py``'s convention: call the route functions
directly with mocked dependencies (RegistryService, OBO WorkspaceClient)
rather than spinning up a FastAPI TestClient — the routes themselves are
thin adapters over ``RegistryService``, whose behaviour is already covered
by ``test_registry_service.py``.
"""

import logging
from unittest.mock import MagicMock, create_autospec

import pytest
from fastapi import BackgroundTasks, HTTPException
from pydantic import ValidationError

from databricks_labs_dqx_app.backend.common.authorization import UserRole
from databricks_labs_dqx_app.backend.models import (
    BATCH_IMPORT_MAX_RULES,
    BatchImportRegistryRulesIn,
    CreateRegistryRuleIn,
    PreviewBatchImportRegistryRulesIn,
    UpdateRegistryRuleIn,
)
from databricks_labs_dqx_app.backend.registry_models import RegistryRule, RuleDefinition
from databricks_labs_dqx_app.backend.services.lifecycle_history import HistoryEvent, LifecycleHistoryService
from databricks_labs_dqx_app.backend.services.registry_service import RegistryService
from databricks_labs_dqx_app.backend.routes.v1.registry_rules import (
    approve_registry_rule,
    backfill_rule_embeddings,
    batch_import_registry_rules,
    create_registry_rule,
    delete_registry_rule,
    deprecate_registry_rule,
    get_registry_rule,
    get_registry_rule_snapshot,
    list_registry_rule_history,
    list_registry_rule_versions,
    list_registry_rules,
    preview_batch_import_registry_rules,
    reject_registry_rule,
    submit_registry_rule,
    undeprecate_registry_rule,
    update_registry_rule,
)


def _definition() -> RuleDefinition:
    return RuleDefinition.model_validate(
        {
            "body": {"function": "is_not_null", "arguments": {"column": "{{column}}"}},
            "slots": [{"name": "column", "family": "any", "position": 0, "cardinality": "one"}],
            "parameters": [],
        }
    )


def _column_definition(column: str) -> RuleDefinition:
    return RuleDefinition.model_validate(
        {
            "body": {"function": "is_not_null", "arguments": {"column": "{{" + column + "}}"}},
            "slots": [{"name": column, "family": "any", "position": 0, "cardinality": "one"}],
            "parameters": [],
        }
    )


def _rule(rule_id: str = "r1", status: str = "draft", version: int = 0) -> RegistryRule:
    return RegistryRule(rule_id=rule_id, mode="dqx_native", status=status, version=version, definition=_definition())


def _no_auto_upgrade() -> MagicMock:
    """App-settings mock with auto-upgrade OFF (the default posture).

    Keeps the Data Products Task 2 re-freeze hook dormant for the base
    approve-registry-rule cases so they assert the pre-existing publish
    behaviour unchanged; the auto-upgrade ON path has its own test.
    """
    app_settings = MagicMock()
    app_settings.get_auto_upgrade_without_approval.return_value = False
    return app_settings


class TestListAndGet:
    def test_list_maps_domain_rules_to_dto(self):
        svc = MagicMock()
        svc.list_rules.return_value = [_rule()]
        result = list_registry_rules(svc=svc, background_tasks=BackgroundTasks(), status="draft")
        assert len(result) == 1
        assert result[0].rule_id == "r1"
        svc.list_rules.assert_called_once_with(status="draft", dimension=None, severity=None, owner=None, tag=None)

    def test_list_fills_owner_names_through_the_shared_cache_helper(self):
        svc = MagicMock()
        svc.list_rules.return_value = [_rule()]
        tasks = BackgroundTasks()

        result = list_registry_rules(svc=svc, background_tasks=tasks)

        svc.fill_owner_display_names.assert_called_once()
        args, kwargs = svc.fill_owner_display_names.call_args
        assert args[0] == result
        # SCIM resolution runs after the response, never on the request path.
        assert kwargs["defer"] == tasks.add_task

    def test_get_fills_owner_names_through_the_shared_cache_helper(self):
        svc = MagicMock()
        svc.get_rule_with_version.return_value = (_rule(), None)

        result = get_registry_rule("r1", svc=svc, background_tasks=BackgroundTasks())

        args, _ = svc.fill_owner_display_names.call_args
        assert args[0] == [result.rule]

    def test_confirmed_missing_owner_is_flagged_unverified(self):
        rule = _rule()
        rule.owner = "jhon.doe@example.com"
        svc = MagicMock()
        svc.list_rules.return_value = [rule]
        svc.fill_owner_display_names.side_effect = lambda outs, *, defer, mark_unverified: mark_unverified(outs[0])

        result = list_registry_rules(svc=svc, background_tasks=BackgroundTasks())

        assert result[0].owner_unverified is True

    def test_get_returns_detail_with_no_version_when_unpublished(self):
        svc = MagicMock()
        svc.get_rule_with_version.return_value = (_rule(), None)
        result = get_registry_rule("r1", svc=svc, background_tasks=BackgroundTasks())
        assert result.rule.rule_id == "r1"
        assert result.current_version is None

    def test_get_missing_rule_raises_404(self):
        svc = MagicMock()
        svc.get_rule_with_version.return_value = None
        with pytest.raises(HTTPException) as excinfo:
            get_registry_rule("missing", svc=svc, background_tasks=BackgroundTasks())
        assert excinfo.value.status_code == 404

    def test_get_surfaces_modified_display_status(self):
        svc = MagicMock()
        rule = _rule(status="approved", version=1)
        rule.modified_since_publish = True
        svc.get_rule_with_version.return_value = (rule, None)
        result = get_registry_rule("r1", svc=svc, background_tasks=BackgroundTasks())
        assert result.rule.modified_since_publish is True
        assert result.rule.display_status == "modified"

    def test_list_versions_maps_snapshots(self):
        from databricks_labs_dqx_app.backend.registry_models import RuleVersion

        svc = MagicMock()
        svc.list_versions.return_value = [
            RuleVersion(rule_id="r1", version=2, definition=_definition()),
            RuleVersion(rule_id="r1", version=1, definition=_definition()),
        ]
        result = list_registry_rule_versions("r1", svc=svc)
        assert [v.version for v in result] == [2, 1]

    def test_list_versions_exposes_frozen_mode(self):
        # The version diff (bug-bash-v4 item 43) renders each snapshot's frozen
        # check JSON as-of-the-version, so the frozen ``mode`` must reach the DTO.
        from databricks_labs_dqx_app.backend.registry_models import RuleVersion

        svc = MagicMock()
        svc.list_versions.return_value = [
            RuleVersion(rule_id="r1", version=2, mode="sql", definition=_definition()),
            RuleVersion(rule_id="r1", version=1, mode=None, definition=_definition()),
        ]
        result = list_registry_rule_versions("r1", svc=svc)
        assert [v.mode for v in result] == ["sql", None]


class TestCreateAndUpdate:
    def test_create_returns_rule_and_warning(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule(), "possible duplicate")
        body = CreateRegistryRuleIn(mode="dqx_native", definition=_definition(), allow_duplicate=True)
        result = create_registry_rule(body=body, svc=svc, user_email="alice@x")
        assert result.rule.rule_id == "r1"
        assert result.dedup_warning == "possible duplicate"
        assert svc.create_rule.call_args.kwargs.get("allow_duplicate") is True

    def test_create_duplicate_returns_409(self):
        from databricks_labs_dqx_app.backend.services.registry_service import DuplicateRegistryRuleError

        svc = MagicMock()
        svc.create_rule.side_effect = DuplicateRegistryRuleError(
            "A published rule with an identical definition already exists: 'X' (rule_id=abc).",
            existing_rule_id="abc",
            existing_rule_name="X",
        )
        body = CreateRegistryRuleIn(mode="dqx_native", definition=_definition())
        with pytest.raises(HTTPException) as exc_info:
            create_registry_rule(body=body, svc=svc, user_email="alice@x")
        assert exc_info.value.status_code == 409
        assert exc_info.value.detail["code"] == "duplicate_rule"
        assert exc_info.value.detail["existing_rule_id"] == "abc"

    def test_create_seeds_default_grants_via_service(self):
        """Seeding is now the service's responsibility (not the route's).

        The route no longer holds a PermissionsService reference for seeding.
        This test verifies the service's create_rule is called (and seeding
        therefore flows through the service layer contract, tested exhaustively
        in test_registry_service.py::TestCreateRule::test_create_rule_seeds_default_grants).
        """
        svc = MagicMock()
        svc.create_rule.return_value = (_rule(rule_id="new-r1"), None)
        body = CreateRegistryRuleIn(mode="dqx_native", definition=_definition())
        create_registry_rule(body=body, svc=svc, user_email="alice@x")
        svc.create_rule.assert_called_once()

    def test_create_uses_injected_user_email_without_scim_call(self):
        """Author identity comes from the header-derived ``get_user_email``
        dependency (``CurrentUser``), NOT a per-request SCIM
        ``current_user.me()`` round-trip — that redundant call added
        ~200-500ms to every registry save/action (P19 bug #1). The route now
        takes ``user_email`` directly, so it can only forward what it is
        given and cannot issue a network call to resolve identity."""
        svc = MagicMock()
        svc.create_rule.return_value = (_rule(), None)
        body = CreateRegistryRuleIn(mode="dqx_native", definition=_definition())
        create_registry_rule(body=body, svc=svc, user_email="carol@x")
        assert svc.create_rule.call_args.kwargs["user_email"] == "carol@x"

    def test_update_forwards_injected_user_email(self):
        svc = MagicMock()
        svc.update_draft.return_value = _rule(status="draft")
        body = UpdateRegistryRuleIn(user_metadata={"name": "x"})
        update_registry_rule(
            "r1",
            body=body,
            svc=svc,
            user_email="carol@x",
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
        )
        assert svc.update_draft.call_args.kwargs["user_email"] == "carol@x"

    def test_create_rejects_unsafe_sql_with_400(self):
        """``RegistryService.create_rule`` also validates SQL safety (the
        "save as new draft" clone path for editing a non-draft rule goes
        through ``create_rule``, not ``update_draft``) — the route must
        surface that as a 400, not a 500. Mirrors
        ``test_update_rejects_unsafe_sql_with_400``."""
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        svc = MagicMock()
        svc.create_rule.side_effect = UnsafeSqlQueryError("The rule's SQL contains prohibited statements")
        body = CreateRegistryRuleIn(
            mode="sql",
            definition=RuleDefinition.model_validate(
                {"body": {"predicate": "1=1; DROP TABLE users"}, "slots": [], "parameters": []}
            ),
        )
        with pytest.raises(HTTPException) as excinfo:
            create_registry_rule(body=body, svc=svc, user_email="alice@x")
        assert excinfo.value.status_code == 400


def _label_vocab() -> MagicMock:
    """App-settings mock exposing the reserved dimension/severity vocabularies."""
    app_settings = MagicMock()
    app_settings.get_label_definitions.return_value = [
        {"key": "dimension", "values": ["Validity", "Completeness", "Timeliness"]},
        {"key": "severity", "values": ["Low", "Medium", "High", "Critical"]},
    ]
    return app_settings


def _no_label_definitions() -> MagicMock:
    """App-settings mock with no tag definitions configured."""
    app_settings = MagicMock()
    app_settings.get_label_definitions.return_value = []
    return app_settings


class TestBatchImport:
    def test_batch_import_creates_all_rules(self):
        svc = MagicMock()
        svc.create_rule.side_effect = [(_rule("r1"), None), (_rule("r2"), None)]
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
            ],
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.saved == 2
        assert len(result.created) == 2
        assert svc.create_rule.call_count == 2
        assert svc.create_rule.call_args_list[0].kwargs["source"] == "import"

    def test_batch_import_submits_when_requested(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())],
            also_submit=True,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=_no_label_definitions(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.submitted == 1
        svc.submit.assert_called_once_with("r1", "alice@x", label_definitions=[])

    def test_batch_import_auto_approve_publishes_outright(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        approved = _rule("r1")
        svc.approve.return_value = approved
        embeddings = MagicMock()
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())],
            auto_approve=True,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=embeddings,
            app_settings=_no_label_definitions(),
            user_email="carol@x",
            role=UserRole.RULE_APPROVER,
        )
        assert result.submitted == 1
        # Publishing is submit THEN approve, both against the created rule.
        svc.submit.assert_called_once_with("r1", "carol@x", label_definitions=[])
        svc.approve.assert_called_once_with("r1", "carol@x")
        # …and the published rule is embedded so it enters the suggestion corpus.
        embeddings.embed_and_store.assert_called_once_with(approved)

    def test_batch_import_auto_approve_rejected_for_non_approver(self):
        svc = MagicMock()
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())],
            auto_approve=True,
        )
        with pytest.raises(HTTPException) as exc:
            batch_import_registry_rules(
                body=body,
                svc=svc,
                embeddings=MagicMock(),
                app_settings=MagicMock(),
                user_email="alice@x",
                role=UserRole.RULE_AUTHOR,
            )
        assert exc.value.status_code == 403
        svc.create_rule.assert_not_called()

    def test_batch_import_continues_after_failure(self):
        svc = MagicMock()
        svc.create_rule.side_effect = [ValueError("bad"), (_rule("r2"), None)]
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
            ],
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.saved == 1
        assert len(result.failed) == 1
        assert result.failed[0].index == 0

    def test_batch_import_generic_exception_returns_sanitized_message(self):
        # CWE-209: a DB/driver exception must NOT be echoed verbatim to the
        # caller; the response carries a generic message while the details are
        # logged server-side.
        svc = MagicMock()
        leaky = RuntimeError('psycopg: relation "dq_rules" does not exist; host=db.internal port=5432')
        svc.create_rule.side_effect = leaky
        body = BatchImportRegistryRulesIn(rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())])
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.saved == 0
        assert len(result.failed) == 1
        assert "dq_rules" not in result.failed[0].error
        assert "db.internal" not in result.failed[0].error
        assert result.failed[0].error == "Failed to import this rule due to an internal error."

    def test_batch_import_validation_error_stays_user_facing(self):
        # ValueError is app-raised validation — its message is safe + actionable
        # and must still reach the importer.
        svc = MagicMock()
        svc.create_rule.side_effect = ValueError("definition is missing required slot 'column'")
        body = BatchImportRegistryRulesIn(rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())])
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.failed[0].error == "definition is missing required slot 'column'"

    def test_batch_import_rejects_empty_payload(self):
        with pytest.raises(ValidationError):
            BatchImportRegistryRulesIn(rules=[])

    def test_batch_import_rejects_payload_over_cap(self):
        # DoS guard: the per-rule synchronous DB loop must never be handed an
        # unbounded payload — validation rejects it before any DB work.
        one = CreateRegistryRuleIn(mode="dqx_native", definition=_definition())
        with pytest.raises(ValidationError):
            BatchImportRegistryRulesIn(rules=[one] * (BATCH_IMPORT_MAX_RULES + 1))
        # The cap itself is accepted.
        assert len(BatchImportRegistryRulesIn(rules=[one] * BATCH_IMPORT_MAX_RULES).rules) == BATCH_IMPORT_MAX_RULES

    def test_skip_duplicates_reuses_existing_active_rule(self):
        # A re-import of a rule that already exists (any active status) must
        # reuse it, not mint a copy — keeps re-importing a contract idempotent.
        svc = MagicMock()
        svc.compute_definition_fingerprint.return_value = "fp1"
        svc.get_active_rule_by_fingerprint.return_value = _rule("existing", status="approved", version=1)
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())],
            skip_duplicates=True,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.saved == 0
        assert result.created == []
        assert len(result.reused) == 1
        assert result.reused[0].rule.rule_id == "existing"
        svc.create_rule.assert_not_called()

    def test_skip_duplicates_dedupes_within_the_batch(self):
        # Two structurally-identical rules in one payload collapse to a single
        # create; the second is reported as reused with no extra DB write.
        svc = MagicMock()
        svc.compute_definition_fingerprint.return_value = "fp1"
        svc.get_active_rule_by_fingerprint.return_value = None
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
            ],
            skip_duplicates=True,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert len(result.created) == 1
        assert len(result.reused) == 1
        assert result.reused[0].rule.rule_id == "r1"
        svc.create_rule.assert_called_once()

    def test_skip_duplicates_keeps_rules_that_differ_only_in_filter(self):
        # Same check on different rows is two rules: the second must not be
        # reported as reused (and inherit the first rule's filter).
        svc = create_autospec(RegistryService, instance=True)
        svc.compute_definition_fingerprint.side_effect = ["fp100", "fp200"]
        svc.get_active_rule_by_fingerprint.return_value = None
        svc.create_rule.side_effect = [(_rule("r100"), None), (_rule("r200"), None)]
        code_100 = _definition().model_copy(update={"filter": "error_code = 100"})
        code_200 = _definition().model_copy(update={"filter": "error_code = 200"})
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(mode="dqx_native", definition=code_100),
                CreateRegistryRuleIn(mode="dqx_native", definition=code_200),
            ],
            skip_duplicates=True,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert [c.rule.rule_id for c in result.created] == ["r100", "r200"]
        assert result.reused == []
        assert [call.kwargs["definition"].filter for call in svc.create_rule.call_args_list] == [
            "error_code = 100",
            "error_code = 200",
        ]

    def test_skip_duplicates_off_never_dedupes(self):
        # Default posture: no fingerprinting, both identical rules are created.
        svc = MagicMock()
        svc.create_rule.side_effect = [(_rule("r1"), None), (_rule("r2"), None)]
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
            ],
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert len(result.created) == 2
        assert result.reused == []
        svc.compute_definition_fingerprint.assert_not_called()
        svc.get_active_rule_by_fingerprint.assert_not_called()

    def test_contract_columns_reuse_the_existing_generic_rule(self):
        # ``customer_id is not null`` and ``email is not null`` from a contract
        # are the same rule as the registry's generic ``{{column}}`` one.
        svc = MagicMock()
        svc.list_rules.return_value = [_rule("generic", status="approved", version=1)]
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(mode="dqx_native", definition=_column_definition("customer_id")),
                CreateRegistryRuleIn(mode="dqx_native", definition=_column_definition("email")),
            ],
            skip_duplicates=True,
            generalize_slots=True,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        svc.create_rule.assert_not_called()
        assert [r.rule.rule_id for r in result.reused] == ["generic", "generic"]
        assert [r.input_index for r in result.reused] == [0, 1]
        assert [r.slot_renames for r in result.reused] == [{"customer_id": "column"}, {"email": "column"}]

    def test_contract_columns_create_one_generic_rule_when_missing(self):
        svc = MagicMock()
        svc.list_rules.return_value = []
        svc.get_active_rule_by_fingerprint.return_value = None
        svc.create_rule.return_value = (_rule("new"), None)
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(
                    mode="dqx_native",
                    definition=_column_definition("customer_id"),
                    user_metadata={"name": "customer_id is not null", "description": "Customer id must be set"},
                ),
                CreateRegistryRuleIn(mode="dqx_native", definition=_column_definition("email")),
            ],
            skip_duplicates=True,
            generalize_slots=True,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        svc.create_rule.assert_called_once()
        kwargs = svc.create_rule.call_args.kwargs
        assert kwargs["definition"].body["arguments"] == {"column": "{{column}}"}
        assert kwargs["user_metadata"] == {"name": "Is not null"}
        assert result.created[0].slot_renames == {"customer_id": "column"}
        assert result.reused[0].rule.rule_id == "new"
        assert result.reused[0].slot_renames == {"email": "column"}

    def test_earlier_per_column_import_is_not_reused_for_another_column(self):
        svc = MagicMock()
        old_copy = _rule("customer_id_copy", status="approved", version=1)
        old_copy.definition = _column_definition("customer_id")
        old_copy.source = "import"
        svc.list_rules.return_value = [old_copy]
        svc.get_active_rule_by_fingerprint.return_value = None
        svc.create_rule.return_value = (_rule("generic"), None)
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_column_definition("email"))],
            skip_duplicates=True,
            generalize_slots=True,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert [r.rule.rule_id for r in result.created] == ["generic"]
        assert result.reused == []

    def test_reuse_rule_ids_honor_per_input_choice(self):
        # Two inputs that share similar_key (same check, different case)
        # must reuse the candidate the importer picked for that index.
        upper = _rule("upper", status="approved", version=1)
        upper.definition = RuleDefinition.model_validate(
            {
                **_definition().model_dump(),
                "parameters": [{"name": "case", "type": "string", "value": "upper"}],
            }
        )
        lower = _rule("lower", status="approved", version=1)
        lower.definition = RuleDefinition.model_validate(
            {
                **_definition().model_dump(),
                "parameters": [{"name": "case", "type": "string", "value": "lower"}],
            }
        )
        svc = MagicMock()
        svc.get_rule.side_effect = lambda rule_id: {"upper": upper, "lower": lower}.get(rule_id)
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(mode="dqx_native", definition=lower.definition),
                CreateRegistryRuleIn(mode="dqx_native", definition=upper.definition),
            ],
            reuse_rule_ids={0: "lower", 1: "upper"},
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert [r.rule.rule_id for r in result.reused] == ["lower", "upper"]
        svc.create_rule.assert_not_called()

    def test_reuse_rule_ids_reject_dissimilar_rule(self):
        # A stale or wrong ID must not silently link the check to an unrelated rule.
        other = _rule("other", status="approved", version=1)
        other.definition = RuleDefinition.model_validate(
            {
                **_definition().model_dump(),
                "body": {"function": "is_unique", "arguments": {"columns": ["{{column}}"]}},
            }
        )
        svc = MagicMock()
        svc.get_rule.return_value = other
        svc.create_rule.return_value = (_rule("created"), None)
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())],
            reuse_rule_ids={0: "other"},
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.reused == []
        assert len(result.failed) == 1
        assert "same check" in result.failed[0].error
        svc.create_rule.assert_not_called()

    def test_reuse_rule_ids_do_not_enable_in_batch_dedup(self):
        # Sending reuse_rule_ids for one row must not collapse later rows with
        # the same shape when skip_duplicates is off.
        existing = _rule("existing", status="approved", version=1)
        created = _rule("created")
        svc = MagicMock()
        svc.get_rule.return_value = existing
        svc.create_rule.return_value = (created, None)
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
            ],
            reuse_rule_ids={0: "existing"},
            skip_duplicates=False,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert [r.rule.rule_id for r in result.reused] == ["existing"]
        assert [r.rule.rule_id for r in result.created] == ["created"]
        assert svc.create_rule.call_count == 1

    def test_batch_import_strips_custom_tags(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(
                    mode="dqx_native",
                    definition=_definition(),
                    user_metadata={"name": "Amount present", "businessTerm": "GGR", "owner_team": "risk"},
                )
            ],
        )
        batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        md = svc.create_rule.call_args.kwargs["user_metadata"]
        assert md == {"name": "Amount present"}
        assert "businessTerm" not in md
        assert "owner_team" not in md

    def test_batch_import_rejects_missing_severity_when_configured(self):
        svc = MagicMock()
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition(), user_metadata={"name": "x"})],
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=_label_vocab(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.created == []
        assert len(result.failed) == 1
        assert "severity" in result.failed[0].error.lower()
        svc.create_rule.assert_not_called()

    def test_batch_import_rejects_missing_ref_table(self):
        svc = MagicMock()
        definition = RuleDefinition.model_validate(
            {
                "body": {"function": "foreign_key", "arguments": {"columns": ["{{column}}"]}},
                "slots": [{"name": "column", "family": "any", "position": 0, "cardinality": "one"}],
                "parameters": [{"name": "ref_table", "type": "string", "value": None}],
            }
        )
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=definition)],
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.created == []
        assert len(result.failed) == 1
        assert "ref_table" in result.failed[0].error
        svc.create_rule.assert_not_called()

    def test_preview_reports_exact_match(self):
        exact = _rule("exact", status="approved", version=1)
        svc = MagicMock()
        svc.list_rules.return_value = [exact]
        svc.get_active_rule_by_fingerprint.return_value = None
        body = PreviewBatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=exact.definition)],
        )
        result = preview_batch_import_registry_rules(body=body, svc=svc)
        assert len(result.matches) == 1
        assert result.matches[0].exact is not None
        assert result.matches[0].exact.rule_id == "exact"
        assert result.matches[0].similar == []

    def test_preview_reports_similar_capped_at_three(self):
        # Same check, different parameters → similar (not exact). Cap at 3.
        candidates = []
        for i in range(5):
            rule = _rule(f"s{i}", status="approved", version=1)
            rule.user_metadata = {"name": f"Candidate {i}"}
            rule.definition = RuleDefinition.model_validate(
                {
                    **_definition().model_dump(),
                    "parameters": [{"name": "limit", "type": "number", "value": i + 1}],
                }
            )
            candidates.append(rule)
        svc = MagicMock()
        svc.list_rules.return_value = candidates
        svc.get_active_rule_by_fingerprint.return_value = None
        body = PreviewBatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())],
        )
        result = preview_batch_import_registry_rules(body=body, svc=svc)
        assert len(result.matches) == 1
        assert result.matches[0].exact is None
        assert len(result.matches[0].similar) == 3

    def test_reuse_rule_ids_skip_unknown_or_inactive(self):
        svc = MagicMock()
        svc.get_rule.side_effect = lambda rule_id: (
            None if rule_id == "missing" else _rule("rejected", status="rejected", version=1)
        )
        svc.create_rule.return_value = (_rule("created"), None)
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
                CreateRegistryRuleIn(mode="dqx_native", definition=_definition()),
            ],
            reuse_rule_ids={0: "missing", 1: "rejected"},
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.reused == []
        assert [r.rule.rule_id for r in result.created] == ["created", "created"]
        assert svc.create_rule.call_count == 2

    def test_imported_builtin_severity_maps_onto_renamed_vocabulary(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        app_settings = MagicMock()
        app_settings.get_label_definitions.return_value = [
            {
                "key": "severity",
                "values": ["P1", "P2", "P3", "P4"],
                "value_criticality": {"P1": "error", "P2": "error", "P3": "warn", "P4": "warn"},
            }
        ]
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(
                    mode="dqx_native",
                    definition=_definition(),
                    user_metadata={"severity": "High"},
                )
            ],
        )
        batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=app_settings,
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert svc.create_rule.call_args.kwargs["user_metadata"]["severity"] == "P1"

    def test_approved_rule_is_preferred_over_draft(self):
        svc = MagicMock()
        svc.list_rules.return_value = [_rule("draft"), _rule("approved", status="approved", version=1)]
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_column_definition("email"))],
            skip_duplicates=True,
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=MagicMock(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.reused[0].rule.rule_id == "approved"

    def test_imported_dimension_is_folded_onto_the_configured_vocabulary(self):
        # ODCS closes ``quality.dimension`` to a lowercase vocabulary, so a
        # contract import must not land "completeness" beside "Completeness" as
        # a separate (unfilterable, uncoloured) value.
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(
                    mode="dqx_native",
                    definition=_definition(),
                    user_metadata={"dimension": "completeness", "severity": "high", "name": "keep"},
                )
            ],
        )
        batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=_label_vocab(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert svc.create_rule.call_args.kwargs["user_metadata"] == {
            "dimension": "Completeness",
            "severity": "High",
            "name": "keep",
        }

    def test_imported_dimension_outside_the_vocabulary_is_kept_verbatim(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(
                    mode="dqx_native",
                    definition=_definition(),
                    user_metadata={"dimension": "Punctuality", "severity": "high"},
                )
            ],
        )
        batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=_label_vocab(),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert svc.create_rule.call_args.kwargs["user_metadata"] == {
            "dimension": "Punctuality",
            "severity": "High",
        }

    def test_unreadable_label_definitions_do_not_fail_the_import(self):
        # Canonicalization is a nicety: a settings read failure imports the
        # values verbatim rather than dropping the rule.
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        app_settings = MagicMock()
        app_settings.get_label_definitions.side_effect = RuntimeError("settings unavailable")
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(
                    mode="dqx_native", definition=_definition(), user_metadata={"dimension": "completeness"}
                )
            ],
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=app_settings,
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.saved == 1
        assert svc.create_rule.call_args.kwargs["user_metadata"] == {"dimension": "completeness"}

    @pytest.mark.parametrize("mode", ["also_submit", "auto_approve"])
    def test_unreadable_label_definitions_make_submission_fail_closed(self, mode):
        # Submission must not see an unreadable vocabulary as "no mandatory tags":
        # no snapshot is passed, so submit re-reads and raises.
        from databricks_labs_dqx_app.backend.services.registry_service import LabelDefinitionsUnavailableError

        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        svc.submit.side_effect = LabelDefinitionsUnavailableError("Could not load tag definitions")
        app_settings = MagicMock()
        app_settings.get_label_definitions.side_effect = ValueError("label_definitions setting is not a list")
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())], **{mode: True}
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=app_settings,
            user_email="alice@x",
            role=UserRole.ADMIN,
        )
        assert result.saved == 1
        assert result.submitted == 0
        assert result.submit_failed == 1
        svc.submit.assert_called_once_with("r1", "alice@x", label_definitions=None)
        svc.approve.assert_not_called()


class TestBatchImportTagDefaults:
    @staticmethod
    def _settings(defs: list[dict]) -> MagicMock:
        app_settings = MagicMock()
        app_settings.get_label_definitions.return_value = defs
        return app_settings

    def test_imported_rules_get_default_tags(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())])
        batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=self._settings([{"key": "team", "values": ["a", "b"], "default_value": "b"}]),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert svc.create_rule.call_args.kwargs["user_metadata"] == {"team": "b"}

    def test_imported_custom_tags_are_stripped_before_defaults_apply(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(
            rules=[
                CreateRegistryRuleIn(
                    mode="dqx_native",
                    definition=_definition(),
                    user_metadata={"team": "a", "business_term": "Revenue"},
                )
            ]
        )
        batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=self._settings([{"key": "team", "values": ["a", "b"], "default_value": "b"}]),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert svc.create_rule.call_args.kwargs["user_metadata"] == {"team": "b"}

    def test_also_submit_skipped_when_required_tag_has_no_default(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())], also_submit=True
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=self._settings([{"key": "team", "values": ["a"], "required": True}]),
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.saved == 1
        assert result.submit_failed == 1
        assert svc.create_rule.call_args.kwargs["user_metadata"] == {"team": ""}
        svc.submit.assert_not_called()

    def test_auto_approve_skipped_when_required_tag_has_no_default(self):
        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())], auto_approve=True
        )
        result = batch_import_registry_rules(
            body=body,
            svc=svc,
            embeddings=MagicMock(),
            app_settings=self._settings([{"key": "team", "values": ["a"], "required": True}]),
            user_email="alice@x",
            role=UserRole.ADMIN,
        )
        assert result.saved == 1
        assert result.submit_failed == 1
        svc.submit.assert_not_called()
        svc.approve.assert_not_called()

    def test_missing_required_tag_log_escapes_newlines(self, caplog):
        from databricks_labs_dqx_app.backend.logger import logger as app_logger

        svc = MagicMock()
        svc.create_rule.return_value = (_rule("r1"), None)
        body = BatchImportRegistryRulesIn(
            rules=[CreateRegistryRuleIn(mode="dqx_native", definition=_definition())], also_submit=True
        )
        app_logger.addHandler(caplog.handler)
        try:
            with caplog.at_level(logging.WARNING):
                batch_import_registry_rules(
                    body=body,
                    svc=svc,
                    embeddings=MagicMock(),
                    app_settings=self._settings([{"key": "team\r\nforged", "values": ["a"], "required": True}]),
                    user_email="alice@x",
                    role=UserRole.RULE_AUTHOR,
                )
            messages = [
                record.getMessage() for record in caplog.records if "Batch import created" in record.getMessage()
            ]
            assert len(messages) == 1
            assert "team\\r\\nforged" in messages[0]
            assert "\r" not in messages[0]
            assert "\n" not in messages[0]
        finally:
            app_logger.removeHandler(caplog.handler)


class TestCreateAndUpdateContinued:
    def test_update_rejects_non_draft_with_400(self):
        svc = MagicMock()
        svc.update_draft.side_effect = ValueError("only draft rules can be edited")
        body = UpdateRegistryRuleIn(user_metadata={"name": "x"})
        with pytest.raises(HTTPException) as excinfo:
            update_registry_rule(
                "r1",
                body=body,
                svc=svc,
                user_email="alice@x",
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
            )
        assert excinfo.value.status_code == 400

    def test_update_missing_rule_raises_404(self):
        svc = MagicMock()
        svc.update_draft.side_effect = RuntimeError("Registry rule not found: r1")
        body = UpdateRegistryRuleIn(user_metadata={"name": "x"})
        with pytest.raises(HTTPException) as excinfo:
            update_registry_rule(
                "r1",
                body=body,
                svc=svc,
                user_email="alice@x",
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
            )
        assert excinfo.value.status_code == 404

    @pytest.mark.parametrize(
        ("payload", "clear"),
        [({"polarity": None}, True), ({}, False), ({"polarity": "fail"}, False)],
    )
    def test_update_clears_polarity_only_when_null_is_sent(self, payload, clear):
        """The editor sends "polarity": null for a native function without negate
        (e.g. after switching a SQL rule to is_not_in_list); an omitted field must
        leave the stored polarity alone."""
        svc = MagicMock()
        svc.update_draft.return_value = _rule(status="draft")
        body = UpdateRegistryRuleIn.model_validate({"user_metadata": {"name": "x"}, **payload})
        update_registry_rule(
            "r1",
            body=body,
            svc=svc,
            user_email="alice@x",
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
        )
        assert svc.update_draft.call_args.kwargs["clear_polarity"] is clear

    def test_update_passes_author_kind_through_to_service(self):
        svc = MagicMock()
        svc.update_draft.return_value = _rule(status="draft")
        body = UpdateRegistryRuleIn(user_metadata={"name": "x"}, author_kind="ai_assisted")
        update_registry_rule(
            "r1",
            body=body,
            svc=svc,
            user_email="alice@x",
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
        )
        assert svc.update_draft.call_args.kwargs["author_kind"] == "ai_assisted"

    def test_update_without_author_kind_passes_none(self):
        svc = MagicMock()
        svc.update_draft.return_value = _rule(status="draft")
        body = UpdateRegistryRuleIn(user_metadata={"name": "x"})
        update_registry_rule(
            "r1",
            body=body,
            svc=svc,
            user_email="alice@x",
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
        )
        assert svc.update_draft.call_args.kwargs["author_kind"] is None

    def test_update_rejects_unsafe_sql_with_400(self):
        """``RegistryService.update_draft`` raises ``UnsafeSqlQueryError`` for
        an unsafe SQL/lowcode body or ``sql_query``/``sql_expression``
        native check (see ``test_registry_service.py``); the route must
        surface that as a 400, not a 500, so the JSON-edit dialog can show
        an inline error."""
        from databricks.labs.dqx.errors import UnsafeSqlQueryError

        svc = MagicMock()
        svc.update_draft.side_effect = UnsafeSqlQueryError("The rule's SQL contains prohibited statements")
        body = UpdateRegistryRuleIn(
            mode="sql",
            definition=RuleDefinition.model_validate(
                {"body": {"predicate": "1=1; DROP TABLE users"}, "slots": [], "parameters": []}
            ),
        )
        with pytest.raises(HTTPException) as excinfo:
            update_registry_rule(
                "r1",
                body=body,
                svc=svc,
                user_email="alice@x",
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
            )
        assert excinfo.value.status_code == 400


def _not_running(*binding_ids: str) -> MagicMock:
    """A version service whose served approved versions run the rule on *binding_ids*."""
    version_svc = MagicMock()
    version_svc.bindings_running_rule.return_value = list(binding_ids)
    return version_svc


class TestDelete:
    def test_delete_success(self):
        svc = MagicMock()
        apply_rules = MagicMock()
        apply_rules.count_applications_for_rule.return_value = 0
        result = delete_registry_rule(
            "r1",
            svc=svc,
            apply_rules=apply_rules,
            version_svc=_not_running(),
            collections=MagicMock(),
            user_email="alice@x",
            role=UserRole.ADMIN,
            principal_ids=frozenset(),
            perms=MagicMock(),
        )
        assert result == {"status": "deleted", "rule_id": "r1"}
        svc.delete.assert_called_once_with("r1", "alice@x")

    def test_delete_missing_rule_raises_404(self):
        svc = MagicMock()
        apply_rules = MagicMock()
        apply_rules.count_applications_for_rule.return_value = 0
        svc.delete.side_effect = RuntimeError("Registry rule not found: r1")
        with pytest.raises(HTTPException) as excinfo:
            delete_registry_rule(
                "r1",
                svc=svc,
                apply_rules=apply_rules,
                version_svc=_not_running(),
                collections=MagicMock(),
                user_email="alice@x",
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
            )
        assert excinfo.value.status_code == 404

    def test_delete_applied_rule_raises_409(self):
        svc = MagicMock()
        apply_rules = MagicMock()
        apply_rules.count_applications_for_rule.return_value = 2
        with pytest.raises(HTTPException) as excinfo:
            delete_registry_rule(
                "r1",
                svc=svc,
                apply_rules=apply_rules,
                version_svc=_not_running(),
                collections=MagicMock(),
                user_email="alice@x",
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
            )
        assert excinfo.value.status_code == 409
        svc.delete.assert_not_called()

    def test_delete_a_rule_an_approved_version_still_runs_raises_409(self):
        # Removed in an unapproved draft, the rule still runs in the table's approved version.
        svc = MagicMock()
        apply_rules = MagicMock()
        apply_rules.count_applications_for_rule.return_value = 0
        collections = MagicMock()
        collections.pinned_member_versions.return_value = {("b9", 2)}
        version_svc = _not_running("b1", "b2")
        with pytest.raises(HTTPException) as excinfo:
            delete_registry_rule(
                "r1",
                svc=svc,
                apply_rules=apply_rules,
                version_svc=version_svc,
                collections=collections,
                user_email="alice@x",
                role=UserRole.ADMIN,
                principal_ids=frozenset(),
                perms=MagicMock(),
            )
        assert excinfo.value.status_code == 409
        assert "approved checks of 2 monitored table(s)" in str(excinfo.value.detail)
        version_svc.bindings_running_rule.assert_called_once_with("r1", {("b9", 2)})
        svc.delete.assert_not_called()


class TestLifecycleRoutes:
    @staticmethod
    def _pending_stub() -> MagicMock:
        """A PendingApplicationService stub with no staged rows (activation no-ops)."""
        pending = MagicMock()
        pending.list_for_rule.return_value = []
        return pending

    @classmethod
    def _submit_deps(cls) -> dict:
        """Common submit-route deps with approvals mode = ``enabled`` (no auto-approve)."""
        app_settings = _no_auto_upgrade()
        app_settings.get_approvals_mode.return_value = "enabled"
        return {
            "embeddings": MagicMock(),
            "materializer": MagicMock(),
            "version_svc": MagicMock(),
            "monitored_tables": MagicMock(),
            "app_settings": app_settings,
            "apply_rules": MagicMock(),
            "pending": cls._pending_stub(),
            "perms": MagicMock(),
            "role": UserRole.RULE_AUTHOR,
            "principal_ids": frozenset(),
        }

    def test_submit_success(self):
        svc = MagicMock()
        svc.submit.return_value = _rule(status="pending_approval")
        result = submit_registry_rule("r1", svc=svc, user_email="alice@x", **self._submit_deps())
        assert result.status == "pending_approval"
        svc.approve.assert_not_called()

    def test_submit_invalid_transition_raises_400(self):
        svc = MagicMock()
        svc.submit.side_effect = ValueError("Cannot transition from 'approved' to 'pending_approval'")
        with pytest.raises(HTTPException) as excinfo:
            submit_registry_rule("r1", svc=svc, user_email="alice@x", **self._submit_deps())
        assert excinfo.value.status_code == 400

    def test_submit_maps_missing_required_tag_error_to_400(self):
        svc = MagicMock()
        svc.submit.side_effect = ValueError("Missing required tag(s): owner_group. Add a value before submitting.")
        with pytest.raises(HTTPException) as excinfo:
            submit_registry_rule("r1", svc=svc, user_email="alice@x", **self._submit_deps())
        assert excinfo.value.status_code == 400
        assert "owner_group" in excinfo.value.detail

    def test_submit_allowed_when_service_accepts_rule(self):
        svc = MagicMock()
        svc.submit.return_value = _rule(status="pending_approval")
        result = submit_registry_rule("r1", svc=svc, user_email="alice@x", **self._submit_deps())
        assert result.status == "pending_approval"

    def test_submit_maps_unavailable_label_definitions_to_500(self):
        from databricks_labs_dqx_app.backend.services.registry_service import LabelDefinitionsUnavailableError

        svc = MagicMock()
        svc.submit.side_effect = LabelDefinitionsUnavailableError("Could not load tag definitions")
        with pytest.raises(HTTPException) as excinfo:
            submit_registry_rule("r1", svc=svc, user_email="alice@x", **self._submit_deps())
        assert excinfo.value.status_code == 500

    def test_approve_success(self):
        svc = MagicMock()
        svc.approve.return_value = _rule(status="approved", version=1)
        embeddings = MagicMock()
        materializer = MagicMock()
        result = approve_registry_rule(
            "r1",
            svc=svc,
            embeddings=embeddings,
            materializer=materializer,
            version_svc=MagicMock(),
            app_settings=_no_auto_upgrade(),
            monitored_tables=MagicMock(),
            apply_rules=MagicMock(),
            pending=self._pending_stub(),
            tag_reconcile=MagicMock(),
            user_email="alice@x",
        )
        assert result.status == "approved"
        assert result.version == 1

    def test_approve_embeds_the_published_rule(self):
        svc = MagicMock()
        published = _rule(status="approved", version=1)
        svc.approve.return_value = published
        embeddings = MagicMock()
        materializer = MagicMock()
        approve_registry_rule(
            "r1",
            svc=svc,
            embeddings=embeddings,
            materializer=materializer,
            version_svc=MagicMock(),
            app_settings=_no_auto_upgrade(),
            monitored_tables=MagicMock(),
            apply_rules=MagicMock(),
            pending=self._pending_stub(),
            tag_reconcile=MagicMock(),
            user_email="alice@x",
        )
        embeddings.embed_and_store.assert_called_once_with(published)

    def test_approve_propagates_unexpected_embedding_errors_as_500(self):
        # In production RuleEmbeddingsService.embed_and_store never raises (it swallows
        # its own errors) — this documents the route's fallback behaviour if that
        # invariant were ever broken, rather than silently hiding a bug.
        svc = MagicMock()
        svc.approve.return_value = _rule(status="approved", version=1)
        embeddings = MagicMock()
        embeddings.embed_and_store.side_effect = TypeError("boom")
        materializer = MagicMock()
        with pytest.raises(HTTPException) as excinfo:
            approve_registry_rule(
                "r1",
                svc=svc,
                embeddings=embeddings,
                materializer=materializer,
                version_svc=MagicMock(),
                app_settings=_no_auto_upgrade(),
                monitored_tables=MagicMock(),
                apply_rules=MagicMock(),
                pending=self._pending_stub(),
                tag_reconcile=MagicMock(),
                user_email="alice@x",
            )
        assert excinfo.value.status_code == 500

    def test_approve_rematerializes_following_applications(self):
        """Publishing a registry rule must propagate to every FOLLOWING
        (unpinned) application so their materialized ``dq_resolved_rules``
        rows pick up the new version (design spec §5)."""
        svc = MagicMock()
        published = _rule(status="approved", version=2)
        svc.approve.return_value = published
        embeddings = MagicMock()
        materializer = MagicMock()
        approve_registry_rule(
            "r1",
            svc=svc,
            embeddings=embeddings,
            materializer=materializer,
            version_svc=MagicMock(),
            app_settings=_no_auto_upgrade(),
            monitored_tables=MagicMock(),
            apply_rules=MagicMock(),
            pending=self._pending_stub(),
            tag_reconcile=MagicMock(),
            user_email="alice@x",
        )
        materializer.rematerialize_for_rule.assert_called_once_with("r1")

    def test_approve_propagates_unexpected_materializer_errors_as_500(self):
        svc = MagicMock()
        svc.approve.return_value = _rule(status="approved", version=1)
        embeddings = MagicMock()
        materializer = MagicMock()
        materializer.rematerialize_for_rule.side_effect = TypeError("boom")
        with pytest.raises(HTTPException) as excinfo:
            approve_registry_rule(
                "r1",
                svc=svc,
                embeddings=embeddings,
                materializer=materializer,
                version_svc=MagicMock(),
                app_settings=_no_auto_upgrade(),
                monitored_tables=MagicMock(),
                apply_rules=MagicMock(),
                pending=self._pending_stub(),
                tag_reconcile=MagicMock(),
                user_email="alice@x",
            )
        assert excinfo.value.status_code == 500

    def test_approve_auto_upgrade_off_rolls_up_follower_bindings(self):
        """P23 item 1 regression: with auto-upgrade OFF, a republish drops
        changed follower checks to ``pending_approval``. The binding must be
        rolled up (not silently left ``approved``) so the table-level approve
        path is unblocked and the run stops serving the stale snapshot.
        Re-freeze must NOT fire (the new content isn't approved yet)."""
        svc = MagicMock()
        svc.approve.return_value = _rule(status="approved", version=2)
        embeddings = MagicMock()
        materializer = MagicMock()
        materializer.rematerialize_for_rule.return_value = ["b1", "b2"]
        version_svc = MagicMock()
        monitored_tables = MagicMock()
        approve_registry_rule(
            "r1",
            svc=svc,
            embeddings=embeddings,
            materializer=materializer,
            version_svc=version_svc,
            monitored_tables=monitored_tables,
            app_settings=_no_auto_upgrade(),
            apply_rules=MagicMock(),
            pending=self._pending_stub(),
            tag_reconcile=MagicMock(),
            user_email="alice@x",
        )
        assert monitored_tables.rollup_status.call_count == 2
        monitored_tables.rollup_status.assert_any_call("b1", "alice@x")
        monitored_tables.rollup_status.assert_any_call("b2", "alice@x")
        version_svc.refreeze_current.assert_not_called()

    def test_approve_auto_upgrade_on_refreezes_and_does_not_rollup(self):
        """With auto-upgrade ON, follower checks stay approved and the frozen
        snapshot is re-frozen in place; the binding status is untouched."""
        svc = MagicMock()
        svc.approve.return_value = _rule(status="approved", version=2)
        embeddings = MagicMock()
        materializer = MagicMock()
        materializer.rematerialize_for_rule.return_value = ["b1"]
        version_svc = MagicMock()
        monitored_tables = MagicMock()
        app_settings = MagicMock()
        app_settings.get_auto_upgrade_without_approval.return_value = True
        approve_registry_rule(
            "r1",
            svc=svc,
            embeddings=embeddings,
            materializer=materializer,
            version_svc=version_svc,
            monitored_tables=monitored_tables,
            app_settings=app_settings,
            apply_rules=MagicMock(),
            pending=self._pending_stub(),
            tag_reconcile=MagicMock(),
            user_email="alice@x",
        )
        version_svc.refreeze_current.assert_called_once_with("b1")
        monitored_tables.rollup_status.assert_not_called()

    def test_reject_success(self):
        svc = MagicMock()
        svc.reject.return_value = _rule(status="rejected")
        result = reject_registry_rule("r1", svc=svc, user_email="alice@x")
        assert result.status == "rejected"

    def test_revoke_success(self):
        from databricks_labs_dqx_app.backend.routes.v1.registry_rules import revoke_registry_rule

        svc = MagicMock()
        rule = _rule(status="pending_approval")
        rule.created_by = "alice@x"
        svc.get_rule.return_value = rule
        svc.revoke.return_value = _rule(status="draft")
        result = revoke_registry_rule(
            "r1",
            svc=svc,
            user_email="alice@x",
            role=UserRole.RULE_AUTHOR,
        )
        assert result.status == "draft"

    def test_revoke_forbidden_for_other_author(self):
        from databricks_labs_dqx_app.backend.routes.v1.registry_rules import revoke_registry_rule

        svc = MagicMock()
        rule = _rule(status="pending_approval")
        rule.created_by = "other@x"
        svc.get_rule.return_value = rule
        with pytest.raises(HTTPException) as exc:
            revoke_registry_rule(
                "r1",
                svc=svc,
                user_email="alice@x",
                role=UserRole.RULE_AUTHOR,
            )
        assert exc.value.status_code == 403

    def test_deprecate_success(self):
        svc = MagicMock()
        svc.deprecate.return_value = _rule(status="deprecated", version=1)
        result = deprecate_registry_rule("r1", svc=svc, user_email="alice@x")
        assert result.status == "deprecated"

    def test_undeprecate_success(self):
        svc = MagicMock()
        svc.undeprecate.return_value = _rule(status="approved", version=1)
        result = undeprecate_registry_rule("r1", svc=svc, user_email="alice@x")
        assert result.status == "approved"

    def test_approve_missing_rule_raises_404(self):
        svc = MagicMock()
        svc.approve.side_effect = RuntimeError("Registry rule not found: r1")
        embeddings = MagicMock()
        materializer = MagicMock()
        with pytest.raises(HTTPException) as excinfo:
            approve_registry_rule(
                "r1",
                svc=svc,
                embeddings=embeddings,
                materializer=materializer,
                version_svc=MagicMock(),
                app_settings=_no_auto_upgrade(),
                monitored_tables=MagicMock(),
                apply_rules=MagicMock(),
                pending=self._pending_stub(),
                tag_reconcile=MagicMock(),
                user_email="alice@x",
            )
        assert excinfo.value.status_code == 404

    def test_approve_triggers_tag_reconcile(self):
        """Apply-on-tag (Task 7): a successful approve reconciles the rule once."""
        svc = MagicMock()
        svc.approve.return_value = _rule(status="approved", version=1)
        tag_reconcile = MagicMock()
        approve_registry_rule(
            "r1",
            svc=svc,
            embeddings=MagicMock(),
            materializer=MagicMock(),
            version_svc=MagicMock(),
            app_settings=_no_auto_upgrade(),
            monitored_tables=MagicMock(),
            apply_rules=MagicMock(),
            pending=self._pending_stub(),
            tag_reconcile=tag_reconcile,
            user_email="alice@x",
        )
        tag_reconcile.reconcile_rule.assert_called_once_with("r1", "alice@x")

    def test_approve_tag_reconcile_failure_is_non_fatal(self):
        """A raising tag-reconcile must NOT turn a successful approve into a 500."""
        svc = MagicMock()
        svc.approve.return_value = _rule(status="approved", version=1)
        tag_reconcile = MagicMock()
        tag_reconcile.reconcile_rule.side_effect = RuntimeError("boom")
        result = approve_registry_rule(
            "r1",
            svc=svc,
            embeddings=MagicMock(),
            materializer=MagicMock(),
            version_svc=MagicMock(),
            app_settings=_no_auto_upgrade(),
            monitored_tables=MagicMock(),
            apply_rules=MagicMock(),
            pending=self._pending_stub(),
            tag_reconcile=tag_reconcile,
            user_email="alice@x",
        )
        assert result.status == "approved"


class TestBackfillRuleEmbeddings:
    def test_backfills_every_published_rule(self):
        svc = MagicMock()
        svc.list_rules.return_value = [_rule(status="approved", version=1), _rule("r2", status="approved", version=1)]
        embeddings = MagicMock()
        embeddings.backfill.return_value = 2

        result = backfill_rule_embeddings(svc=svc, embeddings=embeddings)

        svc.list_rules.assert_called_once_with(status="approved")
        embeddings.backfill.assert_called_once_with(svc.list_rules.return_value)
        assert result.total_published == 2
        assert result.embedded == 2

    def test_no_op_when_unconfigured(self):
        svc = MagicMock()
        svc.list_rules.return_value = [_rule(status="approved", version=1)]
        embeddings = MagicMock()
        embeddings.backfill.return_value = 0

        result = backfill_rule_embeddings(svc=svc, embeddings=embeddings)

        assert result.total_published == 1
        assert result.embedded == 0


class TestListRegistryRuleHistory:
    def test_returns_the_rule_review_trail(self):
        history = create_autospec(LifecycleHistoryService, instance=True)
        history.list_events.return_value = [
            HistoryEvent(action="approved", actor="bob@x", created_at="2026-10-02", rationale="ok", version=2),
            HistoryEvent(action="submitted", actor="alice@x", created_at="2026-10-01", rationale="ready"),
        ]
        out = list_registry_rule_history("r1", history=history)
        history.list_events.assert_called_once_with("registry_rule", "r1")
        assert [(e.action, e.actor, e.version) for e in out] == [
            ("approved", "bob@x", 2),
            ("submitted", "alice@x", None),
        ]


class TestRuleSnapshot:
    def test_returns_the_rule_a_step_left(self):
        history = create_autospec(LifecycleHistoryService, instance=True)
        snapshot = {"mode": "dqx_native", "polarity": None, "definition": {"x": 2}, "user_metadata": {}}
        history.get_snapshot.return_value = (True, snapshot)
        out = get_registry_rule_snapshot("r1", 5, history=history)
        history.get_snapshot.assert_called_once_with("registry_rule", "r1", 5)
        assert (out.history_id, out.snapshot) == (5, snapshot)

    def test_an_unknown_step_is_404(self):
        history = create_autospec(LifecycleHistoryService, instance=True)
        history.get_snapshot.return_value = (False, None)
        with pytest.raises(HTTPException) as exc:
            get_registry_rule_snapshot("r1", 5, history=history)
        assert exc.value.status_code == 404
