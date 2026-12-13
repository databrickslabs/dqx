"""Tests for the Rules Registry domain model (Phase 2A / task 2.2).

Covers the Pydantic 2 domain models — ``RegistryRule``, ``RuleVersion``,
``RuleSlot``, ``RuleParameter``, ``RuleDefinition`` — plus the reserved
tag-key helpers. Descriptive metadata (name/description/dimension/severity)
is NOT a column on ``dq_rules``: it lives as reserved keys inside
``user_metadata``, exactly like the Phase 1 ``LabelDefinition`` tags. These
tests exercise the domain model in isolation (no DB, no Spark).
"""

import pytest
from pydantic import ValidationError

from databricks_labs_dqx_app.backend.registry_models import (
    ORIGIN_KEY,
    ORIGIN_TAG_AUTO,
    RESERVED_RULE_METADATA_KEYS,
    RESERVED_SLOT_TAGS_KEY,
    apply_label_defaults,
    canonicalize_reserved_label_values,
    get_applied_column_pass_thresholds,
    get_rule_pass_threshold,
    get_slot_tags,
    missing_required_labels,
    resolve_pass_threshold,
    set_slot_tags,
)

_LABEL_DEFS = [
    {"key": "dimension", "values": ["Validity", "Completeness", "Timeliness"]},
    {"key": "severity", "values": ["Low", "Medium", "High", "Critical"]},
]


# ---------------------------------------------------------------------------
# RuleSlot
# ---------------------------------------------------------------------------


class TestRuleSlot:
    @pytest.fixture
    def RuleSlot(self):
        from databricks_labs_dqx_app.backend.registry_models import RuleSlot

        return RuleSlot

    def test_valid_slot(self, RuleSlot):
        slot = RuleSlot(name="column", family="numeric", position=0, cardinality="one")
        assert slot.name == "column"
        assert slot.family == "numeric"
        assert slot.cardinality == "one"

    def test_defaults(self, RuleSlot):
        slot = RuleSlot(name="column", family="any")
        assert slot.position == 0
        assert slot.cardinality == "one"

    @pytest.mark.parametrize("family", ["numeric", "text", "temporal", "boolean", "any"])
    def test_accepts_all_families(self, RuleSlot, family):
        assert RuleSlot(name="c", family=family).family == family

    def test_rejects_invalid_family(self, RuleSlot):
        with pytest.raises(ValidationError):
            RuleSlot(name="c", family="not-a-family")

    def test_rejects_invalid_cardinality(self, RuleSlot):
        with pytest.raises(ValidationError):
            RuleSlot(name="c", family="any", cardinality="lots")

    @pytest.mark.parametrize("cardinality", ["one", "many"])
    def test_accepts_both_cardinalities(self, RuleSlot, cardinality):
        assert RuleSlot(name="c", family="any", cardinality=cardinality).cardinality == cardinality


# ---------------------------------------------------------------------------
# RuleParameter
# ---------------------------------------------------------------------------


class TestRuleParameter:
    @pytest.fixture
    def RuleParameter(self):
        from databricks_labs_dqx_app.backend.registry_models import RuleParameter

        return RuleParameter

    @pytest.mark.parametrize(
        ("param_type", "value"),
        [
            ("number", 3.14),
            ("string", "hello"),
            ("list", ["a", "b"]),
            ("boolean", True),
            ("regex", r"^\d+$"),
            ("ref_table", "catalog.schema.table"),
            ("ref_column", "id"),
        ],
    )
    def test_accepts_all_types(self, RuleParameter, param_type, value):
        param = RuleParameter(name="threshold", type=param_type, value=value)
        assert param.type == param_type
        assert param.value == value

    def test_value_defaults_to_none(self, RuleParameter):
        param = RuleParameter(name="threshold", type="number")
        assert param.value is None

    def test_rejects_invalid_type(self, RuleParameter):
        with pytest.raises(ValidationError):
            RuleParameter(name="x", type="not-a-type", value="y")


# ---------------------------------------------------------------------------
# RuleDefinition
# ---------------------------------------------------------------------------


class TestRuleDefinition:
    @pytest.fixture
    def module(self):
        from databricks_labs_dqx_app.backend import registry_models

        return registry_models

    def test_holds_body_plus_slots_and_params(self, module):
        definition = module.RuleDefinition(
            body={"function": "is_not_null", "arguments": {"column": "{{column}}"}},
            slots=[module.RuleSlot(name="column", family="any")],
            parameters=[],
        )
        assert definition.body["function"] == "is_not_null"
        assert definition.slots[0].name == "column"

    def test_defaults_are_empty(self, module):
        definition = module.RuleDefinition(body={"predicate": "1=1"})
        assert definition.slots == []
        assert definition.parameters == []

    def test_error_message_defaults_to_none(self, module):
        definition = module.RuleDefinition(body={"predicate": "1=1"})
        assert definition.error_message is None

    def test_error_message_round_trips(self, module):
        definition = module.RuleDefinition(
            body={"function": "is_not_null", "arguments": {"column": "{{column}}"}},
            error_message="Column {{column}} must not be null",
        )
        assert definition.error_message == "Column {{column}} must not be null"
        dumped = definition.model_dump(mode="json")
        assert dumped["error_message"] == "Column {{column}} must not be null"
        restored = module.RuleDefinition.model_validate(dumped)
        assert restored.error_message == "Column {{column}} must not be null"


# ---------------------------------------------------------------------------
# RegistryRule
# ---------------------------------------------------------------------------


class TestRegistryRule:
    @pytest.fixture
    def module(self):
        from databricks_labs_dqx_app.backend import registry_models

        return registry_models

    def _make(self, module, **overrides):
        defaults = dict(
            rule_id="r1",
            mode="dqx_native",
            status="draft",
            definition=module.RuleDefinition(body={"function": "is_not_null", "arguments": {}}),
        )
        defaults.update(overrides)
        return module.RegistryRule(**defaults)

    def test_minimal_construction(self, module):
        rule = self._make(module)
        assert rule.rule_id == "r1"
        assert rule.version == 0
        assert rule.is_builtin is False
        assert rule.user_metadata == {}

    @pytest.mark.parametrize("mode", ["dqx_native", "lowcode", "sql"])
    def test_accepts_all_modes(self, module, mode):
        assert self._make(module, mode=mode).mode == mode

    def test_rejects_invalid_mode(self, module):
        with pytest.raises(ValidationError):
            self._make(module, mode="not-a-mode")

    @pytest.mark.parametrize("status", ["draft", "pending_approval", "approved", "rejected", "deprecated"])
    def test_accepts_all_statuses(self, module, status):
        assert self._make(module, status=status).status == status

    def test_rejects_invalid_status(self, module):
        with pytest.raises(ValidationError):
            self._make(module, status="not-a-status")

    @pytest.mark.parametrize("polarity", ["pass", "fail", None])
    def test_accepts_valid_polarity(self, module, polarity):
        assert self._make(module, polarity=polarity).polarity == polarity

    def test_rejects_invalid_polarity(self, module):
        with pytest.raises(ValidationError):
            self._make(module, polarity="maybe")

    def test_name_description_dimension_severity_are_not_fields(self, module):
        """Descriptive metadata is NOT a column — it's a reserved tag."""
        rule = self._make(module)
        assert not hasattr(rule, "name")
        assert not hasattr(rule, "description")
        assert not hasattr(rule, "dimension")
        assert not hasattr(rule, "severity")

    def test_user_metadata_carries_reserved_tags(self, module):
        rule = self._make(
            module,
            user_metadata={
                "name": "Order ID not null",
                "description": "Ensures order_id is populated",
                "dimension": "Completeness",
                "severity": "High",
                "team": "checkout",
            },
        )
        assert module.get_rule_name(rule.user_metadata) == "Order ID not null"
        assert module.get_rule_description(rule.user_metadata) == "Ensures order_id is populated"
        assert module.get_rule_dimension(rule.user_metadata) == "Completeness"
        assert module.get_rule_severity(rule.user_metadata) == "High"


# ---------------------------------------------------------------------------
# RuleVersion (frozen publish snapshot)
# ---------------------------------------------------------------------------


class TestRuleVersion:
    @pytest.fixture
    def module(self):
        from databricks_labs_dqx_app.backend import registry_models

        return registry_models

    def test_minimal_construction(self, module):
        version = module.RuleVersion(
            rule_id="r1",
            version=1,
            definition=module.RuleDefinition(body={"function": "is_not_null", "arguments": {}}),
        )
        assert version.rule_id == "r1"
        assert version.version == 1
        assert version.user_metadata == {}
        assert version.polarity is None

    def test_rejects_invalid_polarity(self, module):
        with pytest.raises(ValidationError):
            module.RuleVersion(
                rule_id="r1",
                version=1,
                definition=module.RuleDefinition(body={}),
                polarity="nope",
            )


# ---------------------------------------------------------------------------
# Reserved tag-key helpers
# ---------------------------------------------------------------------------


class TestReservedTagHelpers:
    @pytest.fixture
    def module(self):
        from databricks_labs_dqx_app.backend import registry_models

        return registry_models

    def test_reserved_keys_constants(self, module):
        assert module.RESERVED_NAME_KEY == "name"
        assert module.RESERVED_DESCRIPTION_KEY == "description"
        assert module.RESERVED_DIMENSION_KEY == "dimension"
        assert module.RESERVED_SEVERITY_KEY == "severity"
        assert module.RESERVED_RULE_METADATA_KEYS == {
            "name",
            "description",
            "dimension",
            "severity",
            "slot_tags",
            "pass_threshold",
            "overridable_parameters",
        }

    def test_getters_return_none_when_absent(self, module):
        assert module.get_rule_name({}) is None
        assert module.get_rule_description({}) is None
        assert module.get_rule_dimension({}) is None
        assert module.get_rule_severity({}) is None

    def test_getters_ignore_non_string_values(self, module):
        assert module.get_rule_name({"name": 123}) is None
        assert module.get_rule_name({"name": ""}) is None

    def test_set_reserved_tag_adds_and_removes(self, module):
        metadata = module.set_reserved_tag({}, module.RESERVED_DIMENSION_KEY, "Validity")
        assert metadata == {"dimension": "Validity"}
        cleared = module.set_reserved_tag(metadata, module.RESERVED_DIMENSION_KEY, None)
        assert cleared == {}

    def test_set_reserved_tag_does_not_mutate_input(self, module):
        original: dict[str, str] = {"team": "checkout"}
        result = module.set_reserved_tag(original, module.RESERVED_SEVERITY_KEY, "High")
        assert original == {"team": "checkout"}
        assert result == {"team": "checkout", "severity": "High"}


# ---------------------------------------------------------------------------
# Slot-tags helpers (apply-on-tag feature, Task 1)
# ---------------------------------------------------------------------------


def test_slot_tags_key_is_reserved():
    assert RESERVED_SLOT_TAGS_KEY == "slot_tags"
    assert RESERVED_SLOT_TAGS_KEY in RESERVED_RULE_METADATA_KEYS


def test_overridable_parameters_empty_always_unlocked_filled_default_locked():
    from databricks_labs_dqx_app.backend.registry_models import (
        RESERVED_OVERRIDABLE_PARAMETERS_KEY,
        RuleParameter,
        get_overridable_parameters,
        set_overridable_parameters,
    )

    assert RESERVED_OVERRIDABLE_PARAMETERS_KEY == "overridable_parameters"
    empty = RuleParameter(name="limit", type="integer", value=None)
    filled = RuleParameter(name="scale", type="integer", value=2)
    placeholder = RuleParameter(name="threshold", type="decimal", value="{{threshold}}")
    # No metadata: empty/placeholder overridable, filled fixed.
    assert get_overridable_parameters({}, [empty, filled, placeholder]) == ["limit", "threshold"]
    # Explicit unlock opens a filled default; empty stays overridable either way.
    assert get_overridable_parameters(
        {"overridable_parameters": ["scale", "limit"]},
        [empty, filled],
    ) == ["limit", "scale"]
    assert get_overridable_parameters({"overridable_parameters": ["limit", "limit", 3, ""]}) == ["limit"]
    written = set_overridable_parameters({}, ["allowed", "limit"], valid_names=["limit", "scale"])
    assert written["overridable_parameters"] == ["limit"]
    # Prefer omitting the key over writing [] — empty params are already overridable by value.
    omitted = set_overridable_parameters({"name": "x", "overridable_parameters": ["limit"]}, [], valid_names=["limit"])
    assert "overridable_parameters" not in omitted
    legacy_empty = set_overridable_parameters({"name": "x"}, [], valid_names=["limit"], persist_empty=True)
    assert legacy_empty["overridable_parameters"] == []


def test_reserved_mapped_columns_key_value():
    from databricks_labs_dqx_app.backend.registry_models import RESERVED_MAPPED_COLUMNS_KEY

    assert RESERVED_MAPPED_COLUMNS_KEY == "mapped_columns"


def test_origin_marker_constants():
    assert ORIGIN_KEY == "origin"
    assert ORIGIN_TAG_AUTO == "tag_auto"


def test_get_slot_tags_absent_returns_empty():
    assert get_slot_tags({}) == {}
    assert get_slot_tags({"name": "x"}) == {}


def test_get_slot_tags_reads_mapping():
    um = {"slot_tags": {"column_1": ["class.pii", "class.name=given"]}}
    assert get_slot_tags(um) == {"column_1": ["class.pii", "class.name=given"]}


def test_get_slot_tags_drops_malformed():
    um = {"slot_tags": {"a": ["class.x", 3, ""], "b": "notalist", "c": []}}
    # non-string tags dropped, non-list values dropped, empty list preserved as []
    assert get_slot_tags(um) == {"a": ["class.x"], "c": []}


def test_set_slot_tags_roundtrip_and_immutability():
    um = {"name": "keep"}
    out = set_slot_tags(um, {"column_1": ["class.pii"]})
    assert out["slot_tags"] == {"column_1": ["class.pii"]}
    assert out["name"] == "keep"
    assert "slot_tags" not in um  # original untouched


def test_set_slot_tags_drops_empty_slots_and_key():
    assert set_slot_tags({}, {"a": []}) == {}  # empty-list slot dropped -> mapping empty -> key removed
    out = set_slot_tags({"slot_tags": {"a": ["class.x"]}}, {})
    assert "slot_tags" not in out


def test_set_slot_tags_keeps_all_governed_tags():
    # Any governed tag key is stored — no namespace restriction. Empty/non-string
    # entries are still dropped.
    out = set_slot_tags({}, {"a": ["class.pii", "pii", "other=v", ""]})
    assert out["slot_tags"] == {"a": ["class.pii", "pii", "other=v"]}
    # Non-``class.`` tags are now kept.
    assert set_slot_tags({}, {"a": ["pii", "other"]}) == {"slot_tags": {"a": ["pii", "other"]}}


# ---------------------------------------------------------------------------
# Imported dimension / severity values -> configured label vocabulary
# ---------------------------------------------------------------------------


def test_canonicalize_matches_configured_values_case_insensitively():
    # An ODCS contract spells its dimension lowercase; Studio's vocabulary is
    # Title-cased, and only the configured spelling is filterable/colourable.
    out = canonicalize_reserved_label_values({"dimension": "completeness", "severity": "high"}, _LABEL_DEFS)
    assert out == {"dimension": "Completeness", "severity": "High"}


def test_canonicalize_folds_odcs_dimension_aliases():
    # ODCS has no ``validity`` member, so "Validity" rules arrive as conformity.
    assert canonicalize_reserved_label_values({"dimension": "conformity"}, _LABEL_DEFS) == {"dimension": "Validity"}
    assert canonicalize_reserved_label_values({"dimension": "coverage"}, _LABEL_DEFS) == {"dimension": "Completeness"}


def test_canonicalize_keeps_values_outside_the_vocabulary():
    # Preserved verbatim, not dropped — the importer can still see and fix it.
    um = {"dimension": "Punctuality", "name": "x"}
    assert canonicalize_reserved_label_values(um, _LABEL_DEFS) == um


def test_canonicalize_leaves_canonical_metadata_untouched():
    um = {"dimension": "Completeness", "severity": "High"}
    assert canonicalize_reserved_label_values(um, _LABEL_DEFS) is um


def test_canonicalize_is_a_noop_without_definitions():
    um = {"dimension": "completeness"}
    assert canonicalize_reserved_label_values(um, []) == um
    assert canonicalize_reserved_label_values(None, _LABEL_DEFS) is None


def test_canonicalize_never_mutates_the_input():
    um = {"dimension": "completeness"}
    canonicalize_reserved_label_values(um, _LABEL_DEFS)
    assert um == {"dimension": "completeness"}


# ---------------------------------------------------------------------------
# Data Products domain models (Task 1 of
# docs/superpowers/plans/2026-07-07-data-products.md)
# ---------------------------------------------------------------------------


class TestMonitoredTableVersionField:
    @pytest.fixture
    def MonitoredTable(self):
        from databricks_labs_dqx_app.backend.registry_models import MonitoredTable

        return MonitoredTable

    def test_defaults_to_zero(self, MonitoredTable):
        table = MonitoredTable(binding_id="b1", table_fqn="cat.schema.tbl")
        assert table.version == 0

    def test_accepts_explicit_version(self, MonitoredTable):
        table = MonitoredTable(binding_id="b1", table_fqn="cat.schema.tbl", version=3)
        assert table.version == 3


class TestMonitoredTableVersion:
    @pytest.fixture
    def MonitoredTableVersion(self):
        from databricks_labs_dqx_app.backend.registry_models import MonitoredTableVersion

        return MonitoredTableVersion

    def test_defaults(self, MonitoredTableVersion):
        snapshot = MonitoredTableVersion(binding_id="b1", version=1)
        assert snapshot.id is None
        assert snapshot.checks_json == []
        assert snapshot.state_json == {}
        assert snapshot.refrozen_at is None

    def test_carries_frozen_checks(self, MonitoredTableVersion):
        checks = [{"function": "is_not_null", "arguments": {"column": "id"}}]
        snapshot = MonitoredTableVersion(binding_id="b1", version=1, checks_json=checks)
        assert snapshot.checks_json == checks


class TestDataProduct:
    @pytest.fixture
    def DataProduct(self):
        from databricks_labs_dqx_app.backend.registry_models import DataProduct

        return DataProduct

    def test_defaults(self, DataProduct):
        product = DataProduct(product_id="p1", name="Customer 360")
        assert product.status == "draft"
        assert product.version == 0
        assert product.schedule_cron is None
        assert product.pending_rationale is None
        assert product.last_decision_rationale is None

    def test_rejects_invalid_status(self, DataProduct):
        with pytest.raises(ValidationError):
            DataProduct(product_id="p1", name="x", status="archived")

    @pytest.mark.parametrize("status", ["draft", "pending_approval", "approved", "rejected"])
    def test_accepts_lifecycle_statuses(self, DataProduct, status):
        assert DataProduct(product_id="p1", name="x", status=status).status == status


class TestDataProductMember:
    @pytest.fixture
    def DataProductMember(self):
        from databricks_labs_dqx_app.backend.registry_models import DataProductMember

        return DataProductMember

    def test_pinned_version_defaults_to_none(self, DataProductMember):
        member = DataProductMember(product_id="p1", binding_id="b1")
        assert member.pinned_version is None

    def test_accepts_pinned_version(self, DataProductMember):
        member = DataProductMember(product_id="p1", binding_id="b1", pinned_version=2)
        assert member.pinned_version == 2


class TestRunSet:
    @pytest.fixture
    def RunSet(self):
        from databricks_labs_dqx_app.backend.registry_models import RunSet

        return RunSet

    @pytest.mark.parametrize("source", ["approved", "draft"])
    def test_accepts_valid_sources(self, RunSet, source):
        run_set = RunSet(run_set_id="rs1", source=source, trigger="manual")
        assert run_set.source == source

    def test_rejects_invalid_source(self, RunSet):
        with pytest.raises(ValidationError):
            RunSet(run_set_id="rs1", source="bogus", trigger="manual")

    @pytest.mark.parametrize("trigger", ["manual", "scheduled"])
    def test_accepts_valid_triggers(self, RunSet, trigger):
        run_set = RunSet(run_set_id="rs1", source="approved", trigger=trigger)
        assert run_set.trigger == trigger

    def test_rejects_invalid_trigger(self, RunSet):
        with pytest.raises(ValidationError):
            RunSet(run_set_id="rs1", source="approved", trigger="bogus")

    def test_product_fields_default_to_none(self, RunSet):
        run_set = RunSet(run_set_id="rs1", source="draft", trigger="scheduled")
        assert run_set.product_id is None
        assert run_set.product_version is None


class TestRunSetMember:
    @pytest.fixture
    def RunSetMember(self):
        from databricks_labs_dqx_app.backend.registry_models import RunSetMember

        return RunSetMember

    def test_binding_version_defaults_to_none(self, RunSetMember):
        member = RunSetMember(run_set_id="rs1", run_id="run1", binding_id="b1")
        assert member.binding_version is None

    def test_accepts_binding_version(self, RunSetMember):
        member = RunSetMember(run_set_id="rs1", run_id="run1", binding_id="b1", binding_version=4)
        assert member.binding_version == 4


# ---------------------------------------------------------------------------
# Pass-threshold helpers (Task 2)
# ---------------------------------------------------------------------------


def test_get_rule_pass_threshold_reads_reserved_key():
    assert get_rule_pass_threshold({"pass_threshold": 80}) == 80
    assert get_rule_pass_threshold({"pass_threshold": "80"}) == 80  # tolerate string
    assert get_rule_pass_threshold({}) is None
    assert get_rule_pass_threshold({"pass_threshold": 999}) == 100  # clamp
    assert get_rule_pass_threshold({"pass_threshold": "bad"}) is None


def test_get_applied_column_pass_thresholds():
    assert get_applied_column_pass_thresholds({"column_pass_thresholds": {"a": 90, "b": 50}}) == {"a": 90, "b": 50}
    assert get_applied_column_pass_thresholds({}) == {}
    assert get_applied_column_pass_thresholds({"column_pass_thresholds": {"a": 999, "b": "bad"}}) == {
        "a": 100
    }  # clamp + drop bad


def test_resolve_pass_threshold_precedence():
    assert resolve_pass_threshold(column_override=95, rule_override=80, registry_default=60, admin_default=70) == 95
    assert resolve_pass_threshold(column_override=None, rule_override=80, registry_default=60, admin_default=70) == 80
    assert resolve_pass_threshold(column_override=None, rule_override=None, registry_default=60, admin_default=70) == 60
    assert (
        resolve_pass_threshold(column_override=None, rule_override=None, registry_default=None, admin_default=70) == 70
    )
    # zero is a real value, not "unset"
    assert resolve_pass_threshold(column_override=0, rule_override=80, registry_default=60, admin_default=70) == 0


# ---------------------------------------------------------------------------
# Mandatory tags + default tag values
# ---------------------------------------------------------------------------

_TAG_DEFS = [
    {"key": "severity", "values": ["Low", "High"], "default_value": "Low"},
    {"key": "team", "values": ["data-eng", "finance"], "default_value": "finance"},
    {"key": "owner_group", "values": ["a", "b"], "required": True},
    {"key": "pii", "values": [], "allow_custom_values": False, "required": True},
    {"key": "note", "values": [], "allow_custom_values": True},
]


def test_apply_label_defaults_fills_missing_tags():
    assert apply_label_defaults({"name": "r"}, _TAG_DEFS) == {
        "name": "r",
        "severity": "Low",
        "team": "finance",
        "owner_group": "",
        "pii": "true",
    }


def test_apply_label_defaults_keeps_existing_values():
    metadata = {"severity": "High", "team": "data-eng", "owner_group": "a", "pii": "true"}
    assert apply_label_defaults(metadata, _TAG_DEFS) is metadata


def test_apply_label_defaults_ignores_default_outside_values():
    defs = [{"key": "team", "values": ["data-eng"], "default_value": "gone"}]
    assert apply_label_defaults({}, defs) == {}


def test_apply_label_defaults_handles_none_metadata():
    assert apply_label_defaults(None, [{"key": "team", "values": ["x"], "default_value": "x"}]) == {"team": "x"}
    assert apply_label_defaults(None, []) is None


def test_missing_required_labels_reports_absent_and_empty_tags():
    assert missing_required_labels({"owner_group": "  "}, _TAG_DEFS) == ["owner_group", "pii"]
    assert missing_required_labels({"owner_group": "a", "pii": "true"}, _TAG_DEFS) == []


def test_missing_required_labels_never_reports_dimension_or_severity():
    defs = [{"key": "dimension", "values": ["Validity"], "required": True}]
    assert missing_required_labels({}, defs) == []
