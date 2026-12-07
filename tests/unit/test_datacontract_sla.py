import json
import logging

import pytest
import yaml

from databricks.labs.dqx.checks_validator import ChecksValidator
from databricks.labs.dqx.datacontract.contract_rules_generator import DataContractRulesGenerator
from databricks.labs.dqx.errors import ParameterError

_TXN = {"name": "txn_ref_dt", "logicalType": "date", "physicalType": "timestamp"}
_UNITS = "min, h, d, day, days, wk, mo, a, y, yr, years"


def _contract(sla_properties: list[dict], schemas: list[dict] | None = None, **extra) -> dict:
    return {
        "kind": "DataContract",
        "apiVersion": "v3.1.0",
        "id": "sla-contract",
        "version": "1.0.0",
        "status": "active",
        "schema": schemas if schemas is not None else [{"name": "tab1", "properties": [_TXN]}],
        "slaProperties": sla_properties,
        **extra,
    }


def _generate(generator, tmp_path, contract: dict, **kwargs) -> list[dict]:
    path = tmp_path / "contract.yaml"
    path.write_text(yaml.safe_dump(contract), encoding="utf-8")
    options = {
        "generate_predefined_rules": False,
        "process_text_rules": False,
        "generate_schema_validation": False,
        **kwargs,
    }
    return generator.generate_rules_from_contract(contract_file=str(path), **options)


def _warnings(caplog) -> list[str]:
    return [rec.message for rec in caplog.records if rec.levelno == logging.WARNING]


def _latency(**fields) -> dict:
    return {"property": "latency", "value": 4, "unit": "d", "element": "tab1.txn_ref_dt", **fields}


def _schema(prop: dict) -> list[dict]:
    return [{"name": "tab1", "properties": [prop]}]


_METADATA = {
    "contract_id": "sla-contract",
    "contract_version": "1.0.0",
    "odcs_version": "v3.1.0",
    "schema": "tab1",
    "field": "txn_ref_dt",
    "rule_type": "sla",
    "dimension": "timeliness",
    "sla_property": "latency",
    "sla_value": "4",
    "sla_unit": "d",
}


def test_latency_is_an_incremental_row_level_check_by_default(generator, tmp_path):
    sla = _latency(id="latency_4_days", driver="regulatory", description="Loaded within 4 days")

    rules = _generate(generator, tmp_path, _contract([sla]))

    assert rules == [
        {
            "check": {"function": "is_data_fresh", "arguments": {"column": "txn_ref_dt", "max_age_minutes": 5760}},
            "name": "txn_ref_dt_latency",
            "criticality": "error",
            "user_metadata": {
                **_METADATA,
                "sla_checks_mode": "incremental",
                "sla_id": "latency_4_days",
                "driver": "regulatory",
                "description": "Loaded within 4 days",
            },
        }
    ]
    assert not ChecksValidator.validate_checks(rules).has_errors
    assert json.loads(json.dumps(rules)) == rules


def test_full_table_checks_the_newest_value(generator, tmp_path):
    rules = _generate(generator, tmp_path, _contract([_latency()]), sla_checks_mode="full_table")

    assert rules == [
        {
            "check": {
                "function": "is_aggr_not_less_than",
                "arguments": {
                    "column": "txn_ref_dt",
                    "aggr_type": "max",
                    "limit": "current_timestamp() - INTERVAL 5760 MINUTES",
                },
            },
            "name": "txn_ref_dt_latency",
            "criticality": "error",
            "user_metadata": {**_METADATA, "sla_checks_mode": "full_table"},
            "message_expr": "'No data in txn_ref_dt within the last 4 d (ODCS latency SLA)'",
        }
    ]
    assert json.loads(json.dumps(rules)) == rules


def test_full_table_message_escapes_the_field_name(generator, tmp_path):
    prop = {"name": "it's \\ loaded", "logicalType": "timestamp", "physicalType": "TIMESTAMP"}

    rules = _generate(
        generator,
        tmp_path,
        _contract([_latency(element="tab1.it's \\ loaded")], _schema(prop)),
        sla_checks_mode="full_table",
    )

    assert rules[0]["message_expr"] == "'No data in it\\'s \\\\ loaded within the last 4 d (ODCS latency SLA)'"


def test_sla_checks_none_generates_no_sla_rules(generator, tmp_path, caplog):
    contract = _contract([_latency(), {"property": "retention", "value": 3, "unit": "y"}])

    assert not _generate(generator, tmp_path, contract, sla_checks_mode=None)
    assert not _warnings(caplog)


@pytest.mark.parametrize("mode", ["full"])
def test_unknown_sla_checks_mode_raises(generator, tmp_path, mode):
    with pytest.raises(ParameterError, match="sla_checks_mode must be one of incremental, full_table or None"):
        _generate(generator, tmp_path, _contract([_latency()]), sla_checks_mode=mode)


@pytest.mark.parametrize("prop", ["latency", "LATENCY", "Latency", "ly", "LY"])
def test_latency_property_name_is_case_insensitive_with_its_odcs_synonym(generator, tmp_path, prop):
    rules = _generate(generator, tmp_path, _contract([_latency(property=prop)]))

    assert [rule["name"] for rule in rules] == ["txn_ref_dt_latency"]


@pytest.mark.parametrize(
    "unit, minutes",
    [
        ("min", 5),
        ("h", 300),
        ("d", 7200),
        ("day", 7200),
        ("Days", 7200),
        ("wk", 50400),
        ("mo", 219150),
        ("a", 2629800),
        ("y", 2629800),
        ("yr", 2629800),
        ("years", 2629800),
        (" d ", 7200),
    ],
)
def test_latency_units(generator, tmp_path, unit, minutes):
    sla = _latency(value=5, unit=unit)

    incremental = _generate(generator, tmp_path, _contract([sla]))
    full_table = _generate(generator, tmp_path, _contract([sla]), sla_checks_mode="full_table")

    assert incremental[0]["check"]["arguments"]["max_age_minutes"] == minutes
    assert full_table[0]["check"]["arguments"]["limit"] == f"current_timestamp() - INTERVAL {minutes} MINUTES"
    assert incremental[0]["user_metadata"]["sla_unit"] == unit.strip()


@pytest.mark.parametrize("unit", [None, "m", "ms", "hour", "P1D"])
def test_latency_with_unsupported_unit_is_skipped(generator, tmp_path, caplog, unit):
    sla = _latency(id="lat")
    sla.pop("unit")
    if unit is not None:
        sla["unit"] = unit

    assert not _generate(generator, tmp_path, _contract([sla]))
    assert _warnings(caplog) == [f"Skipping SLA property 'latency' (id 'lat'): the unit must be one of {_UNITS}."]


@pytest.mark.parametrize(
    "value, minutes, recorded",
    [(1, 1440, "1"), (4, 5760, "4"), (4.0, 5760, "4"), ("4", 5760, "4"), (" 12 ", 17280, "12")],
)
def test_latency_accepts_whole_number_values(generator, tmp_path, value, minutes, recorded):
    rules = _generate(generator, tmp_path, _contract([_latency(value=value)]))

    assert rules[0]["check"]["arguments"]["max_age_minutes"] == minutes
    assert rules[0]["user_metadata"]["sla_value"] == recorded


@pytest.mark.parametrize("value", [True, False, 0, -1, 1.5, "1.5", "P4D", "four", "", None])
def test_latency_with_unsupported_value_is_skipped(generator, tmp_path, caplog, value):
    assert not _generate(generator, tmp_path, _contract([_latency(value=value)]))
    assert _warnings(caplog) == ["Skipping SLA property 'latency': the value must be a positive whole number."]


def test_element_without_object_name_in_a_single_object_contract(generator, tmp_path):
    rules = _generate(generator, tmp_path, _contract([_latency(element="txn_ref_dt")]))

    assert rules[0]["check"]["arguments"]["column"] == "txn_ref_dt"
    assert rules[0]["user_metadata"]["schema"] == "tab1"


def test_element_picks_the_named_object_in_a_multi_object_contract(generator, tmp_path):
    schemas = [
        {"name": "tab1", "properties": [_TXN]},
        {
            "name": "tab2",
            "properties": [{"name": "loaded_at", "logicalType": "timestamp", "physicalType": "TIMESTAMP"}],
        },
    ]

    rules = _generate(generator, tmp_path, _contract([_latency(element="tab2.loaded_at")], schemas))

    assert [(rule["user_metadata"]["schema"], rule["check"]["arguments"]["column"]) for rule in rules] == [
        ("tab2", "loaded_at")
    ]


def test_comma_separated_elements_give_one_rule_each(generator, tmp_path):
    schemas = [
        {"name": "tab1", "properties": [_TXN]},
        {"name": "tab2", "properties": [{"name": "txn_ref_dt", "logicalType": "date", "physicalType": "DATE"}]},
    ]

    rules = _generate(generator, tmp_path, _contract([_latency(element="tab1.txn_ref_dt, tab2.txn_ref_dt")], schemas))

    # The second rule's name is suffixed so rule names stay unique.
    assert [(rule["name"], rule["user_metadata"]["schema"]) for rule in rules] == [
        ("txn_ref_dt_latency", "tab1"),
        ("txn_ref_dt_latency_2", "tab2"),
    ]


def test_rule_name_does_not_repeat_a_name_from_other_rule_sources(generator, tmp_path):
    contract = _contract([_latency()])
    contract["schema"][0]["quality"] = [
        {
            "type": "custom",
            "engine": "dqx",
            "implementation": {
                "name": "txn_ref_dt_latency",
                "criticality": "warn",
                "check": {"function": "is_not_null", "arguments": {"column": "txn_ref_dt"}},
            },
        }
    ]

    rules = _generate(generator, tmp_path, contract)

    assert [rule["name"] for rule in rules] == ["txn_ref_dt_latency", "txn_ref_dt_latency_2"]


def test_nested_element(generator, tmp_path):
    audit = {
        "name": "audit",
        "logicalType": "object",
        "physicalType": "STRUCT<loaded_at: TIMESTAMP>",
        "properties": [{"name": "loaded_at", "logicalType": "timestamp", "physicalType": "TIMESTAMP"}],
    }

    rules = _generate(generator, tmp_path, _contract([_latency(element="tab1.audit.loaded_at")], _schema(audit)))

    assert rules[0]["check"]["arguments"]["column"] == "audit.loaded_at"
    assert rules[0]["user_metadata"]["field"] == "audit.loaded_at"
    assert rules[0]["name"] == "audit.loaded_at_latency"


def test_element_name_is_quoted_like_other_generated_rules(generator, tmp_path):
    prop = {"name": "load date", "logicalType": "date", "physicalType": "DATE"}

    rules = _generate(generator, tmp_path, _contract([_latency(element="tab1.load date")], _schema(prop)))

    assert rules[0]["check"]["arguments"]["column"] == "`load date`"
    assert rules[0]["name"] == "load date_latency"


def test_missing_element_is_skipped_and_sla_default_element_is_ignored(generator, tmp_path, caplog):
    sla = _latency()
    sla.pop("element")

    # slaDefaultElement is deprecated since ODCS v3.1.0 and is not used.
    assert not _generate(generator, tmp_path, _contract([sla], slaDefaultElement="tab1.txn_ref_dt"))
    assert _warnings(caplog) == ["Skipping SLA property 'latency': it has no element."]


@pytest.mark.parametrize(
    "element, schemas, reason",
    [
        (
            "txn_ref_dt",
            [{"name": "tab1", "properties": [_TXN]}, {"name": "tab2", "properties": [_TXN]}],
            "it must start with the name of a schema object in the contract",
        ),
        (
            "tab9.txn_ref_dt",
            [{"name": "tab1", "properties": [_TXN]}, {"name": "tab2", "properties": [_TXN]}],
            "it must start with the name of a schema object in the contract",
        ),
        (
            "tab1",
            [{"name": "tab1", "properties": [_TXN]}, {"name": "tab2", "properties": [_TXN]}],
            "it must start with the name of a schema object in the contract",
        ),
        ("tab1.missing", _schema(_TXN), "it is not a property of schema 'tab1'"),
        (
            "tab1.code",
            _schema({"name": "code", "logicalType": "date", "physicalType": "DATETIME"}),
            "it must have a DATE or TIMESTAMP physicalType",
        ),
        ("tab9.txn_ref_dt", _schema(_TXN), "it is not a property of schema 'tab1'"),
        (
            "tab1.code",
            _schema({"name": "code", "logicalType": "string", "physicalType": "STRING"}),
            "it must have a DATE or TIMESTAMP physicalType",
        ),
        (
            "tab1.code",
            _schema({"name": "code", "logicalType": "date", "physicalType": "STRING"}),
            "it must have a DATE or TIMESTAMP physicalType",
        ),
        # ODCS v3.0 has no timestamp logical type, so a logicalType alone can't tell a date from a timestamp.
        (
            "tab1.code",
            _schema({"name": "code", "logicalType": "date"}),
            "it must have a DATE or TIMESTAMP physicalType",
        ),
        (
            "tab1.code",
            _schema({"name": "code", "logicalType": "timestamp"}),
            "it must have a DATE or TIMESTAMP physicalType",
        ),
    ],
)
def test_unresolvable_element_is_skipped(generator, tmp_path, caplog, element, schemas, reason):
    assert not _generate(generator, tmp_path, _contract([_latency(element=element)], schemas))
    assert _warnings(caplog) == [f"Skipping SLA property 'latency' on element '{element}': {reason}."]


def test_skipped_element_does_not_drop_the_other_elements(generator, tmp_path, caplog):
    rules = _generate(generator, tmp_path, _contract([_latency(element="tab1.missing,tab1.txn_ref_dt")]))

    assert [rule["check"]["arguments"]["column"] for rule in rules] == ["txn_ref_dt"]
    assert len(_warnings(caplog)) == 1


@pytest.mark.parametrize(
    "prop",
    [
        {"name": "txn_ref_dt", "logicalType": "date", "physicalType": "DATE"},
        {"name": "txn_ref_dt", "logicalType": "date", "physicalType": "date"},
    ],
)
def test_date_element_is_measured_from_today(generator, tmp_path, prop):
    incremental = _generate(generator, tmp_path, _contract([_latency()], _schema(prop)))
    full_table = _generate(generator, tmp_path, _contract([_latency()], _schema(prop)), sla_checks_mode="full_table")

    assert incremental[0]["check"]["arguments"] == {
        "column": "txn_ref_dt",
        "max_age_minutes": 5760,
        "base_timestamp": "current_date()",
    }
    assert full_table[0]["check"]["arguments"]["limit"] == "current_date() - INTERVAL 5760 MINUTES"


@pytest.mark.parametrize("physical_type", ["TIMESTAMP", "timestamp_ntz", "TIMESTAMP_LTZ"])
def test_timestamp_physical_types(generator, tmp_path, physical_type):
    # ODCS v3.0 declares timestamps as logicalType date; the physicalType decides.
    prop = {"name": "txn_ref_dt", "logicalType": "date", "physicalType": physical_type}

    rules = _generate(generator, tmp_path, _contract([_latency()], _schema(prop)))

    assert rules[0]["check"]["arguments"] == {"column": "txn_ref_dt", "max_age_minutes": 5760}


def test_date_element_with_a_sub_day_unit_is_measured_from_today(generator, tmp_path):
    prop = {"name": "txn_ref_dt", "logicalType": "date", "physicalType": "DATE"}

    rules = _generate(generator, tmp_path, _contract([_latency(value=12, unit="h")], _schema(prop)))

    assert rules[0]["check"]["arguments"] == {
        "column": "txn_ref_dt",
        "max_age_minutes": 720,
        "base_timestamp": "current_date()",
    }


def test_other_sla_properties_are_skipped_and_logged(generator, tmp_path, caplog):
    sla_properties = [
        {"property": "generalAvailability", "value": "2022-05-12T09:30:10-08:00"},
        {"property": "endOfSupport", "value": "2032-05-12T09:30:10-08:00"},
        {"property": "el", "value": "2042-05-12T09:30:10-08:00"},
        {"property": "availability", "value": 99.9, "unit": "%"},
        {"id": "retention", "property": "retention", "value": 3, "unit": "y", "element": "tab1.txn_ref_dt"},
        {"property": "frequency", "value": 1, "valueExt": 1, "unit": "d", "element": "tab1.txn_ref_dt"},
        {"property": "timeOfAvailability", "value": "09:00-08:00", "element": "tab1.txn_ref_dt"},
        {"property": "freshness", "value": 1, "unit": "d", "element": "tab1.txn_ref_dt"},
        {"property": "errorRate", "value": 1, "unit": "%"},
        {"value": 4, "unit": "d", "element": "tab1.txn_ref_dt"},
    ]

    with caplog.at_level(logging.INFO):
        rules = _generate(generator, tmp_path, _contract(sla_properties))

    assert not rules
    assert _warnings(caplog) == [
        "Skipping SLA property 'retention' (id 'retention'): only latency is supported.",
        "Skipping SLA property 'frequency': only latency is supported.",
        "Skipping SLA property 'timeOfAvailability': only latency is supported.",
        "Skipping SLA property 'freshness': only latency is supported.",
        "Skipping SLA property 'errorRate': only latency is supported.",
        "Skipping SLA property '(none)': only latency is supported.",
    ]
    assert (
        "SLA properties availability, el, endOfSupport, generalAvailability are not about the data's values, "
        "so no checks are generated for them." in [rec.message for rec in caplog.records]
    )


@pytest.mark.parametrize("prop", ["AV", "th", "ga", "timeToRepair"])
def test_lifecycle_and_service_properties_are_logged_without_a_warning(generator, tmp_path, caplog, prop):
    with caplog.at_level(logging.INFO):
        assert not _generate(generator, tmp_path, _contract([{"property": prop, "value": 1}]))

    assert not _warnings(caplog)
    assert f"SLA properties {prop} are not about the data's values, so no checks are generated for them." in [
        rec.message for rec in caplog.records
    ]


def test_element_list_ignores_empty_parts(generator, tmp_path, caplog):
    rules = _generate(generator, tmp_path, _contract([_latency(element="tab1.txn_ref_dt, ,")]))

    assert [rule["check"]["arguments"]["column"] for rule in rules] == ["txn_ref_dt"]
    assert not _warnings(caplog)


def test_blank_element_is_skipped(generator, tmp_path, caplog):
    assert not _generate(generator, tmp_path, _contract([_latency(element="   ")]))
    assert _warnings(caplog) == ["Skipping SLA property 'latency': it has no element."]


def test_reserved_word_element_is_quoted(generator, tmp_path):
    prop = {"name": "order", "logicalType": "date", "physicalType": "DATE"}

    rules = _generate(generator, tmp_path, _contract([_latency(element="tab1.order")], _schema(prop)))

    assert rules[0]["check"]["arguments"]["column"] == "`order`"


def test_contract_without_sla_properties_gives_no_sla_rules(generator, tmp_path):
    contract = _contract([])
    contract.pop("slaProperties")

    assert not _generate(generator, tmp_path, contract)


def test_sla_rule_gets_the_contract_owner(generator, tmp_path):
    contract = _contract([_latency()], team=[{"username": "data-owner@example.com", "role": "owner"}])

    rules = _generate(generator, tmp_path, contract)

    assert rules[0]["owner"] == "data-owner@example.com"


def test_contract_rules_generator_is_incremental_by_default(mock_workspace_client, tmp_path):
    path = tmp_path / "contract.yaml"
    path.write_text(yaml.safe_dump(_contract([_latency()])), encoding="utf-8")

    rules = DataContractRulesGenerator(workspace_client=mock_workspace_client).generate_rules_from_contract(
        contract_file=str(path),
        generate_predefined_rules=False,
        process_text_rules=False,
        generate_schema_validation=False,
    )

    assert [rule["check"]["function"] for rule in rules] == ["is_data_fresh"]


@pytest.mark.parametrize("mode", ["incremental", "full_table"])
def test_sla_rule_uses_the_default_criticality(generator, tmp_path, mode):
    rules = _generate(generator, tmp_path, _contract([_latency()]), sla_checks_mode=mode, default_criticality="warn")

    assert rules[0]["criticality"] == "warn"


@pytest.mark.parametrize("element", ["tab1.event.ts", "event.ts"])
def test_property_name_with_a_dot(generator, tmp_path, element):
    prop = {"name": "event.ts", "logicalType": "timestamp", "physicalType": "TIMESTAMP"}

    rules = _generate(generator, tmp_path, _contract([_latency(element=element)], _schema(prop)))

    assert rules[0]["check"]["arguments"]["column"] == "`event.ts`"
    assert rules[0]["user_metadata"]["field"] == "event.ts"


def test_dotted_property_of_another_type_does_not_hide_the_nested_element(generator, tmp_path, caplog):
    # The whole name matches first but isn't a date or timestamp, so the nested path is used.
    dotted = {"name": "audit.loaded_at", "logicalType": "string", "physicalType": "STRING"}
    audit = {
        "name": "audit",
        "logicalType": "object",
        "physicalType": "STRUCT<loaded_at: TIMESTAMP>",
        "properties": [{"name": "loaded_at", "logicalType": "timestamp", "physicalType": "TIMESTAMP"}],
    }
    schemas = [{"name": "tab1", "properties": [dotted, audit]}]

    rules = _generate(generator, tmp_path, _contract([_latency(element="tab1.audit.loaded_at")], schemas))

    assert rules[0]["check"]["arguments"]["column"] == "audit.loaded_at"
    assert rules[0]["user_metadata"]["field"] == "audit.loaded_at"
    assert not _warnings(caplog)


def test_object_prefixed_match_of_another_type_falls_back_to_the_whole_element(generator, tmp_path, caplog):
    # In a single-object contract, "tab1.x" is first read as property x of tab1; x isn't a date or timestamp, so the
    # element is tried as the whole property name "tab1.x".
    other = {"name": "x", "logicalType": "string", "physicalType": "STRING"}
    dotted = {"name": "tab1.x", "logicalType": "timestamp", "physicalType": "TIMESTAMP"}
    schemas = [{"name": "tab1", "properties": [other, dotted]}]

    rules = _generate(generator, tmp_path, _contract([_latency(element="tab1.x")], schemas))

    assert rules[0]["check"]["arguments"]["column"] == "`tab1.x`"
    assert rules[0]["user_metadata"]["field"] == "tab1.x"
    assert not _warnings(caplog)


def test_single_object_named_like_a_property_path(generator, tmp_path):
    # In a single-object contract, "tab1.txn" can also mean property tab1 -> txn, as the object name is optional.
    struct = {
        "name": "tab1",
        "logicalType": "object",
        "physicalType": "STRUCT<txn: TIMESTAMP>",
        "properties": [{"name": "txn", "logicalType": "timestamp", "physicalType": "TIMESTAMP"}],
    }

    rules = _generate(generator, tmp_path, _contract([_latency(element="tab1.txn")], _schema(struct)))

    assert rules[0]["check"]["arguments"]["column"] == "tab1.txn"
