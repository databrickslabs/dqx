import json
import logging

import pytest
import yaml

from databricks.labs.dqx.checks_validator import ChecksValidator

_TXN = {"name": "txn_ref_dt", "logicalType": "date", "physicalType": "timestamp"}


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


def test_latency_becomes_a_dataset_level_freshness_check(generator, tmp_path):
    sla = _latency(id="latency_4_days", driver="regulatory", description="Loaded within 4 days")

    rules = _generate(generator, tmp_path, _contract([sla]))

    assert rules == [
        {
            "check": {
                "function": "is_aggr_not_less_than",
                "arguments": {
                    "column": "txn_ref_dt",
                    "aggr_type": "max",
                    "limit": "current_timestamp() - INTERVAL 4 DAYS",
                },
            },
            "name": "txn_ref_dt_latency",
            "criticality": "error",
            "user_metadata": {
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
                "sla_id": "latency_4_days",
                "driver": "regulatory",
                "description": "Loaded within 4 days",
            },
        }
    ]
    assert not ChecksValidator.validate_checks(rules).has_errors
    assert json.loads(json.dumps(rules)) == rules


@pytest.mark.parametrize("prop", ["latency", "LATENCY", "Latency", "ly", "LY"])
def test_latency_property_name_is_case_insensitive_with_synonym(generator, tmp_path, prop):
    rules = _generate(generator, tmp_path, _contract([_latency(property=prop)]))

    assert [rule["name"] for rule in rules] == ["txn_ref_dt_latency"]


@pytest.mark.parametrize(
    "unit, interval",
    [
        ("min", "5 MINUTES"),
        ("minutes", "5 MINUTES"),
        ("h", "5 HOURS"),
        ("hr", "5 HOURS"),
        ("Hours", "5 HOURS"),
        ("d", "5 DAYS"),
        ("day", "5 DAYS"),
        ("DAYS", "5 DAYS"),
        ("y", "5 YEARS"),
        ("yr", "5 YEARS"),
        ("years", "5 YEARS"),
    ],
)
def test_latency_units(generator, tmp_path, unit, interval):
    rules = _generate(generator, tmp_path, _contract([_latency(value=5, unit=unit)]))

    assert rules[0]["check"]["arguments"]["limit"] == f"current_timestamp() - INTERVAL {interval}"
    assert rules[0]["user_metadata"]["sla_unit"] == unit


@pytest.mark.parametrize("unit", [None, "m", "ms", "s", "w", "mo", "P1D", ""])
def test_latency_with_unsupported_unit_is_skipped(generator, tmp_path, caplog, unit):
    sla = _latency(id="lat")
    sla.pop("unit")
    if unit is not None:
        sla["unit"] = unit

    rules = _generate(generator, tmp_path, _contract([sla]))

    assert not rules
    assert _warnings(caplog) == [
        "Skipping SLA property 'latency' (id 'lat'): the unit must be one of min, minute, minutes, h, hr, hour, hours, "
        "d, day, days, y, yr, year, years."
    ]


@pytest.mark.parametrize("value, amount", [(4, "4"), (4.0, "4"), ("4", "4"), (" 12 ", "12")])
def test_latency_accepts_whole_number_values(generator, tmp_path, value, amount):
    rules = _generate(generator, tmp_path, _contract([_latency(value=value)]))

    assert rules[0]["check"]["arguments"]["limit"] == f"current_timestamp() - INTERVAL {amount} DAYS"
    assert rules[0]["user_metadata"]["sla_value"] == amount


@pytest.mark.parametrize("value", [True, False, 0, -1, 1.5, "1.5", "P4D", "four", "", "4; DROP TABLE x", None])
def test_latency_with_unsupported_value_is_skipped(generator, tmp_path, caplog, value):
    rules = _generate(generator, tmp_path, _contract([_latency(value=value)]))

    assert not rules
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

    rules = _generate(
        generator,
        tmp_path,
        _contract([_latency(element="tab1.audit.loaded_at")], [{"name": "tab1", "properties": [audit]}]),
    )

    assert rules[0]["check"]["arguments"]["column"] == "audit.loaded_at"
    assert rules[0]["user_metadata"]["field"] == "audit.loaded_at"
    assert rules[0]["name"] == "audit.loaded_at_latency"


def test_element_name_is_quoted_like_other_generated_rules(generator, tmp_path):
    prop = {"name": "load date", "logicalType": "date", "physicalType": "DATE"}

    rules = _generate(
        generator, tmp_path, _contract([_latency(element="tab1.load date")], [{"name": "tab1", "properties": [prop]}])
    )

    assert rules[0]["check"]["arguments"]["column"] == "`load date`"


def test_missing_element_falls_back_to_sla_default_element(generator, tmp_path):
    sla = _latency()
    sla.pop("element")

    rules = _generate(generator, tmp_path, _contract([sla], slaDefaultElement="tab1.txn_ref_dt"))

    assert rules[0]["check"]["arguments"]["column"] == "txn_ref_dt"


def test_missing_element_without_default_is_skipped(generator, tmp_path, caplog):
    sla = _latency()
    sla.pop("element")

    assert not _generate(generator, tmp_path, _contract([sla]))
    assert _warnings(caplog) == [
        "Skipping SLA property 'latency': it has no element, and the contract has no slaDefaultElement."
    ]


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
        ("tab1.missing", [{"name": "tab1", "properties": [_TXN]}], "it is not a property of schema 'tab1'"),
        ("tab9.txn_ref_dt", [{"name": "tab1", "properties": [_TXN]}], "it is not a property of schema 'tab1'"),
        (
            "tab1.code",
            [{"name": "tab1", "properties": [{"name": "code", "logicalType": "string", "physicalType": "STRING"}]}],
            "it must be a date or timestamp property",
        ),
        (
            "tab1.code",
            [{"name": "tab1", "properties": [{"name": "code", "logicalType": "date", "physicalType": "STRING"}]}],
            "it must be a date or timestamp property",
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
        {"name": "txn_ref_dt", "logicalType": "date"},
    ],
)
def test_date_element_compares_with_the_current_date(generator, tmp_path, prop):
    rules = _generate(generator, tmp_path, _contract([_latency()], [{"name": "tab1", "properties": [prop]}]))

    assert rules[0]["check"]["arguments"]["limit"] == "current_date() - INTERVAL 4 DAYS"


@pytest.mark.parametrize("physical_type", ["TIMESTAMP", "timestamp_ntz", "TIMESTAMP_LTZ"])
def test_timestamp_physical_types(generator, tmp_path, physical_type):
    prop = {"name": "txn_ref_dt", "logicalType": "timestamp", "physicalType": physical_type}

    rules = _generate(generator, tmp_path, _contract([_latency()], [{"name": "tab1", "properties": [prop]}]))

    assert rules[0]["check"]["arguments"]["limit"] == "current_timestamp() - INTERVAL 4 DAYS"


def test_date_element_with_a_sub_day_unit_is_skipped(generator, tmp_path, caplog):
    prop = {"name": "txn_ref_dt", "logicalType": "date", "physicalType": "DATE"}

    assert not _generate(generator, tmp_path, _contract([_latency(unit="h")], [{"name": "tab1", "properties": [prop]}]))
    assert _warnings(caplog) == [
        "Skipping SLA property 'latency' on element 'tab1.txn_ref_dt': a date element needs a unit in days or years."
    ]


def test_other_sla_properties_are_skipped_and_logged(generator, tmp_path, caplog):
    sla_properties = [
        {"property": "generalAvailability", "value": "2022-05-12T09:30:10-08:00"},
        {"property": "endOfSupport", "value": "2032-05-12T09:30:10-08:00"},
        {"property": "el", "value": "2042-05-12T09:30:10-08:00"},
        {"property": "availability", "value": 99.9, "unit": "%"},
        {"id": "retention", "property": "retention", "value": 3, "unit": "y", "element": "tab1.txn_ref_dt"},
        {"property": "frequency", "value": 1, "valueExt": 1, "unit": "d", "element": "tab1.txn_ref_dt"},
        {"property": "timeOfAvailability", "value": "09:00-08:00", "element": "tab1.txn_ref_dt"},
    ]

    with caplog.at_level(logging.INFO):
        rules = _generate(generator, tmp_path, _contract(sla_properties))

    assert not rules
    assert _warnings(caplog) == [
        "Skipping SLA property 'retention' (id 'retention'): only latency is supported.",
        "Skipping SLA property 'frequency': only latency is supported.",
        "Skipping SLA property 'timeOfAvailability': only latency is supported.",
    ]
    assert (
        "SLA properties availability, el, endOfSupport, generalAvailability are not about the data's values, "
        "so no checks are generated for them." in [rec.message for rec in caplog.records]
    )


def test_process_sla_rules_false_skips_sla_properties(generator, tmp_path, caplog):
    assert not _generate(
        generator, tmp_path, _contract([_latency(), {"property": "retention", "value": 3}]), process_sla_rules=False
    )
    assert not _warnings(caplog)


def test_contract_without_sla_properties_gives_no_sla_rules(generator, tmp_path):
    contract = _contract([])
    contract.pop("slaProperties")

    assert not _generate(generator, tmp_path, contract)


def test_sla_rule_gets_the_contract_owner(generator, tmp_path):
    contract = _contract([_latency()], team=[{"username": "data-owner@example.com", "role": "owner"}])

    rules = _generate(generator, tmp_path, contract)

    assert rules[0]["owner"] == "data-owner@example.com"
