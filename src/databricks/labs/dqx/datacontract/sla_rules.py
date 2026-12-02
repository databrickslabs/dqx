"""ODCS *slaProperties* mapped onto DQX rules.

ODCS lists SLA properties by name (case-insensitive, with short synonyms) but doesn't define how each one is
measured. DQX maps only *latency*: a dataset-level check that the newest value of the SLA *element* is no older
than *value* *unit*. Every other property is skipped and logged.
"""

import logging
import re
from collections.abc import Callable
from typing import NamedTuple

from open_data_contract_standard.model import (  # type: ignore
    OpenDataContractStandard,
    SchemaObject,
    SchemaProperty,
    ServiceLevelAgreementProperty,
)

from databricks.labs.dqx.utils import sanitize_for_logging

logger = logging.getLogger(__name__)

_LATENCY_PROPERTIES = frozenset({"latency", "ly"})
# ODCS properties about the product's lifecycle or service rather than the data's values, so there is nothing a data
# check could measure. They are reported in one info line rather than a warning each.
_NOT_DATA_PROPERTIES = frozenset(
    {
        "availability",
        "av",
        "throughput",
        "th",
        "errorrate",
        "er",
        "generalavailability",
        "ga",
        "endofsupport",
        "es",
        "endoflife",
        "el",
        "timetodetect",
        "td",
        "timetonotify",
        "tn",
        "timetorepair",
        "tr",
    }
)
# Units ODCS lists ("d, day, days for days; y, yr, years for years, etc.") plus hours and minutes, as Spark interval
# units. 'm' is left out because it could be minutes or months; units under a minute describe a service latency.
_INTERVAL_UNITS = {
    "min": "MINUTES",
    "minute": "MINUTES",
    "minutes": "MINUTES",
    "h": "HOURS",
    "hr": "HOURS",
    "hour": "HOURS",
    "hours": "HOURS",
    "d": "DAYS",
    "day": "DAYS",
    "days": "DAYS",
    "y": "YEARS",
    "yr": "YEARS",
    "year": "YEARS",
    "years": "YEARS",
}
_DATE_INTERVAL_UNITS = frozenset({"DAYS", "YEARS"})
_DATE_PHYSICAL_TYPE = re.compile(r"^\s*DATE\s*$", re.IGNORECASE)
_TIMESTAMP_PHYSICAL_TYPE = re.compile(r"^\s*TIMESTAMP(_NTZ|_LTZ)?\s*$", re.IGNORECASE)
_WHOLE_NUMBER = re.compile(r"^\s*[0-9]+\s*$")

# Builds the final rule dict from the check, rule name, schema name, field path and SLA metadata.
SlaRuleFactory = Callable[[dict, str, str, str, dict[str, str]], dict]


class _Element(NamedTuple):
    """An SLA element resolved to a property of a schema object."""

    schema_name: str
    path: tuple[str, ...]
    temporal_kind: str  # "date" or "timestamp"


class SlaRulesBuilder:
    """Builds DQX rules from a contract's *slaProperties*.

    Args:
        rule_factory: Assembles a rule dict, so SLA rules get the same provenance and owner handling as other
            contract rules.
        column_for: Renders a property path as a column expression, quoted the way the generator quotes columns.
    """

    def __init__(self, rule_factory: SlaRuleFactory, column_for: Callable[[tuple[str, ...]], str]):
        self._rule_factory = rule_factory
        self._column_for = column_for

    def build(self, odcs: OpenDataContractStandard) -> list[dict]:
        """Build one rule per resolvable *latency* element, logging every SLA entry that doesn't become a rule.

        Args:
            odcs: The parsed contract.

        Returns:
            The generated rules; names may repeat and are made unique by the caller.
        """
        rules: list[dict] = []
        not_data: list[str] = []
        for sla in odcs.slaProperties or []:
            name = (sla.property or "").strip()
            key = name.lower()
            if key in _LATENCY_PROPERTIES:
                rules.extend(self._latency_rules(sla, odcs))
            elif key in _NOT_DATA_PROPERTIES:
                not_data.append(name)
            else:
                _warn_skip(sla, "only latency is supported")
        if not_data:
            logger.info(
                f"SLA properties {', '.join(sorted({sanitize_for_logging(p) for p in not_data}))} are not about the "
                f"data's values, so no checks are generated for them."
            )
        return rules

    def _latency_rules(self, sla: ServiceLevelAgreementProperty, odcs: OpenDataContractStandard) -> list[dict]:
        amount = _positive_whole_number(sla.value)
        if amount is None:
            _warn_skip(sla, "the value must be a positive whole number")
            return []
        interval_unit = _INTERVAL_UNITS.get((sla.unit or "").strip().lower())
        if interval_unit is None:
            _warn_skip(sla, f"the unit must be one of {', '.join(_INTERVAL_UNITS)}")
            return []
        elements = sla.element or odcs.slaDefaultElement
        if not elements or not elements.strip():
            _warn_skip(sla, "it has no element, and the contract has no slaDefaultElement")
            return []

        rules = []
        for element in (e.strip() for e in elements.split(",")):
            resolved = _resolve_element(element, odcs.schema_ or [])
            if isinstance(resolved, str):
                _warn_skip(sla, resolved, element)
                continue
            if resolved.temporal_kind == "date" and interval_unit not in _DATE_INTERVAL_UNITS:
                _warn_skip(sla, "a date element needs a unit in days or years", element)
                continue
            rules.append(self._latency_rule(sla, resolved, amount, interval_unit))
        return rules

    def _latency_rule(
        self, sla: ServiceLevelAgreementProperty, element: _Element, amount: int, interval_unit: str
    ) -> dict:
        now = "current_date()" if element.temporal_kind == "date" else "current_timestamp()"
        check = {
            "function": "is_aggr_not_less_than",
            "arguments": {
                "column": self._column_for(element.path),
                "aggr_type": "max",
                "limit": f"{now} - INTERVAL {amount} {interval_unit}",
            },
        }
        field = ".".join(element.path)
        metadata = {
            "rule_type": "sla",
            # A DQX default: ODCS SLA properties have no dimension.
            "dimension": "timeliness",
            "sla_property": "latency",
            "sla_value": str(amount),
            "sla_unit": (sla.unit or "").strip(),
        }
        for key, value in (("sla_id", sla.id), ("driver", sla.driver), ("description", sla.description)):
            if isinstance(value, str) and value.strip():
                metadata[key] = value.strip()
        return self._rule_factory(check, f"{field}_latency", element.schema_name, field, metadata)


def _positive_whole_number(value: object) -> int | None:
    """Read an SLA value as a positive whole number; ODCS allows a string, number or boolean."""
    if isinstance(value, bool):  # checked first: bool is a subclass of int
        return None
    if isinstance(value, float) and value.is_integer():
        value = int(value)
    if isinstance(value, str) and _WHOLE_NUMBER.match(value):
        value = int(value)
    return value if isinstance(value, int) and value > 0 else None


def _resolve_element(element: str, schemas: list[SchemaObject]) -> _Element | str:
    """Resolve an ODCS *object.element* reference to a date or timestamp property.

    ODCS: "If there is only one object in the contract, the object name is not required."

    Returns:
        The resolved element, or the reason it can't be used.
    """
    head, _, rest = element.partition(".")
    by_name = {schema.name: schema for schema in schemas if schema.name}
    if rest and head in by_name:
        schema, path = by_name[head], tuple(rest.split("."))
    elif len(schemas) == 1:
        schema, path = schemas[0], tuple(element.split("."))
    else:
        return "it must start with the name of a schema object in the contract"

    schema_name = schema.name or "unknown_schema"
    prop = _find_property(schema.properties, path)
    if prop is None:
        return f"it is not a property of schema '{sanitize_for_logging(schema_name)}'"
    kind = _temporal_kind(prop)
    if kind is None:
        return "it must be a date or timestamp property"
    return _Element(schema_name, path, kind)


def _find_property(properties: list[SchemaProperty] | None, path: tuple[str, ...]) -> SchemaProperty | None:
    prop = None
    for segment in path:
        prop = next((p for p in properties or [] if p.name == segment), None)
        if prop is None:
            return None
        properties = prop.properties
    return prop


def _temporal_kind(prop: SchemaProperty) -> str | None:
    """Whether a property holds dates or timestamps: from its physicalType, else its logicalType."""
    physical_type = prop.physicalType or ""
    if _DATE_PHYSICAL_TYPE.match(physical_type):
        return "date"
    if _TIMESTAMP_PHYSICAL_TYPE.match(physical_type):
        return "timestamp"
    if not physical_type.strip() and prop.logicalType in {"date", "timestamp"}:
        return prop.logicalType
    return None


def _warn_skip(sla: ServiceLevelAgreementProperty, reason: str, element: str | None = None) -> None:
    where = f" on element '{sanitize_for_logging(element)}'" if element else ""
    label = sanitize_for_logging(str(sla.property))
    sla_id = f" (id '{sanitize_for_logging(sla.id)}')" if sla.id else ""
    logger.warning(f"Skipping SLA property '{label}'{sla_id}{where}: {reason}.")
