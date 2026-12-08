"""ODCS *slaProperties* mapped onto DQX rules.

ODCS (v3.1+) lists SLA properties by name, case-insensitive with short synonyms, and its approved RFC 0025 defines
latency as "the elapsed time between the generation of a data element and the point at which it becomes available for
consumption". DQX maps only *latency*, in one of two modes:

- *incremental*: a row-level *is_data_fresh* check that each value of the SLA *element* is no older than the SLA, for
  data checked as it arrives.
- *full_table*: a dataset-level *is_aggr_not_less_than* check that the newest value of the element is no older than
  the SLA, for a whole table.

Every other property is skipped and logged.
"""

import logging
import re
from collections.abc import Callable
from typing import NamedTuple

from open_data_contract_standard.model import (
    OpenDataContractStandard,
    SchemaObject,
    SchemaProperty,
    ServiceLevelAgreementProperty,
)

from databricks.labs.dqx.utils import escape_sql_string_literal, sanitize_for_logging

logger = logging.getLogger(__name__)

SLA_CHECK_MODES = ("incremental", "full_table")

_LATENCY_PROPERTIES = frozenset({"latency", "ly"})
# ODCS properties about the product's lifecycle or service rather than the data's values, so there is nothing a data
# check could measure. They are reported in one info line rather than a warning each.
_NOT_DATA_PROPERTIES = frozenset(
    {
        "availability",
        "av",
        "throughput",
        "th",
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
_MINUTES_PER_DAY = 24 * 60
# Minutes per unit. ODCS lists "d, day, days for days; y, yr, years for years, etc. Units use the ISO standard"; the
# others are UCUM time codes, as proposed for ODCS units in RFC-0069 (bitol-io/tsc#151), with UCUM's mean month and
# year. Units under a minute aren't supported, as is_data_fresh takes whole minutes.
_MINUTES_PER_UNIT = {
    "min": 1,
    "h": 60,
    "d": _MINUTES_PER_DAY,
    "day": _MINUTES_PER_DAY,
    "days": _MINUTES_PER_DAY,
    "wk": 7 * _MINUTES_PER_DAY,
    "mo": 43_830,  # 30.4375 days
    "a": 525_960,  # 365.25 days
    "y": 525_960,
    "yr": 525_960,
    "years": 525_960,
}
_DATE_PHYSICAL_TYPE = re.compile(r"^\s*DATE\s*$", re.IGNORECASE)
_TIMESTAMP_PHYSICAL_TYPE = re.compile(r"^\s*TIMESTAMP(_NTZ|_LTZ)?\s*$", re.IGNORECASE)
_WHOLE_NUMBER = re.compile(r"^\s*[0-9]+\s*$")

# Builds the final rule dict from the check, rule name, schema name, field path, SLA metadata and message expression.
SlaRuleFactory = Callable[[dict, str, str, str, dict[str, str], str | None], dict]


class _Element(NamedTuple):
    """An SLA element resolved to a property of a schema object."""

    schema_name: str
    path: tuple[str, ...]
    temporal_kind: str  # "date" or "timestamp"


class _Latency(NamedTuple):
    """A latency SLA's value and unit, as written in the contract, and its length in minutes."""

    value: int
    unit: str
    minutes: int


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

    def build(self, odcs: OpenDataContractStandard, mode: str) -> list[dict]:
        """Build one rule per resolvable *latency* element, logging every SLA entry that doesn't become a rule.

        Args:
            odcs: The parsed contract.
            mode: One of *SLA_CHECK_MODES*.

        Returns:
            The generated rules; names may repeat and are made unique by the caller.
        """
        rules: list[dict] = []
        not_data: list[str] = []
        for sla in odcs.slaProperties or []:
            name = (sla.property or "").strip()
            key = name.lower()
            if key in _LATENCY_PROPERTIES:
                rules.extend(self._latency_rules(sla, odcs, mode))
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

    def _latency_rules(
        self, sla: ServiceLevelAgreementProperty, odcs: OpenDataContractStandard, mode: str
    ) -> list[dict]:
        value = _positive_whole_number(sla.value)
        if value is None:
            _warn_skip(sla, "the value must be a positive whole number")
            return []
        unit = (sla.unit or "").strip()
        minutes_per_unit = _MINUTES_PER_UNIT.get(unit.lower())
        if minutes_per_unit is None:
            _warn_skip(sla, f"the unit must be one of {', '.join(_MINUTES_PER_UNIT)}")
            return []
        elements = [e.strip() for e in (sla.element or "").split(",") if e.strip()]
        if not elements:
            _warn_skip(sla, "it has no element")
            return []

        latency = _Latency(value, unit, value * minutes_per_unit)
        rules = []
        for element in elements:
            resolved = _resolve_element(element, odcs.schema_ or [])
            if isinstance(resolved, str):
                _warn_skip(sla, resolved, element)
                continue
            rules.append(self._latency_rule(sla, resolved, latency, mode))
        return rules

    def _latency_rule(
        self, sla: ServiceLevelAgreementProperty, element: _Element, latency: _Latency, mode: str
    ) -> dict:
        column = self._column_for(element.path)
        # A date is measured from today's midnight, so a date exactly N days old meets an N-day SLA.
        now = "current_date()" if element.temporal_kind == "date" else "current_timestamp()"
        field = ".".join(element.path)
        message_expr = None
        if mode == "full_table":
            check = {
                "function": "is_aggr_not_less_than",
                "arguments": {
                    "column": column,
                    "aggr_type": "max",
                    "limit": f"{now} - INTERVAL {latency.minutes} MINUTES",
                },
            }
            # The default message names the newest value and the limit; this one says which SLA failed. A static
            # literal, as an expression such as max(...) over () would move every row into one partition.
            message = f"No data in {field} within the last {latency.value} {latency.unit} (ODCS latency SLA)"
            message_expr = f"'{escape_sql_string_literal(message)}'"
        else:
            arguments: dict[str, object] = {"column": column, "max_age_minutes": latency.minutes}
            if element.temporal_kind == "date":
                arguments["base_timestamp"] = now
            check = {"function": "is_data_fresh", "arguments": arguments}

        metadata = {
            "rule_type": "sla",
            # A DQX default: ODCS SLA properties have no dimension.
            "dimension": "timeliness",
            "sla_property": "latency",
            "sla_value": str(latency.value),
            "sla_unit": latency.unit,
            "sla_checks_mode": mode,
        }
        for key, value in (("sla_id", sla.id), ("driver", sla.driver), ("description", sla.description)):
            if isinstance(value, str) and value.strip():
                metadata[key] = value.strip()
        return self._rule_factory(check, f"{field}_latency", element.schema_name, field, metadata, message_expr)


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

    ODCS: "If there is only one object in the contract, the object name is not required." A property name may itself
    contain dots, so the name is tried whole before it is read as a nested path. The first match with a date or
    timestamp physicalType is used; a match of another type doesn't stop the search, so e.g. a STRING property
    named *audit.loaded_at* doesn't hide the TIMESTAMP *loaded_at* in the *audit* struct.

    Returns:
        The resolved element, or the reason it can't be used.
    """
    head, _, rest = element.partition(".")
    by_name = {schema.name: schema for schema in schemas if schema.name}
    candidates = []
    if rest and head in by_name:
        candidates.append((by_name[head], rest))
    if len(schemas) == 1:
        candidates.append((schemas[0], element))
    if not candidates:
        return "it must start with the name of a schema object in the contract"

    found_non_temporal = False
    for schema, name in candidates:
        for path in dict.fromkeys([(name,), tuple(name.split("."))]):
            prop = _find_property(schema.properties, path)
            if prop is None:
                continue
            kind = _temporal_kind(prop)
            if kind is None:
                found_non_temporal = True
                continue
            return _Element(schema.name or "unknown_schema", path, kind)
    if found_non_temporal:
        return "it must have a DATE or TIMESTAMP physicalType"
    schema_name = candidates[0][0].name or "unknown_schema"
    return f"it is not a property of schema '{sanitize_for_logging(schema_name)}'"


def _find_property(properties: list[SchemaProperty] | None, path: tuple[str, ...]) -> SchemaProperty | None:
    prop = None
    for segment in path:
        prop = next((p for p in properties or [] if p.name == segment), None)
        if prop is None:
            return None
        properties = prop.properties
    return prop


def _temporal_kind(prop: SchemaProperty) -> str | None:
    """Whether a property holds dates or timestamps, from its physicalType.

    The logicalType can't tell: ODCS v3.0 has no timestamp logical type, so its *date* covers timestamps too.
    """
    physical_type = prop.physicalType or ""
    if _DATE_PHYSICAL_TYPE.match(physical_type):
        return "date"
    if _TIMESTAMP_PHYSICAL_TYPE.match(physical_type):
        return "timestamp"
    return None


def _warn_skip(sla: ServiceLevelAgreementProperty, reason: str, element: str | None = None) -> None:
    where = f" on element '{sanitize_for_logging(element)}'" if element else ""
    label = sanitize_for_logging(sla.property or "(none)")
    sla_id = f" (id '{sanitize_for_logging(sla.id)}')" if sla.id else ""
    logger.warning(f"Skipping SLA property '{label}'{sla_id}{where}: {reason}.")
