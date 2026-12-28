"""Data Contract to DQX Rules Generator.

Generates DQX quality rules from ODCS (Open Data Contract Standard) v3.x contracts.

For schema validation we require every property to have physicalType set to a Unity Catalog
data type (e.g. STRING, INT, ARRAY<STRING>, DECIMAL(10,2)). No ODCS→Unity mapping is performed.
See: https://learn.microsoft.com/en-gb/azure/databricks/sql/language-manual/sql-ref-datatypes
"""

import datetime
import decimal
import functools
import json
import logging
import math
import re
import zoneinfo
from collections import Counter
from collections.abc import Callable, Iterator, Mapping
from enum import Enum
from importlib.metadata import version as package_version
from pathlib import Path
from typing import TYPE_CHECKING, Any, NamedTuple, cast

import yaml

# Import datacontract dependencies (validated in __init__.py)
from datacontract.data_contract import DataContract  # type: ignore
from datacontract.model.exceptions import DataContractException  # type: ignore
from open_data_contract_standard.model import (
    DataQuality,
    OpenDataContractStandard,
    SchemaObject,
    SchemaProperty,
)
from pydantic import ValidationError  # type: ignore

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import NotFound
from databricks.labs.dqx.base import DQEngineBase
from databricks.labs.dqx.datacontract.library_metrics import (
    LibraryMetricRulesBuilder,
    is_library_entry,
    sql_literal,
    with_unique_names,
)
from databricks.labs.dqx.datacontract.sla_rules import SLA_CHECK_MODES, SlaRulesBuilder
from databricks.labs.dqx.datacontract.severity import SeverityCriticalityResolver
from databricks.labs.dqx.datacontract.skip_reason import SkipReason
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.errors import InvalidPhysicalTypeError, ODCSContractError, ParameterError
from databricks.labs.dqx.telemetry import telemetry_logger
from databricks.labs.dqx.package_utils import missing_required_packages
from databricks.labs.dqx.utils import (
    ANSI_RESERVED_KEYWORDS,
    VALID_UNQUOTED_IDENTIFIER_PATTERN,
    quote_column_name,
    sanitize_for_logging,
)

# DQLLMEngine is referenced only as a type annotation. Eagerly importing it
# requires installation of [llm] extras which may not be installed or wanted
# by the user. If llm_engine is specified and [llm] extras are not installed,
# an error is raised when instantiating the DataContractRulesGenerator.
if TYPE_CHECKING:  # pragma: no cover
    from databricks.labs.dqx.llm.llm_engine import DQLLMEngine

logger = logging.getLogger(__name__)


class _InvalidTimestampError(ValueError):
    """An unquoted YAML timestamp scalar that is not a real date, carrying the offending value."""

    def __init__(self, value: str) -> None:
        super().__init__(value)
        self.value = value


def _construct_contract_timestamp(loader: yaml.SafeLoader, node: yaml.ScalarNode) -> datetime.date | datetime.datetime:
    try:
        return yaml.SafeLoader.construct_yaml_timestamp(loader, node)
    except ValueError as e:
        raise _InvalidTimestampError(str(node.value)) from e


_TEXT_PHYSICAL_TYPE = re.compile(r"^\s*(STRING|VARCHAR|CHAR)\b", re.IGNORECASE)
# Numeric types, with their Databricks aliases (LONG, INTEGER, SHORT, BYTE, REAL, DEC, NUMERIC), and DECFLOAT.
_NUMERIC_PHYSICAL_TYPE = re.compile(
    r"^\s*(TINYINT|BYTE|SMALLINT|SHORT|INT|INTEGER|BIGINT|LONG|FLOAT|REAL|DOUBLE|DECIMAL|DEC|NUMERIC|DECFLOAT)\b",
    re.IGNORECASE,
)
# Base-10 types, which Spark compares with a float limit as doubles: DECIMAL and DECFLOAT (Beta, DBR 19+).
_DECIMAL_PHYSICAL_TYPE = re.compile(r"^\s*(DECIMAL|DEC|NUMERIC|DECFLOAT)\b", re.IGNORECASE)
_DECFLOAT_PHYSICAL_TYPE = re.compile(r"^\s*DECFLOAT\b", re.IGNORECASE)
_TEMPORAL_PHYSICAL_TYPE = re.compile(r"^\s*(DATE|TIMESTAMP|TIMESTAMP_NTZ|TIMESTAMP_LTZ)\b", re.IGNORECASE)
_TIMESTAMP_PHYSICAL_TYPE = re.compile(r"^\s*(TIMESTAMP|TIMESTAMP_NTZ|TIMESTAMP_LTZ)\b", re.IGNORECASE)
# A text timestamp ending in an offset or zone after its time, as TIMESTAMP_LTZ reads them: 'Z', '+05:30', '+0530',
# ' UTC', ' GMT+05:00', ' Europe/Paris' or ' Etc/GMT+5', with surrounding spaces (not a date like '2024-01-05', whose '-05' isn't
# an offset). Character classes rather than backslashes, as it goes into SQL text.
_TEXT_TIMESTAMP_WITH_OFFSET = "[0-9]{2}:[0-9]{2}(:[0-9]{2}([.][0-9]+)?)?[ ]*(Z|z|[+-][0-9]{2}(:?[0-9]{2})?|[A-Za-z]+(/[A-Za-z0-9_+-]+)*([+-][0-9]{1,2}(:?[0-9]{2})?)?)[ ]*$"
# Datetime pattern letters for an offset or zone, and quoted literal text, which can hold any letter.
_OFFSET_PATTERN_LETTER = re.compile(r"[XxZOVz]")
_QUOTED_PATTERN_TEXT = re.compile(r"'[^']*'")
# Decimal literals Spark takes: up to 38 digits.
_MAX_DECIMAL_DIGITS = 38
_TIME_PHYSICAL_TYPE = re.compile(r"^\s*TIME\b", re.IGNORECASE)  # time of day; not TIMESTAMP
_NTZ_PHYSICAL_TYPE = re.compile(r"^\s*TIMESTAMP_NTZ\b", re.IGNORECASE)
_INTEGER_PHYSICAL_TYPE = re.compile(r"^\s*(TINYINT|BYTE|SMALLINT|SHORT|INT|INTEGER|BIGINT|LONG)\b", re.IGNORECASE)
_DATE_PHYSICAL_TYPE = re.compile(r"^\s*DATE\b", re.IGNORECASE)
# Physical types Spark can't compare with a number, date or timestamp. Only these are skipped: physicalType can name
# another platform's type (e.g. INTEGER or NUMBER(10,2)) when schema validation is off, and its bounds still work.
_NON_ORDERABLE_PHYSICAL_TYPE = re.compile(
    r"^\s*(BOOLEAN|BINARY|VARIANT|OBJECT|ARRAY|MAP|STRUCT|FILE|GEOMETRY|GEOGRAPHY|INTERVAL|VOID)\b", re.IGNORECASE
)
# A date or timestamp string a range check reads as one on every supported Python version. get_limit_expr reads a
# string without ':' as a date and a digit-only string as SQL, so a timestamp needs hours and minutes.
_ISO_DATE_OR_TIMESTAMP = re.compile(
    r"\d{4}-\d{2}-\d{2}(?:[T ]\d{2}:\d{2}(?::\d{2}(?:\.\d{1,6})?)?(?:Z|[+-]\d{2}:\d{2})?)?"
)
_FRACTIONAL_SECONDS = re.compile(r"\.\d{1,6}")
# Range checks pass integer bounds to Spark as 64-bit literals.
_INT64_MIN = -(2**63)
_INT64_MAX = 2**63 - 1
# Time zone database names Spark's time zone ids don't include.
_NON_SPARK_ZONE_NAMES = frozenset({"Factory", "localtime"})  # zoneinfo already leaves out posix/ and right/
_NUMBER_BOUND = "number"
_TEMPORAL_BOUND = "date or timestamp"
# Kind of range bound DQX takes, by logical type (datetime is accepted as timestamp, as for format). A field without
# a logical type takes the kind its physical type implies, or either kind. ODCS gives string, boolean, object and
# array no range; time bounds are allowed from ODCS v3.1.0 but not supported yet.
_BOUND_KIND_BY_LOGICAL_TYPE = {
    "integer": _NUMBER_BOUND,
    "number": _NUMBER_BOUND,
    "date": _TEMPORAL_BOUND,
    "timestamp": _TEMPORAL_BOUND,
    "datetime": _TEMPORAL_BOUND,
}
# Type a range check casts a column stored as text to, by ODCS logical type. TIMESTAMP_LTZ rather than TIMESTAMP,
# which spark.sql.timestampType can turn into TIMESTAMP_NTZ, and that drops the offsets. Text whose timestamps have no
# time zone (logicalTypeOptions.timezone: false) is cast to TIMESTAMP_NTZ instead, see _text_cast_type.
_TEXT_CAST_TYPE_BY_LOGICAL_TYPE = {
    "date": "DATE",
    "timestamp": "TIMESTAMP_LTZ",
    "datetime": "TIMESTAMP_LTZ",
    # Exact for integers of up to 32 digits (bounds have at most 19), unlike DOUBLE beyond 2^53, and keeps a fraction,
    # so '12.4' is above a maximum of 12 rather than rounded to it.
    "integer": "DECIMAL(38, 6)",
    "number": "DOUBLE",
}

_BoundValue = int | float | datetime.date | str


class _RangeBound(NamedTuple):
    """A validated range bound from logicalTypeOptions."""

    value: _BoundValue  # value passed to the range check
    kind: str  # _NUMBER_BOUND or _TEMPORAL_BOUND
    lower: bool  # a lower bound rather than an upper one
    strict: bool = False  # an exclusive bound


def _parse_range_bound(value: object) -> tuple[str, _BoundValue] | None:
    """Return the kind of a range bound and the value to pass to the check, or None when it can't be a bound.

    A range check reads any string limit other than an ISO date or timestamp as a column name or SQL expression,
    which a contract value must not become. So a bound is a finite number (a 64-bit one if an integer), a date YAML
    loaded from an unquoted value (passed as ISO text, so the checks stay plain JSON), or an ISO date or timestamp
    string with at most 6 fractional second digits. A 'Z'
    offset is passed as '+00:00' and fractional seconds are padded to 6 digits, which every supported Python version
    parses.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, int):  # checked before math.isfinite, which can't convert a very large int to a float
        return (_NUMBER_BOUND, value) if _INT64_MIN <= value <= _INT64_MAX else None
    if isinstance(value, float):
        return (_NUMBER_BOUND, value) if math.isfinite(value) else None
    if isinstance(value, datetime.date):  # also covers datetime.datetime
        return _TEMPORAL_BOUND, value.isoformat()
    if not isinstance(value, str) or not _ISO_DATE_OR_TIMESTAMP.fullmatch(value):
        return None
    text = f"{value[:-1]}+00:00" if value.endswith("Z") else value
    text = _FRACTIONAL_SECONDS.sub(lambda fraction: fraction.group().ljust(7, "0"), text)
    try:
        datetime.datetime.fromisoformat(text)  # rejects impossible dates such as 2024-02-30
    except ValueError:
        return None
    return _TEMPORAL_BOUND, text


def _skip_range(column_path: str, reason: str) -> None:
    """Log that a field's range bounds are skipped, and why."""
    logger.warning(f"Skipping range bounds on '{sanitize_for_logging(column_path)}': {sanitize_for_logging(reason)}.")


def _shortened(text: str, limit: int = 60) -> str:
    """Return *text*, cut to *limit* characters for a warning."""
    return text if len(text) <= limit else f"{text[: limit - 3]}..."


def _range_bound(
    column_path: str, option: str, value: object, expected_kind: str | None, *, lower: bool, strict: bool = False
) -> _RangeBound | None:
    """Return the validated bound, or None (with a warning when it is not of the kind the field takes)."""
    if value is None:
        return None
    parsed = _parse_range_bound(value)
    if parsed is not None and expected_kind in (None, parsed[0]):
        kind, check_value = parsed
        return _RangeBound(check_value, kind, lower, strict)
    shown = str(value)
    if isinstance(value, int) and not isinstance(value, bool) and parsed is None:
        shown = shown if len(shown) <= 24 else f"{shown[:20]}... ({len(shown)} digits)"
        reason = "is outside the 64-bit integer range"
    else:
        reason = f"is not a {expected_kind or 'number, date or timestamp'}"
        shown = _shortened(shown)
    logger.warning(
        f"Skipping {option} on '{sanitize_for_logging(column_path)}': '{sanitize_for_logging(shown)}' {reason}."
    )
    return None


def _physical_bound_kind(physical_type: str | None) -> str | None:
    """Return the kind of bound a physical type holds, or None if it doesn't say (text, or another platform's type)."""
    if physical_type and _NUMERIC_PHYSICAL_TYPE.match(physical_type):
        return _NUMBER_BOUND
    if physical_type and _TEMPORAL_PHYSICAL_TYPE.match(physical_type):
        return _TEMPORAL_BOUND
    return None


def _side_bounds(
    column_path: str,
    inclusive_option: str,
    exclusive_option: str,
    opts: dict,
    expected_kind: str | None,
    *,
    lower: bool,
) -> list[_RangeBound]:
    """Return the validated bounds on one side of the range: minimum/exclusiveMinimum or maximum/exclusiveMaximum.

    ODCS v3.0.x makes the exclusive option a flag that turns the inclusive bound exclusive; from v3.1.0 it is a
    bound of its own. The form is taken from the value's type, not from apiVersion, because contracts often keep
    an older one.
    """
    inclusive = _range_bound(column_path, inclusive_option, opts.get(inclusive_option), expected_kind, lower=lower)
    exclusive = opts.get(exclusive_option)
    if exclusive is None:
        return [inclusive] if inclusive is not None else []
    if not isinstance(exclusive, bool):  # checked first: bool is a subclass of int
        strict = _range_bound(column_path, exclusive_option, exclusive, expected_kind, lower=lower, strict=True)
        return [bound for bound in (inclusive, strict) if bound is not None]
    if exclusive and opts.get(inclusive_option) is None:
        logger.warning(
            f"Skipping {exclusive_option} on '{sanitize_for_logging(column_path)}': it is true, but there is no "
            f"{inclusive_option} to make exclusive."
        )
    if inclusive is None:
        return []
    return [inclusive._replace(strict=exclusive)]


def _expected_bound_kind(logical_type: str | None, physical_type: str | None) -> str | None:
    """Return the kind of bound a field takes: by logical type, else by physical type, else None (either kind)."""
    if logical_type:
        return _BOUND_KIND_BY_LOGICAL_TYPE.get(logical_type)
    return _physical_bound_kind(physical_type)


def _has_time(value: _BoundValue) -> bool:
    """Return whether a date or timestamp bound has a time of day."""
    return isinstance(value, datetime.datetime) or (isinstance(value, str) and ":" in value)


def _as_datetime(value: _BoundValue) -> datetime.datetime:
    """Return a date or timestamp bound as a datetime, so two bounds can be ordered."""
    if isinstance(value, datetime.datetime):
        return value
    if isinstance(value, datetime.date):
        return datetime.datetime.combine(value, datetime.time.min)
    return datetime.datetime.fromisoformat(str(value))


def _with_offset(value: _BoundValue, zone: datetime.tzinfo) -> _BoundValue:
    """Return a timestamp bound with an explicit UTC offset, reading one without an offset in *zone*.

    A date becomes midnight in *zone*. The offset is the one *zone* has at that instant, so it follows daylight
    saving time.
    """
    timestamp = _as_datetime(value)
    if timestamp.tzinfo is not None:
        return value
    local = timestamp.replace(tzinfo=zone)
    with_offset = local.astimezone(datetime.timezone(local.utcoffset() or datetime.timedelta(0)))
    return with_offset.isoformat()


def _is_timestamp_field(logical_type: str | None, physical_type: str | None, bounds: list[_RangeBound]) -> bool:
    """Return whether a field's date or timestamp bounds compare as timestamps rather than dates."""
    if logical_type in {"timestamp", "datetime"}:
        return True
    if physical_type and _TIMESTAMP_PHYSICAL_TYPE.match(physical_type):  # e.g. a date field stored as a timestamp
        return True
    return any(_has_time(bound.value) for bound in bounds)


def _default_zone(column_path: str, opts: dict) -> datetime.tzinfo | None:
    """Return the time zone ODCS reads a field's timestamps without an offset in, or None (with a warning) if unknown.

    The default, UTC, needs no time zone database, which a host without tzdata lacks. Another zone must be an exact
    IANA name that Spark knows too: a file system that ignores case would otherwise accept 'utc', which Spark rejects.
    """
    if not opts.get("defaultTimezone"):
        return datetime.timezone.utc
    zone_name = str(opts["defaultTimezone"])
    if zone_name in _spark_zone_names():
        try:
            return zoneinfo.ZoneInfo(zone_name)
        except (zoneinfo.ZoneInfoNotFoundError, ValueError, OSError):
            pass
    _skip_range(column_path, f"unknown defaultTimezone '{_shortened(zone_name)}'")
    return None


@functools.cache
def _spark_zone_names() -> frozenset[str]:
    """Return the exact IANA zone names Spark accepts too, read once from the time zone database."""
    return frozenset(zoneinfo.available_timezones()) - _NON_SPARK_ZONE_NAMES


def _timestamp_bounds_with_offsets(
    column_path: str, logical_type: str | None, physical_type: str | None, bounds: list[_RangeBound], opts: dict
) -> list[_RangeBound] | None:
    """Return the bounds with explicit offsets when they are timestamps, or None (with a warning) for an unknown zone.

    ODCS reads a timestamp without an offset in the field's defaultTimezone, which defaults to UTC. Making the offset
    explicit compares every bound as the same instant whatever the Spark session or client time zone is, and lets a
    date and a timestamp bound be ordered. Bounds of a date field that are all dates stay dates.
    """
    if not any(bound.kind == _TEMPORAL_BOUND for bound in bounds):
        return bounds
    if not _is_timestamp_field(logical_type, physical_type, bounds):
        return bounds
    zone = _default_zone(column_path, opts)
    if zone is None:
        return None
    return [bound._replace(value=_with_offset(bound.value, zone)) for bound in bounds]


def _compares_wall_clock(
    logical_type: str | None, physical_type: str | None, cast_type: str | None, bounds: list[_RangeBound]
) -> bool:
    """Return whether a field's column holds wall-clock time: TIMESTAMP_NTZ, or text cast to it.

    Spark compares such a column with a timestamp limit after reading the column in the session time zone, which can
    differ from defaultTimezone, but compares it with a TIMESTAMP_NTZ limit as wall-clock time.
    """
    wall_clock_column = cast_type == "TIMESTAMP_NTZ" or bool(physical_type and _NTZ_PHYSICAL_TYPE.match(physical_type))
    return wall_clock_column and _is_timestamp_field(logical_type, physical_type, bounds)


def _as_wall_clock(value: _BoundValue, zone: datetime.tzinfo) -> datetime.datetime:
    """Return a timestamp bound as its wall-clock time in *zone*.

    A bound without an offset is already a wall-clock time in defaultTimezone, so it is kept as written, even one that
    falls in a daylight saving gap; a bound with an offset is the wall-clock time of that instant in *zone*.
    """
    timestamp = _as_datetime(value)
    if timestamp.tzinfo is None:
        return timestamp
    return timestamp.astimezone(zone).replace(tzinfo=None)


def _as_ntz_literal(wall_clock: datetime.datetime) -> str:
    """Return a wall-clock time as a TIMESTAMP_NTZ SQL literal.

    The literal is rendered from the parsed bound, never from contract text, so no contract value becomes SQL.
    """
    return f"TIMESTAMP_NTZ '{wall_clock.isoformat(sep=' ')}'"


def _comparable_bounds(
    column_path: str,
    logical_type: str | None,
    physical_type: str | None,
    bounds: list[_RangeBound],
    opts: dict,
    *,
    wall_clock: bool,
) -> list[_RangeBound] | None:
    """Return the bounds as the column compares them, or None (with a warning) when they can't be compared.

    A wall-clock column compares wall-clock times, which a daylight saving change can reorder, so its bounds are
    ordered as wall-clock times before they become TIMESTAMP_NTZ literals. Other timestamp bounds get explicit offsets.
    A bound whose UTC time falls outside the years 1 to 9999 that Python's datetime holds (such as 0001-01-01 in
    Asia/Tokyo, or 9999-12-31T23:00 in America/New_York) can't be converted, so the range is skipped.
    """
    try:
        if not wall_clock:
            return _timestamp_bounds_with_offsets(column_path, logical_type, physical_type, bounds, opts)
        zone = _default_zone(column_path, opts)
        if zone is None:
            return None
        return [bound._replace(value=_as_wall_clock(bound.value, zone)) for bound in bounds]
    except OverflowError:
        _skip_range(column_path, "a bound's UTC time is outside the years 1 to 9999")
        return None


def _unsupported_range_reason(
    logical_type: str | None, physical_type: str | None, expected_kind: str | None
) -> str | None:
    """Return why a field takes no range bounds, or None if it does."""
    if logical_type and expected_kind is None:
        if logical_type == "time":
            return "range bounds on time fields aren't supported yet"
        return f"ODCS defines no range bounds for logical type '{logical_type}'"
    if physical_type and _TIME_PHYSICAL_TYPE.match(physical_type):
        return "range bounds on time fields aren't supported yet"
    if physical_type and _NON_ORDERABLE_PHYSICAL_TYPE.match(physical_type):
        return f"physical type '{physical_type}' can't be compared with a range"
    physical_kind = _physical_bound_kind(physical_type)
    if expected_kind and physical_kind and physical_kind != expected_kind:
        held = "numbers" if physical_kind == _NUMBER_BOUND else "dates or timestamps"
        return (
            f"logical type '{logical_type}' takes {expected_kind} bounds, "
            f"but physical type '{physical_type}' holds {held}"
        )
    return None


def _incompatible_bounds_reason(
    logical_type: str | None, physical_type: str | None, cast_type: str | None, bounds: list[_RangeBound]
) -> str | None:
    """Return why a field's bounds can't be compared with each other or with the column, or None if they can."""
    if len({bound.kind for bound in bounds}) > 1:
        return "the bounds mix numbers with dates or timestamps"
    compares_dates = cast_type == "DATE" or bool(physical_type and _DATE_PHYSICAL_TYPE.match(physical_type))
    if compares_dates and _is_timestamp_field(logical_type, physical_type, bounds):
        # A timestamp field, or a bound with a time of day: Spark would compare the dates as midnight in the session
        # time zone, so the result would depend on it. This includes a date-only bound on a timestamp field, which
        # becomes a timestamp with an offset.
        return "the column holds dates, but the bounds compare as timestamps"
    return None


def _describe_bound(bound: _RangeBound) -> str:
    """Describe what a bound requires of a value, e.g. 'at least 0' or 'less than 100'."""
    if bound.lower:
        comparison = "greater than" if bound.strict else "at least"
    else:
        comparison = "less than" if bound.strict else "at most"
    return f"{comparison} {bound.value}"


def _whole_value_kind(logical_type: str | None, physical_type: str | None) -> str | None:
    """Return 'integer' or 'date' when a field holds only whole numbers or whole days, else None.

    By logical type, else by physical type: an integer type (or an alias such as LONG), a DECIMAL whose precision is
    written with scale 0 (DECIMAL(10) or DECIMAL(10,0)), or DATE. Integer text counts too, as the contract says it holds whole numbers.
    """
    if logical_type:
        return logical_type if logical_type in {"integer", "date"} else None
    if physical_type and _INTEGER_PHYSICAL_TYPE.match(physical_type):
        return "integer"
    if (
        physical_type
        and _DECIMAL_PHYSICAL_TYPE.match(physical_type)
        and not _DECFLOAT_PHYSICAL_TYPE.match(physical_type)
    ):
        # Only with a precision written: a bare NUMERIC can be another platform's type that holds any scale.
        if _DECIMAL_TYPE_PARAMETERS.search(physical_type) and _decimal_column_digits(physical_type)[1] == 0:
            return "integer"
    if physical_type and _DATE_PHYSICAL_TYPE.match(physical_type):
        return "date"
    return None


def _no_whole_value_between(low: _RangeBound, high: _RangeBound, whole_value_kind: str | None) -> bool:
    """Return whether no integer or date lies between two bounds that some real value or timestamp lies between.

    Strict bounds can leave a gap no whole value fits in, e.g. no integer is greater than 5 and less than 6, and no
    date is after 2024-01-01 and before 2024-01-02. Bounds with a time of day are left to the timestamp comparison.
    """
    if whole_value_kind == "integer" and low.kind == _NUMBER_BOUND:
        low_number, high_number = cast(int | float, low.value), cast(int | float, high.value)
        smallest = math.floor(low_number) + 1 if low.strict else math.ceil(low_number)
        largest = math.ceil(high_number) - 1 if high.strict else math.floor(high_number)
        return smallest > largest
    if whole_value_kind == "date" and low.kind == _TEMPORAL_BOUND:
        if _has_time(low.value) or _has_time(high.value):
            return False
        days_between = (_as_datetime(high.value).date() - _as_datetime(low.value).date()).days
        return days_between < int(low.strict) + int(high.strict)
    return False


def _empty_range_reason(bounds: list[_RangeBound], whole_value_kind: str | None = None) -> str | None:
    """Return why no value can satisfy every bound, or None if some value can.

    *whole_value_kind* is 'integer' or 'date' for a field that holds only whole numbers or whole days (see
    *_whole_value_kind*), so strict bounds with no such value between them count as empty too.
    """
    for low in (bound for bound in bounds if bound.lower):
        for high in (bound for bound in bounds if not bound.lower):
            strict = low.strict or high.strict
            if low.kind == _NUMBER_BOUND:
                low_number, high_number = cast(int | float, low.value), cast(int | float, high.value)
                empty = low_number > high_number or (strict and low_number == high_number)
            else:
                low_time, high_time = _as_datetime(low.value), _as_datetime(high.value)
                empty = low_time > high_time or (strict and low_time == high_time)
            if empty:
                return f"no value is {_describe_bound(low)} and {_describe_bound(high)}"
            if _no_whole_value_between(low, high, whole_value_kind):
                return f"no {whole_value_kind} is {_describe_bound(low)} and {_describe_bound(high)}"
    return None


def _text_cast_type(
    logical_type: str | None, physical_type: str | None, bounds: list[_RangeBound], opts: dict
) -> str | None:
    """Return the type to *try_cast* a column stored as text to before a range check, or None.

    Under ANSI mode, comparing a text column with a number or date casts every value, so one malformed value would
    fail the whole run. *try_cast* turns it into NULL instead, which passes the range check (a format or pattern
    rule is the one that flags it). Without a logical type, the type follows the bounds. Timestamps are read as
    TIMESTAMP_LTZ (see _text_column_expr for values without an offset), unless the contract says they have no time
    zone (timezone: false): then they are wall-clock times in defaultTimezone, read as TIMESTAMP_NTZ.
    """
    if not physical_type or not _TEXT_PHYSICAL_TYPE.match(physical_type):
        return None
    if logical_type:
        cast_type = _TEXT_CAST_TYPE_BY_LOGICAL_TYPE.get(logical_type)
    elif bounds[0].kind == _NUMBER_BOUND:  # exact for integers, as for the integer logical type
        cast_type = "DECIMAL(38, 6)" if all(isinstance(bound.value, int) for bound in bounds) else "DOUBLE"
    else:
        cast_type = "TIMESTAMP_LTZ" if any(_has_time(bound.value) for bound in bounds) else "DATE"
    if cast_type == "TIMESTAMP_LTZ" and opts.get("timezone") is False:
        return "TIMESTAMP_NTZ"
    return cast_type


_RANGE_OPTIONS = ("minimum", "maximum", "exclusiveMinimum", "exclusiveMaximum")


class _RangeCheck(NamedTuple):
    """Row-level check generated for one range bound."""

    function: str
    rule_name_suffix: str


_RANGE_CHECK_BY_BOUND_SIDE = {  # by (lower, strict)
    (True, False): _RangeCheck("is_not_less_than", "below_minimum"),
    (False, False): _RangeCheck("is_not_greater_than", "above_maximum"),
    (True, True): _RangeCheck("is_greater_than", "at_or_below_exclusive_minimum"),
    (False, True): _RangeCheck("is_less_than", "at_or_above_exclusive_maximum"),
}


def _range_checks(column: str, bounds: list[_RangeBound]) -> list[tuple[dict, str]]:
    """Return the row-level checks and rule name suffixes for validated range bounds, inclusive ones first.

    An inclusive minimum and maximum make one *is_in_range* check; every other bound has a check of its own.
    """
    inclusive = [bound for bound in bounds if not bound.strict]
    checks = []
    if len(inclusive) == 2:
        arguments = {"column": column, "min_limit": inclusive[0].value, "max_limit": inclusive[1].value}
        checks.append(({"function": "is_in_range", "arguments": arguments}, "out_of_range"))
        bounds = [bound for bound in bounds if bound.strict]
    for bound in sorted(bounds, key=lambda bound: (bound.strict, not bound.lower)):  # inclusive first, then lower
        function, name_suffix = _RANGE_CHECK_BY_BOUND_SIDE[(bound.lower, bound.strict)]
        checks.append(({"function": function, "arguments": {"column": column, "limit": bound.value}}, name_suffix))
    return checks


def _datetime_format(logical_type: str | None, opts: dict) -> str | None:
    """Return the Spark datetime pattern a date or timestamp field's text is written in, or None to read ISO text."""
    pattern = opts.get("format")
    if logical_type not in {"date", "timestamp", "datetime"} or not isinstance(pattern, str) or not pattern:
        return None
    return None if "%" in pattern else pattern  # a strftime pattern gets no format rule either


def _pattern_has_offset(pattern: str) -> bool:
    """Return whether a datetime pattern parses an offset or zone, outside its quoted literal text."""
    return bool(_OFFSET_PATTERN_LETTER.search(_QUOTED_PATTERN_TEXT.sub("", pattern)))


def _text_column_expr(column: str, cast_type: str, logical_type: str | None, opts: dict) -> str:
    """Return the SQL expression that reads a text column as *cast_type* for a range check.

    Malformed text becomes NULL, which passes the range check (a format or pattern rule is the one that flags it). Text
    in the field's format is parsed with it. Timestamps follow ODCS: a value with an offset keeps it, and one without
    is a wall-clock time in defaultTimezone (UTC by default). So unless the contract says every value has an offset
    (timezone: true), each value is read one way or the other. With timezone: false, values are wall-clock times,
    compared as such. The format and zone are rendered as SQL literals, so no contract value becomes SQL.
    """
    pattern = _datetime_format(logical_type, opts)
    parsed = f"try_to_timestamp({column}, {sql_literal(pattern)})" if pattern else None
    if cast_type in {"DATE", "TIMESTAMP_NTZ"}:
        return f"CAST({parsed} AS {cast_type})" if parsed else f"try_cast({column} AS {cast_type})"
    if cast_type != "TIMESTAMP_LTZ":
        return f"try_cast({column} AS {cast_type})"
    if opts.get("timezone") is True:  # every value has an offset
        return parsed or f"try_cast({column} AS TIMESTAMP_LTZ)"
    zone = sql_literal(str(opts.get("defaultTimezone") or "UTC"))
    if parsed:
        if pattern and _pattern_has_offset(pattern):
            return parsed
        return f"convert_timezone({zone}, current_timezone(), CAST({parsed} AS TIMESTAMP_NTZ))"
    return (
        f"CASE WHEN {column} RLIKE {sql_literal(_TEXT_TIMESTAMP_WITH_OFFSET)} THEN try_cast({column} AS TIMESTAMP_LTZ) "
        f"ELSE convert_timezone({zone}, current_timezone(), try_cast({column} AS TIMESTAMP_NTZ)) END"
    )


_DECIMAL_TYPE_PARAMETERS = re.compile(r"\(\s*(\d+)\s*(?:,\s*(\d+)\s*)?\)")


def _decimal_column_digits(physical_type: str) -> tuple[int, int]:
    """Return the precision and scale of a DECIMAL physical type (DECIMAL(10, 0) when it gives none)."""
    match = _DECIMAL_TYPE_PARAMETERS.search(physical_type)
    if not match:
        return 10, 0
    return int(match.group(1)), int(match.group(2) or 0)


def _as_decimal_literal(value: _BoundValue, physical_type: str) -> _BoundValue:
    """Return a float bound for a DECIMAL column as decimal text, which the range check reads as an exact literal.

    Spark compares a DECIMAL column with a float limit as two doubles, so 0.100000000000000001 would equal 0.1. The
    text is rendered from the parsed number, never from contract text, so no contract value becomes SQL.
    """
    if not isinstance(value, float):
        return value
    text = format(decimal.Decimal(repr(value)), "f")
    integer_part, _, fraction = text.lstrip("-").partition(".")
    if _DECFLOAT_PHYSICAL_TYPE.match(physical_type):
        # A float has at most 17 significant digits, which a DECFLOAT holds at any scale. Beyond the 38 digits of a
        # decimal literal, the bound is a DECFLOAT literal instead, still rendered from the parsed number.
        if len(integer_part) + len(fraction) <= _MAX_DECIMAL_DIGITS:
            return text
        return f"CAST('{value!r}' AS DECFLOAT)"
    precision, scale = _decimal_column_digits(physical_type)
    # Spark compares the column and the literal in a decimal type that holds both; beyond 38 digits it rounds, so the
    # bound stays a float there (compared as a double, as before).
    if max(scale, len(fraction)) + max(precision - scale, len(integer_part)) > _MAX_DECIMAL_DIGITS:
        return value
    return text


class _DatetimeFormatCheck(NamedTuple):
    """Check generated for a logicalTypeOptions format on a date, time or timestamp field."""

    function: str
    format_argument: str
    rule_name_suffix: str


_DATETIME_FORMAT_CHECKS_BY_LOGICAL_TYPE: dict[str, _DatetimeFormatCheck] = {
    "date": _DatetimeFormatCheck("is_valid_date", "date_format", "valid_date_format"),
    "timestamp": _DatetimeFormatCheck("is_valid_timestamp", "timestamp_format", "valid_timestamp_format"),
    "datetime": _DatetimeFormatCheck("is_valid_timestamp", "timestamp_format", "valid_timestamp_format"),
    "time": _DatetimeFormatCheck("is_valid_timestamp", "timestamp_format", "valid_time_format"),
}

# For a string property the format value selects the check; it is not passed to the check as an argument.
_CHECK_FUNCTIONS_BY_STRING_FORMAT: dict[str, str] = {
    "email": "is_valid_email",
    "uuid": "is_valid_uuid",
    "uri": "is_valid_url",
    "ipv4": "is_valid_ipv4_address",
    "ipv6": "is_valid_ipv6_address",
}

_MAX_LOGGED_DESCRIPTION_LENGTH = 120


class _QualityHandler(Enum):
    """Processor that turns a quality entry into rules."""

    LIBRARY = "library"
    TEXT = "text"
    EXPLICIT = "explicit"


class _QualityHandling(NamedTuple):
    """How a quality entry is handled: the processor it belongs to, and why it is skipped, if it is."""

    handler: _QualityHandler | None
    skip_reason: SkipReason | None = None


class _QualityLocation(NamedTuple):
    """Where a quality entry sits in the contract: on a schema, or on a property path within it."""

    schema_name: str
    property_path: tuple[str | None, ...] = ()

    @property
    def is_nested(self) -> bool:
        """Whether the entry is on a property nested inside another property."""
        return len(self.property_path) > 1

    def describe(self) -> str:
        """Return the location as logged, e.g. *property 'addr.zip' in schema 'orders'*."""
        schema = f"schema '{sanitize_for_logging(self.schema_name)}'"
        if not self.property_path:
            return schema
        if None in self.property_path:
            return f"an unnamed property in {schema}"
        return f"property '{sanitize_for_logging('.'.join(str(name) for name in self.property_path))}' in {schema}"


def _quality_entries(odcs: OpenDataContractStandard) -> Iterator[tuple[_QualityLocation, DataQuality]]:
    """Yield every quality entry of the contract with its location, nested properties included."""
    for schema_obj in odcs.schema_ or []:
        schema_name = schema_obj.name or "unknown_schema"
        yield from _property_quality_entries(schema_name, schema_obj.properties, ())
        yield from ((_QualityLocation(schema_name), quality_rule) for quality_rule in schema_obj.quality or [])


def _property_quality_entries(
    schema_name: str, properties: list[SchemaProperty] | None, parent_path: tuple[str | None, ...]
) -> Iterator[tuple[_QualityLocation, DataQuality]]:
    """Yield the quality entries of the given properties and of the properties nested inside them."""
    for prop in properties or []:
        location = _QualityLocation(schema_name, (*parent_path, prop.name))
        yield from ((location, quality_rule) for quality_rule in prop.quality or [])
        yield from _property_quality_entries(schema_name, prop.properties, location.property_path)


def _logged_description(description: str | None) -> str:
    """Return the description sanitized for logging and trimmed to *_MAX_LOGGED_DESCRIPTION_LENGTH* characters."""
    text = sanitize_for_logging(description or "")
    if len(text) <= _MAX_LOGGED_DESCRIPTION_LENGTH:
        return text
    return f"{text[: _MAX_LOGGED_DESCRIPTION_LENGTH - 3]}..."


class DataContractRulesGenerator(DQEngineBase):
    """
    Generator for DQX quality rules from ODCS v3.x data contracts.

    Schema validation requires every property to have physicalType set to a Unity Catalog type.
    We do not map ODCS types; invalid or missing physicalType raises InvalidPhysicalTypeError.
    Supports predefined rules from schema, explicit quality sections, and LLM-based expectations.
    """

    def __init__(
        self,
        workspace_client: WorkspaceClient,
        llm_engine: "DQLLMEngine | None" = None,
        custom_check_functions: dict[str, Callable] | None = None,
    ):
        """
        Initialize the DataContractRulesGenerator.

        Args:
            workspace_client: Databricks WorkspaceClient instance.
            llm_engine: Optional LLM engine for processing text-based quality expectations.
            custom_check_functions: Optional dictionary of custom check functions.

        Raises:
            ImportError: If LLM dependencies are missing when llm_engine is provided.
        """
        if llm_engine is not None:
            required_llm_specs = ["dspy"]
            if missing_required_packages(required_llm_specs):
                raise ImportError(
                    "LLM extras not installed. Install additional dependencies by running "
                    "`pip install databricks-labs-dqx[llm]`."
                )

        super().__init__(workspace_client=workspace_client)
        self.llm_engine = llm_engine
        self.custom_check_functions = custom_check_functions

    @telemetry_logger("datacontract", "generate_rules_from_contract")
    def generate_rules_from_contract(
        self,
        contract: DataContract | None = None,
        contract_file: str | None = None,
        contract_format: str = "odcs",
        generate_predefined_rules: bool = True,
        process_text_rules: bool = True,
        generate_schema_validation: bool = True,
        strict_schema_validation: bool = True,
        default_criticality: str = "error",
        process_library_rules: bool = True,
        sla_checks_mode: str | None = "incremental",
        severity_to_criticality: Mapping[str, str] | None = None,
    ) -> list[dict]:
        """
        Generate DQX quality rules from an ODCS v3.x data contract.

        Parses an ODCS v3.x contract natively and generates rules based on schema properties,
        logicalTypeOptions constraints, explicit quality definitions, and text-based expectations.
        When the contract defines a schema and generate_schema_validation is True, one dataset-level
        has_valid_schema rule per schema is generated. strict_schema_validation is passed as the
        strict argument to has_valid_schema (default True = exact match).

        Explicit rules carry their quality entry's ``dimension``, ``description`` and flattened
        ``customProperties`` in ``user_metadata`` alongside the contract provenance keys, so
        contract-authored context is not lost on import. A quality ``owner`` or ``steward``
        custom property (or, failing that, the first ODCS ``team`` member with an
        owner/steward-like role) is emitted as a top-level ``owner`` on the generated rule
        for Rules Registry ownership.

        Args:
            contract: Pre-loaded DataContract object from datacontract-cli. Can be created with:
                - DataContract(data_contract_file=path) - from a file path
                - DataContract(data_contract_str=yaml_string) - from a YAML/JSON string
                - DataContract(data_contract=odcs_model) - from a parsed ODCS model
                Either `contract` or `contract_file` must be provided.
            contract_file: Path to contract YAML/JSON file (local, volume, or workspace). Either `contract` or `contract_file` must be provided.
            contract_format: Contract format specification (default is "odcs"). Only "odcs" is supported.
            generate_predefined_rules: Whether to generate rules from schema properties (default True). Set to False to only generate explicit rules.
            process_text_rules: Whether to process text-based expectations using LLM (default True). Requires llm_engine to be provided in __init__. When False, text entries are skipped and one info line is logged.
            generate_schema_validation: Whether to generate dataset-level has_valid_schema rules from the contract schema (default True).
            strict_schema_validation: Passed as the strict argument to has_valid_schema (default True = exact columns, order, types; False = permissive).
            default_criticality: Default criticality level for generated rules (default is "error"). Explicit and
                library quality entries use it only when they set neither *implementation.criticality* nor *severity*.
            process_library_rules: Whether to generate rules from ODCS library quality metric entries (default True). When False, library entries are skipped and one info line is logged.
            sla_checks_mode: How to check the contract's slaProperties (default "incremental"); only latency becomes a rule. "incremental" checks that each value of the SLA element is no older than the SLA (row-level is_data_fresh), for data checked as it arrives; "full_table" checks that the newest value is no older than the SLA (dataset-level is_aggr_not_less_than), for a whole table; None generates no SLA rules.
            severity_to_criticality: Mapping from the ODCS *severity* of explicit and library quality entries to the
                rule criticality ("error" or "warn"); keys are matched case-insensitively. None (default) uses
                DEFAULT_SEVERITY_TO_CRITICALITY (error and critical to "error"; warn, warning and info to "warn").
                Pass a mapping to replace it, or an empty mapping to turn it off. A quality entry's
                *implementation.criticality* always wins over its *severity*.

        Returns:
            A list of dictionaries representing the generated DQX quality rules.

        Raises:
            InvalidParameterError: If neither or both contract parameters are provided, or format not supported.
            ParameterError: If *severity_to_criticality* has a value other than "error" or "warn".
            ODCSContractError: If a quality entry has a *severity* that is not in the mapping and no
                *implementation.criticality*.

        Note:
            Exactly one of 'contract' or 'contract_file' must be provided.
        """
        self._validate_inputs(contract, contract_file, contract_format, sla_checks_mode)
        criticality = SeverityCriticalityResolver(default_criticality, severity_to_criticality)
        odcs = self._load_contract_spec(contract, contract_file)
        self._validate_contract_spec(odcs)

        dq_rules = self._generate_all_rules(
            odcs,
            generate_predefined_rules,
            process_text_rules,
            process_library_rules,
            generate_schema_validation,
            strict_schema_validation,
            criticality,
        )
        if sla_checks_mode is not None:
            dq_rules.extend(self._process_sla_rules(odcs, default_criticality, dq_rules, sla_checks_mode))
        self._apply_contract_owners(dq_rules, odcs)
        valid_rules = self._validate_generated_rules(dq_rules)

        return valid_rules

    def _validate_inputs(
        self,
        contract: DataContract | None,
        contract_file: str | None,
        contract_format: str,
        sla_checks_mode: str | None,
    ) -> None:
        """Validate input parameters."""
        if sla_checks_mode is not None and sla_checks_mode not in SLA_CHECK_MODES:
            raise ParameterError(
                f"sla_checks_mode must be one of {', '.join(SLA_CHECK_MODES)} or None, got '{sla_checks_mode}'"
            )

        if contract is None and contract_file is None:
            raise ParameterError("Either 'contract' or 'contract_file' must be provided")

        if contract is not None and contract_file is not None:
            raise ParameterError("Cannot provide both 'contract' and 'contract_file'")

        if contract_format != "odcs":
            raise ParameterError(
                f"Contract format '{contract_format}' not supported. Currently only 'odcs' is supported."
            )

    def _load_contract_spec(self, contract: DataContract | None, contract_file: str | None) -> OpenDataContractStandard:
        """Load ODCS v3.x contract natively (no conversion to v1.2.1)."""
        if contract_file is not None:
            return self._load_contract_from_file(contract_file)

        if contract is not None:
            contract_file_path = contract.get_data_contract_file()
            if contract_file_path:
                return self._load_contract_from_file(contract_file_path)

            if not hasattr(contract, "_data_contract_str"):
                version = package_version("datacontract-cli")
                raise ParameterError(
                    f"datacontract-cli version {version} does not support '_data_contract_str'. Install a datacontract-cli version >=1.2.0 and <2.0."
                )
            contract_str = getattr(contract, "_data_contract_str", None)
            if contract_str:
                return OpenDataContractStandard.model_validate(self._parse_contract_yaml(contract_str))

            try:
                return contract.get_data_contract()
            except DataContractException as e:
                raise ParameterError(
                    "DataContract has no contract: pass data_contract_file, data_contract_str or "
                    "data_contract (a parsed ODCS model)"
                ) from e

        raise ParameterError("Either contract or contract_file must be provided")

    def _load_contract_from_file(self, contract_location: str) -> OpenDataContractStandard:
        """
        Load ODCS v3.x contract directly from YAML/JSON file.

        This method provides a clean, direct path to load ODCS v3.x contracts by reading
        the YAML/JSON file and using Pydantic validation to create the OpenDataContractStandard object.

        Args:
            contract_location: Path to the contract YAML/JSON file

        Returns:
            OpenDataContractStandard object

        Raises:
            NotFound: If contract file does not exist.
            ODCSContractError: If contract file cannot be parsed parse.
        """
        contract_path = Path(contract_location)

        if not contract_path.exists():
            raise NotFound(f"Contract file not found: {contract_location}")

        with open(contract_path, 'r', encoding='utf-8') as f:
            contract_dict = self._parse_contract_yaml(f.read(), f" from {contract_location}")

        try:
            return OpenDataContractStandard.model_validate(contract_dict)
        except ValidationError as e:
            raise ODCSContractError(f"Failed to parse ODCS contract from {contract_location}: {e}") from e

    @staticmethod
    def _parse_contract_yaml(contract_text: str, source: str = "") -> object:
        """Parse contract YAML, naming an impossible unquoted date instead of leaking a bare ValueError.

        PyYAML resolves an unquoted value such as 2024-13-01 as a timestamp and raises ValueError
        while building the date, losing the offending value. Overriding the timestamp constructor
        on this loader instance captures the failing scalar itself, so dates mentioned earlier in
        comments or strings are never blamed instead. The contract is not repaired: the bad value
        is reported so it can be corrected (or quoted, as ODCS date bounds are strings).
        """
        loader = yaml.SafeLoader(contract_text)
        loader.yaml_constructors = {
            **yaml.SafeLoader.yaml_constructors,
            "tag:yaml.org,2002:timestamp": _construct_contract_timestamp,
        }
        try:
            try:
                return loader.get_single_data()
            finally:
                loader.dispose()
        except _InvalidTimestampError as e:
            raise ODCSContractError(
                f"Failed to parse ODCS contract{source}: '{e.value}' isn't a valid date or timestamp"
            ) from e
        except ValueError as e:
            raise ODCSContractError(f"Failed to parse ODCS contract{source}: {e}") from e

    def _validate_contract_spec(self, odcs: OpenDataContractStandard) -> None:
        """
        Validate ODCS v3.x contract specification.

        Note: We skip the datacontract library's lint() method and perform validation
        on generated rules via DQEngine.validate_checks() instead, which provides more
        relevant feedback for DQX rule generation.
        """
        contract_version = odcs.version or "unknown"
        contract_name = odcs.name or odcs.id or "unknown"
        logger.info(f"Parsing ODCS v3.x contract '{contract_name}' v{contract_version} (API {odcs.apiVersion})")

    def _generate_all_rules(
        self,
        odcs: OpenDataContractStandard,
        generate_predefined_rules: bool,
        process_text_rules: bool,
        process_library_rules: bool,
        generate_schema_validation: bool,
        strict_schema_validation: bool,
        criticality: SeverityCriticalityResolver,
    ) -> list[dict]:
        """Generate all rules from ODCS v3.x contract schemas."""
        default_criticality = criticality.default_criticality
        dq_rules: list[dict] = []
        # Names of the rules generated so far, kept incrementally; library rule names are suffixed to stay unique.
        taken_names: set[str] = set()

        # ODCS v3.x uses schema_ list instead of models dict
        for schema_obj in odcs.schema_ or []:
            schema_name = schema_obj.name or "unknown_schema"
            schema_start = len(dq_rules)

            if generate_schema_validation:
                schema_validation_rules = self._generate_schema_validation_rules_for_schema(
                    schema_obj, schema_name, odcs, default_criticality, strict_schema_validation
                )
                dq_rules.extend(schema_validation_rules)

            if generate_predefined_rules:
                predefined_rules = self._generate_predefined_rules_for_schema(
                    schema_obj, schema_name, odcs, default_criticality
                )
                dq_rules.extend(predefined_rules)

            if process_text_rules:
                text_rules = self._process_text_rules_for_schema(schema_obj, schema_name, odcs)
                dq_rules.extend(text_rules)

            explicit_rules = self._process_explicit_rules_for_schema(schema_obj, schema_name, odcs, criticality)
            dq_rules.extend(explicit_rules)

            if process_library_rules:
                taken_names.update(rule["name"] for rule in dq_rules[schema_start:] if rule.get("name"))
                library_rules = self._process_library_rules_for_schema(
                    schema_obj, schema_name, odcs, criticality, taken_names
                )
                dq_rules.extend(library_rules)

        self._log_skipped_quality(odcs, process_text_rules, process_library_rules)
        return dq_rules

    def _validate_generated_rules(self, dq_rules: list[dict]) -> list[dict]:
        """Validate generated DQX rules and filter out invalid ones.

        Returns:
            List of valid rules. Invalid rules are logged as warnings and excluded.
        """
        if not dq_rules:
            return []

        valid_rules = []
        invalid_count = 0

        for rule in dq_rules:
            status = DQEngine.validate_checks([rule], self.custom_check_functions)
            if status.has_errors:
                invalid_count += 1
                rule_name = rule.get('name', 'unnamed_rule')
                error_summary = "; ".join(status.errors)
                logger.warning(f"Excluding invalid rule '{rule_name}' from contract: {error_summary}")
            else:
                valid_rules.append(rule)

        if invalid_count > 0:
            logger.warning(
                f"Generated {len(dq_rules)} rules from data contract, excluded {invalid_count} invalid rule(s). "
                f"Returning {len(valid_rules)} valid rule(s)."
            )
        else:
            logger.info(f"Successfully generated {len(valid_rules)} DQX rules from data contract")

        return valid_rules

    # Schema validation: require physicalType to be a Unity Catalog type; no mapping.
    # See: https://learn.microsoft.com/en-gb/azure/databricks/sql/language-manual/sql-ref-datatypes
    # VOID and OBJECT are excluded: VOID (NullType) cannot be stored in Delta Lake,
    # and OBJECT cannot be stored in table columns. Both would fail StructType.fromDDL().
    _UNITY_SIMPLE_TYPES: frozenset[str] = frozenset(
        {
            "STRING",
            "INT",
            "BIGINT",
            "FLOAT",
            "DOUBLE",
            "BOOLEAN",
            "DATE",
            "TIMESTAMP",
            "TIMESTAMP_NTZ",
            "BINARY",
            "VARIANT",
            "SMALLINT",
            "TINYINT",
        }
    )
    # GEOGRAPHY, GEOMETRY, INTERVAL: we allow by prefix only; inner content is not validated.
    # Malformed values (e.g. GEOGRAPHY(GARBAGE)) will pass here but may fail at DDL parse or runtime.
    _UNITY_COMPLEX_PREFIXES: tuple[str, ...] = (
        "GEOGRAPHY(",
        "GEOMETRY(",
        "INTERVAL ",
    )
    _UNITY_DECIMAL_PATTERN = re.compile(r"^DECIMAL\s*\(\s*(\d+)\s*,\s*(\d+)\s*\)\s*$", re.IGNORECASE)
    _MAX_TYPE_RECURSION_DEPTH = 50

    @classmethod
    def _extract_content_in_angle_brackets(cls, type_str: str) -> str:
        """Return the substring between the first '<' and its matching '>'; uses bracket counting."""
        start = type_str.find("<")
        if start < 0:
            raise InvalidPhysicalTypeError(f"physicalType '{type_str}' has no opening angle bracket for complex type.")
        depth = 1
        i = start + 1
        while i < len(type_str) and depth > 0:
            if type_str[i] == "<":
                depth += 1
            elif type_str[i] == ">":
                depth -= 1
            i += 1
        if depth != 0:
            raise InvalidPhysicalTypeError(f"physicalType '{type_str}' has unmatched angle brackets.")
        return type_str[start + 1 : i - 1].strip()

    @classmethod
    def _split_top_level_comma(cls, content: str) -> list[str]:
        """Split content by commas only when bracket depth is 0."""
        parts: list[str] = []
        depth = 0
        start = 0
        for i, char in enumerate(content):
            if char in "<(":
                depth += 1
            elif char in ">)":
                depth -= 1
            elif char == "," and depth == 0:
                parts.append(content[start:i].strip())
                start = i + 1
        parts.append(content[start:].strip())
        return parts

    @classmethod
    def _validate_decimal(cls, decimal_match: re.Match[str]) -> str:
        """Validate DECIMAL precision/scale and return normalized string."""
        precision = int(decimal_match.group(1))
        scale = int(decimal_match.group(2))
        if precision < 1 or precision > 38:
            raise InvalidPhysicalTypeError(
                f"DECIMAL precision must be between 1 and 38 (Spark limit), got {precision}."
            )
        if scale < 0 or scale > precision:
            raise InvalidPhysicalTypeError(f"DECIMAL scale must be between 0 and precision ({precision}), got {scale}.")
        return f"DECIMAL({precision},{scale})"

    @classmethod
    def _validate_array_type(cls, type_str_stripped: str, type_str: str, depth: int) -> str:
        """Validate ARRAY<T> and return normalized string."""
        inner = cls._extract_content_in_angle_brackets(type_str_stripped)
        if not inner:
            raise InvalidPhysicalTypeError(
                f"physicalType '{type_str}' has empty ARRAY element type. Use ARRAY<element_type>, e.g. ARRAY<STRING>."
            )
        validated_inner = cls._validate_unity_physical_type(inner, depth + 1)
        return f"ARRAY<{validated_inner}>"

    @classmethod
    def _validate_map_type(cls, type_str_stripped: str, type_str: str, depth: int) -> str:
        """Validate MAP<K,V> and return normalized string."""
        inner = cls._extract_content_in_angle_brackets(type_str_stripped)
        if not inner:
            raise InvalidPhysicalTypeError(
                f"physicalType '{type_str}' has empty MAP key/value types. Use MAP<key_type,value_type>, e.g. MAP<STRING,INT>."
            )
        key_value = cls._split_top_level_comma(inner)
        if len(key_value) != 2:
            raise InvalidPhysicalTypeError(
                f"physicalType MAP must have exactly two type parameters (key, value), got {len(key_value)}."
            )
        validated_key = cls._validate_unity_physical_type(key_value[0], depth + 1)
        validated_val = cls._validate_unity_physical_type(key_value[1], depth + 1)
        return f"MAP<{validated_key},{validated_val}>"

    @classmethod
    def _parse_struct_field_and_validate(cls, field_spec: str, type_str: str, depth: int) -> str:
        """Parse one STRUCT field 'name: type' and return 'name:validated_type'."""
        if not field_spec:
            raise InvalidPhysicalTypeError(f"physicalType STRUCT has empty field spec in '{type_str}'.")
        colon_at = -1
        bracket_depth = 0
        for idx, char in enumerate(field_spec):
            if char in "<(":
                bracket_depth += 1
            elif char in ">)":
                bracket_depth -= 1
            elif char == ":" and bracket_depth == 0:
                colon_at = idx
                break
        if colon_at < 0:
            raise InvalidPhysicalTypeError(f"physicalType STRUCT field must be 'name: type', got '{field_spec}'.")
        field_name = field_spec[:colon_at].strip()
        field_type = field_spec[colon_at + 1 :].strip()
        if not field_name or not field_type:
            raise InvalidPhysicalTypeError(f"physicalType STRUCT field has missing name or type in '{field_spec}'.")
        validated_type = cls._validate_unity_physical_type(field_type, depth + 1)
        return f"{field_name}:{validated_type}"

    @classmethod
    def _validate_struct_type(cls, type_str_stripped: str, type_str: str, depth: int) -> str:
        """Validate STRUCT<...> and return normalized string."""
        inner = cls._extract_content_in_angle_brackets(type_str_stripped)
        if not inner:
            raise InvalidPhysicalTypeError(
                f"physicalType '{type_str}' has empty STRUCT fields. Use STRUCT<name:type,...>, e.g. STRUCT<id:STRING,count:INT>."
            )
        fields = cls._split_top_level_comma(inner)
        validated_parts = [cls._parse_struct_field_and_validate(spec, type_str, depth) for spec in fields]
        return "STRUCT<" + ",".join(validated_parts) + ">"

    @classmethod
    def _validate_unity_physical_type(cls, type_str: str, depth: int = 0) -> str:
        """Validate and return normalized Unity Catalog type; inner types are validated recursively.

        DECIMAL precision/scale are bounded by Spark's limit (precision <= 38, scale <= precision).
        Raises InvalidPhysicalTypeError if invalid or recursion depth exceeded.
        """
        if depth > cls._MAX_TYPE_RECURSION_DEPTH:
            raise InvalidPhysicalTypeError(
                f"physicalType nesting exceeds maximum depth ({cls._MAX_TYPE_RECURSION_DEPTH}). "
                "Check for malformed or excessively nested types."
            )
        type_str_stripped = type_str.strip()
        if not type_str_stripped:
            raise InvalidPhysicalTypeError(
                "physicalType must be set to a Unity Catalog data type (e.g. STRING, INT, ARRAY<STRING>). "
                "See: https://learn.microsoft.com/en-gb/azure/databricks/sql/language-manual/sql-ref-datatypes"
            )
        type_upper = type_str_stripped.upper()
        if type_upper in cls._UNITY_SIMPLE_TYPES:
            return type_upper
        decimal_match = cls._UNITY_DECIMAL_PATTERN.match(type_str_stripped)
        if decimal_match:
            return cls._validate_decimal(decimal_match)
        if type_upper.startswith("ARRAY<"):
            return cls._validate_array_type(type_str_stripped, type_str, depth)
        if type_upper.startswith("MAP<"):
            return cls._validate_map_type(type_str_stripped, type_str, depth)
        if type_upper.startswith("STRUCT<"):
            return cls._validate_struct_type(type_str_stripped, type_str, depth)
        if any(type_upper.startswith(prefix) for prefix in cls._UNITY_COMPLEX_PREFIXES):
            return type_upper
        allowed_hint = (
            "Allowed types include: STRING, INT, BIGINT, FLOAT, DOUBLE, BOOLEAN, DATE, TIMESTAMP, "
            "DECIMAL(p,s), ARRAY<T>, MAP<K,V>, STRUCT<...>. "
        )
        raise InvalidPhysicalTypeError(
            f"physicalType '{type_str}' is not a valid Unity Catalog data type. {allowed_hint}"
            "See: https://learn.microsoft.com/en-gb/azure/databricks/sql/language-manual/sql-ref-datatypes"
        )

    def _schema_object_to_ddl(self, schema_obj: SchemaObject, schema_name: str = "") -> str:
        """Build a Spark/Unity Catalog DDL string from an ODCS schema object.

        Every property must have physicalType set to a Unity Catalog type. Raises
        InvalidPhysicalTypeError (with schema and property name) when missing or invalid.
        """
        parts: list[str] = []
        for prop in schema_obj.properties or []:
            if not prop.name:
                logger.warning(
                    f"Schema '{schema_name}' has a field with no 'name'; it will be excluded from schema validation. Set the 'name' attribute on every property in the contract schema."
                )
                continue
            # SchemaProperty from ODCS model defines physicalType (may be None if omitted in contract).
            physical_type = prop.physicalType
            if not physical_type:
                raise InvalidPhysicalTypeError(
                    f"Schema '{schema_name}', property '{prop.name}': physicalType is required. "
                    "Set physicalType to a Unity Catalog data type (e.g. STRING, INT). "
                    "See: https://learn.microsoft.com/en-gb/azure/databricks/sql/language-manual/sql-ref-datatypes"
                )
            try:
                unity_type = self._validate_unity_physical_type(physical_type)
            except InvalidPhysicalTypeError as e:
                raise InvalidPhysicalTypeError(f"Schema '{schema_name}', property '{prop.name}': {e!s}") from e
            col_name = prop.name
            # Databricks/ANSI: valid unquoted identifier = start with letter/underscore, then [a-zA-Z0-9_]*.
            # We do not check reserved keywords; Databricks handles that when parsing the DDL.
            if not re.match(r"^[a-zA-Z_][a-zA-Z0-9_]*$", col_name):
                col_name = f"`{col_name}`"
            parts.append(f"{col_name} {unity_type}")
        return ", ".join(parts)

    def _generate_schema_validation_rules_for_schema(
        self,
        schema_obj: SchemaObject,
        schema_name: str,
        odcs: OpenDataContractStandard,
        default_criticality: str,
        strict_schema_validation: bool,
    ) -> list[dict]:
        """Generate one dataset-level has_valid_schema rule per ODCS schema. strict_schema_validation is passed to the check."""
        ddl = self._schema_object_to_ddl(schema_obj, schema_name)
        if not ddl:
            logger.warning(f"Schema '{schema_name}' has no flat properties; skipping schema validation rule.")
            return []
        contract_metadata = {
            "contract_id": odcs.id or "unknown",
            "contract_version": odcs.version or "unknown",
            "odcs_version": odcs.apiVersion or "unknown",
            "schema": schema_name,
            "rule_type": "schema_validation",
        }
        rule = {
            "check": {
                "function": "has_valid_schema",
                "arguments": {"expected_schema": ddl, "strict": strict_schema_validation},
            },
            "name": f"{schema_name}_schema_validation",
            "criticality": default_criticality,
            "user_metadata": contract_metadata,
        }
        return [rule]

    # ODCS v3.x Native Support Methods
    def _generate_predefined_rules_for_schema(
        self, schema_obj: SchemaObject, schema_name: str, odcs: OpenDataContractStandard, default_criticality: str
    ) -> list[dict]:
        """Generate predefined rules from all properties in an ODCS schema."""
        rules = []

        contract_metadata = {
            "contract_id": odcs.id or "unknown",
            "contract_version": odcs.version or "unknown",
            "odcs_version": odcs.apiVersion or "unknown",
            "schema": schema_name,
        }

        for prop in schema_obj.properties or []:
            prop_rules = self._generate_predefined_rules_for_property(
                prop, schema_name, contract_metadata, default_criticality
            )
            rules.extend(prop_rules)

        return rules

    def _generate_predefined_rules_for_property(
        self,
        prop: SchemaProperty,
        schema_name: str,
        contract_metadata: dict,
        default_criticality: str,
        parent_path: tuple[str, ...] = (),
        recursion_depth: int = 0,
    ) -> list[dict]:
        """Generate predefined DQ rules from an ODCS v3.x property."""

        max_recursion_depth = 20
        if recursion_depth > max_recursion_depth:
            logger.warning(
                f"Maximum recursion depth ({max_recursion_depth}) exceeded for property '{prop.name}'. "
                f"Skipping further nested properties."
            )
            return []

        if not prop.name:
            logger.warning(
                f"Schema '{schema_name}' has a field with no 'name'; no quality checks will be generated for it. Set the 'name' attribute on every property in the contract schema."
            )
            return []

        property_path = (*parent_path, prop.name)
        column = self._column_for_path(property_path)
        field_metadata = {**contract_metadata, "field": ".".join(property_path)}

        rules = []
        child_properties = prop.properties if prop.logicalType == "object" else None
        if prop.required:
            rules.extend(self._generate_not_null_rules_from_property(column, field_metadata, default_criticality))

        if child_properties:
            for nested_prop in child_properties:
                nested_rules = self._generate_predefined_rules_for_property(
                    nested_prop,
                    schema_name,
                    contract_metadata,
                    default_criticality,
                    property_path,
                    recursion_depth + 1,
                )
                rules.extend(nested_rules)
            return rules

        if prop.unique:
            rules.extend(self._generate_unique_rules_from_property(column, field_metadata, default_criticality))

        if prop.logicalTypeOptions:
            rules.extend(
                self._generate_rules_from_logical_type_options(
                    prop, column, field_metadata, default_criticality, prop.logicalTypeOptions
                )
            )

        return rules

    @staticmethod
    def _column_for_path(property_path: tuple[str, ...]) -> str:
        """Render a property path as a column expression, quoting names so literal dots stay distinct from struct paths."""
        return ".".join(
            (
                name
                if VALID_UNQUOTED_IDENTIFIER_PATTERN.fullmatch(name) and name.lower() not in ANSI_RESERVED_KEYWORDS
                else quote_column_name(name)
            )
            for name in property_path
        )

    def _generate_rules_from_logical_type_options(
        self, prop: SchemaProperty, column: str, field_metadata: dict, default_criticality: str, opts: dict
    ) -> list[dict]:
        """Generate rules from logicalTypeOptions (pattern, ranges, length, format)."""
        rules = []

        # Handle pattern constraints
        if opts.get('pattern'):
            rules.extend(self._generate_pattern_rules_from_options(column, field_metadata, default_criticality, opts))

        # Handle range constraints from minimum, maximum and their exclusive variants (no rules if none is set)
        rules.extend(
            self._generate_range_rules_from_options(
                column, prop.logicalType, prop.physicalType, field_metadata, default_criticality, opts
            )
        )

        # Handle string length constraints
        if opts.get('minLength') is not None or opts.get('maxLength') is not None:
            rules.extend(
                self._generate_string_length_rules_from_options(column, field_metadata, default_criticality, opts)
            )

        # Handle array size constraints (no rule if neither minItems nor maxItems is set)
        if prop.logicalType == 'array':
            rules.extend(
                self._generate_array_size_rules_from_options(column, field_metadata, default_criticality, opts)
            )

        # Handle date and timestamp format constraints
        if prop.logicalType in _DATETIME_FORMAT_CHECKS_BY_LOGICAL_TYPE and opts.get('format'):
            rules.extend(
                self._generate_datetime_format_rules_from_options(
                    column, prop.logicalType, field_metadata, default_criticality, opts
                )
            )

        # Handle string format constraints such as email or uuid
        if prop.logicalType == 'string' and opts.get('format'):
            rules.extend(
                self._generate_string_format_rules_from_options(column, field_metadata, default_criticality, opts)
            )

        return rules

    def _generate_not_null_rules_from_property(self, column: str, field_metadata: dict, criticality: str) -> list[dict]:
        """Generate not_null rules from required property constraint."""
        return [
            {
                "check": {"function": "is_not_null", "arguments": {"column": column}},
                "name": f"{field_metadata['field']}_is_null",
                "criticality": criticality,
                "user_metadata": {
                    **field_metadata,
                    "dimension": "completeness",
                    "rule_type": "predefined",
                },
            }
        ]

    def _generate_unique_rules_from_property(self, column: str, field_metadata: dict, criticality: str) -> list[dict]:
        """Generate uniqueness rules from ODCS property."""
        return [
            {
                "check": {"function": "is_unique", "arguments": {"columns": [column]}},
                "name": f"{field_metadata['field']}_not_unique",
                "criticality": criticality,
                "user_metadata": {
                    **field_metadata,
                    "dimension": "uniqueness",
                    "rule_type": "predefined",
                },
            }
        ]

    def _generate_pattern_rules_from_options(
        self, column: str, field_metadata: dict, criticality: str, opts: dict
    ) -> list[dict]:
        """Generate pattern/regex rules from logicalTypeOptions."""
        pattern = opts.get('pattern')
        if not pattern:
            return []

        return [
            {
                "check": {"function": "regex_match", "arguments": {"column": column, "regex": pattern}},
                "name": f"{field_metadata['field']}_invalid_pattern",
                "criticality": criticality,
                "user_metadata": {
                    **field_metadata,
                    "dimension": "validity",
                    "rule_type": "predefined",
                },
            }
        ]

    def _generate_range_rules_from_options(
        self,
        column: str,
        logical_type: str | None,
        physical_type: str | None,
        field_metadata: dict,
        criticality: str,
        opts: dict,
    ) -> list[dict]:
        """
        Generate range rules from logicalTypeOptions minimum/maximum and exclusiveMinimum/exclusiveMaximum.

        ODCS defines every bound per value, so each becomes a row-level check that flags only the rows out of range.
        An exclusive bound comes in either ODCS form: a flag that makes minimum/maximum exclusive (v3.0.x), or a bound
        of its own (v3.1.0+). Bounds are taken for integer, number, date and timestamp fields (or fields without a
        logical type, by their physical type), and must be of the kind ODCS gives them: numbers, or dates and
        timestamps. Timestamp bounds without an offset are read in the field's defaultTimezone (UTC by default).
        Anything else is skipped with a warning, as are bounds that no value could satisfy. A column stored as text is
        compared through *try_cast*.
        """
        if all(opts.get(option) is None for option in _RANGE_OPTIONS):
            return []
        column_path = field_metadata["field"]  # the plain path, for rule names and warnings
        expected_kind = _expected_bound_kind(logical_type, physical_type)
        unsupported_reason = _unsupported_range_reason(logical_type, physical_type, expected_kind)
        if unsupported_reason:
            _skip_range(column_path, unsupported_reason)
            return []

        bounds = []
        for inclusive_option, exclusive_option, lower in (
            ("minimum", "exclusiveMinimum", True),
            ("maximum", "exclusiveMaximum", False),
        ):
            bounds.extend(
                _side_bounds(column_path, inclusive_option, exclusive_option, opts, expected_kind, lower=lower)
            )
        if not bounds:
            return []
        cast_type = _text_cast_type(logical_type, physical_type, bounds, opts)
        incompatible_reason = _incompatible_bounds_reason(logical_type, physical_type, cast_type, bounds)
        if incompatible_reason:
            _skip_range(column_path, incompatible_reason)
            return []
        wall_clock = _compares_wall_clock(logical_type, physical_type, cast_type, bounds)
        comparable_bounds = _comparable_bounds(
            column_path, logical_type, physical_type, bounds, opts, wall_clock=wall_clock
        )
        if comparable_bounds is None:
            return []
        empty_reason = _empty_range_reason(comparable_bounds, _whole_value_kind(logical_type, physical_type))
        if empty_reason:
            _skip_range(column_path, empty_reason)
            return []
        if wall_clock:
            comparable_bounds = [
                bound._replace(value=_as_ntz_literal(_as_datetime(bound.value))) for bound in comparable_bounds
            ]

        if physical_type and _DECIMAL_PHYSICAL_TYPE.match(physical_type):
            comparable_bounds = [
                bound._replace(value=_as_decimal_literal(bound.value, physical_type)) for bound in comparable_bounds
            ]
        check_column = _text_column_expr(column, cast_type, logical_type, opts) if cast_type else column
        return [
            {
                "check": check,
                "name": f"{column_path}_{name_suffix}",
                "criticality": criticality,
                "user_metadata": {
                    **field_metadata,
                    "dimension": "validity",
                    "rule_type": "predefined",
                },
            }
            for check, name_suffix in _range_checks(check_column, comparable_bounds)
        ]

    def _generate_string_length_rules_from_options(
        self, column: str, field_metadata: dict, criticality: str, opts: dict
    ) -> list[dict]:
        """Generate string length rules from logicalTypeOptions minLength/maxLength."""
        min_length = opts.get('minLength')
        max_length = opts.get('maxLength')

        if min_length is None and max_length is None:
            return []

        # ODCS defines both as integers of 0 or more; checking that keeps contract values out of the SQL.
        for option, value in (("minLength", min_length), ("maxLength", max_length)):
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                logger.warning(
                    f"Skipping string length on '{sanitize_for_logging(column)}': {option} must be an integer of 0 "
                    f"or more, got '{sanitize_for_logging(str(value))}'."
                )
                return []
        if min_length is not None and max_length is not None and min_length > max_length:
            logger.warning(
                f"Skipping string length on '{sanitize_for_logging(column)}': minLength {min_length} is greater "
                f"than maxLength {max_length}."
            )
            return []

        if min_length is not None and max_length is not None and min_length == max_length:
            return [
                {
                    "check": {
                        "function": "sql_expression",
                        "arguments": {
                            "expression": f"LENGTH({column}) = {min_length}",
                            "columns": [column],
                        },
                    },
                    "name": f"{field_metadata['field']}_invalid_length",
                    "criticality": criticality,
                    "user_metadata": {
                        **field_metadata,
                        "dimension": "validity",
                        "rule_type": "predefined",
                    },
                }
            ]

        if min_length is not None and max_length is not None:
            return [
                {
                    "check": {
                        "function": "sql_expression",
                        "arguments": {
                            "expression": f"LENGTH({column}) >= {min_length} AND LENGTH({column}) <= {max_length}",
                            "columns": [column],
                        },
                    },
                    "name": f"{field_metadata['field']}_invalid_length",
                    "criticality": criticality,
                    "user_metadata": {
                        **field_metadata,
                        "dimension": "validity",
                        "rule_type": "predefined",
                    },
                }
            ]

        if min_length is not None:
            return [
                {
                    "check": {
                        "function": "sql_expression",
                        "arguments": {
                            "expression": f"LENGTH({column}) >= {min_length}",
                            "columns": [column],
                        },
                    },
                    "name": f"{field_metadata['field']}_too_short",
                    "criticality": criticality,
                    "user_metadata": {
                        **field_metadata,
                        "dimension": "validity",
                        "rule_type": "predefined",
                    },
                }
            ]

        if max_length is not None:
            return [
                {
                    "check": {
                        "function": "sql_expression",
                        "arguments": {
                            "expression": f"LENGTH({column}) <= {max_length}",
                            "columns": [column],
                        },
                    },
                    "name": f"{field_metadata['field']}_too_long",
                    "criticality": criticality,
                    "user_metadata": {
                        **field_metadata,
                        "dimension": "validity",
                        "rule_type": "predefined",
                    },
                }
            ]

        return []

    def _generate_array_size_rules_from_options(
        self, column: str, field_metadata: dict, criticality: str, opts: dict
    ) -> list[dict]:
        """Generate array size rules from logicalTypeOptions minItems/maxItems."""
        min_items = opts.get("minItems")
        max_items = opts.get("maxItems")

        if min_items is None and max_items is None:
            return []

        # ODCS defines both as integers of 0 or more; checking that keeps contract values out of the SQL.
        for option, value in (("minItems", min_items), ("maxItems", max_items)):
            if value is not None and (isinstance(value, bool) or not isinstance(value, int) or value < 0):
                logger.warning(
                    f"Skipping array size on '{sanitize_for_logging(column)}': {option} must be an integer of 0 "
                    f"or more, got '{sanitize_for_logging(str(value))}'."
                )
                return []
        if min_items is not None and max_items is not None and min_items > max_items:
            logger.warning(
                f"Skipping array size on '{sanitize_for_logging(column)}': minItems {min_items} is greater than "
                f"maxItems {max_items}."
            )
            return []

        if min_items is not None and max_items is not None:
            if min_items == max_items:
                expression = f"{column} IS NULL OR size({column}) = {min_items}"
            else:
                expression = f"{column} IS NULL OR (size({column}) >= {min_items} AND size({column}) <= {max_items})"
            suffix = "invalid_size"
        elif min_items is not None:
            expression = f"{column} IS NULL OR size({column}) >= {min_items}"
            suffix = "too_few_items"
        else:
            expression = f"{column} IS NULL OR size({column}) <= {max_items}"
            suffix = "too_many_items"

        return [
            {
                "check": {
                    "function": "sql_expression",
                    "arguments": {
                        "expression": expression,
                        "columns": [column],
                    },
                },
                "name": f"{field_metadata['field']}_{suffix}",
                "criticality": criticality,
                "user_metadata": {
                    **field_metadata,
                    "dimension": "validity",
                    "rule_type": "predefined",
                },
            }
        ]

    def _generate_datetime_format_rules_from_options(
        self, column: str, logical_type: str, field_metadata: dict, criticality: str, opts: dict
    ) -> list[dict]:
        """
        Generate a format validation rule from logicalTypeOptions format (for date, time, and timestamp fields).

        ODCS defines the format as a Java DateTimeFormatter pattern (e.g. *'yyyy-MM-dd'*), the syntax Spark datetime
        patterns are based on. The contract format is passed to the check unchanged. Any pattern containing '%' is
        skipped with a warning.
        """
        format_value = opts['format']
        if isinstance(format_value, str) and "%" in format_value:
            logger.warning(
                f"Skipping format on '{sanitize_for_logging(column)}': '{sanitize_for_logging(format_value)}'; "
                "use a Spark datetime pattern such as 'yyyy-MM-dd'."
            )
            return []

        format_check = _DATETIME_FORMAT_CHECKS_BY_LOGICAL_TYPE[logical_type]
        return [
            {
                "check": {
                    "function": format_check.function,
                    "arguments": {
                        "column": column,
                        format_check.format_argument: format_value,
                    },
                },
                "name": f"{field_metadata['field']}_{format_check.rule_name_suffix}",
                "criticality": criticality,
                "user_metadata": {
                    **field_metadata,
                    "dimension": "validity",
                    "rule_type": "predefined",
                },
            }
        ]

    def _generate_string_format_rules_from_options(
        self, column: str, field_metadata: dict, criticality: str, opts: dict
    ) -> list[dict]:
        """
        Generate a validity rule from logicalTypeOptions format on a string field.

        The format value selects the check, e.g. *email* generates *is_valid_email*. A format without a
        matching check is skipped with a warning.
        """
        format_value = opts['format']
        function = _CHECK_FUNCTIONS_BY_STRING_FORMAT.get(format_value) if isinstance(format_value, str) else None
        if function is None:
            logger.warning(
                f"Format '{sanitize_for_logging(str(format_value))}' isn't supported for string field "
                f"'{sanitize_for_logging(column)}'; skipping it. "
                f"Supported formats: {', '.join(_CHECK_FUNCTIONS_BY_STRING_FORMAT)}."
            )
            return []

        return [
            {
                "check": {"function": function, "arguments": {"column": column}},
                "name": f"{field_metadata['field']}_valid_{format_value}_format",
                "criticality": criticality,
                "user_metadata": {
                    **field_metadata,
                    "dimension": "validity",
                    "rule_type": "predefined",
                },
            }
        ]

    def _process_text_rules_for_schema(
        self, schema_obj: SchemaObject, schema_name: str, odcs: OpenDataContractStandard
    ) -> list[dict]:
        """Process text-based quality rules from ODCS schema using LLM."""
        if not self.llm_engine:
            return []

        rules: list[dict] = []

        contract_metadata = {
            "contract_id": odcs.id or "unknown",
            "contract_version": odcs.version or "unknown",
            "odcs_version": odcs.apiVersion or "unknown",
        }

        schema_info_json = self._build_schema_info_from_model(schema_obj)

        # Process property-level text rules
        for prop in schema_obj.properties or []:
            if prop.quality:
                property_text_rules = self._process_text_rules_for_property(
                    prop, schema_info_json, schema_name, contract_metadata
                )
                rules.extend(property_text_rules)

        # Process schema-level text rules
        if schema_obj.quality:
            schema_text_rules = self._process_text_rules_for_schema_level(
                schema_obj.quality, schema_info_json, schema_name, contract_metadata
            )
            rules.extend(schema_text_rules)

        return rules

    def _process_text_rules_for_property(
        self, prop: SchemaProperty, schema_info_json: str, schema_name: str, contract_metadata: dict
    ) -> list[dict]:
        """Process text rules for a property using LLM."""
        if not self.llm_engine:
            return []

        rules = []
        for quality_rule in prop.quality or []:
            if self._is_handled_by(quality_rule, _QualityHandler.TEXT):
                logger.info(f"Processing text rule for property '{prop.name}': {quality_rule.description}")

                prediction = self.llm_engine.detect_business_rules_with_llm(
                    user_input=quality_rule.description or "", schema_info=schema_info_json
                )

                llm_rules_json = prediction.quality_rules
                llm_rules = json.loads(llm_rules_json) if isinstance(llm_rules_json, str) else llm_rules_json

                for rule in llm_rules:
                    rule["user_metadata"] = {
                        **contract_metadata,
                        **rule.get("user_metadata", {}),
                        "schema": schema_name,
                        "field": prop.name,
                        "rule_type": "text_llm",
                        "text_expectation": quality_rule.description,
                    }
                    rules.append(rule)

        return rules

    def _process_text_rules_for_schema_level(
        self, quality_list: list[DataQuality] | None, schema_info_json: str, schema_name: str, contract_metadata: dict
    ) -> list[dict]:
        """Process schema-level text rules using LLM."""
        if not self.llm_engine:
            return []

        rules = []
        for quality_rule in quality_list or []:
            if self._is_handled_by(quality_rule, _QualityHandler.TEXT):
                logger.info(f"Processing text rule for schema '{schema_name}': {quality_rule.description}")

                prediction = self.llm_engine.detect_business_rules_with_llm(
                    user_input=quality_rule.description or "", schema_info=schema_info_json
                )

                llm_rules_json = prediction.quality_rules
                llm_rules = json.loads(llm_rules_json) if isinstance(llm_rules_json, str) else llm_rules_json

                for rule in llm_rules:
                    rule["user_metadata"] = {
                        **contract_metadata,
                        **rule.get("user_metadata", {}),
                        "schema": schema_name,
                        "rule_type": "text_llm",
                        "text_expectation": quality_rule.description,
                    }
                    rules.append(rule)

        return rules

    def _build_schema_info_from_model(self, schema_obj: SchemaObject) -> str:
        """
        Build schema information from ODCS schema object for LLM context.

        Returns JSON string with schema structure for LLM processing.
        """
        columns = []

        schema_name_for_log = schema_obj.name or "unknown"

        def _extract_columns(props: list[SchemaProperty] | None, prefix: str = "") -> None:
            """Recursively extract column information from properties."""
            for prop in props or []:
                if not prop.name:
                    logger.warning(
                        f"Schema '{schema_name_for_log}' has a field with no 'name'; no rules will be generated from its text expectations. Set the 'name' attribute on every property in the contract schema."
                    )
                    continue

                column_path = f"{prefix}.{prop.name}" if prefix else prop.name
                col_info = {
                    "name": column_path,
                    "type": prop.logicalType,
                }
                if prop.description:
                    col_info["description"] = prop.description
                columns.append(col_info)

                # Recursively process nested properties
                if prop.logicalType == 'object' and hasattr(prop, 'properties') and prop.properties:
                    _extract_columns(prop.properties, column_path)

        _extract_columns(schema_obj.properties)

        schema_info = {"name": schema_obj.name, "columns": columns}

        return json.dumps(schema_info)

    def _process_explicit_rules_for_schema(
        self,
        schema_obj: SchemaObject,
        schema_name: str,
        odcs: OpenDataContractStandard,
        criticality: SeverityCriticalityResolver,
    ) -> list[dict]:
        """Process explicitly defined DQX quality rules from ODCS schema."""
        rules = []

        # Process property-level explicit rules
        for prop in schema_obj.properties or []:
            if prop.quality:
                rules.extend(self._extract_property_explicit_rules(prop, schema_name, odcs, criticality))

        # Process schema-level explicit rules
        if schema_obj.quality:
            rules.extend(self._extract_schema_explicit_rules(schema_obj.quality, schema_name, odcs, criticality))

        return rules

    def _extract_property_explicit_rules(
        self,
        prop: SchemaProperty,
        schema_name: str,
        odcs: OpenDataContractStandard,
        criticality: SeverityCriticalityResolver,
    ) -> list[dict]:
        """Extract explicit DQX rules from property quality definitions."""
        rules: list[dict] = []

        if prop.quality is None:
            return rules

        for quality_rule in prop.quality:
            if self._is_handled_by(quality_rule, _QualityHandler.EXPLICIT):
                rule = self._build_explicit_rule_from_quality(quality_rule, prop.name, schema_name, odcs, criticality)
                if rule:
                    rules.append(rule)
        return rules

    def _extract_schema_explicit_rules(
        self,
        quality_list: list[DataQuality],
        schema_name: str,
        odcs: OpenDataContractStandard,
        criticality: SeverityCriticalityResolver,
    ) -> list[dict]:
        """Extract explicit DQX rules from schema quality definitions."""
        rules = []
        for quality_rule in quality_list:
            if self._is_handled_by(quality_rule, _QualityHandler.EXPLICIT):
                rule = self._build_explicit_rule_from_quality(quality_rule, None, schema_name, odcs, criticality)
                if rule:
                    rules.append(rule)
        return rules

    def _log_skipped_quality(
        self, odcs: OpenDataContractStandard, process_text_rules: bool, process_library_rules: bool
    ) -> None:
        """Log a warning for each quality entry that does not become a rule, and one info line per opt-out."""
        opted_out = {
            handler
            for handler, enabled in (
                (_QualityHandler.LIBRARY, process_library_rules),
                (_QualityHandler.TEXT, process_text_rules),
            )
            if not enabled
        }
        opted_out_counts: Counter[_QualityHandler] = Counter()
        for location, quality_rule in _quality_entries(odcs):
            handling = self._quality_handling(quality_rule)
            if handling.handler in opted_out:
                opted_out_counts[handling.handler] += 1
            elif location.is_nested:
                self._warn_skipped(location, quality_rule, SkipReason.NESTED_PROPERTY_UNSUPPORTED)
            elif handling.skip_reason:
                self._warn_skipped(location, quality_rule, handling.skip_reason)
        for handler, count in opted_out_counts.items():
            logger.info(f"process_{handler.value}_rules is False; skipped {handler.value} quality entries: {count}.")

    @staticmethod
    def _warn_skipped(location: _QualityLocation, quality_rule: DataQuality, reason: SkipReason) -> None:
        """Log a warning that a quality entry does not become a rule."""
        entry = (
            f"type '{sanitize_for_logging(str(quality_rule.type))}' quality entry"
            if quality_rule.type is not None
            else "quality entry with no type"
        )
        logger.warning(
            f"Skipping {entry} on {location.describe()} "
            f"(description: '{_logged_description(quality_rule.description)}'): {reason.message(quality_rule)}."
        )

    def _is_handled_by(self, quality_rule: DataQuality, handler: _QualityHandler) -> bool:
        """Whether the quality entry becomes rules through the given processor."""
        return self._quality_handling(quality_rule) == _QualityHandling(handler)

    def _quality_handling(self, quality_rule: DataQuality) -> _QualityHandling:
        """Decide which processor turns a quality entry into rules, and why it is skipped if none can."""
        if is_library_entry(quality_rule):
            return _QualityHandling(_QualityHandler.LIBRARY)
        if quality_rule.type == "text":
            return self._text_handling(quality_rule)
        if quality_rule.type == "custom":
            return self._custom_handling(quality_rule)
        if quality_rule.type == "sql":
            return _QualityHandling(None, SkipReason.SQL_UNSUPPORTED)
        if quality_rule.type is None:
            return _QualityHandling(None, SkipReason.TYPE_MISSING)
        return _QualityHandling(None, SkipReason.TYPE_UNSUPPORTED)

    def _text_handling(self, quality_rule: DataQuality) -> _QualityHandling:
        """Decide how a type: text entry is handled."""
        if not self.llm_engine:
            return _QualityHandling(_QualityHandler.TEXT, SkipReason.TEXT_NO_LLM_ENGINE)
        if not quality_rule.description:
            return _QualityHandling(_QualityHandler.TEXT, SkipReason.TEXT_NO_DESCRIPTION)
        return _QualityHandling(_QualityHandler.TEXT)

    @staticmethod
    def _custom_handling(quality_rule: DataQuality) -> _QualityHandling:
        """Decide how a type: custom entry is handled."""
        if DataContractRulesGenerator._is_dqx_explicit_rule(quality_rule):
            return _QualityHandling(_QualityHandler.EXPLICIT)
        if quality_rule.engine is None:
            return _QualityHandling(None, SkipReason.CUSTOM_NO_ENGINE)
        if quality_rule.engine != "dqx":
            return _QualityHandling(None, SkipReason.CUSTOM_ENGINE_UNSUPPORTED)
        return _QualityHandling(None, SkipReason.CUSTOM_NO_CHECK)

    @staticmethod
    def _is_dqx_explicit_rule(quality_rule: DataQuality) -> bool:
        """Check if a quality rule is a DQX explicit rule with implementation.

        In ODCS v3.x, implementation is always a dict when loaded directly.
        """
        if quality_rule.type != 'custom' or quality_rule.engine != 'dqx':
            return False
        if not hasattr(quality_rule, 'implementation') or not quality_rule.implementation:
            return False
        impl = quality_rule.implementation
        # impl is always a dict in ODCS v3.x
        return isinstance(impl, dict) and 'check' in impl

    def _build_explicit_rule_from_quality(
        self,
        quality_rule: DataQuality,
        property_name: str | None,
        schema_name: str,
        odcs: OpenDataContractStandard,
        criticality: SeverityCriticalityResolver,
    ) -> dict | None:
        """Build a DQX rule from a quality rule's implementation."""
        return self._build_explicit_rule_from_implementation(
            quality_rule.implementation,
            property_name,
            schema_name,
            odcs,
            criticality,
            quality_rule=quality_rule,
        )

    def _build_explicit_rule_from_implementation(
        self,
        impl: str | dict[str, Any] | None,
        property_name: str | None,
        schema_name: str,
        odcs: OpenDataContractStandard,
        criticality: SeverityCriticalityResolver,
        quality_rule: DataQuality | None = None,
    ) -> dict | None:
        """Build a DQX rule from an explicit implementation in the contract.

        The rule's criticality is *implementation.criticality* when set, else the entry's mapped ODCS *severity*,
        else the default criticality.

        Raises ODCSContractError if the implementation structure is invalid, or if the entry's *severity* is
        not in the severity mapping and *implementation.criticality* is not set.
        """
        try:
            check, name, impl_criticality, filter_rule = self._extract_impl_attributes(impl)
            if check is None:
                logger.warning("Implementation missing 'check' attribute, skipping rule")
                return None
            filter_rule = filter_rule or self._quality_row_filter(quality_rule)
            severity = quality_rule.severity if quality_rule is not None else None

            return self._build_rule_dict(
                check,
                name,
                criticality.resolve(severity, name, impl_criticality),
                filter_rule,
                schema_name,
                property_name,
                odcs,
                quality_rule,
            )
        except (AttributeError, KeyError, TypeError) as e:
            # Malformed contract structure - fail fast
            raise ODCSContractError(
                f"Invalid explicit rule implementation structure in schema '{schema_name}': {e}"
            ) from e

    def _extract_impl_attributes(self, impl: str | dict[str, Any] | None):
        """Extract check, name, criticality (None when not set) and filter from implementation dict.

        In ODCS v3.x, implementation is always a dict when loaded directly.
        """
        if not impl or not isinstance(impl, dict):
            raise TypeError(
                f"Unexpected implementation type: {type(impl).__name__}. "
                f"Expected dict, which is the standard format for ODCS v3.x implementations."
            )
        check = impl.get("check")
        name = impl.get("name", "unnamed_rule")
        criticality: str | None = impl.get("criticality")
        filter_rule: str | None = impl.get("filter")
        return check, name, criticality, filter_rule

    # Provenance keys this generator owns. Contract-authored metadata may add
    # tags but must never overwrite these, or downstream consumers that filter
    # on provenance (which contract a rule came from, which schema/field) would
    # be reading attacker- or typo-controlled values.
    _PROVENANCE_METADATA_KEYS: frozenset[str] = frozenset(
        {"contract_id", "contract_version", "odcs_version", "schema", "rule_type", "field"}
    )
    _ROW_FILTER_PROPERTY_KEYS: frozenset[str] = frozenset({"row_filter", "rowFilter"})
    # Accept both legacy ODCS ``steward`` and preferred ``owner`` customProperty keys.
    _OWNER_PROPERTY_KEYS: frozenset[str] = frozenset({"steward", "owner"})
    # ODCS team roles that imply ownership of generated rules (legacy steward roles kept).
    _OWNER_TEAM_ROLES: frozenset[str] = frozenset({"steward", "data steward", "owner"})

    @classmethod
    def _quality_row_filter(cls, quality_rule: DataQuality | None) -> str | None:
        """Read an operational row filter from ODCS custom properties.

        ``implementation.filter`` remains authoritative. This fallback lets
        contracts carry the filter through the standard ODCS extension point.
        """
        if quality_rule is None:
            return None
        for custom_property in quality_rule.customProperties or []:
            key = getattr(custom_property, "property", None)
            value = getattr(custom_property, "value", None)
            normalized_key = key.strip() if isinstance(key, str) else None
            if normalized_key in cls._ROW_FILTER_PROPERTY_KEYS and isinstance(value, str) and value.strip():
                return value.strip()
        return None

    @classmethod
    def _iter_team_members(cls, odcs: OpenDataContractStandard):
        """Yield ODCS team members whether ``team`` is a list or a Team object."""
        team = getattr(odcs, "team", None)
        if team is None:
            return
        members = team if isinstance(team, list) else getattr(team, "members", None) or []
        yield from members

    @classmethod
    def _contract_owner(cls, odcs: OpenDataContractStandard) -> str | None:
        """First contract ``team`` member with an owner/steward-like role."""
        for member in cls._iter_team_members(odcs):
            role = getattr(member, "role", None)
            username = getattr(member, "username", None)
            if not isinstance(username, str) or not username.strip():
                continue
            if isinstance(role, str) and role.strip().lower() in cls._OWNER_TEAM_ROLES:
                return username.strip()
        return None

    @classmethod
    def _quality_owner(cls, quality_rule: DataQuality | None) -> str | None:
        """Per-quality owner override from customProperties (``owner`` or ``steward``)."""
        if quality_rule is None:
            return None
        for custom_property in quality_rule.customProperties or []:
            key = getattr(custom_property, "property", None)
            value = getattr(custom_property, "value", None)
            normalized_key = key.strip() if isinstance(key, str) else None
            if normalized_key in cls._OWNER_PROPERTY_KEYS and isinstance(value, str) and value.strip():
                return value.strip()
        return None

    @classmethod
    def _resolve_owner(cls, odcs: OpenDataContractStandard, quality_rule: DataQuality | None = None) -> str | None:
        return cls._quality_owner(quality_rule) or cls._contract_owner(odcs)

    @classmethod
    def _apply_contract_owners(cls, rules: list[dict], odcs: OpenDataContractStandard) -> None:
        """Fill missing top-level ``owner`` from the contract team (predefined/schema rules)."""
        default_owner = cls._contract_owner(odcs)
        if not default_owner:
            return
        for rule in rules:
            if isinstance(rule, dict) and not rule.get("owner"):
                rule["owner"] = default_owner

    @classmethod
    def _quality_metadata(cls, quality_rule: DataQuality | None) -> dict[str, str]:
        """Collect the ODCS quality fields that belong in ``user_metadata``.

        ``customProperties`` is the ODCS extension point, so it is flattened to
        ``{property: value}`` entries. The first-class ``dimension`` and
        ``description`` fields are applied afterwards, so they win over a
        same-named custom property. Provenance keys are dropped.

        Values are stringified because ``user_metadata`` is a string map;
        nested structures are JSON-encoded rather than discarded.
        """
        if quality_rule is None:
            return {}

        metadata: dict[str, str] = {}
        for custom_property in quality_rule.customProperties or []:
            key = getattr(custom_property, "property", None)
            value = getattr(custom_property, "value", None)
            if not isinstance(key, str) or not key.strip() or value is None:
                continue
            metadata[key.strip()] = json.dumps(value) if isinstance(value, (dict, list)) else str(value)

        first_class_fields = (
            ("dimension", quality_rule.dimension),
            ("description", quality_rule.description),
            ("severity", quality_rule.severity),
        )
        for key, value in first_class_fields:
            if isinstance(value, str) and value.strip():
                metadata[key] = value.strip()

        operational_keys = cls._PROVENANCE_METADATA_KEYS | cls._ROW_FILTER_PROPERTY_KEYS | cls._OWNER_PROPERTY_KEYS
        return {k: v for k, v in metadata.items() if k not in operational_keys}

    def _build_rule_dict(
        self,
        check_dict: dict,
        name: str,
        criticality: str,
        filter_rule: str | None,
        schema_name: str,
        property_name: str | None,
        odcs: OpenDataContractStandard,
        quality_rule: DataQuality | None = None,
        extra_metadata: dict[str, str] | None = None,
        message_expr: str | None = None,
    ) -> dict:
        """Build the final rule dictionary with metadata.

        *extra_metadata* (e.g. the metric keys of a library rule, including its *rule_type*) is applied
        last, so it overrides the defaults and any same-named custom property. *message_expr*, when set, replaces
        the check's default failure message.
        """
        user_metadata: dict = {
            "contract_id": odcs.id or "unknown",
            "contract_version": odcs.version or "unknown",
            "odcs_version": odcs.apiVersion or "unknown",
            "schema": schema_name,
            "rule_type": "explicit",
        }
        if property_name:
            user_metadata["field"] = property_name
        user_metadata.update(self._quality_metadata(quality_rule))
        user_metadata.update(extra_metadata or {})

        rule = {
            "check": check_dict,
            "name": name,
            "criticality": criticality,
            "user_metadata": user_metadata,
        }
        if filter_rule:
            rule["filter"] = filter_rule
        if message_expr:
            rule["message_expr"] = message_expr
        owner = self._resolve_owner(odcs, quality_rule)
        if owner:
            rule["owner"] = owner
        return rule

    def _process_library_rules_for_schema(
        self,
        schema_obj: SchemaObject,
        schema_name: str,
        odcs: OpenDataContractStandard,
        criticality: SeverityCriticalityResolver,
        taken_names: set[str],
    ) -> list[dict]:
        """Generate rules from the ODCS type: library quality metric entries of a schema.

        The mapping itself lives in *library_metrics*; each rule is assembled by *_build_rule_dict*, so
        library rules get the same provenance, owner, row filter and customProperties handling as
        explicit rules. Library rule names are suffixed where they would repeat a name in *taken_names*
        (the rules already generated for the contract).
        """

        def build_rule(
            check: dict, name: str, entry: DataQuality, property_name: str | None, metric_metadata: dict[str, str]
        ) -> dict:
            return self._build_rule_dict(
                check,
                name,
                criticality.resolve(entry.severity, name),
                self._quality_row_filter(entry),
                schema_name,
                property_name,
                odcs,
                entry,
                extra_metadata=metric_metadata,
            )

        return LibraryMetricRulesBuilder(
            build_rule, lambda entry: self._is_handled_by(entry, _QualityHandler.LIBRARY)
        ).build_for_schema(schema_obj, schema_name, taken_names)

    def _process_sla_rules(
        self, odcs: OpenDataContractStandard, default_criticality: str, existing_rules: list[dict], mode: str
    ) -> list[dict]:
        """Generate rules from the contract's slaProperties, named so they don't repeat a name in *existing_rules*."""

        def build_rule(
            check: dict,
            name: str,
            schema_name: str,
            field: str,
            sla_metadata: dict[str, str],
            message_expr: str | None,
        ) -> dict:
            return self._build_rule_dict(
                check,
                name,
                default_criticality,
                None,
                schema_name,
                field,
                odcs,
                extra_metadata=sla_metadata,
                message_expr=message_expr,
            )

        rules = SlaRulesBuilder(build_rule, self._column_for_path).build(odcs, mode)
        return with_unique_names(rules, {rule["name"] for rule in existing_rules if rule.get("name")})
