import datetime
import math
import re
import sys
import warnings
import ipaddress
import uuid
from dataclasses import dataclass
from decimal import Decimal
from functools import lru_cache, reduce
from importlib.resources import files
from collections.abc import Callable, Sequence
from enum import Enum
from itertools import zip_longest
import operator as py_operator
from typing import Any, NamedTuple, cast
import pandas as pd  # type: ignore[import-untyped]
import pyspark.sql.functions as F
from pyspark.sql import types
from pyspark.sql import Column, DataFrame, SparkSession
from pyspark.sql.window import Window

from databricks.labs.dqx.fuzzy_matching import (
    VECTOR_MATCH_MIN_DBR_VERSION,
    FuzzyMatcher,
    FuzzyMatchOptions,
    build_fuzzy_matcher,
    match_best_reference_rows,
    uses_vector_matching,
)
from databricks.labs.dqx.profiling_utils import median_absolute_deviation_bounds_df
from databricks.labs.dqx.rule import (
    not_for_array_paths,
    not_supported_in_streaming,
    register_for_original_columns_preselection,
    register_rule,
    requires_dbr_version,
    row_preserving,
)
from databricks.labs.dqx.utils import (
    get_column_name_or_alias,
    is_spark_column,
    is_sql_query_safe,
    safe_filter_expr,
    normalize_col_str,
    normalize_column_expr,
    quote_column_name,
    unquote_column_name,
    get_columns_as_strings,
    get_template_placeholders,
    replace_template,
    to_lowercase,
)
from databricks.labs.dqx.errors import (
    InvalidCheckError,
    MissingParameterError,
    MissingResourceError,
    InvalidParameterError,
    UnsafeSqlQueryError,
)

ReferenceDataFrameCache = dict[tuple[str, str], DataFrame]
SQL_QUERY_MULTIPLE_ROWS_ERROR = (
    "Dataset-level sql_query without merge_columns must return exactly one row. "
    "Provide merge_columns for row-level checks or aggregate the query to a single row."
)
_FLOAT_NOISE_THRESHOLD = 1e-9
_VALUES_DISTRIBUTION = dict[bool, float] | dict[str, float] | dict[int, float] | dict[datetime.date, float]
_REFERENCE_VALUE_COLUMN = "__dqx_reference_value"

_IPV4_OCTET = r"(25[0-5]|2[0-4]\d|1\d{2}|[1-9]?\d)"
_IPV4_CIDR_SUFFIX = r"(3[0-2]|[12]?\d)"
# Unanchored dotted-quad body, shared by the IPV4_ADDRESS and IPV4_CIDR_BLOCK patterns so each can
# apply its own \A...\z anchors without one deriving from the other's (already-anchored) value.
_IPV4_ADDRESS_BODY = rf"{_IPV4_OCTET}\.{_IPV4_OCTET}\.{_IPV4_OCTET}\.{_IPV4_OCTET}"
IPV4_MAX_OCTET_COUNT = 4
IPV4_BIT_LENGTH = 32
_VALID_STRING_CASES = {"upper", "lower", "title", "sentence"}

# Email helpers (RFC 5322 §3.2.3, §3.2.4 + RFC 5321 §4.1.3, §4.5.3.1).
_EMAIL_ATEXT = r"[A-Za-z0-9!#$%&'*+/=?^_`{|}~-]"
_EMAIL_DOMAIN_LABEL = r"[A-Za-z0-9](?:[A-Za-z0-9-]{0,61}[A-Za-z0-9])?"
_EMAIL_QTEXT = r"[\x21\x23-\x5B\x5D-\x7E]"  # printable ASCII except '"' (0x22) and '\' (0x5C)
_EMAIL_QPAIR = r"\\[\x09\x20-\x7E]"  # quoted-pair: '\' + VCHAR or WSP; valid only inside a quoted part

# URL helpers (RFC 3986 absolute-URI grammar). Every repetition below is over alternatives whose first
# characters are disjoint ('%' starts only pct-encoded, '/' only a new path segment), so matching is
# deterministic and there is no catastrophic backtracking; ReDoS-safe.
_URL_SCHEME = r"[A-Za-z][A-Za-z0-9+.\-]*"  # RFC 3986 §3.1
_URL_PCT_ENCODED = r"%[0-9A-Fa-f]{2}"  # RFC 3986 §2.1
_URL_UNRESERVED_SUB_DELIMS = r"[A-Za-z0-9\-._~!$&'()*+,;=]"  # unreserved (§2.3) + sub-delims (§2.2)
_URL_USERINFO = rf"(?:{_URL_UNRESERVED_SUB_DELIMS}|{_URL_PCT_ENCODED}|:)*"  # §3.2.1
# reg-name (§3.2.2) also covers IPv4address, since digits and '.' are unreserved.
_URL_HOST = rf"(?:\[[A-Fa-f0-9:.]+\]|(?:{_URL_UNRESERVED_SUB_DELIMS}|{_URL_PCT_ENCODED})*)"
_URL_AUTHORITY = rf"(?:{_URL_USERINFO}@)?{_URL_HOST}(?::\d*)?"  # §3.2
_URL_PCHAR = rf"(?:{_URL_UNRESERVED_SUB_DELIMS}|{_URL_PCT_ENCODED}|[:@])"  # §3.3
_URL_PATH_ABEMPTY = rf"(?:/{_URL_PCHAR}*)*"  # §3.3; each iteration consumes at least the '/'
# path-absolute ("/" with an optional non-empty first segment, e.g. "/" or "/a/b"), path-rootless
# ("a/b"), or path-empty. The two alternatives keep the leading-slash case (which may be followed by
# no segment) distinct from the rootless case (which requires a non-empty first segment); their first
# characters are disjoint ('/' is not a pchar), so this stays unambiguous and ReDoS-safe.
_URL_PATH_NO_AUTHORITY = rf"(?:/(?:{_URL_PCHAR}+{_URL_PATH_ABEMPTY})?|{_URL_PCHAR}+{_URL_PATH_ABEMPTY})?"
_URL_QUERY_OR_FRAGMENT = rf"(?:{_URL_PCHAR}|[/?])*"  # §3.4, §3.5

# Curated aggregate functions for data quality checks
# These are univariate (single-column) aggregate functions suitable for DQ monitoring
# Maps function names to human-readable display names for error messages
CURATED_AGGR_FUNCTIONS = {
    "count": "Count",
    "sum": "Sum",
    "avg": "Average",
    "min": "Min",
    "max": "Max",
    "count_distinct": "Distinct count",
    "approx_count_distinct": "Approximate distinct count",
    "count_if": "Conditional count",
    "stddev": "Standard deviation",
    "stddev_pop": "Population standard deviation",
    "stddev_samp": "Sample standard deviation",
    "variance": "Variance",
    "var_pop": "Population variance",
    "var_samp": "Sample variance",
    "median": "Median",
    "mode": "Mode",
    "skewness": "Skewness",
    "kurtosis": "Kurtosis",
    "percentile": "Percentile",
    "approx_percentile": "Approximate percentile",
}

# Aggregate functions incompatible with Spark window functions
# These require two-stage aggregation (groupBy + join) instead of window functions when used with group_by
# Spark limitation: DISTINCT operations are not supported in window functions
WINDOW_INCOMPATIBLE_AGGREGATES = {
    "count_distinct",  # DISTINCT_WINDOW_FUNCTION_UNSUPPORTED error
    # Future: Add other aggregates that don't work with windows (e.g., collect_set with DISTINCT)
}

_IS_IN_DISTRIBUTION_SUPPORTED_KEY_TYPES: tuple[type, ...] = (bool, str, int, datetime.date)
# Compatibility mapping: each supported Spark column type maps to the single Python type that
# distribution keys must have to be compared against it. Note bool is intentionally distinct
# from int here — Spark BooleanType and integer types are not interchangeable.
_IS_IN_DISTRIBUTION_SPARK_TO_PYTHON_TYPE: dict[type, type] = {
    types.BooleanType: bool,
    types.StringType: str,
    types.CharType: str,
    types.ByteType: int,
    types.ShortType: int,
    types.IntegerType: int,
    types.LongType: int,
    types.DateType: datetime.date,
}
IS_IN_DISTRIBUTION_SUPPORTED_SPARK_TYPES: tuple[type, ...] = tuple(_IS_IN_DISTRIBUTION_SPARK_TO_PYTHON_TYPE.keys())


class _AggregateColumn(NamedTuple):
    """Normalized aggregate column metadata."""

    normalized_name: str
    display_name: str
    expression: Column


@dataclass(frozen=True)
class _ForeignKeyColumns:
    """Resolved expressions and display names used by a foreign-key check."""

    source_name: str
    source_display: str
    source_expression: Column
    source_display_expression: Column
    reference_name: str
    reference_display: str
    reference_expression: Column
    reference_cache_key: str | None
    not_null_condition: Column


class DQPattern(Enum):
    """Enum class to represent DQ patterns used to match data in columns."""

    # Anchored with \A...\z (Java regex, used by Spark rlike), NOT ^...$: in Java $ also matches
    # just before a final line terminator, so a value with a trailing newline would pass. \z is the
    # absolute end of input, so "1.2.3.4\n" is correctly rejected. See issue #1440.
    IPV4_ADDRESS = rf"\A{_IPV4_ADDRESS_BODY}\z"
    IPV4_CIDR_BLOCK = rf"\A{_IPV4_ADDRESS_BODY}/{_IPV4_CIDR_SUFFIX}\z"
    # RFC 5322 pragmatic subset: dot-atom or quoted-string local part, dot-atom or
    # IP-literal domain, with RFC 5321 length caps (local ≤ 64, total ≤ 254).
    # Excludes CFWS, obsolete grammar, and SMTPUTF8/IDN. ReDoS-safe.
    # \A...\z anchors (not ^...$) so a trailing newline is rejected under Java regex - see IPV4_ADDRESS.
    EMAIL_ADDRESS = (
        rf"\A(?=.{{1,254}}\z)"
        # Local part: dot-atom or quoted-string limited to 64-characters
        rf"(?=[^@]{{1,64}}@)"
        rf"(?:"
        rf"{_EMAIL_ATEXT}+(?:\.{_EMAIL_ATEXT}+)*"
        rf'|"(?:{_EMAIL_QTEXT}|{_EMAIL_QPAIR})*"'
        rf")"
        rf"@"
        # Domain: LDH hostname with alphabetic TLD, or IP-literal
        rf"(?:"
        rf"(?:{_EMAIL_DOMAIN_LABEL}\.)+[A-Za-z]{{2,63}}"
        rf"|\[(?:{_IPV4_OCTET}(?:\.{_IPV4_OCTET}){{3}}|IPv6:[A-Fa-f0-9:]+)\]"
        rf")"
        rf"\z"
    )

    # US Social Security Number AAA-GG-SSSS: the separator (hyphen, single space, or
    # none) must be consistent via backreference \1. Excludes invalid ranges - area
    # 000/666/9xx (9xx covers ITINs), group 00, serial 0000. Anchored, fixed-width; ReDoS-safe.
    SSN_US = r"\A(?!000|666|9\d{2})\d{3}([- ]?)(?!00)\d{2}\1(?!0000)\d{4}\z"
    # UK National Insurance Number: two-letter prefix, six digits, and an A-D
    # suffix. Exclude prefixes that HMRC does not allocate.
    NINO_GB = r"\A(?!(?:BG|GB|KN|NK|NT|TN|ZZ))(?!(?:[DFIQUV]))[A-Z](?![DFIOQUV])[A-Z] ?\d{2} ?\d{2} ?\d{2} ?[ABCD]\z"
    # Indian Permanent Account Number (PAN): three letters, a holder-type letter,
    # another letter, four digits, and a final letter.
    PAN_IN = r"\A[A-Z]{3}[ABCFGHJLPT][A-Z]\d{4}[A-Z]\z"

    # RFC 3986 §4.3 absolute-URI: scheme ":" hier-part [ "?" query ] [ "#" fragment ]. A scheme is
    # required, so relative references ("/path", "example.com") are rejected. Any syntactically valid
    # scheme is accepted, which includes non-network schemes such as "javascript:" and "data:" - this
    # validates URL *syntax*, not safety. Note that RFC 3986 permits an empty host ("file:///path"),
    # so host presence is not enforced here.
    # \A...\z anchors (not ^...$) so a trailing newline is rejected under Java regex - see IPV4_ADDRESS.
    URL = (
        rf"\A{_URL_SCHEME}:"
        rf"(?://{_URL_AUTHORITY}{_URL_PATH_ABEMPTY}|{_URL_PATH_NO_AUTHORITY})"
        rf"(?:\?{_URL_QUERY_OR_FRAGMENT})?"
        rf"(?:#{_URL_QUERY_OR_FRAGMENT})?"
        rf"\z"
    )

    # Canonical UUID form per RFC 9562: 8-4-4-4-12 hex groups. UUID validates the shape
    # only, so RFC-defined Nil/Max sentinels and legacy variant GUIDs pass; UUID_STRICT
    # also pins the version nibble to 1-8 and variant bits to 8/9/a/b. Anchored, fixed-width; ReDoS-safe.
    UUID = r"\A[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{4}-[0-9A-Fa-f]{12}\z"
    UUID_STRICT = r"\A[0-9A-Fa-f]{8}-[0-9A-Fa-f]{4}-[1-8][0-9A-Fa-f]{3}-[89ABab][0-9A-Fa-f]{3}-[0-9A-Fa-f]{12}\z"

    # Plain or exponent number: optional sign, digits with an optional decimal point ("1", "1.", "1.25", ".5"),
    # and an optional exponent ("1.5e3", "1.0E-4"). Groups: 1 integer digits, 2 fraction digits, 3 exponent.
    # No surrounding whitespace. Anchored; ReDoS-safe.
    DECIMAL_NUMBER = r"\A[+-]?(?=\.?\d)(\d*)(?:\.(\d*))?(?:[eE]([+-]?\d+))?\z"


# ISO 3166 alpha-2 country code -> SSN / national-id validation pattern. Extension
# point for additional countries: add a new DQPattern member and map its ISO 3166
# alpha-2 code here.
_NATIONAL_ID_PATTERNS_BY_COUNTRY: dict[str, DQPattern] = {
    "US": DQPattern.SSN_US,
    "GB": DQPattern.NINO_GB,
    "IN": DQPattern.PAN_IN,
}


def _pattern_for_python_re(pattern: DQPattern) -> str:
    """Return a *DQPattern* value usable with Python's *re* module.

    *DQPattern* values are Java regular expressions (consumed by Spark *rlike*), where the absolute
    end-of-input anchor is *\\z*. Python's *re* does not understand *\\z* (it raises *bad escape*) and
    spells the same anchor *\\Z*. The start anchor *\\A* is identical in both engines. Translating only
    the end anchor keeps a single source of truth for each pattern while letting *re* validate scalar
    arguments (e.g. a *cidr_block* string) with the same shape Spark applies to column values.
    """
    return pattern.value.replace(r"\z", r"\Z")


def make_condition(condition: Column, message: Column | str, alias: str) -> Column:
    """Helper function to create a condition column.

    Args:
        condition: condition expression.
            - Pass the check if the condition evaluates to False
            - Fail the check if condition evaluates to True
        message: message to output - it could be either *Column* object, or string constant
        alias: name for the resulting column

    Returns:
        an instance of *Column* type, that either returns string if condition is evaluated to *true*,
        or *null* if condition is evaluated to *false*
    """
    if isinstance(message, str):
        msg_col = F.lit(message)
    else:
        msg_col = message

    return (F.when(condition, msg_col).otherwise(F.lit(None).cast("string"))).alias(_cleanup_alias_name(alias))


def _make_condition_handling_nulls(
    allow_nulls: bool,
    condition: Column,
    message: Column,
    col_expr: Column,
    col_expr_str: str,
    col_str_norm: str,
    alias_suffix: str,
    priority_failures: list[tuple[Column, Column]] | None = None,
) -> Column:
    """Build a check condition column, optionally failing on null values.

    Spark's null semantics make comparisons involving null evaluate to null, so null values pass
    comparison checks by default. Checks exposing an *allow_nulls* argument use this helper to
    also fail on null values (with a dedicated message and adjusted alias) when *allow_nulls*
    is False.

    Args:
        allow_nulls: whether null values should pass the check
        condition: condition expression that evaluates to true when the check fails
        message: message to output when the condition fails
        col_expr: column expression being checked
        col_expr_str: string representation of the column expression, used in messages
        col_str_norm: normalized column name, used to build the result alias
        alias_suffix: suffix describing the failure, used to build the result alias
        priority_failures: optional *(condition, message)* pairs that fail the row whatever *allow_nulls* is,
            and whose message is reported before the null value message; the first matching pair wins

    Returns:
        Column object for condition
    """
    if allow_nulls:
        alias = f"{col_str_norm}_{alias_suffix}"
    else:
        condition = col_expr.isNull() | condition
        message = F.when(col_expr.isNull(), F.lit(f"Column '{col_expr_str}' value is null")).otherwise(message)
        alias = f"{col_str_norm}_is_null_or_{alias_suffix}"

    for failure_condition, failure_message in reversed(priority_failures or []):
        condition = failure_condition | condition
        message = F.when(failure_condition, failure_message).otherwise(message)

    return make_condition(condition, message, alias)


def _matches_pattern(column: str | Column, pattern: DQPattern) -> Column:
    """Checks whether the values in the input column match a given pattern.

    Args:
        column: column to check; can be a string column name or a column expression
        pattern: pattern to match against

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    condition = _does_not_match_pattern(col_expr, pattern)
    final_condition = F.when(col_expr.isNotNull(), condition).otherwise(F.lit(None))

    condition_str = f"' in Column '{col_expr_str}' does not match pattern '{pattern.name}'"

    return make_condition(
        final_condition,
        F.concat_ws("", F.lit("Value '"), col_expr.cast("string"), F.lit(condition_str)),
        f"{col_str_norm}_does_not_match_pattern_{pattern.name.lower()}",
    )


@register_rule("row")
def is_not_null_and_not_empty(column: str | Column, trim_strings: bool | None = False) -> Column:
    """Checks whether the values in the input column are not null and not empty.

    Args:
        column: column to check; can be a string column name or a column expression
        trim_strings: boolean flag to trim spaces from strings

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if trim_strings:
        col_expr = F.trim(col_expr).alias(col_str_norm)
    condition = col_expr.isNull() | (col_expr.cast("string").isNull() | (col_expr.cast("string") == F.lit("")))
    return make_condition(
        condition, f"Column '{col_expr_str}' value is null or empty", f"{col_str_norm}_is_null_or_empty"
    )


@register_rule("row")
def is_not_empty(column: str | Column, trim_strings: bool | None = False) -> Column:
    """Checks whether the values in the input column are not empty (but may be null).

    Args:
        column: column to check; can be a string column name or a column expression
        trim_strings: boolean flag to trim spaces from strings

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if trim_strings:
        col_expr = F.trim(col_expr).alias(col_str_norm)
    condition = col_expr.cast("string") == F.lit("")
    return make_condition(condition, f"Column '{col_expr_str}' value is empty", f"{col_str_norm}_is_empty")


@register_rule("row")
def is_not_null(column: str | Column) -> Column:
    """Checks whether the values in the input column are not null.

    Args:
        column: column to check; can be a string column name or a column expression

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    return make_condition(col_expr.isNull(), f"Column '{col_expr_str}' value is null", f"{col_str_norm}_is_null")


@register_rule("row")
def is_null(column: str | Column) -> Column:
    """Checks whether the values in the input column are null.

    Args:
        column: column to check; can be a string column name or a column expression

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    return make_condition(
        col_expr.isNotNull(), f"Column '{col_expr_str}' value is not null", f"{col_str_norm}_is_not_null"
    )


@register_rule("row")
def is_empty(column: str | Column, trim_strings: bool | None = False) -> Column:
    """Checks whether the values in the input column are empty (but may be null).

    Args:
        column: column to check; can be a string column name or a column expression
        trim_strings: boolean flag to trim spaces from strings

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if trim_strings:
        col_expr = F.trim(col_expr).alias(col_str_norm)
    condition = col_expr.cast("string") != F.lit("")
    return make_condition(condition, f"Column '{col_expr_str}' value is not empty", f"{col_str_norm}_is_not_empty")


@register_rule("row")
def is_null_or_empty(column: str | Column, trim_strings: bool | None = False) -> Column:
    """Checks whether the values in the input column are either null or empty.

    Args:
        column: column to check; can be a string column name or a column expression
        trim_strings: boolean flag to trim spaces from strings

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if trim_strings:
        col_expr = F.trim(col_expr).alias(col_str_norm)
    condition = col_expr.isNotNull() & (col_expr.cast("string").isNotNull() & (col_expr.cast("string") != F.lit("")))
    return make_condition(
        condition,
        f"Column '{col_expr_str}' value is not null and not empty",
        f"{col_str_norm}_is_not_null_and_not_empty",
    )


@register_rule("row")
def has_valid_string_case(column: str | Column, case: str) -> Column:
    """Checks whether string values match the requested letter case:

    * `upper` requires all alphabetic characters to be uppercase
    * `lower` requires all alphabetic characters to be lowercase
    * `title` requires the first character of each word to be uppercase; words are split on the ASCII
      space character only, so other whitespace (tabs, newlines, non-breaking spaces) is not treated
      as a word boundary. Only the first character of each word is checked; the rest is left as-is, so
      an all-uppercase word (e.g. *HELLO*) also passes.
    * `sentence` requires each segment's first non-whitespace character to be uppercase; segments are
      split on the period only. Only that first character is checked; the rest is left as-is.

    Args:
        column: column to check; can be a string column name or a column expression
        case: expected case; one of *upper*, *lower*, *title*, or *sentence*

    Returns:
        Column object for condition

    Raises:
        InvalidParameterError: If *case* is not a supported string case.
    """
    if not isinstance(case, str):
        raise InvalidParameterError(f"'case' must be a string, got {type(case)} instead.")
    if case not in _VALID_STRING_CASES:
        raise InvalidParameterError(f"'case' must be one of {sorted(_VALID_STRING_CASES)}, got '{case}'")

    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    col_expr_cast = col_expr.cast("string")

    if case == "upper":
        normalized_case = F.upper(col_expr_cast)
    elif case == "lower":
        normalized_case = F.lower(col_expr_cast)
    elif case == "title":
        # Uppercase the first character of each space-delimited word, leaving the rest unchanged.
        # Passing F.length(word) as the substring length returns from position 2 to the end.
        words = F.split(col_expr_cast, " ")
        normalized_case = F.array_join(
            F.transform(
                words,
                lambda word: F.concat(F.upper(F.substring(word, 1, 1)), F.substring(word, 2, F.length(word))),
            ),
            " ",
        )
    else:
        # Uppercase the first non-whitespace character of each period-delimited segment, preserving
        # any leading whitespace and the rest of the segment. The leading-whitespace prefix is matched
        # directly (regexp_extract of the '^\s*' run); the remainder starts right after it.
        segments = F.split(col_expr_cast, r"\.")

        def normalize_segment(segment: Column) -> Column:
            prefix = F.regexp_extract(segment, r"^(\s*)", 1)
            rest_start = F.length(prefix) + 1
            return F.concat(
                F.substring(segment, 1, F.length(prefix)),
                F.upper(F.substring(segment, rest_start, 1)),
                F.substring(segment, rest_start + 1, F.length(segment)),
            )

        normalized_case = F.array_join(F.transform(segments, normalize_segment), ".")

    # col_expr_cast != normalized_case already yields NULL for NULL input (SQL null propagation),
    # and make_condition treats NULL as a pass, so no explicit isNotNull() guard is needed.
    condition = col_expr_cast != normalized_case
    message = F.concat_ws(
        "",
        F.lit("Value '"),
        col_expr_cast,
        F.lit(f"' in Column '{col_expr_str}' does not have valid '{case}' string case"),
    )
    return make_condition(condition, message, f"{col_str_norm}_has_invalid_{case}_string_case")


def _get_limit_exprs(values: list[Any]) -> list[Column]:
    """Resolve a list of allowed/forbidden values into Spark Column expressions.

    Each value is resolved through *get_limit_expr* (which returns *Column* inputs unchanged), so the
    same conventions as the comparison checks apply: a bare string is interpreted as a **column
    expression**, a numeric string such as "3" is parsed as a number, and an ISO-date string such as
    "2024-01-01" as a date. To match a string literal, quote it (e.g. "'value'") or pass *F.lit("value")*.
    """
    return [get_limit_expr(item) for item in values]


@register_rule("row")
def is_not_null_and_is_in_list(column: str | Column, allowed: list, case_sensitive: bool = True) -> Column:
    """Checks whether the values in the input column are not null and present in the list of allowed values.
    Can optionally perform a case-insensitive comparison.
    This check is not suited for `MapType` or `StructType` columns.

    Args:
        column: column to check; can be a string column name or a column expression
        allowed: list of allowed values. Each entry is resolved like the comparison-check limits: a
            bare string is treated as a **column expression**, a numeric string such as "3" as a
            number, and an ISO-date string such as "2024-01-01" as a date. To compare against a
            string literal, quote it (e.g. "'value'") or pass *F.lit("value")*.
        case_sensitive: whether to perform a case-sensitive comparison (default: True)

    Returns:
        Column object for condition

    Raises:
        MissingParameterError: If the allowed list is not provided.
        InvalidParameterError: If the allowed parameter is not a list, or if the list is empty.
    """
    if allowed is None:
        raise MissingParameterError("allowed list is not provided.")
    if not isinstance(allowed, list):
        raise InvalidParameterError(f"allowed parameter must be a list, got {str(type(allowed))} instead.")
    if not allowed:
        raise InvalidParameterError("allowed list must not be empty.")

    allowed_cols = _get_limit_exprs(allowed)
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)

    # Apply case-insensitive transformation if needed
    if not case_sensitive:
        has_arrays = any(isinstance(item, (list, tuple)) for item in allowed if not isinstance(item, Column))
        col_expr_compare = to_lowercase(col_expr, is_array=has_arrays)
        allowed_cols_compare = [
            to_lowercase(c, is_array=isinstance(allowed[i], (list, tuple))) for i, c in enumerate(allowed_cols)
        ]
    else:
        col_expr_compare, allowed_cols_compare = col_expr, allowed_cols

    condition = col_expr.isNull() | ~col_expr_compare.isin(*allowed_cols_compare)

    return make_condition(
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            F.when(col_expr.isNull(), F.lit("null")).otherwise(col_expr.cast("string")),
            F.lit(f"' in Column '{col_expr_str}' is null or not in the allowed list: ["),
            F.concat_ws(", ", *[c.cast("string") for c in allowed_cols]),
            F.lit("]"),
        ),
        f"{col_str_norm}_is_null_or_is_not_in_the_list",
    )


@register_rule("row")
def is_in_list(column: str | Column, allowed: list, case_sensitive: bool = True) -> Column:
    """Checks whether the values in the input column are present in the list of allowed values
    (null values are allowed). Can optionally perform a case-insensitive comparison.
    This check is not suited for `MapType` or `StructType` columns.

    Note:
        This check is not suited for `MapType` or `StructType` columns. For best performance with large
        lists, use the `foreign_key` check function.

    Args:
        column: column to check; can be a string column name or a column expression
        allowed: list of allowed values. Each entry is resolved like the comparison-check limits: a
            bare string is treated as a **column expression**, a numeric string such as "3" as a
            number, and an ISO-date string such as "2024-01-01" as a date. To compare against a
            string literal, quote it (e.g. "'value'") or pass *F.lit("value")*.
        case_sensitive: whether to perform a case-sensitive comparison (default: True)

    Returns:
        Column object for condition

    Raises:
        MissingParameterError: If the allowed list is not provided.
        InvalidParameterError: If the allowed parameter is not a list.
    """
    if allowed is None:
        raise MissingParameterError("allowed list is not provided.")
    if not isinstance(allowed, list):
        raise InvalidParameterError(f"allowed parameter must be a list, got {str(type(allowed))} instead.")
    if not allowed:
        raise InvalidParameterError("allowed list must not be empty.")

    allowed_cols = _get_limit_exprs(allowed)
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)

    # Apply case-insensitive transformation if needed
    if not case_sensitive:
        has_arrays = any(isinstance(item, (list, tuple)) for item in allowed if not isinstance(item, Column))
        col_expr_compare = to_lowercase(col_expr, is_array=has_arrays)
        allowed_cols_compare = [
            to_lowercase(c, is_array=isinstance(allowed[i], (list, tuple))) for i, c in enumerate(allowed_cols)
        ]
    else:
        col_expr_compare, allowed_cols_compare = col_expr, allowed_cols

    condition = ~col_expr_compare.isin(*allowed_cols_compare)

    return make_condition(
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            F.when(col_expr.isNull(), F.lit("null")).otherwise(col_expr.cast("string")),
            F.lit(f"' in Column '{col_expr_str}' is not in the allowed list: ["),
            F.concat_ws(", ", *[c.cast("string") for c in allowed_cols]),
            F.lit("]"),
        ),
        f"{col_str_norm}_is_not_in_the_list",
    )


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def is_in_distribution(
    column: str | Column,
    distribution: _VALUES_DISTRIBUTION,
    distance: float,
    case_sensitive: bool = True,
    row_filter: str | None = None,
) -> tuple[Column, Callable]:
    """
    Check whether the discrete value distribution of the column is within a distance less than or equal to the given
    distance, compared to the given values distribution. The distance is calculated using the
    [Total variation distance of probability measures](https://en.wikipedia.org/wiki/Total_variation_distance_of_probability_measures)
    method.

    This check aims to supplement *is_in_list* at the dataset level by verifying that the column not only stays within
    the boundaries of enumerated values, but also that these values follow the expected distribution.

    Supported column types: Boolean, Char, String, Byte, Short, Integer, Long, and Date. These types have been chosen
    because they are the most suitable for representing categorical data and produce stable, well-defined distributions
    when aggregated. Floating-point types (Float, Double) are excluded because equality-based grouping is unstable due
    to precision issues; complex types (Array, Struct, Variant) are excluded because they lack a natural
    equality-based grouping semantics; and potentially large types (Binary) are excluded because they can lead to
    performance and correctness issues when used as grouping keys. For any other column type a validation error is
    raised.

    The sum of the supplied distribution values must be less than or equal to 1. The distance must also be between 0
    and 1 (inclusive).
    The distribution is not allowed to contain *None* — neither as a key nor as a value; please consider using the
    corresponding completeness functions for that purpose.
    The distribution dict is not allowed to contain *inf*, *-inf*, or *nan* among its values, nor negative values.
    The distribution dict must be homogeneous: all keys must be of the same supported primitive type (matching the
    column type). Mixing key types (e.g., a dict containing both string and integer keys) raises a validation error.
    The values distribution has no size limitation, but it is highly recommended to keep it reasonably small as the
    check is intended to be used for enumerated data.

    The actual distribution is calculated over all non-null values in the column (equivalent to
    *df.groupBy(col).count()*). *NULL* values in the checked column are skipped, so the distribution is computed over
    non-null values only.

    A sum strictly less than 1 is allowed when the intent is to check only a subset of the possible values (e.g.,
    some enumerated values are intentionally omitted from the expected distribution). To calculate the TVD properly in
    this case, the function creates an internal *residual* bucket in the expected distribution to hold the missing
    mass (1 - sum), and the actual distribution is computed with the same bucketing: all non-null column values not
    listed as explicit keys in the given distribution are aggregated into the *residual* bucket. For example, given a
    distribution of `{A: 0.5, B: 0.3}`, an internal *residual* bucket holds the remaining 0.2; the actual distribution
    is then calculated over *A*, *B*, and *residual*, where *residual* counts every non-null column value other than
    *A* and *B*. When the sum equals 1, the expected *residual* mass is 0 and any actual values not listed in the
    given distribution will contribute to the distance.

    Keys present in the given distribution but missing from the actual distribution are treated as having a count of
    0, so the distance is computed across the union of keys.
    *NOTE*: values present in the actual distribution but not listed as explicit keys in the given distribution are
    aggregated into the *residual* bucket rather than compared individually. Consider using *is_in_list* at the row
    level for checking individual values.

    Case normalisation is applied when *case_sensitive* is *False*. The same normalisation is applied to the keys of
    the given *distribution* before the check runs, so both sides are compared consistently. If two distribution keys
    collide after normalisation a validation error is raised.

    Note:
        This check is not supported for streaming DataFrames. It performs an ungrouped aggregation over the whole
        dataset to compute the actual distribution, which Structured Streaming does not allow on unbounded sources
        without a watermark and a compatible output mode. Use it on batch DataFrames only.

    Args:
        column: column to check; can be a string column name or a column expression.
        distribution: expected distribution of literal values to compare with. The dict must be homogeneous — all
            keys must be of the same supported primitive type matching the column type; values must be non-negative
            and sum to 1 or less.
        distance: max distance between the actual and given values distribution; must be between 0 and 1 (inclusive).
        case_sensitive: whether to perform a case-sensitive comparison (default: True).
        row_filter: Optional SQL expression for filtering rows before the distribution is computed. Auto-injected
            from the check filter.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for distribution violations.
            - A closure that applies the distribution check and adds the necessary condition/count columns.

    Raises:
        MissingParameterError: If the distribution or distance is not provided.
        InvalidParameterError: If the distribution parameter is not a dict or is empty; if the distribution dict
            contains a *None* key or *None* value; if the distribution values contain *inf*, *-inf*, or *nan*; if any distribution
            value is negative; if the sum of the distribution values is greater than 1; if the distance parameter
            value is not between 0 and 1 (inclusive); if the column type is not one of the supported primitive
            types; if the distribution dict is not homogeneous (contains keys of more than one type); if the
            distribution key type is not compatible with the column type (e.g. *str* keys against an integer
            column); or if two keys in the given distribution collide after case normalisation when
            *case_sensitive* is *False*.
    """
    _is_in_distribution_validate_distribution(distribution, case_sensitive)
    _is_in_distribution_validate_distance(distance)

    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)

    unique_str = uuid.uuid4().hex
    condition_col = f"__condition_{col_str_norm}_{unique_str}"
    message_col = f"__message_{col_str_norm}_{unique_str}"

    def apply(df: DataFrame, input_df: DataFrame | None = None) -> DataFrame:
        source_df = df if input_df is None else input_df
        column_type = _is_in_distribution_get_data_type(source_df, col_expr, col_expr_str)
        is_in_distribution_validate_column_key_compatibility(column_type, distribution, col_expr_str)

        filtered = source_df.filter(safe_filter_expr(row_filter)) if row_filter else source_df

        group_expr, normalized_distribution = is_in_distribution_grouping(
            col_expr, column_type, distribution, case_sensitive
        )
        per_key_aliases = [f"__cnt_{i}" for i in range(len(normalized_distribution))]
        key_lits = is_in_distribution_key_literals(normalized_distribution, column_type)

        # Single-pass conditional aggregation bounded by length of distribution:
        # one COUNT(when col == key) per expected key + one COUNT(col) for the total.
        # F.count(group_expr) natively skips nulls, matching the docstring's contract that NULLs are
        # excluded from the actual distribution. F.when(col == key, 1) also returns NULL when col
        # is NULL, so null rows contribute to neither the per-key nor the total counts.
        # This avoids groupBy(col).collect() which would pull an unbounded number of distinct
        # values to the driver on high-cardinality columns.
        aggregations = [
            F.count(F.when(group_expr == key_lit, F.lit(1))).alias(alias)
            for key_lit, alias in zip(key_lits, per_key_aliases)
        ]
        aggregations.append(F.count(group_expr).alias("__total"))

        # limit(1) mirrors _is_aggr_compare — the ungrouped agg already returns one row, but the
        # limit is informational for the planner. Broadcasting via crossJoin keeps the whole
        # pipeline lazy so apply_checks doesn't force an eager job.
        agg_df = filtered.agg(*aggregations).limit(1)

        _, is_violation_column, message_expression = is_in_distribution_verdict(
            normalized_distribution,
            [F.col(alias) for alias in per_key_aliases],
            F.col("__total"),
            distance,
            col_expr_str,
        )
        stats_df = agg_df.select(is_violation_column.alias(condition_col), message_expression.alias(message_col))

        return df.crossJoin(stats_df)

    condition = make_condition(
        condition=F.col(condition_col),
        message=F.col(message_col),
        alias=f"{col_str_norm}_is_not_in_distribution",
    )

    return condition, apply


def is_in_distribution_grouping(
    column: Column, column_type: types.DataType, distribution: _VALUES_DISTRIBUTION, case_sensitive: bool
) -> tuple[Column, _VALUES_DISTRIBUTION]:
    """Returns the expression *is_in_distribution* groups values by, and the distribution normalised to match it.

    Args:
        column: The checked column expression.
        column_type: Spark type of the checked column.
        distribution: The expected distribution.
        case_sensitive: Whether string values are compared case-sensitively.

    Returns:
        The grouping expression (lower-cased for case-insensitive string columns) and the distribution with its
        keys normalised the same way.
    """
    if isinstance(column_type, (types.StringType, types.CharType)) and not case_sensitive:
        normalized = {k.lower() if isinstance(k, str) else k: v for k, v in distribution.items()}
        return F.lower(column), cast(_VALUES_DISTRIBUTION, normalized)
    return column, distribution.copy()


def is_in_distribution_key_literals(distribution: _VALUES_DISTRIBUTION, column_type: types.DataType) -> list[Column]:
    """Returns the distribution keys as literals of the checked column's type, in distribution order.

    The explicit cast pins each literal to the column type so byte, short and date keys don't rely on implicit
    upcasting.

    Args:
        distribution: The normalised expected distribution.
        column_type: Spark type of the checked column.

    Returns:
        One literal column per distribution key.
    """
    return [F.lit(k).cast(column_type) for k in distribution]


def is_in_distribution_verdict(
    distribution: _VALUES_DISTRIBUTION,
    key_counts: list[Column],
    total: Column,
    distance: float,
    column_expression: str,
) -> tuple[Column, Column, Column]:
    """Computes the total variation distance of *is_in_distribution* and whether it violates *distance*.

    Args:
        distribution: The normalised expected distribution.
        key_counts: Count of non-null values equal to each distribution key, in distribution order.
        total: Count of all non-null values.
        distance: The maximum allowed distance.
        column_expression: The checked column, for the message.

    Returns:
        The distance, the violation condition (False when *total* is 0 or the distance is within 1e-9 of
        *distance*), and the violation message.
    """
    expected_values = list(distribution.values())
    expected_residual = 1.0 - math.fsum(expected_values)
    residual_count = total - reduce(py_operator.add, key_counts)
    deviation_terms = [
        F.abs(F.lit(expected_value) - key_count / total)
        for expected_value, key_count in zip(expected_values, key_counts)
    ]
    deviation_terms.append(F.abs(F.lit(expected_residual) - residual_count / total))
    tvd = F.lit(0.5) * reduce(py_operator.add, deviation_terms)

    distance_lit = F.lit(distance)
    is_close = F.abs(tvd - distance_lit) <= F.lit(_FLOAT_NOISE_THRESHOLD)
    message = F.concat(
        F.lit(f"Column '{column_expression}' actual distribution deviates from expected by TVD="),
        F.format_string("%.6f", tvd),
        F.lit(f", which exceeds the allowed distance={distance}."),
    )
    violation = F.when(total == 0, F.lit(False)).otherwise((tvd > distance_lit) & ~is_close)
    return tvd, violation, F.when(total == 0, F.lit("")).otherwise(message)


def _is_in_distribution_get_data_type(df: DataFrame, column: Column, column_expression: str) -> types.DataType:
    column_type = df.select(column).schema[0].dataType
    if not isinstance(column_type, IS_IN_DISTRIBUTION_SUPPORTED_SPARK_TYPES):
        raise InvalidParameterError(
            f"Column '{column_expression}' has unsupported type '{column_type.simpleString()}' for "
            f"'is_in_distribution'; expected one of: boolean, string, char, byte, short, integer, "
            f"long, date."
        )
    return column_type


def is_in_distribution_validate_column_key_compatibility(
    column_type: types.DataType,
    distribution: _VALUES_DISTRIBUTION,
    column_expression: str,
) -> None:
    # Look up the Python type compatible with the resolved Spark type via isinstance, mirroring
    # the tolerance of _is_in_distribution_get_data_type.
    expected_python_type = next(
        python_type
        for spark_type_cls, python_type in _IS_IN_DISTRIBUTION_SPARK_TO_PYTHON_TYPE.items()
        if isinstance(column_type, spark_type_cls)
    )
    # Distribution keys are already validated as homogeneous, so a single sample fixes the family.
    # Compatible subclasses (e.g. IntEnum against an integer column) must be accepted, but bool
    # is kept distinct from int in both directions because Spark BooleanType and integer types
    # are not interchangeable even though bool subclasses int in Python.
    sample_key = next(iter(distribution))
    if expected_python_type is int:
        is_compatible = isinstance(sample_key, int) and not isinstance(sample_key, bool)
    elif expected_python_type is bool:
        is_compatible = isinstance(sample_key, bool)
    else:
        is_compatible = isinstance(sample_key, expected_python_type)
    if not is_compatible:
        key_type = type(sample_key)
        raise InvalidParameterError(
            f"Column '{column_expression}' type '{column_type.simpleString()}' is not compatible "
            f"with 'distribution' key type '{key_type.__name__}'; expected '{expected_python_type.__name__}'."
        )


def _is_in_distribution_validate_distribution(
    distribution: dict[bool, float] | dict[str, float] | dict[int, float] | dict[datetime.date, float],
    case_sensitive: bool,
) -> None:
    """Validate the *distribution* argument of *is_in_distribution*."""
    if distribution is None:
        raise MissingParameterError("'distribution' is not provided.")
    if not isinstance(distribution, dict):
        raise InvalidParameterError(f"'distribution' must be a dict, got {type(distribution).__name__} instead.")
    if not distribution:
        raise InvalidParameterError("'distribution' must not be empty.")

    _is_in_distribution_validate_items(distribution)
    _is_in_distribution_validate_values(distribution)
    _is_in_distribution_validate_key_types(distribution)
    _is_in_distribution_validate_key_collisions(case_sensitive, distribution)


def _is_in_distribution_validate_values(
    distribution: dict[bool, float] | dict[str, float] | dict[int, float] | dict[datetime.date, float],
) -> None:
    total = math.fsum(distribution.values())
    if total > 1:
        raise InvalidParameterError(f"'distribution' values sum ({total}) is greater than 1.")


def _is_in_distribution_validate_key_collisions(
    case_sensitive: bool,
    distribution: dict[bool, float] | dict[str, float] | dict[int, float] | dict[datetime.date, float],
) -> None:
    if not case_sensitive:
        str_keys = [k for k in distribution.keys() if isinstance(k, str)]
        normalized_to_original: dict[str, list[str]] = {}
        for key in str_keys:
            normalized_to_original.setdefault(key.lower(), []).append(key)
        colliding = {norm: originals for norm, originals in normalized_to_original.items() if len(originals) > 1}
        if colliding:
            raise InvalidParameterError(
                f"'distribution' keys collide after case-insensitive normalisation: {colliding}."
            )


def _is_in_distribution_validate_key_types(
    distribution: dict[bool, float] | dict[str, float] | dict[int, float] | dict[datetime.date, float],
) -> None:
    key_types = {type(k) for k in distribution.keys()}
    if len(key_types) > 1:
        type_names = sorted(t.__name__ for t in key_types)
        raise InvalidParameterError(
            f"'distribution' keys must be homogeneous (all of the same type), got mixed types: {type_names}."
        )

    key_type = next(iter(key_types))
    if not issubclass(key_type, _IS_IN_DISTRIBUTION_SUPPORTED_KEY_TYPES):
        raise InvalidParameterError(
            f"'distribution' keys of type {key_type.__name__!r} are not supported; "
            f"expected one of: bool, str, int, datetime.date."
        )


def _is_in_distribution_validate_items(
    distribution: dict[bool, float] | dict[str, float] | dict[int, float] | dict[datetime.date, float],
) -> None:
    for key, value in distribution.items():
        if key is None:
            raise InvalidParameterError("'distribution' must not contain None as a key.")
        if value is None:
            raise InvalidParameterError(f"'distribution' must not contain None as a value (key={key!r}).")
        if not _is_in_distribution_value_is_numeric(value):
            raise InvalidParameterError(
                f"'distribution' value for key {key!r} must be a number, got {type(value).__name__} instead."
            )
        if not math.isfinite(value):
            raise InvalidParameterError(
                f"'distribution' value {value} for key {key!r} must be finite (no inf, -inf, or nan)."
            )
        if value < 0:
            raise InvalidParameterError(f"'distribution' value {value} for key {key!r} must be non-negative.")


def _is_in_distribution_validate_distance(distance: float) -> None:
    """Validate the *distance* argument of *is_in_distribution*."""
    if distance is None:
        raise MissingParameterError("'distance' is not provided.")
    if not _is_in_distribution_value_is_numeric(distance):
        raise InvalidParameterError(f"'distance' must be a number, got {type(distance).__name__} instead.")
    if not 0 <= distance <= 1:
        raise InvalidParameterError(f"'distance' must be between 0 and 1 (inclusive), got {distance}.")


def _is_in_distribution_value_is_numeric(value: object) -> bool:
    """True for numeric arguments accepted by *is_in_distribution*.

    Rejects bool explicitly so that ``True``/``False`` (which are valid distribution *keys*
    and would silently coerce to 1/0 elsewhere) never slip through as probabilities or as a
    TVD threshold.
    """
    return isinstance(value, (int, float)) and not isinstance(value, bool)


@register_rule("row")
def is_not_in_list(column: str | Column, forbidden: list, case_sensitive: bool = True) -> Column:
    """Checks whether the values in the input column are NOT present in the list of forbidden values
    (null values are allowed). Can optionally perform a case-insensitive comparison.

    Note:
        This check is not suited for `MapType` or `StructType` columns. For best performance with large
        lists, use the `foreign_key` check function with the `negate` parameter set to `True`.

    Args:
        column: column to check; can be a string column name or a column expression
        forbidden: list of forbidden values. Each entry is resolved like the comparison-check limits: a
            bare string is treated as a **column expression**, a numeric string such as "3" as a
            number, and an ISO-date string such as "2024-01-01" as a date. To compare against a
            string literal, quote it (e.g. "'value'") or pass *F.lit("value")*.
        case_sensitive: whether to perform a case-sensitive comparison (default: True)

    Returns:
        Column object for condition

    Raises:
        MissingParameterError: If the forbidden list is not provided.
        InvalidParameterError: If the forbidden parameter is not a list.
    """
    if forbidden is None:
        raise MissingParameterError("forbidden list is not provided.")
    if not isinstance(forbidden, list):
        raise InvalidParameterError(f"forbidden parameter must be a list, got {str(type(forbidden))} instead.")
    if not forbidden:
        raise InvalidParameterError("forbidden list must not be empty.")

    forbidden_cols = _get_limit_exprs(forbidden)
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)

    # Apply case-insensitive transformation if needed
    if not case_sensitive:
        has_arrays = any(isinstance(item, (list, tuple)) for item in forbidden if not isinstance(item, Column))
        col_expr_compare = to_lowercase(col_expr, is_array=has_arrays)
        forbidden_cols_compare = [
            to_lowercase(c, is_array=isinstance(forbidden[i], (list, tuple))) for i, c in enumerate(forbidden_cols)
        ]
    else:
        col_expr_compare, forbidden_cols_compare = col_expr, forbidden_cols

    condition = col_expr_compare.isin(*forbidden_cols_compare)

    return make_condition(
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            F.when(col_expr.isNull(), F.lit("null")).otherwise(col_expr.cast("string")),
            F.lit(f"' in Column '{col_expr_str}' is in the forbidden list: ["),
            F.concat_ws(", ", *[c.cast("string") for c in forbidden_cols]),
            F.lit("]"),
        ),
        f"{col_str_norm}_is_in_the_forbidden_list",
    )


@register_rule("row")
def sql_expression(
    expression: str,
    msg: str | None = None,
    name: str | None = None,
    negate: bool = False,
    columns: list[str | Column] | None = None,
) -> Column:
    """Checks whether the condition provided as an SQL expression is met.

    Args:
        expression: SQL expression. Fail if expression evaluates to False, pass if it evaluates to True.
            Security note: this parameter accepts arbitrary SQL and is evaluated as-is, so it may
            include subqueries and run with the permissions of the process executing the checks.
            Only use check definitions from trusted sources, especially in automated or multi-tenant
            pipelines.
        msg: optional message of the *Column* type, automatically generated if None
        name: optional name of the resulting column, automatically generated if None
        negate: if the condition should be negated (true) or not. For example, "col is not null" will mark null
            values as "bad". Although sometimes it's easier to specify it other way around "col is null" + negate set to True
        columns: optional list of columns to be used for validation against the actual input DataFrame,
            reporting and for constructing name prefix if check name is not provided.

    Returns:
        new Column
    """
    expr_col = F.expr(expression)
    expr_msg = expression

    if negate:
        expr_msg = "~(" + expression + ")"
        message = F.concat_ws("", F.lit(f"Value is matching expression: {expr_msg}"))
    else:
        expr_col = ~expr_col
        message = F.concat_ws("", F.lit(f"Value is not matching expression: {expr_msg}"))

    if not name:
        name = get_column_name_or_alias(expr_col, normalize=True)
        if columns:
            name = normalize_col_str(
                "_".join([get_column_name_or_alias(col, normalize=True) for col in columns]) + "_" + name
            )

    return make_condition(expr_col, msg or message, name)


@register_rule("row")
def is_older_than_col2_for_n_days(
    column1: str | Column, column2: str | Column, days: int = 0, negate: bool = False
) -> Column:
    """Checks whether the values in one input column are at least N days older than the values in another column.

    Args:
        column1: first column to check; can be a string column name or a column expression
        column2: second column to check; can be a string column name or a column expression
        days: number of days
        negate: if the condition should be negated (true) or not; if negated, the check will fail when values in the
            first column are at least N days older than values in the second column

    Returns:
        new Column
    """
    col_str_norm1, col_expr_str1, col_expr1 = get_normalized_column_and_expr(column1)
    col_str_norm2, col_expr_str2, col_expr2 = get_normalized_column_and_expr(column2)

    col1_date = F.to_date(col_expr1)
    col2_date = F.to_date(col_expr2)
    condition = col1_date >= F.date_sub(col2_date, days)
    if negate:
        return make_condition(
            ~condition,
            F.concat_ws(
                "",
                F.lit("Value '"),
                col1_date.cast("string"),
                F.lit(f"' in Column '{col_expr_str1}' is less than Value '"),
                col2_date.cast("string"),
                F.lit(f"' in Column '{col_expr_str2}' for {days} or more days"),
            ),
            f"is_col_{col_str_norm1}_not_older_than_{col_str_norm2}_for_n_days",
        )

    return make_condition(
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col1_date.cast("string"),
            F.lit(f"' in Column '{col_expr_str1}' is not less than Value '"),
            col2_date.cast("string"),
            F.lit(f"' in Column '{col_expr_str2}' for more than {days} days"),
        ),
        f"is_col_{col_str_norm1}_older_than_{col_str_norm2}_for_n_days",
    )


@register_rule("row")
def is_older_than_n_days(
    column: str | Column, days: int, curr_date: Column | None = None, negate: bool = False
) -> Column:
    """Checks whether the values in the input column are at least N days older than the current date.

    Args:
        column: column to check; can be a string column name or a column expression
        days: number of days
        curr_date: (optional) set current date
        negate: if the condition should be negated (true) or not; if negated, the check will fail when values in the
            first column are at least N days older than values in the second column

    Returns:
        new Column
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if curr_date is None:
        curr_date = F.current_date()

    col_date = F.to_date(col_expr)
    condition = col_date >= F.date_sub(curr_date, days)

    if negate:
        return make_condition(
            ~condition,
            F.concat_ws(
                "",
                F.lit("Value '"),
                col_date.cast("string"),
                F.lit(f"' in Column '{col_expr_str}' is less than current date '"),
                curr_date.cast("string"),
                F.lit(f"' for {days} or more days"),
            ),
            f"is_col_{col_str_norm}_not_older_than_n_days",
        )

    return make_condition(
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_date.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is not less than current date '"),
            curr_date.cast("string"),
            F.lit(f"' for more than {days} days"),
        ),
        f"is_col_{col_str_norm}_older_than_n_days",
    )


@register_rule("row")
def is_not_in_future(column: str | Column, offset: int = 0, curr_timestamp: Column | None = None) -> Column:
    """Checks whether the values in the input column contain a timestamp that is not in the future,
    where 'future' is defined as current_timestamp + offset (in seconds).

    Args:
        column: column to check; can be a string column name or a column expression
        offset: offset (in seconds) to add to the current timestamp at time of execution
        curr_timestamp: (optional) set current timestamp

    Returns:
        new Column
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if curr_timestamp is None:
        curr_timestamp = F.current_timestamp()

    timestamp_offset = F.from_unixtime(F.unix_timestamp(curr_timestamp) + offset)
    condition = col_expr > timestamp_offset

    return make_condition(
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is greater than time '"),
            timestamp_offset,
            F.lit("'"),
        ),
        f"{col_str_norm}_in_future",
    )


@register_rule("row")
def is_not_in_near_future(column: str | Column, offset: int = 0, curr_timestamp: Column | None = None) -> Column:
    """Checks whether the values in the input column contain a timestamp that is not in the near future,
    where 'near future' is defined as greater than the current timestamp
    but less than the current_timestamp + offset (in seconds).

    Args:
        column: column to check; can be a string column name or a column expression
        offset: offset (in seconds) to add to the current timestamp at time of execution
        curr_timestamp: (optional) set current timestamp

    Returns:
        new Column
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if curr_timestamp is None:
        curr_timestamp = F.current_timestamp()

    near_future = F.from_unixtime(F.unix_timestamp(curr_timestamp) + offset)
    condition = (col_expr > curr_timestamp) & (col_expr < near_future)

    return make_condition(
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is greater than '"),
            curr_timestamp.cast("string"),
            F.lit(" and smaller than '"),
            near_future.cast("string"),
            F.lit("'"),
        ),
        f"{col_str_norm}_in_near_future",
    )


@register_rule("row")
def is_equal_to(
    column: str | Column,
    value: int | float | Decimal | str | datetime.date | datetime.datetime | Column | None = None,
    abs_tolerance: float | Decimal | str | Column | None = None,
    rel_tolerance: float | Decimal | str | Column | None = None,
    allow_nulls: bool = True,
) -> Column:
    """Check whether the values in the input column are equal to the given value.

    Args:
        column (str | Column): Column to check. Can be a string column name or a column expression.
        value: The value to compare with. Can be a number, date, timestamp literal or a Spark Column. Defaults to None.
        abs_tolerance: Values are considered equal if the absolute difference is less than or equal to the tolerance.
            This is applicable to numeric columns. For example, abs(a - b) <= tolerance. With abs_tolerance=0.01,
            values 2.001 and 2.0099 are equal (diff=0.0089), but 2.001 and 2.02 are not (diff=0.019).
            Can be a non-negative number or, when *value* is a number, a column name or a Spark Column, so the
            tolerance can vary per row. A string is always read as a column name, not as a SQL expression; a
            dotted name such as *limits.tol* refers to a struct field, as for *column*; wrap a name that itself
            contains a dot in backticks. A row fails the check when its tolerance is
            null, NaN, negative or infinite. A column tolerance is compared as a double, so differences beyond about
            15 significant digits (e.g. integers above 2^53) may not be compared exactly.
        rel_tolerance: Relative tolerance for numeric comparisons. Differences within this relative tolerance are
            ignored. Useful if numbers vary in scale. For example, abs(a - b) <= rel_tolerance * max(abs(a), abs(b)).
            With rel_tolerance=0.01 (1%), values 100 and 101 are equal (diff=1), but 100 and 102 are not (diff=2).
            Accepts the same types as *abs_tolerance*, with the same per-row validation and precision.
        allow_nulls: If True (default), null values pass the check, following Spark's null comparison
            semantics. If False, null values fail the check.

    Returns:
        Column: A Spark Column condition that fails if the column value is not equal to the given value.

    Raises:
        InvalidParameterError: If a numeric tolerance is negative, NaN or infinite, if a string tolerance
            is empty, if a tolerance has an unsupported type, or if a column tolerance is given when *value*
            is not a number.

    Note:
        If both tolerances are provided, the value is considered equal if it meets either tolerance condition.
        Tolerances only apply when *value* is a number. A numeric tolerance is ignored for any other *value*.
    """
    return _equality_check(column, value, abs_tolerance, rel_tolerance, allow_nulls, negate=False)


@register_rule("row")
def is_not_equal_to(
    column: str | Column,
    value: int | float | Decimal | str | datetime.date | datetime.datetime | Column | None = None,
    abs_tolerance: float | Decimal | str | Column | None = None,
    rel_tolerance: float | Decimal | str | Column | None = None,
    allow_nulls: bool = True,
) -> Column:
    """Check whether the values in the input column are not equal to the given value.

    Args:
        column (str | Column): Column to check. Can be a string column name or a column expression.
        value: The value to compare with. Can be a number, date, timestamp literal or a Spark Column. Defaults to None.
        abs_tolerance: Values are considered equal if the absolute difference is less than or equal to the tolerance.
            This is applicable to numeric columns. For example, abs(a - b) <= tolerance. With abs_tolerance=0.01,
            values 2.001 and 2.0099 are equal (diff=0.0089), but 2.001 and 2.02 are not (diff=0.019).
            Can be a non-negative number or, when *value* is a number, a column name or a Spark Column, so the
            tolerance can vary per row. A string is always read as a column name, not as a SQL expression; a
            dotted name such as *limits.tol* refers to a struct field, as for *column*; wrap a name that itself
            contains a dot in backticks. A row fails the check when its tolerance is
            null, NaN, negative or infinite. A column tolerance is compared as a double, so differences beyond about
            15 significant digits (e.g. integers above 2^53) may not be compared exactly.
        rel_tolerance: Relative tolerance for numeric comparisons. Differences within this relative tolerance are
            ignored. Useful if numbers vary in scale. For example, abs(a - b) <= rel_tolerance * max(abs(a), abs(b)).
            With rel_tolerance=0.01 (1%), values 100 and 101 are equal (diff=1), but 100 and 102 are not (diff=2).
            Accepts the same types as *abs_tolerance*, with the same per-row validation and precision.
        allow_nulls: If True (default), null values pass the check, following Spark's null comparison
            semantics. If False, null values fail the check.

    Returns:
        Column: A Spark Column condition that fails if the column value is equal to the given value.

    Raises:
        InvalidParameterError: If a numeric tolerance is negative, NaN or infinite, if a string tolerance
            is empty, if a tolerance has an unsupported type, or if a column tolerance is given when *value*
            is not a number.

    Note:
        If both tolerances are provided, the value is considered equal if it meets either tolerance condition.
        Tolerances only apply when *value* is a number. A numeric tolerance is ignored for any other *value*.
    """
    return _equality_check(column, value, abs_tolerance, rel_tolerance, allow_nulls, negate=True)


def _resolve_tolerance(
    tolerance: float | Decimal | str | Column | None, name: str, col_expr_str: str
) -> tuple[Column | None, tuple[Column, Column] | None]:
    """Resolve and validate a tolerance argument of *is_equal_to* / *is_not_equal_to*.

    Args:
        tolerance: the tolerance as a number, a column name or a Spark Column
        name: the argument name, used in error messages
        col_expr_str: the checked column, used in the per-row failure message

    Returns:
        A pair *(expr, invalid)*. *expr* is the tolerance expression, or None when the tolerance is disabled
        (not provided or a literal 0). For a per-row tolerance, *invalid* is the condition that is True when the
        row's tolerance is null, NaN, negative or infinite, paired with the message reported for such rows; it
        is None for a literal tolerance.

    Raises:
        InvalidParameterError: If a numeric tolerance is negative, NaN or infinite, if a string tolerance
            is empty, or if the tolerance has an unsupported type.
    """
    if tolerance is None:
        return None, None

    # bool is a subclass of int, so reject it before the numeric branch
    # is_spark_column also accepts the Spark Connect Column, which F.col() returns on Spark Connect
    if isinstance(tolerance, bool) or not (
        isinstance(tolerance, (int, float, Decimal, str)) or is_spark_column(tolerance)
    ):
        raise InvalidParameterError(
            f"'{name}' must be a number, a column name or a Column, got {type(tolerance).__name__}"
        )

    if isinstance(tolerance, (int, float, Decimal)):
        # check Decimal directly, as float() and comparisons raise on a signaling NaN
        is_finite = tolerance.is_finite() if isinstance(tolerance, Decimal) else math.isfinite(tolerance)
        if not is_finite or tolerance < 0:
            raise InvalidParameterError(
                f"Absolute and/or relative tolerances if provided must be non-negative and finite: "
                f"'{name}' is {tolerance}"
            )
        return (F.lit(tolerance) if tolerance > 0 else None), None

    if isinstance(tolerance, str) and not tolerance.strip():
        raise InvalidParameterError(f"'{name}' must not be an empty string")

    # a string tolerance is only ever a column name; SQL expressions are not supported for tolerances
    tol_expr = F.col(tolerance.strip()) if isinstance(tolerance, str) else tolerance
    # try_cast, so a value that is not a number counts as null instead of failing the query under ANSI mode
    tol_double = tol_expr.try_cast("double")
    # A single reference to the tolerance: between() excludes negatives, infinity and NaN (Spark orders NaN above
    # +Infinity), and coalesce() turns a null or non-numeric tolerance into an invalid one, so this is never null.
    is_invalid = ~F.coalesce(tol_double.between(F.lit(0.0), F.lit(sys.float_info.max)), F.lit(False))
    invalid_message = F.concat_ws(
        "",
        F.lit(f"Tolerance '{name}' value '"),
        F.coalesce(tol_expr.cast("string"), F.lit("null")),
        F.lit(f"' for Column '{col_expr_str}' is null, NaN, negative or infinite"),
    )
    return tol_double, (is_invalid, invalid_message)


def _equality_check(
    column: str | Column,
    value: int | float | Decimal | str | datetime.date | datetime.datetime | Column | None,
    abs_tolerance: float | Decimal | str | Column | None,
    rel_tolerance: float | Decimal | str | Column | None,
    allow_nulls: bool,
    negate: bool,
) -> Column:
    """Build the condition shared by *is_equal_to* (negate=False) and *is_not_equal_to* (negate=True).

    A row whose dynamic tolerance is null, NaN, negative or infinite always fails, regardless of *allow_nulls*
    and of the compared values, so that bad tolerance data is reported rather than silently passing.
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    abs_expr, abs_invalid = _resolve_tolerance(abs_tolerance, "abs_tolerance", col_expr_str)
    rel_expr, rel_invalid = _resolve_tolerance(rel_tolerance, "rel_tolerance", col_expr_str)
    invalid_checks = [inv for inv in (abs_invalid, rel_invalid) if inv is not None]
    # Tolerances only apply to a numeric literal value. A numeric tolerance is ignored for any other value,
    # as before, while a per-row tolerance is rejected so that it is never silently ignored.
    # bool is a subclass of int, so exclude it explicitly
    tolerances_apply = isinstance(value, (int, float, Decimal)) and not isinstance(value, bool)
    if invalid_checks and not tolerances_apply:
        raise InvalidParameterError(
            "Column tolerances for 'abs_tolerance' or 'rel_tolerance' are only supported when 'value' is a number"
        )
    value_expr = get_limit_expr(value)

    if tolerances_apply and (abs_expr is not None or rel_expr is not None):
        values_match = _match_values_with_tolerance(
            col_expr,
            value_expr,
            abs_expr if abs_expr is not None else 0.0,
            rel_expr if rel_expr is not None else 0.0,
        )
    else:
        values_match = col_expr == value_expr

    condition = values_match if negate else ~values_match
    relation = "equal" if negate else "not equal"
    message: Column = F.concat_ws(
        "",
        F.lit("Value '"),
        col_expr.cast("string"),
        F.lit(f"' in Column '{col_expr_str}' is {relation} to value: "),
        value_expr.cast("string"),
    )
    return _make_condition_handling_nulls(
        allow_nulls,
        condition,
        message,
        col_expr,
        col_expr_str,
        col_str_norm,
        "equal_to_value" if negate else "not_equal_to_value",
        # an invalid tolerance is reported even for a null column value; abs_tolerance first when both are invalid
        priority_failures=invalid_checks,
    )


@requires_dbr_version(VECTOR_MATCH_MIN_DBR_VERSION, when=uses_vector_matching)
@register_rule("row")
def is_similar_to(
    column: str | Column,
    value: int | float | str | list[float] | Column,
    fuzzy_matching_options: FuzzyMatchOptions,
) -> Column:
    """Checks whether the values in the input column are similar to the given value. Each row is compared with
    the input *value*. Rows where the column or *value* is NULL pass the check. A distance that is undefined
    for non-NULL values, such as the cosine similarity of a zero vector, fails the check.

    The following matching methods are supported:
        - *levenshtein*: string edit distance computed with Spark's *levenshtein*. Atomic values such as numbers
          and dates are cast to string; array columns such as embeddings raise Spark's *DATATYPE_MISMATCH* error,
          use a vector method for them.
          Similarity is *1 - distance / max(length)*.
        - *vector_cosine* and *vector_l2*: distance between *array<float>* embeddings computed with the
          Databricks SQL *vector_cosine_similarity* and *vector_l2_distance* functions. Embeddings must be
          computed beforehand, for example with *ai_query*. Requires Databricks Runtime 18.1 or above; *DQEngine*
          raises *InvalidCheckError* when applying the check on older runtimes. Embeddings of different lengths
          raise Spark's *VECTOR_DIMENSION_MISMATCH* error.

    Args:
        column: Column to check. Can be a string column name or a column expression.
        value: Value to compare with. Can be a number, a string literal in single quotes (e.g. *"'apple'"*),
               a column name or SQL expression, a Spark Column, or for vector methods a list of floats.
        fuzzy_matching_options: Fuzzy matching options:
            - *method*: *levenshtein* (default), *vector_cosine* or *vector_l2*.
            - *max_distance*: maximum distance of a match: edit distance for *levenshtein*,
              *1 - cosine similarity* for *vector_cosine*, L2 distance for *vector_l2*.
            - *min_similarity*: minimum similarity of a match, between 0 and 1. Not supported for *vector_l2*.
              Exactly one of *max_distance* and *min_similarity* is required.
            - *case_sensitive*: whether *levenshtein* matching is case-sensitive (default True).
            - *trim_strings*: whether *levenshtein* matching trims leading and trailing whitespace (default False).

    Returns:
        Column: A Spark Column condition that fails if the column value is not similar to the given value.

    Raises:
        MissingParameterError: If *value* or *fuzzy_matching_options* is None.
        InvalidParameterError: If *fuzzy_matching_options* is invalid, or *value* does not suit the method.
    """
    matcher = build_fuzzy_matcher(fuzzy_matching_options, 1)
    if matcher is None:
        raise MissingParameterError("'fuzzy_matching_options' is required; use 'is_equal_to' for exact matching.")
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    value_expr = _similarity_value_expr(value, matcher)
    left, right = matcher.normalize(col_expr), matcher.normalize(value_expr)
    distance = matcher.method.distance(left, right)
    max_length = None if matcher.is_vector else F.greatest(F.length(left), F.length(right))
    within_threshold = F.coalesce(matcher.within_threshold(distance, max_length), F.lit(False))

    return make_condition(
        col_expr.isNotNull() & value_expr.isNotNull() & ~within_threshold,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in column '{col_expr_str}' is not similar to value '"),
            value_expr.cast("string"),
            F.lit(f"' ({matcher.method.value}"),
            F.concat(F.lit(", distance "), distance.cast("string")),
            F.lit(")"),
        ),
        f"{col_str_norm}_not_similar_to_value",
    )


@register_rule("row")
def is_not_less_than(
    column: str | Column,
    limit: int | float | Decimal | datetime.date | datetime.datetime | str | Column | None = None,
    allow_nulls: bool = True,
) -> Column:
    """Checks whether the values in the input column are not less than the provided limit.

    Args:
        column: column to check; can be a string column name or a column expression
        limit: limit to use in the condition as number, date, timestamp, column name or sql expression
        allow_nulls: If True (default), null values pass the check, following Spark's null comparison
            semantics. If False, null values fail the check.

    Returns:
        new Column
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    limit_expr = get_limit_expr(limit)
    condition = col_expr < limit_expr

    return _make_condition_handling_nulls(
        allow_nulls,
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is less than limit: "),
            limit_expr.cast("string"),
        ),
        col_expr,
        col_expr_str,
        col_str_norm,
        "less_than_limit",
    )


@register_rule("row")
def is_not_greater_than(
    column: str | Column,
    limit: int | float | Decimal | datetime.date | datetime.datetime | str | Column | None = None,
    allow_nulls: bool = True,
) -> Column:
    """Checks whether the values in the input column are not greater than the provided limit.

    Args:
        column: column to check; can be a string column name or a column expression
        limit: limit to use in the condition as number, date, timestamp, column name or sql expression
        allow_nulls: If True (default), null values pass the check, following Spark's null comparison
            semantics. If False, null values fail the check.

    Returns:
        new Column
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    limit_expr = get_limit_expr(limit)
    condition = col_expr > limit_expr

    return _make_condition_handling_nulls(
        allow_nulls,
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is greater than limit: "),
            limit_expr.cast("string"),
        ),
        col_expr,
        col_expr_str,
        col_str_norm,
        "greater_than_limit",
    )


@register_rule("row")
def is_greater_than(
    column: str | Column,
    limit: int | float | Decimal | datetime.date | datetime.datetime | str | Column | None = None,
    allow_nulls: bool = True,
) -> Column:
    """Checks whether the values in the input column are strictly greater than the provided limit.

    Args:
        column: column to check; can be a string column name or a column expression
        limit: limit to use in the condition as number, date, timestamp, column name or sql expression
        allow_nulls: If True (default), null values pass the check, following Spark's null comparison
            semantics. If False, null values fail the check.

    Returns:
        new Column
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    limit_expr = get_limit_expr(limit)
    condition = col_expr <= limit_expr

    return _make_condition_handling_nulls(
        allow_nulls,
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is not greater than limit: "),
            limit_expr.cast("string"),
        ),
        col_expr,
        col_expr_str,
        col_str_norm,
        "not_greater_than_limit",
    )


@register_rule("row")
def is_less_than(
    column: str | Column,
    limit: int | float | Decimal | datetime.date | datetime.datetime | str | Column | None = None,
    allow_nulls: bool = True,
) -> Column:
    """Checks whether the values in the input column are strictly less than the provided limit.

    Args:
        column: column to check; can be a string column name or a column expression
        limit: limit to use in the condition as number, date, timestamp, column name or sql expression
        allow_nulls: If True (default), null values pass the check, following Spark's null comparison
            semantics. If False, null values fail the check.

    Returns:
        new Column
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    limit_expr = get_limit_expr(limit)
    condition = col_expr >= limit_expr

    return _make_condition_handling_nulls(
        allow_nulls,
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is not less than limit: "),
            limit_expr.cast("string"),
        ),
        col_expr,
        col_expr_str,
        col_str_norm,
        "not_less_than_limit",
    )


@register_rule("row")
def is_in_range(
    column: str | Column,
    min_limit: int | float | Decimal | datetime.date | datetime.datetime | str | Column | None = None,
    max_limit: int | float | Decimal | datetime.date | datetime.datetime | str | Column | None = None,
    allow_nulls: bool = True,
) -> Column:
    """Checks whether the values in the input column are in the provided limits (inclusive of both boundaries).

    Args:
        column: column to check; can be a string column name or a column expression
        min_limit: min limit to use in the condition as number, date, timestamp, column name or sql expression
        max_limit: max limit to use in the condition as number, date, timestamp, column name or sql expression
        allow_nulls: If True (default), null values pass the check, following Spark's null comparison
            semantics. If False, null values fail the check.

    Returns:
        new Column
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    min_limit_expr = get_limit_expr(min_limit)
    max_limit_expr = get_limit_expr(max_limit)

    condition = (col_expr < min_limit_expr) | (col_expr > max_limit_expr)

    return _make_condition_handling_nulls(
        allow_nulls,
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' not in range: ["),
            min_limit_expr.cast("string"),
            F.lit(", "),
            max_limit_expr.cast("string"),
            F.lit("]"),
        ),
        col_expr,
        col_expr_str,
        col_str_norm,
        "not_in_range",
    )


@register_rule("row")
def is_not_in_range(
    column: str | Column,
    min_limit: int | float | Decimal | datetime.date | datetime.datetime | str | Column | None = None,
    max_limit: int | float | Decimal | datetime.date | datetime.datetime | str | Column | None = None,
    allow_nulls: bool = True,
) -> Column:
    """Checks whether the values in the input column are outside the provided limits (inclusive of both boundaries).

    Args:
        column: column to check; can be a string column name or a column expression
        min_limit: min limit to use in the condition as number, date, timestamp, column name or sql expression
        max_limit: max limit to use in the condition as number, date, timestamp, column name or sql expression
        allow_nulls: If True (default), null values pass the check, following Spark's null comparison
            semantics. If False, null values fail the check.

    Returns:
        new Column
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    min_limit_expr = get_limit_expr(min_limit)
    max_limit_expr = get_limit_expr(max_limit)

    condition = (col_expr >= min_limit_expr) & (col_expr <= max_limit_expr)

    return _make_condition_handling_nulls(
        allow_nulls,
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' in range: ["),
            min_limit_expr.cast("string"),
            F.lit(", "),
            max_limit_expr.cast("string"),
            F.lit("]"),
        ),
        col_expr,
        col_expr_str,
        col_str_norm,
        "in_range",
    )


@register_rule("row")
def has_num_decimal_places(
    column: str | Column,
    limit: int | str | Column | None = None,
    allow_nulls: bool = True,
) -> Column:
    """Checks whether numeric values in the input column have no more than the given number of decimal places.

    Values are judged by their numeric value, so trailing zeros don't count: *DOUBLE* *5.0*, *DECIMAL(10,4)*
    *1.5000* and the string *'1.250'* have 0, 1 and 2 decimal places. *float*/*double* columns reflect the stored
    value (1.10 is stored as 1.1). Values are read via their string form, which must be a plain or exponent
    number: an optional sign, digits with an optional decimal point (*'1'*, *'-1.25'*, *'+1.'*, *'.5'*) and an
    optional exponent (*'1.5e3'*, *'1.0E-4'*). Anything else, including surrounding whitespace, *NaN* and
    *Infinity*, fails as not numeric.

    The *limit* may be a literal or a column expression and is evaluated lazily, so it is not validated up-front.
    A non-null value whose *limit* evaluates to null fails with a 'null limit' message.

    Args:
        column: column to check; can be a string column name or a column expression.
        limit: maximum number of decimal places allowed; a non-negative integer, column name, or sql expression.
        allow_nulls: if True (default), null values pass the check; if False, null values fail the check.

    Returns:
        Column object for condition.

    Raises:
        MissingParameterError: if the limit is not provided.
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    limit_expr = get_limit_expr(limit)
    str_expr = col_expr.cast("string")

    is_numeric = str_expr.rlike(DQPattern.DECIMAL_NUMBER.value)
    integer = F.regexp_extract(str_expr, DQPattern.DECIMAL_NUMBER.value, 1)
    fraction = F.regexp_extract(str_expr, DQPattern.DECIMAL_NUMBER.value, 2)
    exponent = F.regexp_extract(str_expr, DQPattern.DECIMAL_NUMBER.value, 3)
    # Cast the exponent to double so a huge exponent in a string value can't overflow.
    exponent_value = F.when(exponent == "", F.lit(0)).otherwise(exponent.cast("double"))
    # Trailing zeros of the whole significand don't count ("100e-2" is 1); an all-zero significand is zero.
    significand = F.regexp_replace(F.concat(integer, fraction), r"0+\z", "")
    trailing_zeros = F.length(integer) + F.length(fraction) - F.length(significand)
    num_decimal_places = F.when(significand == "", F.lit(0)).otherwise(
        F.greatest(F.length(fraction) - trailing_zeros - exponent_value, F.lit(0))
    )
    is_limit_null = col_expr.isNotNull() & limit_expr.isNull()

    condition = is_limit_null | ~is_numeric | (num_decimal_places > limit_expr)
    message = (
        F.when(
            is_limit_null,
            F.concat_ws("", F.lit("Value '"), str_expr, F.lit(f"' in Column '{col_expr_str}' has a null limit")),
        )
        .when(
            ~is_numeric,
            F.concat_ws("", F.lit("Value '"), str_expr, F.lit(f"' in Column '{col_expr_str}' is not numeric")),
        )
        .otherwise(
            F.concat_ws(
                "",
                F.lit("Value '"),
                str_expr,
                F.lit(f"' in Column '{col_expr_str}' has more than "),
                limit_expr.cast("string"),
                F.lit(" decimal places"),
            )
        )
    )

    return _make_condition_handling_nulls(
        allow_nulls,
        condition,
        message,
        col_expr,
        col_expr_str,
        col_str_norm,
        "num_decimal_places_greater_than_limit",
    )


@register_rule("row")
def regex_match(column: str | Column, regex: str, negate: bool = False) -> Column:
    """Checks whether the values in the input column matches a given regex.

    Args:
        column: column to check; can be a string column name or a column expression
        regex: regex to check
        negate: if the condition should be negated (true) or not

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if negate:
        condition = col_expr.rlike(regex)
        return make_condition(condition, f"Column '{col_expr_str}' is matching regex", f"{col_str_norm}_matching_regex")

    condition = ~col_expr.rlike(regex)
    return make_condition(
        condition, f"Column '{col_expr_str}' is not matching regex", f"{col_str_norm}_not_matching_regex"
    )


@register_rule("row")
def is_not_null_and_not_empty_array(column: str | Column) -> Column:
    """Checks whether the values in the array input column are not null and not empty.

    Args:
        column: column to check; can be a string column name or a column expression

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    condition = col_expr.isNull() | (F.size(col_expr) == 0)
    return make_condition(
        condition, f"Column '{col_expr_str}' is null or empty array", f"{col_str_norm}_is_null_or_empty_array"
    )


@register_rule("row")
def is_valid_date(column: str | Column, date_format: str | None = None) -> Column:
    """Checks whether the values in the input column have valid date formats.

    Args:
        column: column to check; can be a string column name or a column expression
        date_format: date format (e.g. 'yyyy-MM-dd')

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    date_col = F.try_to_timestamp(col_expr) if date_format is None else F.try_to_timestamp(col_expr, F.lit(date_format))
    condition = F.when(col_expr.isNull(), F.lit(None)).otherwise(date_col.isNull())
    condition_str = f"' in Column '{col_expr_str}' is not a valid date"
    if date_format is not None:
        condition_str += f" with format '{date_format}'"
    return make_condition(
        condition,
        F.concat_ws("", F.lit("Value '"), col_expr.cast("string"), F.lit(condition_str)),
        f"{col_str_norm}_is_not_valid_date",
    )


@register_rule("row")
def is_valid_timestamp(column: str | Column, timestamp_format: str | None = None) -> Column:
    """Checks whether the values in the input column have valid timestamp formats.

    Args:
        column: column to check; can be a string column name or a column expression
        timestamp_format: timestamp format (e.g. 'yyyy-MM-dd HH:mm:ss')

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    ts_col = (
        F.try_to_timestamp(col_expr)
        if timestamp_format is None
        else F.try_to_timestamp(col_expr, F.lit(timestamp_format))
    )
    condition = F.when(col_expr.isNull(), F.lit(None)).otherwise(ts_col.isNull())
    condition_str = f"' in Column '{col_expr_str}' is not a valid timestamp"
    if timestamp_format is not None:
        condition_str += f" with format '{timestamp_format}'"
    return make_condition(
        condition,
        F.concat_ws("", F.lit("Value '"), col_expr.cast("string"), F.lit(condition_str)),
        f"{col_str_norm}_is_not_valid_timestamp",
    )


@register_rule("row")
def is_valid_ipv4_address(column: str | Column) -> Column:
    """Checks whether the values in the input column have valid IPv4 address formats.

    Args:
        column: column to check; can be a string column name or a column expression

    Returns:
        Column object for condition
    """
    return _matches_pattern(column, DQPattern.IPV4_ADDRESS)


@register_rule("row")
def is_valid_email(column: str | Column) -> Column:
    """Checks whether the values in the input column are valid email addresses.

    Validates against a pragmatic subset of RFC 5322:

    * Local part: dot-atom (RFC 5322 §3.2.3) or quoted-string (§3.2.4).
    * Domain: dot-atom hostname with LDH labels (RFC 1035 §2.3.4) and an
      alphabetic TLD, or an IP-literal (RFC 5321 §4.1.3) - bracketed IPv4
      addresses will use octet validation while *[IPv6:...] addresses* are
      only matched syntactically; Callers requiring semantic IPv6 domain
      validation should implement a custom Python check that uses a Pandas
      UDF to call *ipaddress.IPv6Address* methods.
    * Length caps (per RFC 5321 §4.5.3.1): 64 octets for local-parts, 254
      octets for the full address.

    Comments and folding whitespace (CFWS), obsolete grammar
    (*obs-local-part*, *obs-domain*, *obs-qtext*, *obs-qp*), and
    internationalized addresses (RFC 6531 / SMTPUTF8) are not supported;
    a separate check would be needed for each. Numeric and single-character
    TLDs are rejected (ICANN policy + practical interoperability).

    Null values will pass the check with no violation reported.

    Args:
        column: column to check; can be a string column name or a column expression

    Returns:
        Column object for condition
    """
    return _matches_pattern(column, DQPattern.EMAIL_ADDRESS)


@register_rule("row")
def is_valid_url(column: str | Column) -> Column:
    """Checks whether the values in the input column are valid URLs.

    Validates against the RFC 3986 §4.3 *absolute-URI* grammar: *scheme ":" hier-part* with an
    optional *"?" query* and *"#" fragment*. A scheme is required, so relative references such as
    */path* or *example.com* are rejected. Sub-delimiters (*!$&'()*+,;=*) are permitted unencoded
    inside a path, query, or fragment; any character outside the *unreserved* and *sub-delims* sets
    (spaces, or gen-delimiters such as *[* and *]* outside their structural role) must be
    percent-encoded to be accepted.

    Any syntactically valid scheme is accepted, which keeps non-network URLs such as *s3://*,
    *ftp://*, *mailto:* and *urn:* valid alongside *http://* and *https://*. Two consequences are
    worth noting:

    * This validates URL *syntax*, not safety or reachability. Script-bearing schemes
      (*javascript:alert(1)*) and inline payloads (*data:text/plain,hello*) are syntactically valid
      URLs and pass. Do not rely on this check to sanitize untrusted input before rendering or
      fetching it; gate the scheme explicitly for that, for example with *is_in_list* on an extracted
      scheme column or a *sql_expression* check.
    * RFC 3986 permits an empty host, so *file:///path* passes. Host presence is not enforced.

    Validation is purely syntactic: it does not verify that the host resolves or that the resource
    exists. Null values will pass the check with no violation reported.

    Args:
        column: column to check; can be a string column name or a column expression

    Returns:
        Column object for condition
    """
    return _matches_pattern(column, DQPattern.URL)


@register_rule("row")
def is_valid_national_id(column: str | Column, country: str = "US") -> Column:
    """Checks whether the values in the input column are valid national identification
    numbers (for example, US Social Security Numbers) for the given country.

    Validation is limited to *format* and *number ranges*; it does not verify that a
    number was actually issued.

    Supported countries are keyed by ISO 3166 alpha-2 code. For *US*, the
    *AAA-GG-SSSS* form is required, where the separators may be all hyphens, all
    single spaces, or omitted entirely (e.g. *123-45-6789*, *123 45 6789* or
    *123456789*), but must be used consistently. Structurally invalid ranges are
    rejected (area *000*, *666* and *900-999* - the latter covering ITINs; group
    *00*; serial *0000*). For *GB*, a National Insurance number consists of two
    letters, six digits, and a final *A*, *B*, *C*, or *D*; unallocated prefixes
    are rejected. For *IN*, a PAN consists of three letters, a holder-type letter
    (*A*, *B*, *C*, *F*, *G*, *H*, *J*, *L*, *P*, or *T*), another letter, four
    digits, and a final letter. These checks validate format only, not whether an
    identifier was issued.

    Null values will pass the check with no violation reported.

    Args:
        column: column to check; can be a string column name or a column expression
        country: ISO 3166 alpha-2 country code selecting the validation pattern (default: *US*)

    Returns:
        Column object for condition

    Raises:
        MissingParameterError: if *country* is None.
        InvalidParameterError: if *country* is not a string, or is not a supported country code.
    """
    if country is None:
        raise MissingParameterError("'country' is not provided.")

    if not isinstance(country, str):
        raise InvalidParameterError(f"'country' must be a string, got {type(country)} instead.")

    normalized_country = country.upper()
    pattern = _NATIONAL_ID_PATTERNS_BY_COUNTRY.get(normalized_country)
    if pattern is None:
        supported = ", ".join(sorted(_NATIONAL_ID_PATTERNS_BY_COUNTRY))
        raise InvalidParameterError(
            f"Unsupported country code for national ID validation: '{country}'. Supported: [{supported}]."
        )
    return _matches_pattern(column, pattern)


@register_rule("row")
def is_valid_uuid(column: str | Column, strict: bool = False) -> Column:
    """Checks whether the values in the input column are valid UUIDs (RFC 9562, obsoletes RFC 4122).

    By default, validates the canonical 8-4-4-4-12 hyphenated hex string form, case-insensitively.
    The all-zero Nil UUID, the all-one Max UUID, and legacy variant GUIDs all pass, since every
    common UUID library treats them as valid.

    When *strict* is True, the version nibble (1-8) and variant bits (8/9/a/b) are additionally
    enforced, so out-of-range version/variant values and the Nil and Max UUIDs are rejected.

    Null values will pass the check with no violation reported.

    Args:
        column: column to check; can be a string column name or a column expression
        strict: if True, also validate the version nibble and variant bits per RFC 9562 (default: False)

    Returns:
        Column object for condition
    """
    return _matches_pattern(column, DQPattern.UUID_STRICT if strict else DQPattern.UUID)


def load_iso_codes(resource_name: str) -> frozenset[str]:
    """Load a set of standard codes from a newline-delimited data file in the resources package.

    The large standard code lists are stored as data files rather than inline literals to keep them
    readable and easy to regenerate. See the files under *databricks/labs/dqx/resources* for the
    values and their authoritative sources.
    """
    # Read directly off the Traversable returned by files(): wrapping it in Path(str(...)) assumes a
    # real filesystem path, which is not guaranteed under a zipped wheel (zipimport).
    codes = frozenset((files("databricks.labs.dqx.resources") / resource_name).read_text(encoding="utf-8").split())
    if not codes:
        raise MissingResourceError(
            f"ISO code resource '{resource_name}' is missing or empty; reinstall the package or "
            "regenerate the resource file."
        )
    return codes


# ISO 3166-1 country codes. The authoritative source is
# https://www.iso.org/iso-3166-country-codes.html; the values were verified against it and cover the
# officially assigned codes as of July 2026. The code lists are stored as data files under the
# resources package and loaded via importlib.resources. To regenerate them, iterate
# pycountry.countries (which packages the ISO 3166-1 data) as a convenience, then reconcile against
# the official ISO list above before committing.
#
# Loaded lazily (on first call, then cached) rather than at module import time, so that a resource
# packaging problem only breaks this check, not the import of the whole check_funcs module.
@lru_cache(maxsize=1)
def _iso_3166_1_codes_by_format() -> dict[str, frozenset[str]]:
    return {
        "alpha-2": load_iso_codes("iso_3166_1_alpha_2.txt"),
        "alpha-3": load_iso_codes("iso_3166_1_alpha_3.txt"),
        "numeric": load_iso_codes("iso_3166_1_numeric.txt"),
    }


# ISO 4217 currency codes. The authoritative source is
# https://www.iso.org/iso-4217-currency-codes.html; the values were verified against it and cover
# the active codes as of July 2026. The code lists are stored as data files under the resources
# package and loaded via importlib.resources. To regenerate them, iterate pycountry.currencies
# (which packages the ISO 4217 data) as a convenience, reading each entry's alphabetic code (exposed
# by pycountry as the alpha_3 attribute) and numeric code, then reconcile against the official ISO
# list above before committing.
#
# Loaded lazily (on first call, then cached) rather than at module import time, so that a resource
# packaging problem only breaks this check, not the import of the whole check_funcs module.
@lru_cache(maxsize=1)
def _iso_4217_codes_by_format() -> dict[str, frozenset[str]]:
    return {
        "alphabetic": load_iso_codes("iso_4217_alphabetic.txt"),
        "numeric": load_iso_codes("iso_4217_numeric.txt"),
    }


# ISO 639 language codes. Two representations are supported: alpha-2 is ISO 639-1 (registration
# authority: Infoterm) and alpha-3 is ISO 639-3 (registration authority: SIL International,
# https://iso639-3.sil.org/); see is_valid_language_code for how the two formats relate. The code
# lists are stored as data files under the resources package and loaded via importlib.resources. To
# regenerate them, iterate pycountry.languages (which packages the ISO 639-1/639-3 data) as a
# convenience, reading each entry's alpha_2 and alpha_3 attributes, then reconcile against the
# official standard before committing.
#
# Loaded lazily (on first call, then cached) rather than at module import time, so that a resource
# packaging problem only breaks this check, not the import of the whole check_funcs module.
@lru_cache(maxsize=1)
def _iso_639_codes_by_format() -> dict[str, frozenset[str]]:
    return {
        "alpha-2": load_iso_codes("iso_639_1_alpha_2.txt"),
        "alpha-3": load_iso_codes("iso_639_3_alpha_3.txt"),
    }


class _IsoStandard(NamedTuple):
    """Registry entry for an ISO standard: its lazy code-set loader and user-facing noun.

    *kind* ("country"/"currency"/"language") is the word used in error and violation messages.
    Carrying it here (rather than deriving it from the standard name) means adding a new standard
    forces supplying its label instead of silently defaulting.
    """

    codes_by_format: Callable[[], dict[str, frozenset[str]]]
    kind: str


# Registry of the ISO standards these checks validate against, keyed by the standard's name.
_ISO_3166_1 = "ISO 3166-1"
_ISO_4217 = "ISO 4217"
_ISO_639 = "ISO 639"
_ISO_CODES_BY_STANDARD: dict[str, _IsoStandard] = {
    _ISO_3166_1: _IsoStandard(_iso_3166_1_codes_by_format, "country"),
    _ISO_4217: _IsoStandard(_iso_4217_codes_by_format, "currency"),
    _ISO_639: _IsoStandard(_iso_639_codes_by_format, "language"),
}


# Precomputed once on first use and cached: the literal lists never change at runtime, so building
# them per call (sorted() + one F.lit() per code) would repeat needless work on every check
# evaluation. Keyed by (standard, format, lower) so the case-sensitive and case-insensitive variants
# share one cache across all ISO standards; numeric never requests lower=True since it has no case.
@lru_cache(maxsize=None)
def _iso_literals(standard: str, fmt: str, lower: bool) -> list[Column]:
    codes = _ISO_CODES_BY_STANDARD[standard].codes_by_format()[fmt]
    return [F.lit(code.lower() if lower else code) for code in sorted(codes)]


def _is_valid_iso_code(column: str | Column, code_format: str, case_sensitive: bool, standard: str) -> Column:
    """Shared implementation for the ISO 3166-1 country, ISO 4217 currency, and ISO 639 language code checks.

    Validates *column* against the code set for *standard* (one of the keys of
    *_ISO_CODES_BY_STANDARD*) in the requested *code_format*, using a case-sensitive membership test
    by default. See *is_valid_country_code* / *is_valid_currency_code* / *is_valid_language_code* for
    the user-facing contract.
    """
    if code_format is None:
        raise MissingParameterError("'code_format' is not provided.")
    if not isinstance(code_format, str):
        raise InvalidParameterError(f"'code_format' must be a string, got {type(code_format)} instead.")
    iso_standard = _ISO_CODES_BY_STANDARD[standard]
    kind = iso_standard.kind
    normalized_format = code_format.lower()
    codes_by_format = iso_standard.codes_by_format()
    if normalized_format not in codes_by_format:
        supported = ", ".join(sorted(codes_by_format))
        raise InvalidParameterError(
            f"Unsupported code_format for {kind} code validation: '{code_format}'. Supported: [{supported}]."
        )
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if normalized_format == "numeric":
        # Numeric codes have no case, so case_sensitive is a no-op. Cast explicitly to string: without
        # it, comparing a non-string (e.g. int) column against the string literals below makes Spark
        # coerce the literals to the column's type instead, silently stripping leading zeros (e.g.
        # "004" -> 4) and letting an unpadded value like 4 match a code that requires "004".
        col_expr_compare = col_expr.cast("string")
        allowed = _iso_literals(standard, normalized_format, lower=False)
    elif case_sensitive:
        col_expr_compare = col_expr
        allowed = _iso_literals(standard, normalized_format, lower=False)
    else:
        col_expr_compare = to_lowercase(col_expr)
        allowed = _iso_literals(standard, normalized_format, lower=True)
    # isin() already yields NULL for NULL input (SQL null propagation), and make_condition treats
    # NULL as a pass, so no explicit isNotNull() guard is needed.
    condition = ~col_expr_compare.isin(*allowed)
    return make_condition(
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is not a valid {standard} {kind} code"),
        ),
        f"{col_str_norm}_is_not_a_valid_{kind}_code",
    )


@register_rule("row")
def is_valid_country_code(column: str | Column, code_format: str = "alpha-2", case_sensitive: bool = True) -> Column:
    """Checks whether the values in the input column are valid ISO 3166-1 country codes.

    ISO 3166-1 defines three code representations, selected with *code_format*:

    * *alpha-2* (default): the two-letter code, e.g. *US*, *GB*, *DE*.
    * *alpha-3*: the three-letter code, e.g. *USA*, *GBR*, *DEU*.
    * *numeric*: the three-digit code, e.g. *840*, *826*, *276*.

    The valid codes follow the ISO 3166-1 standard; see https://www.iso.org/iso-3166-country-codes.html.
    Only officially assigned codes are accepted; user-assigned codes (e.g. *XK* for Kosovo) and
    reserved codes are intentionally excluded. Numeric codes are the three-digit, zero-padded form
    (e.g. *004*), so a numeric input column must preserve the leading zeros; a non-string column is
    cast to string for comparison, but the cast does not add back zero-padding an integer type may
    have dropped (e.g. an *int* column value *4* is compared as the string *"4"*, not *"004"*, and is
    correctly flagged as invalid).

    By default the comparison is case-sensitive; pass *case_sensitive* as False to accept values in
    any case. *case_sensitive* has no effect for *numeric* codes, which contain only digits.
    *code_format* matching itself is case-insensitive (*"NUMERIC"*/*"Alpha-2"* are also accepted).
    Null values will pass the check with no violation reported.

    For best performance with large lists in general, prefer the *foreign_key* check function; the
    fixed ISO 3166-1 code lists used here are small enough (up to 249 codes) that this is not a
    concern.

    Args:
        column: column to check; can be a string column name or a column expression
        code_format: ISO 3166-1 code representation to validate against: *alpha-2* (default),
            *alpha-3*, or *numeric*; matching is case-insensitive
        case_sensitive: whether to perform a case-sensitive comparison (default: True); ignored when
            *code_format* is *numeric*

    Returns:
        Column object for condition

    Raises:
        MissingParameterError: if *code_format* is None.
        InvalidParameterError: if *code_format* is not a string, or is not a supported representation.
    """
    return _is_valid_iso_code(column, code_format, case_sensitive, standard=_ISO_3166_1)


@register_rule("row")
def is_valid_currency_code(
    column: str | Column, code_format: str = "alphabetic", case_sensitive: bool = True
) -> Column:
    """Checks whether the values in the input column are valid ISO 4217 currency codes.

    ISO 4217 defines two code representations, selected with *code_format*:

    * *alphabetic* (default): the three-letter code, e.g. *USD*, *EUR*, *JPY*.
    * *numeric*: the three-digit code, e.g. *840*, *978*, *392*.

    The valid codes follow the ISO 4217 standard; see https://www.iso.org/iso-4217-currency-codes.html.
    Every code assigned by the standard is accepted, which includes codes that are not spendable
    currencies, such as *XXX* (no currency), *XTS* (reserved for testing), the precious metals
    (*XAU*, *XAG*, *XPT*, *XPD*) and *XDR* (IMF special drawing rights). Numeric codes are the
    three-digit, zero-padded form (e.g. *036*), so a numeric input column must preserve the leading
    zeros; a non-string column is cast to string for comparison, but the cast does not add back
    zero-padding an integer type may have dropped (e.g. an *int* column value *8* is compared as the
    string *"8"*, not *"008"*, and is flagged as invalid). If codes are stored as unpadded integers,
    zero-pad the column before calling this check, e.g. *F.lpad(column.cast("string"), 3, "0")*.

    By default the comparison is case-sensitive; pass *case_sensitive* as False to accept values in
    any case. *case_sensitive* has no effect for *numeric* codes, which contain only digits.
    *code_format* matching itself is case-insensitive (*"NUMERIC"*/*"Alphabetic"* are also accepted).
    Null values will pass the check with no violation reported.

    For best performance with large lists in general, prefer the *foreign_key* check function; the
    fixed ISO 4217 code lists used here are small enough (178 codes) that this is not a concern.

    Args:
        column: column to check; can be a string column name or a column expression
        code_format: ISO 4217 code representation to validate against, either *alphabetic* (default)
            or *numeric*; matching is case-insensitive
        case_sensitive: whether to perform a case-sensitive comparison (default: True); ignored when
            *code_format* is *numeric*

    Returns:
        Column object for condition

    Raises:
        MissingParameterError: if *code_format* is None.
        InvalidParameterError: if *code_format* is not a string, or is not a supported representation.
    """
    return _is_valid_iso_code(column, code_format, case_sensitive, standard=_ISO_4217)


# ISO 3166-2 country subdivision codes (states, provinces, regions, etc.). The authoritative source
# is https://www.iso.org/obp; the values were verified against it and cover the officially assigned
# codes as of July 2026. Unlike ISO 3166-1/ISO 4217, there is only one code representation (e.g.
# *US-CA*, *GB-ENG*), so there is no *code_format* parameter. The code list is stored as a data file
# under the resources package and loaded via importlib.resources. To regenerate it, iterate
# pycountry.subdivisions (which packages the ISO 3166-2 data) as a convenience, then reconcile
# against the official standard before committing.
#
# Loaded lazily (on first call, then cached) rather than at module import time, so that a resource
# packaging problem only breaks this check, not the import of the whole check_funcs module.
@lru_cache(maxsize=1)
def _iso_3166_2_codes() -> frozenset[str]:
    return load_iso_codes("iso_3166_2.txt")


# Precomputed once on first use and cached, mirroring _iso_literals for the same reason: the literal
# list never changes at runtime, so building it per call would repeat needless work on every check
# evaluation.
@lru_cache(maxsize=None)
def _iso_3166_2_literals(lower: bool) -> list[Column]:
    codes = _iso_3166_2_codes()
    return [F.lit(code.lower() if lower else code) for code in sorted(codes)]


@register_rule("row")
def is_valid_subdivision_code(
    column: str | Column, case_sensitive: bool = True, country_column: str | Column | None = None
) -> Column:
    """Checks whether the values in the input column are valid ISO 3166-2 country subdivision codes.

    ISO 3166-2 codes identify subdivisions (states, provinces, regions, etc.) of a country, e.g.
    *US-CA* (California, US), *GB-ENG* (England, GB), *DE-BY* (Bavaria, DE). Every code embeds its
    country's ISO 3166-1 alpha-2 prefix, so a plain membership check against the full code list
    already rejects a subdivision suffix paired with the wrong country (e.g. *US-BY* is not itself a
    registered code, even though *US* and *BY* are each valid on their own).

    If the checked column and a country code live in separate columns, pass *country_column* to
    additionally verify that the subdivision's country prefix matches that column's value for the
    same row (e.g. *country_column="country"* with *column="subdivision"* flags a row where
    *subdivision="US-CA"* but *country="GB"*). *country_column* can be a string column name or a
    column expression.

    By default the comparison is case-sensitive; pass *case_sensitive* as False to accept values in
    any case. *case_sensitive* also governs the *country_column* cross-check: with the default
    *case_sensitive=True*, *column="US-CA"* paired with a *country_column* value of *"us"* is flagged
    as a mismatch, since the comparison is exact on both sides. Null values will pass the check with
    no violation reported; a null *country_column* value for an otherwise-valid *column* value also
    passes, since there is nothing to cross-check.

    For best performance with large lists in general, prefer the *foreign_key* check function; the
    ISO 3166-2 code list is large enough that *foreign_key* may perform better for high-volume
    checks.

    Args:
        column: column to check; can be a string column name or a column expression
        case_sensitive: whether to perform a case-sensitive comparison (default: True)
        country_column: optional column name or column expression holding the expected ISO 3166-1
            alpha-2 country code; when provided, also flags a row where *column*'s country prefix
            does not match this column's value

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if case_sensitive:
        col_expr_compare = col_expr
        allowed = _iso_3166_2_literals(lower=False)
    else:
        col_expr_compare = to_lowercase(col_expr)
        allowed = _iso_3166_2_literals(lower=True)

    code_is_invalid = ~col_expr_compare.isin(*allowed)

    if country_column is None:
        condition = code_is_invalid
        message = F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is not a valid ISO 3166-2 subdivision code"),
        )
    else:
        _, country_expr_str, country_expr = get_normalized_column_and_expr(country_column)
        country_expr_compare = country_expr if case_sensitive else to_lowercase(country_expr)
        prefix_expr = F.split(col_expr_compare, "-").getItem(0)
        # != yields NULL (not True) when either side is NULL, so a null country_column passes.
        condition = code_is_invalid | (prefix_expr != country_expr_compare)
        message = F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is not a valid ISO 3166-2 subdivision code for country '"),
            F.when(country_expr.isNull(), F.lit("null")).otherwise(country_expr.cast("string")),
            F.lit(f"' in Column '{country_expr_str}'"),
        )

    return make_condition(
        condition,
        message,
        f"{col_str_norm}_is_not_a_valid_subdivision_code",
    )


@register_rule("row")
def is_valid_language_code(column: str | Column, code_format: str = "alpha-2", case_sensitive: bool = True) -> Column:
    """Checks whether the values in the input column are valid ISO 639 language codes.

    ISO 639 defines two code representations, selected with *code_format*:

    * *alpha-2* (default): the two-letter ISO 639-1 code, e.g. *en*, *fr*, *de* (covering
      macrolanguages and individual languages in common use).
    * *alpha-3*: the three-letter ISO 639-3 code, e.g. *eng*, *fra*, *deu* (the comprehensive
      registry covering all known languages, including ancient, extinct and constructed ones).

    Unlike *is_valid_country_code*/*is_valid_currency_code*, *alpha-2* is not a subset
    representation of every *alpha-3* entry: most *alpha-3* codes have no *alpha-2* counterpart, since
    ISO 639-3 covers far more languages than ISO 639-1. Legacy ISO 639-2 bibliographic codes that
    differ from the terminology code (e.g. *ger* for German, instead of *deu*) are not accepted.
    Every code still recognized by the registration authorities is accepted, including deprecated
    *alpha-2* codes not yet withdrawn from circulation (e.g. *sh* for Serbo-Croatian). ISO 639 codes
    are conventionally lowercase; *case_sensitive* compares against the codes as registered.

    By default the comparison is case-sensitive; pass *case_sensitive* as False to accept values in
    any case. *code_format* matching itself is case-insensitive (*"ALPHA-3"*/*"Alpha-2"* are also
    accepted). Null values will pass the check with no violation reported.

    For best performance with large lists in general, prefer the *foreign_key* check function; the
    *alpha-2* list is small, but the *alpha-3* list is large enough that *foreign_key* may perform
    better for high-volume checks.

    Args:
        column: column to check; can be a string column name or a column expression
        code_format: ISO 639 code representation to validate against, either *alpha-2* (default) or
            *alpha-3*; matching is case-insensitive
        case_sensitive: whether to perform a case-sensitive comparison (default: True)

    Returns:
        Column object for condition

    Raises:
        MissingParameterError: if *code_format* is None.
        InvalidParameterError: if *code_format* is not a string, or is not a supported representation.
    """
    return _is_valid_iso_code(column, code_format, case_sensitive, standard=_ISO_639)


@register_rule("row")
def is_ipv4_address_in_cidr(column: str | Column, cidr_block: str) -> Column:
    """
    Checks if an IPv4 column value falls within the given CIDR block.

    Args:
        column: column to check; can be a string column name or a column expression
        cidr_block: CIDR block string (e.g., '192.168.1.0/24')

    Returns:
        Column object for condition

    Raises:
        MissingParameterError: if *cidr_block* is None.
        InvalidParameterError: if *cidr_block* is an empty string.
        InvalidParameterError: if *cidr_block* is provided but not in valid IPv4 CIDR notation.
    """
    if cidr_block is None:
        raise MissingParameterError("'cidr_block' is not provided.")

    if not isinstance(cidr_block, str):
        raise InvalidParameterError(f"'cidr_block' must be a string, got {type(cidr_block)} instead.")

    if not cidr_block:
        raise InvalidParameterError("'cidr_block' must be a non-empty string.")

    if not re.match(_pattern_for_python_re(DQPattern.IPV4_CIDR_BLOCK), cidr_block):
        raise InvalidParameterError(f"CIDR block '{cidr_block}' is not a valid IPv4 CIDR block.")

    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    cidr_col_expr = F.lit(cidr_block)
    ipv4_msg_col = is_valid_ipv4_address(column)

    ip_bits_col = _convert_ipv4_to_bits(col_expr)
    cidr_ip_bits_col, cidr_prefix_length_col = _convert_ipv4_cidr_to_bits_and_prefix(cidr_col_expr)
    ip_net = _get_network_address(ip_bits_col, cidr_prefix_length_col, IPV4_BIT_LENGTH)
    cidr_net = _get_network_address(cidr_ip_bits_col, cidr_prefix_length_col, IPV4_BIT_LENGTH)

    cidr_msg = F.concat_ws(
        "",
        F.lit("Value '"),
        col_expr.cast("string"),
        F.lit(f"' in Column '{col_expr_str}' is not in the CIDR block '{cidr_block}'"),
    )
    return make_condition(
        condition=ipv4_msg_col.isNotNull() | (ip_net != cidr_net),
        message=F.when(ipv4_msg_col.isNotNull(), ipv4_msg_col).otherwise(cidr_msg),
        alias=f"{col_str_norm}_is_not_ipv4_in_cidr",
    )


@not_for_array_paths
@register_rule("row")
def is_valid_ipv6_address(column: str | Column) -> Column:
    """
    Validate if the column contains properly formatted IPv6 addresses.

    Args:
        column: The column to check; can be a string column name or a Column expression.

    Returns:
        Column object for condition indicating whether a value is a valid IPv6 address.
    """
    warnings.warn(
        "IPv6 Address validation uses pandas user-defined functions which may degrade performance. "
        "Sample or limit large datasets when running IPV6 address validation.",
        UserWarning,
    )

    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)

    is_valid_ipv6_address_udf = _build_is_valid_ipv6_address_udf()
    ipv6_match_condition = is_valid_ipv6_address_udf(col_expr)
    final_condition = F.when(col_expr.isNotNull(), ~ipv6_match_condition).otherwise(F.lit(None))
    condition_str = f"' in Column '{col_expr_str}' does not match pattern 'IPV6_ADDRESS'"

    return make_condition(
        final_condition,
        F.concat_ws("", F.lit("Value '"), col_expr.cast("string"), F.lit(condition_str)),
        f"{col_str_norm}_does_not_match_pattern_ipv6_address",
    )


@not_for_array_paths
@register_rule("row")
def is_ipv6_address_in_cidr(column: str | Column, cidr_block: str) -> Column:
    """
    Fail if IPv6 is invalid OR (valid AND not in CIDR). Null for null inputs.

    Args:
        column: The column to check; can be a string column name or a Column expression.
        cidr_block: The CIDR block to check against.

    Returns:
        Column: A Column expression indicating whether each value is not a valid IPv6 address or not in the CIDR block.

    Raises:
        MissingParameterError: If *cidr_block* is None.
        InvalidParameterError: If *cidr_block* is an empty string.
        InvalidParameterError: if *cidr_block* is provided but not in valid IPv6 CIDR notation.
    """
    warnings.warn(
        "Checking if an IPv6 Address is in CIDR block uses pandas user-defined functions "
        "which may degrade performance. Sample or limit large datasets when running IPv6 validation.",
        UserWarning,
    )

    if cidr_block is None:
        raise MissingParameterError("'cidr_block' is not provided.")

    if not isinstance(cidr_block, str):
        raise InvalidParameterError(f"'cidr_block' must be a string, got {type(cidr_block)} instead.")

    if not cidr_block:
        raise InvalidParameterError("'cidr_block' must be a non-empty string.")

    if not _is_valid_ipv6_cidr_block(cidr_block):
        raise InvalidParameterError(f"CIDR block '{cidr_block}' is not a valid IPv6 CIDR block.")

    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    cidr_lit = F.lit(cidr_block)
    ipv6_msg_col = is_valid_ipv6_address(column)
    is_valid_ipv6 = ipv6_msg_col.isNull()
    in_cidr = _build_is_ipv6_address_in_cidr_udf()(col_expr, cidr_lit)
    condition = F.when(col_expr.isNull(), F.lit(None)).otherwise(
        F.when(~is_valid_ipv6, F.lit(True)).otherwise(~in_cidr)
    )
    cidr_msg = F.concat_ws(
        "",
        F.lit("Value '"),
        col_expr.cast("string"),
        F.lit("' in Column '"),
        F.lit(col_expr_str),
        F.lit(f"' is not in the CIDR block '{cidr_block}'"),
    )
    message = F.when(~is_valid_ipv6, ipv6_msg_col).otherwise(cidr_msg)

    return make_condition(
        condition=condition,
        message=message,
        alias=f"{col_str_norm}_is_not_ipv6_in_cidr",
    )


@register_rule("row")
def is_data_fresh(
    column: str | Column,
    max_age_minutes: int,
    base_timestamp: str | datetime.date | datetime.datetime | Column | None = None,
) -> Column:
    """Checks whether the values in the timestamp column are not older than the specified number of minutes from the base timestamp column.

    This is useful for identifying stale data due to delayed pipelines and helps catch upstream issues early.

    Args:
        column: column to check; can be a string column name or a column expression containing timestamp values
        max_age_minutes: maximum age in minutes before data is considered stale
        base_timestamp: (optional) set base timestamp column from which the stale check is calculated, if not provided uses current_timestamp()

    Returns:
        Column object for condition
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    if base_timestamp is None:
        base_timestamp = F.current_timestamp()
    base_timestamp_col_expr = get_limit_expr(base_timestamp)
    # Calculate the threshold timestamp (base time - max_age_minutes)
    threshold_timestamp = base_timestamp_col_expr - F.expr(f"INTERVAL {max_age_minutes} MINUTES")

    # Check if the timestamp is older than the threshold (stale)
    condition = col_expr < threshold_timestamp

    return make_condition(
        condition,
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is older than {max_age_minutes} minutes from base timestamp '"),
            base_timestamp_col_expr.cast("string"),
            F.lit("'"),
        ),
        f"{col_str_norm}_is_data_fresh",
    )


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def has_no_outliers(column: str | Column, row_filter: str | None = None) -> tuple[Column, Callable]:
    """
    Build an outlier check condition and closure for dataset-level validation.

    This function uses a statistical method called MAD (Median Absolute Deviation) to check whether
    the specified column's values are within the calculated limits. The lower limit is calculated as
    median - 3.5 * MAD and the upper limit as median + 3.5 * MAD. Values outside these limits are considered outliers.


    Args:
        column: column to check; can be a string column name or a column expression
        row_filter: Optional SQL expression for filtering rows before checking for outliers. Auto-injected from the check filter.


    Returns:
        A tuple of:
            - A Spark Column representing the condition for outliers violations.
            - A closure that applies the outliers check and adds the necessary condition/count columns.
    """
    column = F.col(column) if isinstance(column, str) else column

    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)

    unique_str = uuid.uuid4().hex  # make sure any column added to the dataframe is unique
    condition_col = f"__condition_{col_str_norm}_{unique_str}"
    lower_bound_col = f"__lower_bound_{col_str_norm}_{unique_str}"
    upper_bound_col = f"__upper_bound_{col_str_norm}_{unique_str}"

    def apply(df: DataFrame, input_df: DataFrame | None = None) -> DataFrame:
        """
        Apply the outlier detection logic to the DataFrame.

        Args:
            df: The DataFrame to validate for outliers.
            input_df: Optional untouched input DataFrame to compute the bounds from. Defaults to *df*.

        Returns:
            The DataFrame with additional bound and condition columns for outlier detection.
        """
        source_df = df if input_df is None else input_df
        column_type = source_df.schema[col_expr_str].dataType
        if not isinstance(column_type, (types.NumericType)):
            raise InvalidParameterError(
                f"Column '{col_expr_str}' must be of numeric type to perform outlier detection using MAD method, "
                f"but got type '{column_type.simpleString()}' instead."
            )
        # Validate and compile the filter (rejecting unsafe SQL); keep None when no filter is given so
        # the MAD calculation stays a true no-op instead of filtering on F.lit(True).
        filter_condition = safe_filter_expr(row_filter) if row_filter else None
        bounds_df = median_absolute_deviation_bounds_df(
            source_df, col_expr_str, filter_condition, lower_bound_col, upper_bound_col
        )

        # Bounds are null when median or MAD could not be calculated, so no outliers are detected.
        outside_bounds_condition = (col_expr < F.col(lower_bound_col)) | (col_expr > F.col(upper_bound_col))
        # Restrict the flagged rows to the filtered subset when a filter is present.
        outlier_condition = (
            (filter_condition & outside_bounds_condition) if filter_condition is not None else outside_bounds_condition
        )

        return df.crossJoin(bounds_df).withColumn(condition_col, F.when(outlier_condition, True).otherwise(False))

    condition = make_condition(
        condition=F.col(condition_col),
        message=F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is an outlier as per MAD."),
        ),
        alias=f"{col_str_norm}_has_outliers",
    )
    return condition, apply


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def is_unique(
    columns: list[str | Column],
    nulls_distinct: bool = True,
    row_filter: str | None = None,
    trim_strings: bool = False,
) -> tuple[Column, Callable]:
    """
    Build a uniqueness check condition and closure for dataset-level validation.

    This function checks whether the specified columns contain unique values within the dataset
    and reports rows with duplicate combinations. When *nulls_distinct*
    is True (default), rows with NULLs are treated as distinct (SQL ANSI behavior); otherwise,
    NULLs are treated as equal when checking for duplicates.

    Not supported on streaming DataFrames. Apply it to each micro-batch inside foreachBatch instead,
    where uniqueness is validated within that micro-batch only.

    Args:
        columns: List of column names (str) or Spark Column expressions to validate for uniqueness.
        nulls_distinct: Whether NULLs are treated as distinct (default: True).
        row_filter: Optional SQL expression for filtering rows before checking uniqueness. Auto-injected from the check filter.
        trim_strings: Whether to trim leading and trailing spaces from string keys before
            checking uniqueness (default: False). Non-string keys and input values are unchanged.
            Nested string values inside arrays or structs are not trimmed.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for uniqueness violations.
            - A closure that applies the uniqueness check and adds the necessary condition/count columns.
    """
    if len(columns) == 1:
        single_key = columns[0]
        column = F.col(single_key) if isinstance(single_key, str) else single_key
    else:  # composite key
        column = F.struct(*[F.col(col) if isinstance(col, str) else col for col in columns])

    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)

    unique_str = uuid.uuid4().hex  # make sure any column added to the dataframe is unique
    condition_col = f"__condition_{col_str_norm}_{unique_str}"
    count_col = f"__count_{col_str_norm}_{unique_str}"

    def apply(df: DataFrame) -> DataFrame:
        """
        Apply the uniqueness check logic to the DataFrame.

        Adds columns indicating whether the row violates uniqueness, and how many duplicates exist.
        The condition is applied during check evaluation to flag duplicates.

        Args:
            df: The input DataFrame to validate for uniqueness.

        Returns:
            The DataFrame with additional condition and count columns for uniqueness validation.
        """
        window_count_col = f"__window_count_{col_str_norm}_{unique_str}"

        partition_expr = col_expr
        if trim_strings:
            key_columns = [F.col(col) if isinstance(col, str) else col for col in columns]
            key_schema = df.select(*key_columns).schema
            normalized_keys = [
                F.trim(key) if isinstance(field.dataType, types.StringType) else key
                for key, field in zip(key_columns, key_schema.fields)
            ]
            partition_expr = normalized_keys[0] if len(normalized_keys) == 1 else F.struct(*normalized_keys)

        w = Window.partitionBy(partition_expr)

        filter_condition = F.lit(True)
        if row_filter:
            filter_condition = filter_condition & safe_filter_expr(row_filter)

        if nulls_distinct:
            # All columns must be non-null
            for col in columns:
                col_ref = F.col(col) if isinstance(col, str) else col
                filter_condition = filter_condition & col_ref.isNotNull()

        # Conditionally count only matching rows within the window
        df = df.withColumn(window_count_col, F.sum(F.when(filter_condition, F.lit(1)).otherwise(F.lit(0))).over(w))

        df = (
            # Add condition column used in make_condition
            df.withColumn(condition_col, filter_condition & (F.col(window_count_col) > 1))
            .withColumn(count_col, F.coalesce(F.col(window_count_col), F.lit(0)))
            .drop(window_count_col)
        )

        return df

    condition = make_condition(
        condition=F.col(condition_col),
        message=F.concat_ws(
            "",
            F.lit("Value '"),
            (
                col_expr.cast("string")
                if nulls_distinct
                else F.when(col_expr.isNull(), F.lit("null")).otherwise(col_expr.cast("string"))
            ),
            F.lit(f"' in column '{col_expr_str}' is not unique, found "),
            F.col(count_col).cast("string"),
            F.lit(" duplicates"),
        ),
        alias=f"{col_str_norm}_is_not_unique",
    )

    return condition, apply


@row_preserving
@register_rule("dataset")
def foreign_key(
    columns: list[str | Column],
    ref_columns: list[str | Column],
    ref_df_name: str | None = None,  # must provide reference DataFrame name
    ref_table: str | None = None,  # or reference table name
    negate: bool = False,
    row_filter: str | None = None,
    null_safe: bool = False,
    broadcast_ref: bool = False,
) -> tuple[Column, Callable]:
    """
    Build a foreign key check condition and closure for dataset-level validation.

    This function verifies that values in the specified foreign key columns exist (or don't exist, if *negate=True*) in
    the corresponding reference columns of another DataFrame or table. Rows where
    foreign key values do not match the reference are reported as violations.

    By default, NULL values in the foreign key columns are ignored (SQL ANSI behavior).
    When *null_safe=True*, NULL foreign-key values are matched against NULL reference values.

    Args:
        columns: List of column names (str) or Column expressions in the dataset (foreign key).
        ref_columns: List of column names (str) or Column expressions in the reference dataset.
        ref_df_name: Name of the reference DataFrame (used when passing DataFrames directly).
        ref_table: Name of the reference table (used when reading from catalog).
        negate: If True, the condition is negated (i.e., the check fails when the foreign key values exist in the
            reference DataFrame/Table). If False, the check fails when the foreign key values do not exist in the reference.
        row_filter: Optional SQL expression for filtering rows before checking the foreign key. Auto-injected from the check filter.
        null_safe: If True, checks NULL foreign key values to match NULL reference values.
            If False, skips NULL values in the foreign key columns. False is a default.
        broadcast_ref: If True, adds a broadcast hint to the deduplicated reference values. Values are copied to every
            executor. Enable this option only for small reference tables. False is a default.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for foreign key violations.
            - A closure that applies the foreign key validation by joining against the reference.

    Raises:
        MissingParameterError:
            - if neither *ref_df_name* nor *ref_table* is provided.
        InvalidParameterError:
            - if both *ref_df_name* and *ref_table* are provided.
            - if the number of *columns* and *ref_columns* do not match.
            - if *ref_df_name* is not found in the provided *ref_dfs* dictionary.
    """
    _validate_ref_params(columns, ref_columns, ref_df_name, ref_table)

    key = _resolve_foreign_key_columns(columns, ref_columns, null_safe)
    unique_str = uuid.uuid4().hex  # make sure any column added to the dataframe is unique
    condition_col = f"__{key.source_name}_{unique_str}"

    def apply(
        df: DataFrame,
        spark: SparkSession,
        ref_dfs: dict[str, DataFrame],
        reference_cache: ReferenceDataFrameCache | None = None,
    ) -> DataFrame:
        """
        Apply the foreign key check logic to the DataFrame.

        Joins the dataset with the reference DataFrame or table to verify the foreign key values.
        Adds a condition column indicating whether each row violates the foreign key constraint.

        Args:
            df: The input DataFrame to validate.
            spark: SparkSession used if reading a reference table.
            ref_dfs: Dictionary of reference DataFrames (by name), used for joins.
            reference_cache: Optional per-run cache of reference projections shared by compatible checks.

        Returns:
            The DataFrame with an additional condition column for foreign key validation.
        """
        ref_alias = f"__ref_{key.source_name}_{unique_str}"
        ref_df_distinct = _get_distinct_reference_values(
            ref_df_name,
            ref_table,
            ref_dfs,
            spark,
            key.reference_expression,
            key.reference_cache_key,
            reference_cache,
        ).select(F.col(_REFERENCE_VALUE_COLUMN).alias(ref_alias))
        if broadcast_ref:
            ref_df_distinct = F.broadcast(ref_df_distinct)

        filter_expr = safe_filter_expr(row_filter)

        # col_expr.isNotNull() only filters rows in the single-column non-null-safe path;
        # when col_expr is a struct (composite keys or null_safe=True), the struct is never NULL
        # so the guard is a no-op but kept for clarity
        joined = df.join(
            ref_df_distinct,
            on=(key.source_expression == F.col(ref_alias)) & key.source_expression.isNotNull() & filter_expr,
            how="left",
        )

        base_condition = key.not_null_condition & key.source_expression.isNotNull() & filter_expr
        match_failed = F.col(ref_alias).isNull()
        match_succeeded = F.col(ref_alias).isNotNull()
        violation_condition = base_condition & (match_succeeded if negate else match_failed)

        # FK violation: no match found for non-null FK values if negate=False, opposite if negate=True
        # Add condition column used in make_condition
        result_df = joined.withColumn(condition_col, violation_condition)

        return result_df

    op_name = "exists_in" if negate else "not_exists_in"

    condition = make_condition(
        condition=F.col(condition_col),
        message=F.concat_ws(
            "",
            F.lit("Value '"),
            F.when(key.source_display_expression.isNull(), F.lit("null")).otherwise(
                key.source_display_expression.cast("string")
            ),
            F.lit("' in column '"),
            F.lit(key.source_display),
            F.lit(f"' {'' if negate else 'not '}found in reference column '"),
            F.lit(key.reference_display),
            F.lit("'"),
        ),
        alias=f"{key.source_name}_{op_name}_ref_{key.reference_name}",
    )

    return condition, apply


@not_supported_in_streaming
@requires_dbr_version(VECTOR_MATCH_MIN_DBR_VERSION, when=uses_vector_matching)
@row_preserving
@register_rule("dataset")
def has_fuzzy_match(
    columns: list[str | Column],
    ref_columns: list[str | Column],
    fuzzy_matching_options: FuzzyMatchOptions,
    ref_df_name: str | None = None,
    ref_table: str | None = None,
    negate: bool = False,
    row_filter: str | None = None,
    broadcast_ref: bool = False,
) -> tuple[Column, Callable]:
    """
    Build a fuzzy reference check condition and closure for dataset-level validation. Flags rows whose key values
    have no sufficiently similar value (or, if *negate=True*, have a similar value) in the reference columns of
    another DataFrame or table. Each row is compared with its single best-matching reference value, and the row
    count is unchanged. NULL keys are skipped.

    Supported match methods:
        - *levenshtein*: string edit distance. Atomic values such as numbers and dates are cast to string; array
          columns such as embeddings raise Spark's *DATATYPE_MISMATCH* error, use a vector method for them. For
          composite keys, distances are summed and similarity is *1 - distance / max(length)* over all key
          columns. Every distinct source key is
          compared with every distinct reference key, so the cost is quadratic; keep the reference small and
          consider enabling *broadcast_ref* for better performance.
        - *vector_cosine* and *vector_l2*: nearest-neighbor search with the Databricks SQL *NEAREST BY* join over a
          single *array<float>* embedding column. Embeddings must be computed beforehand. Requires Databricks
          Runtime 18.1 or above; *DQEngine* raises *InvalidCheckError* when applying the check on older runtimes.

    Args:
        columns: List of column names (str) or Column expressions in the dataset.
        ref_columns: List of column names (str) or Column expressions in the reference dataset.
        fuzzy_matching_options: Fuzzy matching options:
            - *method*: *levenshtein* (default), *vector_cosine* or *vector_l2*.
            - *max_distance*: maximum distance of a match: total edit distance for *levenshtein*,
              *1 - cosine similarity* for *vector_cosine*, L2 distance for *vector_l2*.
            - *min_similarity*: minimum similarity of a match, between 0 and 1. Not supported for *vector_l2*.
              Exactly one of *max_distance* and *min_similarity* is required.
            - *case_sensitive*: whether *levenshtein* matching is case-sensitive (default True).
            - *trim_strings*: whether *levenshtein* matching trims leading and trailing whitespace (default False).
        ref_df_name: Name of the reference DataFrame (used when passing DataFrames directly).
        ref_table: Name of the reference table (used when reading from catalog).
        negate: If True, the check fails when a similar value exists in the reference.
        row_filter: Optional SQL expression for filtering rows before checking. Auto-injected from the check filter.
        broadcast_ref: If True, adds a broadcast hint to the distinct reference values. False is a default.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for violations.
            - A closure that applies the check by matching against the reference.

    Raises:
        MissingParameterError:
            - if neither *ref_df_name* nor *ref_table* is provided.
            - if *fuzzy_matching_options* is None.
        InvalidParameterError:
            - if both *ref_df_name* and *ref_table* are provided.
            - if the number of *columns* and *ref_columns* do not match.
            - if *fuzzy_matching_options* is invalid.
            - if either DataFrame is streaming.

    Note:
        Fuzzy matching requires batch DataFrames. To check a stream, apply the check inside *foreachBatch*.
    """
    _validate_ref_params(columns, ref_columns, ref_df_name, ref_table)
    matcher = build_fuzzy_matcher(fuzzy_matching_options, len(columns))
    if matcher is None:
        raise MissingParameterError("'fuzzy_matching_options' is required; use 'foreign_key' for exact matching.")
    return _fuzzy_match_check(columns, ref_columns, ref_df_name, ref_table, matcher, negate, row_filter, broadcast_ref)


@row_preserving
@register_rule("dataset")
def sql_query(
    query: str,
    merge_columns: list[str] | None = None,
    msg: str | None = None,
    name: str | None = None,
    negate: bool = False,
    condition_column: str = "condition",
    input_placeholder: str = "input_view",
    row_filter: str | None = None,
) -> tuple[Column, Callable]:
    """
    Checks whether the condition column generated by SQL query is met.

    Supports two modes:
    - Row-level validation (merge_columns provided): Query results are joined back to specific rows
    - Dataset-level validation (merge_columns omitted or None): All rows get the same check result

    Use dataset-level for aggregate validations like "total count > 100" or "avg(amount) < 1000".
    Use row-level when you need to identify specific problematic rows.

    Args:
        query: SQL query that must return as a minimum a condition column and
            all merge columns (if provided). When merge_columns are provided, the resulting DataFrame is
            automatically joined back to the input DataFrame. When merge_columns are not provided, the check
            applies to all rows (either all pass or all fail), making it useful for dataset-level validation
            with custom_metrics. Reference DataFrames provided in the ref_dfs parameter are registered as temp views
            when the query refers to them by name in a double-curly-brace placeholder (like *input_placeholder*).
        merge_columns: Optional (can be None or omitted). List of columns to join results back to input DataFrame.
            - If provided: Row-level validation - different rows can have different results
            - If None/omitted: Dataset-level validation - all rows get same result. The query must return at
              most one row. This is verified lazily: a query returning more than one row makes the Spark action
              that computes the results fail (e.g. a write or *collect*), not the *apply_checks* call.
            When provided, columns must form a unique key to avoid duplicate records.
        condition_column: Column name indicating violation (boolean). Fail the check if True, pass it if False
        msg: Optional custom message or Column expression.
        name: Optional name for the result.
        negate: If True, the condition is negated (i.e., the check fails when the condition is False).
        input_placeholder: Name to be used in the sql query as `{{ input_placeholder }}` to refer to the
            input DataFrame on which the checks are applied. The view holds the untouched input DataFrame, unless
            the query refers to a column added by the previous checks (e.g. *_errors* in a warning check), in
            which case it holds the result of the previous checks.
        row_filter: Optional SQL expression used to filter input rows before running the SQL validation. Auto-injected from the check filter.

    Returns:
        Tuple (condition column, apply function).

    Raises:
        UnsafeSqlQueryError: if the SQL query fails the safety check (e.g., contains disallowed operations).
    """
    _validate_sql_query_params(query, merge_columns)

    # Normalize empty list to None (both mean "no merge columns" / dataset-level check)
    if merge_columns is not None and not merge_columns:
        merge_columns = None

    alias_name = (
        name
        if name
        else (
            "_".join(merge_columns) + f"_query_{condition_column}_violation"
            if merge_columns
            else f"query_{condition_column}_violation"
        )
    )

    unique_str = uuid.uuid4().hex  # make sure any column added to the dataframe is unique
    unique_condition_column = f"{alias_name}_{condition_column}_{unique_str}"
    unique_input_view = f"{alias_name}_{input_placeholder}_{unique_str}"

    def apply(
        df: DataFrame, spark: SparkSession, ref_dfs: dict[str, DataFrame], input_df: DataFrame | None = None
    ) -> DataFrame:
        # The query runs on the untouched input unless it refers to columns added by the previous checks
        # (e.g. the error results of a warning check's query); results are always joined onto df.
        # Reading df.columns costs a schema analysis of df (an RPC on Spark Connect), as the engine has usually not
        # read the schema of the result of the previous check; it is skipped when df is the input (e.g. the first check).
        source_df = df
        if input_df is not None and input_df is not df and not _refers_to_added_columns(query, df, input_df):
            source_df = input_df
        filtered_df = source_df
        if row_filter:
            filtered_df = source_df.filter(safe_filter_expr(row_filter))

        # since the check could be applied multiple times, the views created here must be unique
        filtered_df.createOrReplaceTempView(unique_input_view)
        replacements = {input_placeholder: unique_input_view}
        replacements.update(_register_referenced_dataframes(query, ref_dfs, unique_str))

        query_resolved = replace_template(query, replacements)
        if not is_sql_query_safe(query_resolved):
            # we only replace dict keys so there is no risk of SQL injection here,
            # but we still want to ensure the query is safe to execute
            raise UnsafeSqlQueryError(
                "Resolved SQL query is not safe for execution. Please ensure it does not contain any unsafe operations."
            )

        # A query that reads the streaming input returns a streaming result, which the aggregation and join below
        # cannot run on in Structured Streaming. A query over static reference data only is a supported stream-static
        # plan. Building the query plan reads no data, so this fails before the streaming query starts. The untouched
        # input is tested rather than df, whose plan grows with every previous check and costs more to analyze on
        # Spark Connect; df is streaming exactly when the input is.
        if (input_df if input_df is not None else df).isStreaming and spark.sql(query_resolved).isStreaming:
            raise InvalidCheckError(
                "sql_query reads the streaming input DataFrame, which Structured Streaming cannot aggregate or join "
                "back to the input. Apply it to a batch DataFrame, or to each micro-batch inside foreachBatch. "
                "A query that reads only static reference data runs on streaming input."
            )

        # When merge_columns is None, the check applies to all rows (dataset-level check)
        if merge_columns is None:
            return _apply_dataset_level_sql_check(
                df, spark, query_resolved, condition_column, unique_condition_column, row_filter
            )

        # Resolve the SQL query against the input DataFrame and any reference DataFrames
        user_query_df = spark.sql(query_resolved).select(
            *merge_columns, F.col(condition_column).alias(unique_condition_column)
        )

        # If merge columns aren't unique, multiple query rows can attach to a single input row,
        # potentially causing false positives!
        # Take distinct rows so that we don't multiply records in the output.
        user_query_df_unique = user_query_df.groupBy(*merge_columns).agg(
            F.max(F.col(unique_condition_column)).alias(unique_condition_column)
        )

        # To retain the original records we need to join back to the input DataFrame.
        return join_results_on_null_safe_columns(df, user_query_df_unique, merge_columns, [unique_condition_column])

    if negate:
        message_expr = F.lit(msg) if msg else F.lit(f"Value is matching query: '{query}'")
        condition_col_expr = ~F.col(unique_condition_column)
    else:
        message_expr = F.lit(msg) if msg else F.lit(f"Value is not matching query: '{query}'")
        condition_col_expr = F.col(unique_condition_column)

    condition = make_condition(condition=condition_col_expr, message=message_expr, alias=alias_name)

    return condition, apply


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def is_aggr_not_greater_than(
    column: str | Column,
    limit: int | float | Decimal | str | Column,
    aggr_type: str = "count",
    group_by: list[str | Column] | None = None,
    row_filter: str | None = None,
    aggr_params: dict[str, Any] | None = None,
) -> tuple[Column, Callable]:
    """
    Build an aggregation check condition and closure for dataset-level validation.

    This function verifies that an aggregation on a column or group of columns does not exceed
    a specified limit. Supports curated aggregate functions (count, sum, avg, stddev, percentile, etc.)
    and any Databricks built-in aggregate. Rows where the aggregation result exceeds the limit are flagged.

    Args:
        column: Column name (str) or Column expression to aggregate.
        limit: Numeric value, column name, or SQL expression for the limit. String literals must be single quoted, e.g. 'string_value'.
        aggr_type: Aggregation type (default: 'count'). Curated types include count, sum, avg, min, max,
            count_distinct, stddev, percentile, and more. Any Databricks built-in aggregate is supported.
        group_by: Optional list of column names or Column expressions to group by.
        row_filter: Optional SQL expression to filter rows before aggregation. Auto-injected from the check filter.
        aggr_params: Optional dict of parameters for aggregates requiring them (e.g., percentile value for
            percentile functions, accuracy for approximate aggregates). Parameters are passed as keyword
            arguments to the Spark function.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for aggregation limit violations.
            - A closure that applies the aggregation check and adds the necessary condition/metric columns.

    Raises:
        InvalidParameterError: If parameters are invalid — e.g. an unknown aggregate, negative tolerances,
            or column '*' with an unsupported aggregate (see *validate_star_aggregate*).
    """
    return _is_aggr_compare(
        column,
        limit,
        aggr_type,
        aggr_params,
        group_by,
        row_filter,
        compare_op=py_operator.gt,
        compare_op_label="greater than",
        compare_op_name="greater_than",
    )


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def is_aggr_not_less_than(
    column: str | Column,
    limit: int | float | Decimal | str | Column,
    aggr_type: str = "count",
    group_by: list[str | Column] | None = None,
    row_filter: str | None = None,
    aggr_params: dict[str, Any] | None = None,
) -> tuple[Column, Callable]:
    """
    Build an aggregation check condition and closure for dataset-level validation.

    This function verifies that an aggregation on a column or group of columns is not below
    a specified limit. Supports curated aggregate functions (count, sum, avg, stddev, percentile, etc.)
    and any Databricks built-in aggregate. Rows where the aggregation result is below the limit are flagged.

    Args:
        column: Column name (str) or Column expression to aggregate.
        limit: Numeric value, column name, or SQL expression for the limit. String literals must be single quoted, e.g. 'string_value'.
        aggr_type: Aggregation type (default: 'count'). Curated types include count, sum, avg, min, max,
            count_distinct, stddev, percentile, and more. Any Databricks built-in aggregate is supported.
        group_by: Optional list of column names or Column expressions to group by.
        row_filter: Optional SQL expression to filter rows before aggregation. Auto-injected from the check filter.
        aggr_params: Optional dict of parameters for aggregates requiring them (e.g., percentile value for
            percentile functions, accuracy for approximate aggregates). Parameters are passed as keyword
            arguments to the Spark function.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for aggregation limit violations.
            - A closure that applies the aggregation check and adds the necessary condition/metric columns.

    Raises:
        InvalidParameterError: If parameters are invalid — e.g. an unknown aggregate, negative tolerances,
            or column '*' with an unsupported aggregate (see *validate_star_aggregate*).
    """
    return _is_aggr_compare(
        column,
        limit,
        aggr_type,
        aggr_params,
        group_by,
        row_filter,
        compare_op=py_operator.lt,
        compare_op_label="less than",
        compare_op_name="less_than",
    )


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def is_aggr_equal(
    column: str | Column,
    limit: int | float | Decimal | str | Column,
    aggr_type: str = "count",
    group_by: list[str | Column] | None = None,
    row_filter: str | None = None,
    aggr_params: dict[str, Any] | None = None,
    abs_tolerance: float | None = None,
    rel_tolerance: float | None = None,
) -> tuple[Column, Callable]:
    """
    Build an aggregation check condition and closure for dataset-level validation.

    This function verifies that an aggregation on a column or group of columns is equal to
    a specified limit. Supports curated aggregate functions (count, sum, avg, stddev, percentile, etc.)
    and any Databricks built-in aggregate. Rows where the aggregation result is not equal to the limit are flagged.

    Args:
        column: Column name (str) or Column expression to aggregate.
        limit: Numeric value, column name, or SQL expression for the limit. String literals must be single quoted, e.g. 'string_value'.
        aggr_type: Aggregation type (default: 'count'). Curated types include count, sum, avg, min, max,
            count_distinct, stddev, percentile, and more. Any Databricks built-in aggregate is supported.
        group_by: Optional list of column names or Column expressions to group by.
        row_filter: Optional SQL expression to filter rows before aggregation. Auto-injected from the check filter.
        aggr_params: Optional dict of parameters for aggregates requiring them (e.g., percentile value for
            percentile functions, accuracy for approximate aggregates). Parameters are passed as keyword
            arguments to the Spark function.
        abs_tolerance: Optional absolute tolerance for equality comparison of numeric aggregations.
        rel_tolerance: Optional relative tolerance for equality comparison of numeric aggregations.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for aggregation limit violations.
            - A closure that applies the aggregation check and adds the necessary condition/metric columns.

    Raises:
        InvalidParameterError: If parameters are invalid — e.g. an unknown aggregate, negative tolerances,
            or column '*' with an unsupported aggregate (see *validate_star_aggregate*).
    """
    return _is_aggr_compare(
        column,
        limit,
        aggr_type,
        aggr_params,
        group_by,
        row_filter,
        compare_op=py_operator.ne,
        compare_op_label="not equal to",
        compare_op_name="not_equal_to",
        abs_tolerance=abs_tolerance,
        rel_tolerance=rel_tolerance,
    )


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def is_aggr_not_equal(
    column: str | Column,
    limit: int | float | Decimal | str | Column,
    aggr_type: str = "count",
    group_by: list[str | Column] | None = None,
    row_filter: str | None = None,
    aggr_params: dict[str, Any] | None = None,
    abs_tolerance: float | None = None,
    rel_tolerance: float | None = None,
) -> tuple[Column, Callable]:
    """
    Build an aggregation check condition and closure for dataset-level validation.

    This function verifies that an aggregation on a column or group of columns is not equal to
    a specified limit. Supports curated aggregate functions (count, sum, avg, stddev, percentile, etc.)
    and any Databricks built-in aggregate. Rows where the aggregation result is equal to the limit are flagged.

    Args:
        column: Column name (str) or Column expression to aggregate.
        limit: Numeric value, column name, or SQL expression for the limit. String literals must be single quoted, e.g. 'string_value'.
        aggr_type: Aggregation type (default: 'count'). Curated types include count, sum, avg, min, max,
            count_distinct, stddev, percentile, and more. Any Databricks built-in aggregate is supported.
        group_by: Optional list of column names or Column expressions to group by.
        row_filter: Optional SQL expression to filter rows before aggregation. Auto-injected from the check filter.
        aggr_params: Optional dict of parameters for aggregates requiring them (e.g., percentile value for
            percentile functions, accuracy for approximate aggregates). Parameters are passed as keyword
            arguments to the Spark function.
        abs_tolerance: Optional absolute tolerance for equality comparison of numeric aggregations.
        rel_tolerance: Optional relative tolerance for equality comparison of numeric aggregations.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for aggregation limit violations.
            - A closure that applies the aggregation check and adds the necessary condition/metric columns.

    Raises:
        InvalidParameterError: If parameters are invalid — e.g. an unknown aggregate, negative tolerances,
            or column '*' with an unsupported aggregate (see *validate_star_aggregate*).
    """
    return _is_aggr_compare(
        column,
        limit,
        aggr_type,
        aggr_params,
        group_by,
        row_filter,
        compare_op=py_operator.eq,
        compare_op_label="equal to",
        compare_op_name="equal_to",
        abs_tolerance=abs_tolerance,
        rel_tolerance=rel_tolerance,
    )


_VALID_TIME_TRUNCATIONS: frozenset[str] = frozenset({"minute", "hour", "day", "week", "month"})


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def has_no_aggr_outliers(
    column: str | Column,
    time_column: str,
    *,
    aggr_type: str = "avg",
    sigma: float = 3.0,
    lookback_num_intervals: int = 14,
    warmup_num_intervals: int = 7,
    time_interval: str = "day",
    group_by: list[str | Column] | None = None,
    row_filter: str | None = None,
    aggr_params: dict[str, Any] | None = None,
) -> tuple[Column, Callable]:
    """
    Rolling-window sigma outlier check for a time-series aggregate.

    For each combination of *group_by* values this check:

    1. Computes *metric = aggr_type(column)* per *time_interval* bucket.
    2. Derives a rolling baseline (mean and stddev_pop) over the preceding
       *lookback_num_intervals* buckets.
    3. Passes silently when fewer than *warmup_num_intervals* historical
       buckets are available, the series is constant (stddev == 0), or the
       most-recent bucket is missing.
    4. Fails when *|current_metric - baseline| > sigma * stddev*.

    Args:
        column: Column name (str) or Column expression to aggregate (e.g. *"revenue"*
            or *F.col("a") - F.col("b")*). Pass *"*"* for *count(*)*.
        time_column: Name of the timestamp/date column used to bucket rows into
            time grains.
        aggr_type: Aggregation type applied per bucket (default: *"avg"*). All
            curated DQX aggregate types are supported (count, sum, avg, min, max,
            count_distinct, stddev, percentile, etc.).
        sigma: Number of standard deviations that defines the outlier band
            (default: *3.0*). Must be positive.
        lookback_num_intervals: Number of preceding time-grain buckets used to
            build the rolling baseline (default: *14*). Must be >= 2.
        warmup_num_intervals: Minimum number of historical buckets required before
            the check fires (default: *7*). Must satisfy
            *1 <= warmup_num_intervals <= lookback_num_intervals*.
        time_interval: Granularity at which to bucket the *time_column*
            (default: *"day"*). One of *"minute"*, *"hour"*, *"day"*,
            *"week"*, *"month"*.
        group_by: Optional list of column names or Column expressions to segment
            the outlier band (e.g. *["csp", "region"]*). The check fires if
            *any* group exceeds its own band.
        row_filter: Optional SQL expression to filter rows before aggregation
            (e.g. *"status = 'Active'"*). Auto-injected from the check filter.
        aggr_params: Optional dict of extra parameters for aggregate functions
            that require them (e.g. *percentile=0.95* for percentile aggregates).

    Returns:
        A tuple of:
            - A Spark Column representing the outlier condition (string message on
              violation, NULL on pass).
            - A closure *apply(df)* that enriches the DataFrame with the
              condition column.

    Raises:
        InvalidParameterError: If *sigma <= 0*, *lookback_num_intervals < 2*,
            *warmup_num_intervals* is out of range, *time_interval* is unknown, or *column* is *"*"* with
            an unsupported aggregate (see *validate_star_aggregate*).
        MissingParameterError: If *aggr_type* requires *aggr_params* that
            are not supplied (e.g. percentile functions).
    """
    # --- Parameter validation ---
    if sigma <= 0:
        raise InvalidParameterError(f"'sigma' must be a positive number, got {sigma}")
    if lookback_num_intervals < 2:
        raise InvalidParameterError(f"'lookback_num_intervals' must be >= 2, got {lookback_num_intervals}")
    if warmup_num_intervals < 1 or warmup_num_intervals > lookback_num_intervals:
        raise InvalidParameterError(
            f"'warmup_num_intervals' must satisfy 1 <= warmup_num_intervals <= lookback_num_intervals "
            f"({lookback_num_intervals}), got {warmup_num_intervals}"
        )
    if time_interval not in _VALID_TIME_TRUNCATIONS:
        raise InvalidParameterError(
            f"'time_interval' must be one of {sorted(_VALID_TIME_TRUNCATIONS)}, got '{time_interval}'"
        )

    # Warn for non-curated aggregate functions (mirrors _is_aggr_compare behaviour)
    if aggr_type not in CURATED_AGGR_FUNCTIONS:
        warnings.warn(
            f"Using non-curated aggregate function '{aggr_type}'. "
            f"Curated functions: {', '.join(sorted(CURATED_AGGR_FUNCTIONS))}. "
            f"Non-curated aggregates must return a single numeric value per group.",
            UserWarning,
            stacklevel=2,
        )

    aggr_col_str_norm, aggr_col_str, aggr_col_expr = resolve_aggregate_column(column)
    # The star is aggregated via the filtered-count placeholder only when a row filter is present.
    validate_star_aggregate(aggr_col_str, aggr_type, uses_placeholder=bool(row_filter))

    # Unique suffix so multiple applications of this check don't collide
    unique_str = uuid.uuid4().hex
    condition_col = f"__dq_outlier_cond_{aggr_col_str_norm}_{aggr_type}_{unique_str}"
    msg_col = f"__dq_outlier_msg_{aggr_col_str_norm}_{aggr_type}_{unique_str}"
    internal_cols = {
        name: f"__dq_{name}_{unique_str}" for name in ("grain", "metric", "rn", "current", "mu", "sigma", "n", "jkey")
    }

    def apply(df: DataFrame, input_df: DataFrame | None = None) -> DataFrame:
        """
        Apply the rolling-window outlier check to the input DataFrame.

        Computes the aggregate per time-grain (and optionally per group), derives
        the rolling mean/stddev baseline, evaluates the sigma band condition, and
        adds the condition and message columns to every row of *df*.

        Args:
            df: The DataFrame to validate.
            input_df: Optional untouched input DataFrame to compute the aggregates from. Defaults to *df*.

        Returns:
            The DataFrame with additional condition and message columns appended.
        """
        source_df = df if input_df is None else input_df
        time_col_type = source_df.schema[time_column].dataType
        if not isinstance(time_col_type, (types.DateType, types.TimestampType, types.TimestampNTZType)):
            raise InvalidParameterError(
                f"Column '{time_column}' must be of date or timestamp type for time-series bucketing, "
                f"but got type '{time_col_type.simpleString()}' instead."
            )

        filtered_expr = build_filtered_aggregate_input(row_filter, aggr_col_str, aggr_col_expr)
        aggr_expr = _build_aggregate_expression(aggr_type, filtered_expr, aggr_params)

        group_cols = [F.col(c) if isinstance(c, str) else c for c in (group_by or [])]
        grain_expr = F.date_trunc(time_interval, F.col(time_column)).alias(internal_cols["grain"])

        # Step 1: aggregate per time-grain (and group)
        aggregate_df = source_df.groupBy(*group_cols, grain_expr).agg(aggr_expr.alias(internal_cols["metric"]))

        # Step 2: rank grains per group, most-recent first
        window_spec = (
            Window.partitionBy(*group_cols).orderBy(F.col(internal_cols["grain"]).desc())
            if group_by
            else Window.orderBy(F.col(internal_cols["grain"]).desc())
        )
        ranked = aggregate_df.withColumn(internal_cols["rn"], F.row_number().over(window_spec))

        # Step 3: most-recent bucket (rank 1) and history (ranks 2..lookback_num_intervals+1)
        current = ranked.filter(F.col(internal_cols["rn"]) == 1).select(
            *group_cols,
            F.col(internal_cols["metric"]).alias(internal_cols["current"]),
        )
        hist = ranked.filter(
            (F.col(internal_cols["rn"]) >= 2) & (F.col(internal_cols["rn"]) <= lookback_num_intervals + 1)
        )

        # Step 4: rolling baseline stats
        stats = hist.groupBy(*group_cols).agg(
            F.avg(internal_cols["metric"]).alias(internal_cols["mu"]),
            F.stddev_pop(internal_cols["metric"]).alias(internal_cols["sigma"]),
            F.count("*").alias(internal_cols["n"]),
        )

        # Step 5: join current bucket + stats (left-join so current bucket always survives)
        if group_by:
            join_keys = [c if isinstance(c, str) else get_column_name_or_alias(c) for c in group_by]
            joined = join_results_on_null_safe_columns(
                current,
                stats,
                join_keys,
                [internal_cols["mu"], internal_cols["sigma"], internal_cols["n"]],
            )
        else:
            # Use a dummy-key left-join so the current bucket row survives even when stats
            # is empty (e.g. only 1 bucket of data → hist is empty → stats has 0 rows).
            # A plain crossJoin with empty stats would produce 0 rows and discard all df rows.
            joined = (
                current.withColumn(internal_cols["jkey"], F.lit(1))
                .join(
                    stats.withColumn(internal_cols["jkey"], F.lit(1)),
                    on=internal_cols["jkey"],
                    how="left",
                )
                .drop(internal_cols["jkey"])
            )

        # Step 6: compute violation and message string (2 output columns: condition + msg)
        # A NULL history count occurs when hist is empty (fewer than 2 buckets).
        insufficient_history = F.col(internal_cols["n"]).isNull() | (F.col(internal_cols["n"]) < warmup_num_intervals)
        delta_expr = F.abs(F.col(internal_cols["current"]) - F.col(internal_cols["mu"]))
        violation = (
            F.when(insufficient_history, F.lit(False))
            .when(
                F.col(internal_cols["sigma"]).isNull() | (F.col(internal_cols["sigma"]) == 0),
                F.lit(False),
            )
            .when(F.col(internal_cols["current"]).isNull(), F.lit(False))
            .otherwise(delta_expr > F.lit(sigma) * F.col(internal_cols["sigma"]))
        )
        message = F.concat_ws(
            "",
            F.lit(f"{aggr_type}({aggr_col_str}): current="),
            F.col(internal_cols["current"]).cast("string"),
            F.lit(", baseline="),
            F.col(internal_cols["mu"]).cast("string"),
            F.lit(", stddev="),
            F.col(internal_cols["sigma"]).cast("string"),
            F.lit(", delta="),
            delta_expr.cast("string"),
            F.lit(f" exceeds {sigma} x stddev (lookback={lookback_num_intervals} intervals)"),
        )

        result = joined.withColumn(condition_col, violation).withColumn(
            msg_col, F.when(violation, message).otherwise(F.lit(None).cast("string"))
        )

        # Step 7: broadcast result back to every row in df
        select_cols = [condition_col, msg_col]
        if group_by:
            join_keys = [c if isinstance(c, str) else get_column_name_or_alias(c) for c in group_by]
            return join_results_on_null_safe_columns(df, result, join_keys, select_cols)
        return df.crossJoin(result.select(*select_cols))

    # Build alias
    group_by_str = (
        "_".join(c if isinstance(c, str) else get_column_name_or_alias(c, normalize=True) for c in group_by)
        if group_by
        else None
    )
    alias = (
        f"{aggr_col_str_norm}_{aggr_type}_outlier_group_by_{group_by_str}".lstrip("_")
        if group_by_str
        else f"{aggr_col_str_norm}_{aggr_type}_outlier".lstrip("_")
    )

    condition = make_condition(
        condition=F.col(condition_col),
        message=F.col(msg_col),
        alias=alias,
    )

    return condition, apply


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def aggr_matches_dataset(
    column: str | Column,
    ref_table: str | None = None,
    ref_df_name: str | None = None,
    ref_column: str | Column | None = None,
    aggr_type: str = "count",
    aggr_params: dict[str, Any] | None = None,
    group_by: list[str | Column] | None = None,
    ref_group_by: list[str | Column] | None = None,
    row_filter: str | None = None,
    ref_row_filter: str | None = None,
    abs_tolerance: float | None = None,
    rel_tolerance: float | None = None,
) -> tuple[Column, Callable]:
    """
    Build an upstream table comparison check condition and closure for dataset-level validation.

    This function verifies that an aggregation on a column in the checked DataFrame matches the same
    aggregation computed on a reference (upstream) DataFrame or table. It is commonly used to validate
    that a row count (or other aggregate metric) in a downstream table matches its upstream source,
    catching data loss or duplication introduced during ingestion.

    Args:
        column: Column name (str) or Column expression to aggregate in the checked DataFrame.
            Pass *"*"* for *count(*)* over all rows.
        ref_table: Name of the reference (upstream) table to read from the catalog.
        ref_df_name: Name of the reference (upstream) DataFrame (used when passing DataFrames directly).
        ref_column: Column name (str) or Column expression to aggregate in the reference DataFrame.
            Defaults to *column* when not provided.
        aggr_type: Aggregation type (default: 'count'). Curated types include count, sum, avg, min, max,
            count_distinct, stddev, percentile, and more. Any Databricks built-in aggregate is supported.
        aggr_params: Optional dict of parameters for aggregates requiring them (e.g., percentile value for
            percentile functions, accuracy for approximate aggregates). Parameters are passed as keyword
            arguments to the Spark function.
        group_by: Optional list of column names or Column expressions in the checked DataFrame to compare
            the aggregate per group instead of dataset-wide. Only simple column expressions are supported,
            e.g. *F.col("region")*. A group present in the checked DataFrame but absent from the reference
            is reported as a mismatch; groups present only in the reference are not surfaced. Group keys are
            matched null-safely on both the checked and reference sides (including window-incompatible
            aggregates such as *count_distinct*), so a legitimately null group key is compared like any
            other rather than being dropped.
        ref_group_by: Optional list of group-by columns on the reference (upstream) side, matched to
            *group_by* by position. Defaults to *group_by* when omitted. Must have the same length as
            *group_by*. Requires *group_by* to be set.
        row_filter: Optional SQL expression to filter rows in the checked DataFrame before aggregation.
            Auto-injected from the check filter.
        ref_row_filter: Optional SQL expression to filter rows in the reference DataFrame or table before
            aggregation (e.g. to align both sides on the same date partition).
        abs_tolerance: Values are considered equal if the absolute difference is less than or equal to the
            tolerance. This is applicable to numeric aggregates.
        rel_tolerance: Relative tolerance for numeric comparisons. Differences within this relative tolerance
            are ignored. Useful if the aggregates vary in scale. Because it compares two separately-computed
            aggregates, sum/avg over floating-point columns can differ across runs/clusters (non-associative
            summation) even for identical data. A small rel_tolerance value is recommended for these situations.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for upstream comparison violations.
            - A closure that applies the upstream comparison check and adds the necessary condition/metric
              columns.

    Raises:
        MissingParameterError:
            - if neither *ref_df_name* nor *ref_table* is provided.
        InvalidParameterError:
            - if both *ref_df_name* and *ref_table* are provided.
            - if *abs_tolerance* or *rel_tolerance* is negative.
            - if *ref_group_by* is provided without *group_by*.
            - if *group_by* and *ref_group_by* lengths differ.
    """
    if ref_df_name and ref_table:
        raise InvalidParameterError(
            "Both 'ref_df_name' and 'ref_table' were provided. Please provide only one to avoid ambiguity."
        )
    if not ref_df_name and not ref_table:
        raise MissingParameterError("Either 'ref_df_name' or 'ref_table' is required but neither was provided.")

    if ref_group_by and not group_by:
        raise InvalidParameterError(
            "'ref_group_by' was provided without 'group_by'. Please provide 'group_by' for the checked "
            "DataFrame as well."
        )
    group_by_names: list[str] | None = None
    ref_group_by_names: list[str] | None = None
    if group_by:
        resolved_ref_group_by = group_by if ref_group_by is None else ref_group_by
        if len(group_by) != len(resolved_ref_group_by):
            raise InvalidParameterError(
                f"'group_by' has {len(group_by)} entries but 'ref_group_by' has {len(resolved_ref_group_by)}. "
                "Both must have the same length to allow comparison."
            )
        group_by_names = get_columns_as_strings(group_by, allow_simple_expressions_only=True)
        ref_group_by_names = get_columns_as_strings(resolved_ref_group_by, allow_simple_expressions_only=True)

    ref_column = column if ref_column is None else ref_column
    # Canonicalize the star the same way the checked side does (via _is_aggr_compare) so a count(*)
    # comparison built with F.col("*") reports '*' consistently on both sides of the message. See #1435.
    _, ref_col_str, ref_col_expr = resolve_aggregate_column(ref_column)
    # The reference aggregate is built directly (F.count/F.count_distinct/... over ref_col_expr) on a
    # DataFrame.filter'd frame, bypassing _is_aggr_compare and its placeholder — so this is the native
    # path: count(*) and count(DISTINCT *) are valid, other aggregates are not.
    validate_star_aggregate(ref_col_str, aggr_type, uses_placeholder=False)
    ref_label = f"table '{ref_table}'" if ref_table else f"DataFrame '{ref_df_name}'"

    unique_str = uuid.uuid4().hex  # make sure any column added to the dataframe is unique
    ref_metric_col = f"__ref_metric_{aggr_type}_{unique_str}"

    # The reference aggregate isn't known yet (it requires reading ref_table/ref_dfs, only available in
    # apply()), so it's passed to _is_aggr_compare as the *name* of a column that will exist on df once
    # the crossJoin/join below runs, rather than as a literal value or a Column tied to ref_df's own lineage
    # (Spark can't resolve a Column across two unrelated DataFrames without a join).
    condition, aggr_apply = _is_aggr_compare(
        column=column,
        limit=ref_metric_col,
        aggr_type=aggr_type,
        aggr_params=aggr_params,
        group_by=group_by,
        row_filter=row_filter,
        compare_op=py_operator.ne,
        compare_op_label=f"not equal to {ref_label} column '{ref_col_str}'",
        compare_op_name="not_equal_to_upstream",
        abs_tolerance=abs_tolerance,
        rel_tolerance=rel_tolerance,
        null_safe_limit_compare=True,
    )

    def apply(
        df: DataFrame, spark: SparkSession, ref_dfs: dict[str, DataFrame], input_df: DataFrame | None = None
    ) -> DataFrame:
        """
        Apply the upstream comparison check logic to the DataFrame.

        Computes the aggregation on the reference (upstream) DataFrame or table. When *group_by* is not
        set, the aggregate is a single scalar joined onto every row via *crossJoin*. When *group_by* is
        set, the reference aggregate is computed per *ref_group_by* group and null-safe joined onto the
        checked DataFrame by matching *group_by*/*ref_group_by* keys (groups missing on the reference side
        yield a null reference metric, which is treated as a mismatch). Either way, the actual comparison
        (including curated-aggregate type validation and null-safe matching) is delegated to
        *_is_aggr_compare*.

        Args:
            df: The input DataFrame to validate.
            spark: SparkSession used if reading a reference table.
            ref_dfs: Dictionary of reference DataFrames (by name), used to resolve *ref_df_name*.
            input_df: Optional untouched input DataFrame to compute the aggregation from. Defaults to *df*.

        Returns:
            The DataFrame with additional condition and metric columns for upstream comparison.
        """
        ref_df = _get_ref_df(ref_df_name, ref_table, ref_dfs, spark)
        # Validate ref_row_filter with safe_filter_expr, like every other filter in this module: it is
        # user/templated SQL, so a destructive predicate must raise UnsafeSqlQueryError (with sanitized
        # logging) rather than reach ref_df.filter() as a raw string. SELECT subqueries stay allowed.
        ref_filtered_df = ref_df.filter(safe_filter_expr(ref_row_filter)) if ref_row_filter else ref_df
        ref_aggr_expr = _build_aggregate_expression(aggr_type, ref_col_expr, aggr_params)

        if group_by_names and ref_group_by_names:
            ref_group_cols = [F.col(col) for col in ref_group_by_names]
            ref_metric_df = ref_filtered_df.groupBy(*ref_group_cols).agg(ref_aggr_expr.alias(ref_metric_col))

            if aggr_type not in CURATED_AGGR_FUNCTIONS:
                _validate_aggregate_return_type(ref_metric_df, aggr_type, ref_metric_col)

            # groups only present in the reference are intentionally not surfaced: this check, like every
            # other dataset check in this module, only annotates rows that exist in the checked DataFrame.
            joined = _match_rows(
                df.alias("df"),
                ref_metric_df.alias("ref_df"),
                group_by_names,
                ref_group_by_names,
                check_missing_records=False,
                null_safe_row_matching=True,
            )
            joined = joined.select("df.*", F.col(f"ref_df.{ref_metric_col}").alias(ref_metric_col))
            return aggr_apply(joined, input_df=input_df)

        ref_metric_df = ref_filtered_df.select(ref_aggr_expr.alias(ref_metric_col)).limit(1)

        if aggr_type not in CURATED_AGGR_FUNCTIONS:
            _validate_aggregate_return_type(ref_metric_df, aggr_type, ref_metric_col)

        return aggr_apply(df.crossJoin(ref_metric_df), input_df=input_df)

    return condition, apply


def _compare_datasets_keeps_rows(arguments: dict[str, object]) -> bool:
    """
    Returns whether *compare_datasets* keeps the input rows: it adds reference-only rows with *check_missing_records*.

    Args:
        arguments: Check function arguments by parameter name.

    Returns:
        True unless *check_missing_records* is set.
    """
    return not arguments.get("check_missing_records")


@requires_dbr_version(VECTOR_MATCH_MIN_DBR_VERSION, when=uses_vector_matching)
@row_preserving(when=_compare_datasets_keeps_rows)
@register_rule("dataset")
def compare_datasets(
    columns: list[str | Column],
    ref_columns: list[str | Column],
    ref_df_name: str | None = None,
    ref_table: str | None = None,
    check_missing_records: bool | None = False,
    exclude_columns: list[str | Column] | None = None,
    null_safe_row_matching: bool | None = True,
    null_safe_column_value_matching: bool | None = True,
    row_filter: str | None = None,
    abs_tolerance: float | None = None,
    rel_tolerance: float | None = None,
    raise_on_duplicate_keys: bool = False,
    *,
    fuzzy_matching_options: FuzzyMatchOptions | None = None,
) -> tuple[Column, Callable]:
    """
    Dataset-level check that compares two datasets and returns a condition for changed rows,
    with details on row and column-level differences.

    Only columns that are common across both datasets will be compared. Mismatched columns are ignored.
    Detailed information about the differences is provided in the condition column.
    The comparison does not support Map types (any column comparison on map type is skipped automatically).

    By default, duplicate matching-key groups are paired lazily using a per-group row number.
    Rows are ordered by their compared values, with nulls first — numeric columns by their native
    value (so magnitude ordering is preserved) and other types by their string representation. This
    pairing prevents Cartesian fan-out but does not attempt to minimize the number of reported column
    changes.

    When *row_filter* is set, exact-value in-scope rows are paired first. Remaining in-scope rows
    are paired positionally. Filtered-out rows can pair with reference rows only for keys with no
    in-scope source rows, so they cannot consume a surplus reference row or disturb an exact match.

    With *abs_tolerance* / *rel_tolerance*, only exactly-equal values are paired up front; values that
    match solely within a tolerance fall to positional pairing, which is a greedy heuristic rather than
    an optimal tolerance matching. For duplicate matching keys whose within-tolerance partners
    interleave, this can pair a row with a different but still-tolerant reference row, or flag a
    tolerant row when an unmatched row shifts the positional order. The pairing is deterministic;
    when exact one-to-one tolerance matching matters, deduplicate the matching keys first.

    Unfiltered lazy pairing adds two *row_number* window computations (one per dataset) that sort
    both datasets on the compared columns. Filtered comparisons add value-group counts and exact
    and residual ranking. When the matching keys are known to be unique, set
    *raise_on_duplicate_keys* to True to skip this pairing work and use a single join instead; this
    is the more efficient option on large datasets, at the cost of an eager uniqueness check that
    raises if duplicates are present.

    With *fuzzy_matching_options*, each source row is paired with its single best-matching reference row on the
    matching columns, and then compared as usual. Several source rows can pair with the same reference row,
    a source row with no reference row within the threshold is reported as *row_extra*, and NULL keys never
    match. Fuzzy matching cannot be combined with *check_missing_records* or *raise_on_duplicate_keys*. See
    *has_fuzzy_match* for the match methods, their quadratic cost and runtime requirements.

    The log containing detailed differences is written to the message field of the check result as a JSON string.

    Examples:
    ```json
    {
      "row_missing": false,
      "row_extra": true,
      "changed": {
        "val": {
          "df": "val1"
        }
      }
    }
    ```

    Args:
      columns: List of columns to use for row matching with the reference DataFrame
        (can be a list of string column names or column expressions). Only simple column
        expressions are supported, e.g. F.col("col_name").
      ref_columns: List of columns in the reference DataFrame or Table to row match against
        the source DataFrame (can be a list of string column names or column expressions).
        The *columns* parameter is matched with *ref_columns* by position, so the order of
        the provided columns in both lists must be exactly aligned. Only simple column
        expressions are supported, e.g. F.col("col_name").
      ref_df_name: Name of the reference DataFrame (used when passing DataFrames directly).
      ref_table: Name of the reference table (used when reading from catalog).
      check_missing_records: Perform FULL OUTER JOIN between the DataFrames to also find
        records that could be missing from the DataFrame. Use with caution as it may produce
        output with more rows than in the original DataFrame.
      exclude_columns: List of columns to exclude from the value comparison but not from row
        matching (can be a list of string column names or column expressions). Only simple
        column expressions are supported, e.g. F.col("col_name"). This parameter does not alter
        the list of columns used to determine row matches; it only controls which columns are
        skipped during the column value comparison.
      null_safe_row_matching: If True, treats nulls as equal when matching rows.
        If False, rows containing nulls in a matching column cannot match and are excluded
        from matching-key uniqueness validation. Ignored with *fuzzy_matching_options*, where rows
        with a NULL matching key never match and are reported as extra.
      null_safe_column_value_matching: If True, treats nulls as equal when matching column values.
        If enabled, (NULL, NULL) column values are equal and matching.
      row_filter: Optional SQL expression to filter rows in the input DataFrame. Auto-injected from the check filter.
      abs_tolerance: Values are considered equal if the absolute difference is less than or equal to the tolerance. This is applicable to numeric columns.
        For example, abs(a - b) <= tolerance. With abs_tolerance=0.01, values 2.001 and 2.0099 are equal (diff=0.0089), but 2.001 and 2.02 are not (diff=0.019).
      rel_tolerance: Relative tolerance for numeric comparisons. Differences within this relative tolerance are ignored. Useful if numbers vary in scale.
        For example, abs(a - b) <= rel_tolerance * max(abs(a), abs(b)). With rel_tolerance=0.01 (1%), values 100 and 101 are equal (diff=1), but 100 and 102 are not (diff=2).
      raise_on_duplicate_keys: Controls duplicate-key handling, which is also a performance trade-off.
        If True, require unique matching keys among in-scope source rows and all reference rows:
        uniqueness is validated with a lightweight aggregation (an eager Spark job) and rows are
        then paired with a single join, avoiding the per-group row-number windows. This is the more
        efficient option when keys are known to be unique, but raises
        *InvalidParameterError* if duplicates are present. If False (default), pair duplicate-key rows lazily
        by compared values using per-group row-number windows; this is robust to duplicates but sorts both
        datasets on the compared columns.
      fuzzy_matching_options: Optional fuzzy row matching options. When None (default), rows match on equal keys. Otherwise
        each source row is paired with its most similar reference row. Keys: *method* (*levenshtein* (default),
        *vector_cosine* or *vector_l2*), exactly one of *max_distance* or *min_similarity*, and for *levenshtein*
        the flags *case_sensitive* (default True) and *trim_strings* (default False).

    Returns:
      Tuple[Column, Callable]:
        - A Spark Column representing the condition for comparison violations.
        - A closure that applies the comparison validation.

    Raises:
        MissingParameterError:
            - if neither *ref_df_name* nor *ref_table* is provided.
        InvalidParameterError:
            - if both *ref_df_name* and *ref_table* are provided.
            - if the number of *columns* and *ref_columns* do not match.
            - if *abs_tolerance* or *rel_tolerance* is negative.
            - if either DataFrame is streaming; dataset comparison requires bounded inputs.
            - if *raise_on_duplicate_keys* is True and the matching columns do not uniquely identify
              rows in either dataset.
            - if *fuzzy_matching_options* is invalid, or combined with *check_missing_records* or
              *raise_on_duplicate_keys*.
    """
    _validate_ref_params(columns, ref_columns, ref_df_name, ref_table)

    matcher = build_fuzzy_matcher(fuzzy_matching_options, len(columns))
    if matcher is not None and (check_missing_records or raise_on_duplicate_keys):
        raise InvalidParameterError(
            "Fuzzy matching cannot be combined with 'check_missing_records' or 'raise_on_duplicate_keys'."
        )

    abs_tolerance = 0.0 if abs_tolerance is None else abs_tolerance
    rel_tolerance = 0.0 if rel_tolerance is None else rel_tolerance
    if abs_tolerance < 0 or rel_tolerance < 0:
        raise InvalidParameterError("Absolute and/or relative tolerances if provided must be non-negative")

    # convert all input columns to strings
    pk_column_names = get_columns_as_strings(columns, allow_simple_expressions_only=True)
    ref_pk_column_names = get_columns_as_strings(ref_columns, allow_simple_expressions_only=True)
    # Excluded names are matched against df.columns, so unwrap a back-quoted entry (e.g. "`x.y`") to its plain name.
    exclude_column_names = (
        [
            unquote_column_name(col)
            for col in get_columns_as_strings(exclude_columns, allow_simple_expressions_only=True)
        ]
        if exclude_columns
        else []
    )
    check_alias = normalize_col_str(f"datasets_diff_pk_{'_'.join(pk_column_names)}_ref_{'_'.join(ref_pk_column_names)}")

    unique_id = uuid.uuid4().hex
    condition_col = f"__compare_status_{unique_id}"
    filter_col = f"__filter_{uuid.uuid4().hex}"

    def apply(
        df: DataFrame, spark: SparkSession, ref_dfs: dict[str, DataFrame], input_df: DataFrame | None = None
    ) -> DataFrame:
        # With fuzzy matching, the distinct keys are matched on input_df (the untouched input, defaults to df),
        # so the earlier checks held in df are not computed twice.
        ref_df = _get_ref_df(ref_df_name, ref_table, ref_dfs, spark)

        if df.isStreaming or ref_df.isStreaming:
            raise InvalidParameterError(
                "compare_datasets requires bounded batch DataFrames and does not support streaming inputs. "
                "Compare bounded snapshots, or run the comparison inside foreachBatch on each micro-batch."
            )

        # map type columns must be skipped as they cannot be compared with eqNullSafe
        map_type_columns = {
            field.name
            for schema in (df.schema, ref_df.schema)
            for field in schema.fields
            if isinstance(field.dataType, types.MapType)
        }

        # columns to compare: present in both df and ref_df, not in PK, not excluded, not map type
        compare_columns = [
            col
            for col in df.columns
            if (
                col in ref_df.columns
                and col not in pk_column_names
                and col not in exclude_column_names
                and col not in map_type_columns
            )
        ]

        output_columns = df.columns

        row_missing_col = f"__row_missing_{unique_id}"
        row_extra_col = f"__row_extra_{unique_id}"
        columns_changed_col = f"__columns_changed_{unique_id}"
        df = df.withColumn(filter_col, safe_filter_expr(row_filter))
        if matcher is None:
            results, join_columns, ref_join_columns = _pair_rows_exactly(
                df,
                ref_df,
                pk_column_names,
                ref_pk_column_names,
                compare_columns,
                filter_col,
                unique_id,
                null_safe_row_matching,
                check_missing_records,
                raise_on_duplicate_keys,
                row_filter_active=bool(row_filter),
            )
        else:
            results, join_columns, ref_join_columns = _pair_rows_fuzzily(
                df,
                ref_df,
                pk_column_names,
                ref_pk_column_names,
                matcher,
                safe_filter_expr(row_filter),
                unique_id,
                spark,
                input_df,
            )

        results = _add_row_diffs(results, join_columns, ref_join_columns, row_missing_col, row_extra_col)
        results = _add_column_diffs(
            results, compare_columns, columns_changed_col, null_safe_column_value_matching, abs_tolerance, rel_tolerance
        )
        results = _add_compare_condition(
            results, condition_col, row_missing_col, row_extra_col, columns_changed_col, filter_col
        )

        # in a full outer join, rows may be missing from either side, we take the first non-null value
        coalesced_pk_columns = {
            col: F.coalesce(F.col(f"df.{col}"), F.col(f"ref_df.{ref_col}")).alias(col)
            for col, ref_col in zip(pk_column_names, ref_pk_column_names)
        }

        # Output columns are exact top-level names, so quote them to keep a dot in a name from being read as a
        # field path. Matching keys come from the coalesced columns above.
        return results.select(
            *[
                coalesced_pk_columns.get(col, F.col(f"df.{quote_column_name(col)}").alias(col))
                for col in output_columns
            ],
            F.col(condition_col),
        )

    condition = F.col(condition_col).isNotNull()

    return (
        make_condition(
            condition=condition, message=F.when(condition, F.to_json(F.col(condition_col))), alias=check_alias
        ),
        apply,
    )


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def is_data_fresh_per_time_window(
    column: str | Column,
    window_minutes: int,
    min_records_per_window: int,
    lookback_windows: int | None = None,
    row_filter: str | None = None,
    curr_timestamp: Column | None = None,
) -> tuple[Column, Callable]:
    """
    Build a completeness freshness check that validates records arrive at least every X minutes
    with a threshold for the expected number of rows per time window.

    If *lookback_windows* is provided, only data within that lookback period will be validated.
    If omitted, the entire dataset will be checked.

    Args:
        column: Column name (str) or Column expression containing timestamps to check.
        window_minutes: Time window in minutes to check for data arrival.
        min_records_per_window: Minimum number of records expected per time window.
        lookback_windows: Optional number of time windows to look back from *curr_timestamp*.
            This filters records to include only those within the specified number of time windows from *curr_timestamp*.
            If no lookback is provided, the check is applied to the entire dataset.
        row_filter: Optional SQL expression to filter rows before checking. Auto-injected from the check filter.
        curr_timestamp: Optional current timestamp column. If not provided, current_timestamp() function is used.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for missing data within a time window.
            - A closure that applies the completeness check and adds the necessary condition columns.

    Raises:
        InvalidParameterError: If min_records_per_window or window_minutes are not positive integers,
            or if lookback_windows is provided and is not a positive integer.
    """
    col_str_norm, _, col_expr = get_normalized_column_and_expr(column)

    unique_str = uuid.uuid4().hex
    condition_col = f"__data_volume_condition_completeness_{col_str_norm}_{unique_str}"
    interval_col = f"__interval_{col_str_norm}_{unique_str}"
    count_col = f"__count_{col_str_norm}_{unique_str}"

    if lookback_windows is not None and lookback_windows <= 0:
        raise InvalidParameterError("lookback_windows must be a positive integer if provided")
    if min_records_per_window is None or min_records_per_window <= 0:
        raise InvalidParameterError("min_records_per_window must be a positive integer")
    if window_minutes is None or window_minutes <= 0:
        raise InvalidParameterError("window_minutes must be a positive integer")

    if curr_timestamp is None:
        curr_timestamp = F.current_timestamp()

    def apply(df: DataFrame) -> DataFrame:
        """
        Apply the data arrival completeness check logic to the DataFrame.

        Creates time windows and checks if each window has the minimum required records.

        Args:
            df: The input DataFrame to validate.

        Returns:
            The DataFrame with additional condition columns for completeness validation.
        """
        # Build filter condition
        filter_condition = F.lit(True)
        if row_filter:
            filter_condition = filter_condition & safe_filter_expr(row_filter)

        # Limit checking to be within the lookback window if needed
        if lookback_windows is not None:
            lookback_minutes = window_minutes * lookback_windows
            cutoff_timestamp = F.from_unixtime(F.unix_timestamp(curr_timestamp) - F.lit(lookback_minutes * 60))
            filter_condition = filter_condition & (col_expr >= cutoff_timestamp)

        # Always filter by current time upper bound
        filter_condition = filter_condition & (col_expr <= curr_timestamp)

        # Window in Spark only returns non-null windows for rows where the timestamp column is non-null
        # so we have to make sure to coalesce it to a safe default value
        safe_col_expr = F.coalesce(col_expr, F.lit("1900-01-01 00:00:00").cast("timestamp"))

        # Create time windows
        df = df.withColumn(interval_col, F.window(safe_col_expr, f"INTERVAL {window_minutes} MINUTES"))

        window_spec = Window.partitionBy(F.col(interval_col))
        df = df.withColumn(count_col, F.count_if(filter_condition).over(window_spec))

        # Check if count is below minimum threshold
        df = df.withColumn(
            condition_col,
            F.when((F.col(count_col) < min_records_per_window) & filter_condition, True).otherwise(False),
        )

        return df

    condition = make_condition(
        condition=F.col(condition_col),
        message=F.concat_ws(
            "",
            F.lit("Data arrival completeness check failed: only "),
            F.col(count_col).cast("string"),
            F.lit(f" records found in {window_minutes}-minute interval starting at "),
            F.col(interval_col).start.cast("string"),
            F.lit(" and ending at "),
            F.col(interval_col).end.cast("string"),
            F.lit(f", expected at least {min_records_per_window} records"),
        ),
        alias=f"{col_str_norm}_is_data_fresh_per_time_window",
    )

    return condition, apply


@row_preserving
@not_supported_in_streaming
@register_rule("dataset")
def has_no_gaps_per_time_window(
    column: str | Column,
    window_minutes: int,
    group_by: list[str | Column] | None = None,
    trailing_gap: bool = False,
    curr_timestamp: Column | None = None,
) -> tuple[Column, Callable]:
    """Checks whether a time-series column has gaps, i.e. time windows that contain no rows at all
    between windows that do (for example no data for 2025-07-15 while 2025-07-14 and 2025-07-16 are
    present).

    A missing window has no row to attach a violation to, so the gap is reported on every row in the
    last present window before the gap. Distinct values of *column* are bucketed into
    fixed time windows of *window_minutes* (a fixed grid aligned to absolute time), and a gap is
    flagged whenever the next present window starts more than one window after the current one. Gaps
    are therefore measured against this fixed absolute-time grid, not the elapsed time between
    consecutive events.

    When *group_by* is provided, gaps are detected independently within each group (for example per
    device or session) and the work partitions by the group key, which is the common case for IoT or
    clickstream data. When it is omitted, the whole column is treated as a single series.

    By default, only interior gaps are detected: a trailing gap (no data for the most recent windows
    up to the current time) is not reported, because there is no later row to anchor it to. Set
    *trailing_gap* to *True* to additionally flag the last present window when it ends more than one
    window before the current time, so that missing recent data (for example no rows reported today)
    is caught even at the tail of the series. Null values are ignored and pass with no violation
    reported.

    Not supported on streaming DataFrames. Apply it to each micro-batch inside foreachBatch instead,
    where gaps are detected within that micro-batch only.

    Args:
        column: timestamp or date column to check; can be a string column name or a column expression
        window_minutes: size of the time window in minutes that defines the expected data grain
            (for example 1440 for daily)
        group_by: optional list of column names or Column expressions to detect gaps independently
            within each group; when omitted, the whole column is treated as a single global series
        trailing_gap: if *True*, also flags the last present window (per group) when it ends more
            than one window before *curr_timestamp*, anchoring the trailing boundary to the current
            time instead of leaving it unchecked; defaults to *False*
        curr_timestamp: optional current timestamp column used to anchor trailing-gap detection; only
            used when *trailing_gap* is *True*; if not provided, *current_timestamp()* is used. The
            anchor is bucketed onto the same absolute-time grid as the event windows, which aligns to
            UTC epoch boundaries regardless of *spark.sql.session.timeZone*. With daily windows this
            means the "current window" is the UTC day, which can differ from the local day near
            midnight (e.g. 21:00 in a UTC-4 timezone is already the next UTC day); pass an explicit
            *curr_timestamp* shifted to your timezone if you need local-day anchoring.

    Returns:
        A tuple of:
            - A Spark Column representing the gap condition.
            - A closure that applies the gap detection and adds the necessary condition columns.

    Raises:
        InvalidParameterError: if *window_minutes* is not a positive integer, if *group_by* is not
            a list, or if *curr_timestamp* is provided while *trailing_gap* is *False*.
    """
    if not isinstance(window_minutes, int) or isinstance(window_minutes, bool) or window_minutes <= 0:
        raise InvalidParameterError("window_minutes must be a positive integer")
    if group_by is not None and not isinstance(group_by, list):
        raise InvalidParameterError("group_by must be a list of column names or column expressions")
    if curr_timestamp is not None and not trailing_gap:
        raise InvalidParameterError("curr_timestamp can only be provided when trailing_gap is enabled")
    if trailing_gap and curr_timestamp is None:
        curr_timestamp = F.current_timestamp()

    col_str_norm, _, col_expr = get_normalized_column_and_expr(column)
    # Resolve group_by to plain column-name strings so a Column expression (e.g. F.col("region"))
    # is used consistently for partitioning, selection, and the join below; get_column_name_or_alias
    # would otherwise yield a rendered expression string that is not a real column and breaks the join.
    group_by_names = get_columns_as_strings(group_by, allow_simple_expressions_only=True) if group_by else []

    unique_str = uuid.uuid4().hex
    interval_col = f"__gap_interval_{col_str_norm}_{unique_str}"
    window_start_col = f"__gap_window_start_{col_str_norm}_{unique_str}"
    next_window_start_col = f"__gap_next_window_start_{col_str_norm}_{unique_str}"
    is_trailing_gap_col = f"__gap_is_trailing_{col_str_norm}_{unique_str}" if trailing_gap else None
    condition_col = f"__gap_condition_{col_str_norm}_{unique_str}"

    def add_window_start(df: DataFrame) -> DataFrame:
        # Bucket each row into a fixed time window and keep the window start. Null timestamps are
        # coalesced to a sentinel first, because Spark's time-window operator drops rows whose window
        # is null; those rows are excluded from gap detection below (distinct_windows filters nulls)
        # and never match a gap window, so they pass through with no violation and are not lost.
        safe_col_expr = F.coalesce(col_expr.cast("timestamp"), F.lit("1900-01-01 00:00:00").cast("timestamp"))
        df = df.withColumn(interval_col, F.window(safe_col_expr, f"INTERVAL {window_minutes} MINUTES"))
        return df.withColumn(window_start_col, F.col(interval_col).start)

    def apply(df: DataFrame, input_df: DataFrame | None = None) -> DataFrame:
        """Bucket rows into fixed time windows and flag the boundary row before each gap.

        The gaps are found on *input_df* (the untouched input, defaults to *df*) and joined onto *df*.
        """
        input_columns = df.columns
        df = add_window_start(df)
        source_df = df if input_df is None else add_window_start(input_df)

        # For each present window (within each group) find the next present window over the ordered
        # windows. Partitioning the window by the group key keeps per-group gap detection independent
        # and lets the work scale across partitions for per-entity data. When group_by is omitted,
        # there is no partitionBy and the sort below is a single partition, but distinct() has already
        # collapsed rows to the occupied-window count, so the sort scales with that count, not with
        # row count; this holds for realistic grids (thousands to low millions of occupied windows).
        distinct_windows = source_df.filter(col_expr.isNotNull()).select(*group_by_names, window_start_col).distinct()
        ordered_windows = (
            Window.partitionBy(*group_by_names).orderBy(window_start_col)
            if group_by_names
            else Window.orderBy(window_start_col)
        )
        gaps = distinct_windows.withColumn(next_window_start_col, F.lead(window_start_col).over(ordered_windows))

        # lead() is null only for the last present window in each group. When trailing_gap is enabled,
        # anchor that boundary to the window containing curr_timestamp instead of leaving it unchecked,
        # so a stale tail (no recent data) is flagged the same way an interior gap is.
        extra_cols: list[str] = []
        if trailing_gap:
            assert is_trailing_gap_col is not None and curr_timestamp is not None
            anchor_window_start = F.window(curr_timestamp.cast("timestamp"), f"INTERVAL {window_minutes} MINUTES").start
            gaps = gaps.withColumn(is_trailing_gap_col, F.col(next_window_start_col).isNull())
            gaps = gaps.withColumn(next_window_start_col, F.coalesce(F.col(next_window_start_col), anchor_window_start))
            extra_cols = [is_trailing_gap_col]

        # A gap exists when the next present window starts more than one window after the current one.
        gap_seconds = window_minutes * 60
        gaps = gaps.withColumn(
            condition_col,
            F.col(next_window_start_col).isNotNull()
            & ((F.unix_timestamp(next_window_start_col) - F.unix_timestamp(window_start_col)) > F.lit(gap_seconds)),
        )

        # Attach the per-window gap flag back to every row of the boundary window, keeping column order.
        joined = join_results_on_null_safe_columns(
            df,
            gaps,
            [*group_by_names, window_start_col],
            [next_window_start_col, *extra_cols, condition_col],
        )
        return joined.select(*input_columns, window_start_col, next_window_start_col, *extra_cols, condition_col)

    next_window_phrase = F.lit(" and the next present window starting at ")
    if trailing_gap:
        assert is_trailing_gap_col is not None
        next_window_phrase = F.when(
            F.col(is_trailing_gap_col), F.lit(" and the current time; the current window starts at ")
        ).otherwise(next_window_phrase)
    condition = make_condition(
        condition=F.col(condition_col),
        message=F.concat_ws(
            "",
            F.lit("Gap in time series: no data between the window starting at "),
            F.col(window_start_col).cast("string"),
            next_window_phrase,
            F.col(next_window_start_col).cast("string"),
        ),
        alias=f"{col_str_norm}_has_no_gaps_per_time_window",
    )

    return condition, apply


@register_for_original_columns_preselection()
@row_preserving
@register_rule("dataset")
def has_valid_schema(
    expected_schema: str | types.StructType | None = None,
    ref_df_name: str | None = None,
    ref_table: str | None = None,
    columns: list[str | Column] | None = None,
    strict: bool = False,
    exclude_columns: list[str | Column] | None = None,
) -> tuple[Column, Callable]:
    """
    Build a schema compatibility check condition and closure for dataset-level validation.

    This function checks whether the DataFrame schema is compatible with the expected schema.
    The check will be skipped by the engine if the columns parameter contains column names that do not exist in the checked DataFrame.

    All columns in the `exclude_columns` list will be ignored even if the column is present in the `columns` list.

    Args:
        expected_schema: Expected schema as a DDL string (e.g., "id INT, name STRING") or StructType object.
        ref_df_name: Name of the reference DataFrame (used when passing DataFrames directly).
        ref_table: Name of the reference table to load the schema from (e.g. "catalog.schema.table")
        columns: Optional list of columns to validate (default: all columns in the checked DataFrame are considered). Only the input DataFrame columns are filtered by this parameter.
        strict: Whether to perform strict schema validation (default: False).
            - False: Validates that all expected columns (after filtering by the `columns` parameter) exist
            with compatible types. Allows the DataFrame to contain extra columns.
            - True: Validates an exact schema match against the full expected schema (same columns,
            same order, same types).
        exclude_columns: Optional list of columns in the checked DataFrame schema to
            ignore for validation.

    Returns:
        A tuple of:
            - A Spark Column representing the condition for schema compatibility violations.
            - A closure that applies the schema check and adds the necessary condition columns.

    Raises:
        InvalidParameterError:
            - When the check is built, if *expected_schema* is neither a string nor a StructType
            - When the check is built, if more than one of *expected_schema*, *ref_df_name*, or *ref_table*
              are specified
            - When the check is built, if none of *expected_schema*, *ref_df_name*, or *ref_table* are specified
            - Invalid DDL raises InvalidParameterError when the check is applied, not when it is built.

    Note:
        Exactly one of *expected_schema*, *ref_df_name*, or *ref_table* must be specified.
    """
    expected_params = ["expected_schema", "ref_df_name", "ref_table"]
    non_null_params = dict(filter(lambda param: param[0] in expected_params and param[1] is not None, locals().items()))

    if len(non_null_params) != 1:
        raise InvalidParameterError(
            "Must specify one of 'expected_schema', 'ref_df_name', or 'ref_table' when using 'has_valid_schema'"
        )

    column_names: list[str] | None = None
    if columns:
        column_names = [get_column_name_or_alias(col) if not isinstance(col, str) else col for col in columns]

    exclude_column_names: list[str] | None = None
    if exclude_columns:
        exclude_column_names = [
            get_column_name_or_alias(col) if not isinstance(col, str) else col for col in exclude_columns
        ]

    if expected_schema is not None and not isinstance(expected_schema, (str, types.StructType)):
        raise InvalidParameterError(
            f"'expected_schema' must be str or StructType, got {type(expected_schema).__name__}"
        )

    unique_str = uuid.uuid4().hex  # make sure any column added to the dataframe is unique
    condition_col = f"__schema_condition_{unique_str}"
    message_col = f"__schema_message_{unique_str}"

    def apply(
        df: DataFrame, spark: SparkSession, ref_dfs: dict[str, DataFrame], input_df: DataFrame | None = None
    ) -> DataFrame:
        """
        Apply the schema compatibility check logic to the DataFrame.

        Adds columns indicating whether the DataFrame schema is incompatible with the expected schema.

        Args:
            df: The DataFrame to validate for schema compatibility.
            spark: SparkSession used to get the reference table schema
            ref_dfs: A dictionary mapping reference DataFrame names to DataFrame objects.
            input_df: Optional untouched input DataFrame to read the actual schema from. Defaults to *df*.

        Returns:
            The DataFrame with additional condition and message columns for schema validation.

        Raises:
            InvalidParameterError: If the *expected_schema* string is invalid or cannot be parsed.
        """

        if ref_df_name or ref_table:
            ref_df = _get_ref_df(ref_df_name, ref_table, ref_dfs, spark)
            _expected_schema = _get_schema(ref_df.schema, None)
        else:
            _expected_schema = _get_schema(expected_schema or types.StructType(), None)

        # Use columns (engine-injected or user-provided) to filter actual schema.
        source_df = df if input_df is None else input_df
        selected_column_names = column_names if column_names is not None else list(source_df.columns)

        if exclude_column_names:
            ignore_set = set(exclude_column_names)
            selected_column_names = [col for col in selected_column_names if col not in ignore_set]
        # Quote exact column names so a dot in a name is not read as a field path; leave anything else as given.
        source_columns = set(source_df.columns)
        actual_schema = source_df.select(
            *[quote_column_name(col) if col in source_columns else col for col in selected_column_names]
        ).schema

        if strict:
            errors = _get_strict_schema_comparison(actual_schema, _expected_schema)
        else:
            errors = _get_permissive_schema_comparison(actual_schema, _expected_schema)

        has_errors = len(errors) > 0
        error_message = "; ".join(errors) if errors else None

        df = df.withColumn(condition_col, F.lit(has_errors))
        df = df.withColumn(message_col, F.lit(error_message))

        return df

    condition = make_condition(
        condition=F.col(condition_col),
        message=F.concat_ws("", F.lit("Schema validation failed: "), F.col(message_col)),
        alias="has_invalid_schema",
    )

    return condition, apply


def _build_is_valid_json_condition(col_str_norm: str, col_expr_str: str, col_expr: Column) -> Column:
    """Build the JSON syntax check condition directly against *col_expr*.

    Shared by *is_valid_json*, *has_json_keys*, and *has_valid_json_schema* so all three evaluate
    *try_parse_json* on the already-resolved column expression rather than re-resolving a stringified
    or normalized name, while keeping the display name and alias consistent across messages.
    """
    return make_condition(
        ~F.when(col_expr.isNotNull(), F.try_parse_json(col_expr).isNotNull()),
        F.concat_ws(
            "",
            F.lit("Value '"),
            col_expr.cast("string"),
            F.lit(f"' in Column '{col_expr_str}' is not a valid JSON string"),
        ),
        f"{col_str_norm}_is_not_valid_json",
    )


@not_for_array_paths
@register_rule("row")
def is_valid_json(column: str | Column) -> Column:
    """
    Checks whether the values in the input column are valid JSON strings.

    Args:
        column: Column name (str) or Column expression to check for valid JSON.

    Returns:
        A Spark Column representing the condition for invalid JSON strings.
    """
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    return _build_is_valid_json_condition(col_str_norm, col_expr_str, col_expr)


@not_for_array_paths
@register_rule("row")
def has_json_keys(column: str | Column, keys: list[str], require_all: bool = True) -> Column:
    """
    Checks whether the values in the input column contain specific keys in the outermost JSON object.

    JSON values that are not objects (e.g. arrays, scalars, or JSON nulls) fail with an *"is not a JSON object"*
    message. Malformed JSON values fail with an *"is not a valid JSON string"* message. SQL NULL values pass; use
    *is_not_null* separately when the input is required.

    Args:
        column: The name of the column or the column expression to check for JSON keys.
        keys: A list of JSON keys to verify within the outermost JSON object.
        require_all: If True, all specified keys must be present. If False, at least one key must be present.

    Returns:
        A Spark Column representing the condition for missing JSON keys.
    """
    if not keys:
        raise InvalidParameterError("The 'keys' parameter must be a non-empty list of strings.")
    if any(not isinstance(k, str) for k in keys):
        raise InvalidParameterError("All keys must be of type string.")

    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)
    json_keys_array = F.json_object_keys(col_expr)
    required_keys = F.array_distinct(F.array(*[F.lit(k) for k in keys]))

    json_validation_error = _build_is_valid_json_condition(col_str_norm, col_expr_str, col_expr)
    is_invalid_json = json_validation_error.isNotNull()

    has_json_keys_msg = F.concat_ws(
        "",
        F.lit("Value '"),
        F.when(col_expr.isNull(), F.lit("null")).otherwise(col_expr.cast("string")),
        F.lit(f"' in Column '{col_expr_str}' is missing keys in the list: ["),
        F.concat_ws(", ", F.lit(keys)),
        F.lit("]"),
    )
    has_json_non_object_msg = F.concat_ws(
        "",
        F.lit("Value '"),
        col_expr.cast("string"),
        F.lit(f"' in Column '{col_expr_str}' is not a JSON object"),
    )
    message = (
        F.when(is_invalid_json, json_validation_error)
        .when(json_keys_array.isNull() & col_expr.isNotNull(), has_json_non_object_msg)
        .otherwise(has_json_keys_msg)
    )

    if require_all:
        missing = F.array_except(required_keys, json_keys_array)
        condition_when_valid = F.size(missing) == 0
    else:
        condition_when_valid = F.arrays_overlap(json_keys_array, required_keys)

    condition = F.when(~is_invalid_json, condition_when_valid).otherwise(F.lit(False))
    # Treat NULL values as valid (no violation) to ensure consistent behavior across ANSI/non-ANSI modes
    condition = F.coalesce(condition, F.lit(False)) | col_expr.isNull()

    return make_condition(
        ~condition,
        message,
        f"{col_str_norm}_does_not_have_json_keys",
    )


@not_for_array_paths
@register_rule("row")
def has_valid_json_schema(column: str | Column, schema: str | types.StructType) -> Column:
    """
    Validates that JSON strings in the specified column conform to an expected schema.

    The validation utilizes standard Spark JSON parsing rules, specifically:
    * **Type Coercion is Permitted:** Values that can be successfully cast to the target schema type
    (e.g. a JSON number like 0.12 parsing into a field defined as STRING) are considered valid.
    * **Extra Fields are Ignored:** Fields present in the JSON, but missing from the schema are ignored.
    * **Missing keys imply null:** If a key is missing from the JSON object, Spark treats it as a null value.
    * **Strictness:** If a schema field is defined as NOT NULL, validation will fail if the key is missing (implicit null) or explicitly set to null.
    * **Nested JSON behavior:** If a nullable parent field is explicitly null (e.g. `{"parent": null}`), its children are **not** validated.
    However, if the parent exists (e.g. `{"parent": {}}`) but a required child is missing, validation fails.
    * **Nested Depth Limit:** The validation logic supports a maximum nested depth of 10 levels.

    Args:
        column: Column name or Column expression containing JSON strings.
        schema: Expected schema as a DDL string (e.g. "struct<id:string NOT NULL>", "id INT, name STRING")
            or a generic StructType. To enforce strict presence of a field, you must explicitly set it to nullable=False
            or use NOT NULL in the DDL string.

    Returns:
        A string Column containing the error message if the JSON does not conform to the schema,
            or null if validation passes.

    Raises:
        InvalidParameterError: If the schema string is invalid/unparsable, or if the input schema is neither a string nor a StructType.
    """

    _expected_schema = _get_schema(schema)
    schema_str = _expected_schema.simpleString()
    col_str_norm, col_expr_str, col_expr = get_normalized_column_and_expr(column)

    json_validation_error = _build_is_valid_json_condition(col_str_norm, col_expr_str, col_expr)

    is_invalid_json = json_validation_error.isNotNull()

    # Add unique corrupt-record field to isolate parse errors
    corrupt_record_name = f"{uuid.uuid4().hex[:8]}_dqx_corrupt_record"

    extended_schema = types.StructType(
        _expected_schema.fields + [types.StructField(corrupt_record_name, types.StringType(), True)]
    )

    # Attempt to parse JSON using the extended schema
    parsed_struct = F.from_json(
        col_expr,
        extended_schema,
        options={"columnNameOfCorruptRecord": corrupt_record_name},
    )

    # Core conformity: must be valid JSON and not corrupt
    is_not_corrupt = parsed_struct[corrupt_record_name].isNull()
    base_conformity = ~is_invalid_json & is_not_corrupt

    # Field presence checks (non-null + exists)
    field_presence_checks = _generate_field_presence_checks(_expected_schema, parsed_struct)
    has_missing_or_null_fields = F.array_contains(
        F.array(*[F.coalesce(expr, F.lit(False)) for expr in field_presence_checks]),
        False,
    )

    is_conforming = base_conformity & ~has_missing_or_null_fields
    condition = is_conforming | col_expr.isNull()

    error_msg = F.concat_ws(
        "",
        F.lit("Value '"),
        F.when(col_expr.isNull(), F.lit("null")).otherwise(col_expr.cast("string")),
        F.lit(f"' in Column '{col_expr_str}' does not conform to expected JSON schema: "),
        F.lit(schema_str),
    )

    final_error_msg = F.when(is_invalid_json, json_validation_error).otherwise(error_msg)

    return make_condition(
        ~condition,
        final_error_msg,
        f"{col_str_norm}_has_invalid_json_schema",
    )


def _get_schema(input_schema: str | types.StructType, columns: list[str] | None = None) -> types.StructType:
    """
    Normalize the input schema into a Spark StructType schema.

    Args:
        input_schema: Schema definition, either as a DDL string or a StructType.
        columns: Optional list of columns to keep (default: all).

    Returns:
        StructType schema.

    Raises:
        InvalidParameterError: If the schema string is invalid or cannot be parsed, or if
             the input schema is neither a string nor a StructType.
    """
    if isinstance(input_schema, types.StructType):
        expected_schema = input_schema
    elif isinstance(input_schema, str):
        try:
            # NOTE: Using the internal `_parse_datatype_string` for compatibility with PySpark 3
            parsed_schema = types._parse_datatype_string(input_schema)
        except Exception as e:  # Catch schema parsing errors from Spark
            raise InvalidParameterError(f"Invalid schema string '{input_schema}'. Error: {e}") from e

        if not isinstance(parsed_schema, types.StructType):  # Handles cases like input_schema="STRING"
            raise InvalidParameterError(f"Invalid schema string '{input_schema}' (not a StructType)")

        expected_schema = parsed_schema
    else:
        raise InvalidParameterError(f"'input_schema' must be str or StructType, got {type(input_schema).__name__}")

    if columns:
        return types.StructType([f for f in expected_schema.fields if f.name in columns])

    return expected_schema


def _get_strict_schema_comparison(actual_schema: types.StructType, expected_schema: types.StructType) -> list[str]:
    """
    Performs a strict schema comparison between actual and expected DataFrame schemas.

    Args:
        actual_schema: Actual DataFrame Schema as a Spark `StructType`
        expected_schema: Expected DataFrame Schema as a Spark `StructType`

    Return:
        List of differences between the actual and expected schemas
    """

    errors = []

    if actual_schema == expected_schema:
        return []

    for i, (actual_field, expected_field) in enumerate(zip_longest(actual_schema.fields, expected_schema.fields)):
        if not actual_field:
            errors.append(f"Column '{expected_field.name}' in expected schema not present in checked data")
            continue

        if not expected_field:
            errors.append(f"Column '{actual_field.name}' in checked data not present in expected schema")
            continue

        if actual_field.name != expected_field.name:
            errors.append(
                f"Column with index {i} has incorrect name, expected '{expected_field.name}', got '{actual_field.name}'"
            )

        if actual_field.dataType != expected_field.dataType:
            errors.append(
                f"Column '{actual_field.name}' has incorrect type, "
                f"expected '{expected_field.dataType.typeName()}', got '{actual_field.dataType.typeName()}'"
            )

        if actual_field.nullable != expected_field.nullable:
            errors.append(
                f"Column '{actual_field.name}' has incorrect nullability, "
                f"expected '{expected_field.nullable}', got '{actual_field.nullable}'"
            )

    return errors


def _get_permissive_schema_comparison(actual_schema: types.StructType, expected_schema: types.StructType) -> list[str]:
    """
    Performs a permissive schema comparison between actual and expected DataFrame schemas.
    Checks that all expected columns exist with compatible data types. Allows for differences
    in the exact column type, nullability, and order.

    Args:
        actual_schema: Actual DataFrame Schema as a Spark `StructType`
        expected_schema: Expected DataFrame Schema as a Spark `StructType`

    Return:
        List of differences between the actual and expected schemas
    """

    errors = []
    actual_fields_map = {field.name: field for field in actual_schema.fields}

    for expected_field in expected_schema.fields:
        if expected_field.name not in actual_fields_map:
            errors.append(f"Column '{expected_field.name}' in expected schema not present in checked data")
            continue

        actual_field = actual_fields_map[expected_field.name]
        if not _is_compatible_type(actual_field.dataType, expected_field.dataType):
            errors.append(
                f"Column '{expected_field.name}' has incompatible type, "
                f"expected '{expected_field.dataType.typeName()}', got '{actual_field.dataType.typeName()}'"
            )

    return errors


def _is_compatible_type(actual_type: types.DataType, expected_type: types.DataType) -> bool:
    """
    Checks if two Spark `DataTypes` are compatible. Allows for type-widening.

    Args:
        actual_type: The actual data type
        expected_type: The expected data type

    Returns:
        True if types are compatible, False otherwise
    """

    if actual_type == expected_type:
        return True

    if isinstance(actual_type, types.AtomicType) and isinstance(expected_type, types.AtomicType):
        return _is_compatible_atomic_type(actual_type, expected_type)

    if isinstance(actual_type, types.ArrayType) and isinstance(expected_type, types.ArrayType):
        return _is_compatible_type(actual_type.elementType, expected_type.elementType)

    if isinstance(actual_type, types.MapType) and isinstance(expected_type, types.MapType):
        has_compatible_keys = _is_compatible_type(actual_type.keyType, expected_type.keyType)
        has_compatible_values = _is_compatible_type(actual_type.valueType, expected_type.valueType)
        return has_compatible_keys and has_compatible_values

    if isinstance(actual_type, types.StructType) and isinstance(expected_type, types.StructType):
        return _is_compatible_struct_type(actual_type, expected_type)

    if isinstance(actual_type, types.VariantType):
        # NOTE: `VariantType` can be parsed to any `AtomicType`, `StructType`, `MapType`, or `ArrayType`
        return True

    return False


def _is_compatible_struct_type(actual_type: types.StructType, expected_type: types.StructType) -> bool:
    """
    Check if two Spark `StructTypes` are compatible. Allows for type-widening.

    Args:
        actual_type: The actual data type
        expected_type: The expected data type

    Returns:
        True if types are compatible, False otherwise
    """

    if len(actual_type.fields) != len(expected_type.fields):
        return False

    for actual_field, expected_field in zip(actual_type.fields, expected_type.fields):
        if actual_field.name != expected_field.name:
            return False
        if not _is_compatible_type(actual_field.dataType, expected_field.dataType):
            return False
    return True


def _is_compatible_atomic_type(actual_type: types.AtomicType, expected_type: types.AtomicType) -> bool:
    """
    Check if two Spark `AtomicTypes` are compatible. Allows for type-widening.

    Args:
        actual_type: The actual data type
        expected_type: The expected data type

    Returns:
        True if types are compatible, False otherwise
    """

    numeric_types = [
        types.ByteType,
        types.ShortType,
        types.IntegerType,
        types.LongType,
        types.DecimalType,
        types.FloatType,
        types.DoubleType,
    ]

    string_types = [
        types.CharType,
        types.VarcharType,
        types.StringType,
    ]

    datetime_types = [
        types.DateType,
        types.TimestampNTZType,
        types.TimestampType,
    ]

    if actual_type == expected_type:
        return True

    if type(actual_type) in numeric_types and type(expected_type) in numeric_types:
        # Allow widening conversions for numeric types
        return True

    if type(actual_type) in string_types and type(expected_type) in string_types:
        # Allow widening conversions for string types
        return True

    if type(actual_type) in datetime_types and type(expected_type) in datetime_types:
        # Allow widening conversions for datetime types
        return True

    return False


def _generate_field_presence_checks(
    expected_schema: types.StructType, parsed_struct_col: Column, max_depth: int = 10, current_depth: int = 0
) -> list[Column]:
    """
    Recursively generate Spark Column expressions that verify each field defined in the expected
    schema is present and non-null within a parsed struct column.

    Args:
        expected_schema: The StructType defining the expected JSON schema.
        parsed_struct_col: The parsed struct column (e.g., from from_json) to validate.
        max_depth: Maximum recursion depth to prevent excessive nesting. Default is 10.
        current_depth: Current recursion depth.

    Returns:
        A list of Column expressions, one per field in the expected schema, that evaluate to True
        if the corresponding field is non-null.
    """
    if current_depth > max_depth:
        return []

    validations = []
    for field in expected_schema.fields:
        field_ref = parsed_struct_col[field.name]
        if not field.nullable:
            validations.append(field_ref.isNotNull())
        if isinstance(field.dataType, types.StructType):
            child_checks = _generate_field_presence_checks(
                field.dataType, field_ref, max_depth=max_depth, current_depth=current_depth + 1
            )
            if field.nullable:
                child_checks = [(field_ref.isNull() | check) for check in child_checks]
            validations.extend(child_checks)

    return validations


def _similarity_value_expr(value: int | float | str | list[float] | Column, matcher: FuzzyMatcher) -> Column:
    """
    Resolves the *value* argument of *is_similar_to*.

    Args:
        value: A number, string or Column, resolved like *is_equal_to* resolves its value, or for vector methods
            a list of floats.
        matcher: The matcher configuration.

    Returns:
        The value expression; a list becomes an *array<float>* literal.

    Raises:
        MissingParameterError: If *value* is None.
        InvalidParameterError: If *value* is a list for *levenshtein*, an empty or non-numeric list, or a
            number for a vector method.
    """
    if value is None:
        raise MissingParameterError("'value' is required.")
    if isinstance(value, list):
        if not matcher.is_vector:
            raise InvalidParameterError(f"A list 'value' requires a vector method, not '{matcher.method.value}'.")
        if not value or any(isinstance(item, bool) or not isinstance(item, (int, float)) for item in value):
            raise InvalidParameterError("A list 'value' must be a non-empty list of numbers.")
        return F.array(*[F.lit(float(item)) for item in value]).cast("array<float>")
    if matcher.is_vector and isinstance(value, (int, float)):
        raise InvalidParameterError(
            f"'{matcher.method.value}' requires an embedding 'value': a list of floats, a column or an expression."
        )
    return get_limit_expr(value)


def _fuzzy_match_check(
    columns: list[str | Column],
    ref_columns: list[str | Column],
    ref_df_name: str | None,
    ref_table: str | None,
    matcher: FuzzyMatcher,
    negate: bool,
    row_filter: str | None,
    broadcast_ref: bool,
) -> tuple[Column, Callable]:
    """
    Builds the condition and closure of the *has_fuzzy_match* check.

    Args:
        columns: Source key columns (names or expressions).
        ref_columns: Reference key columns, matched to *columns* by position.
        ref_df_name: Name of the reference DataFrame.
        ref_table: Name of the reference table.
        matcher: The matcher configuration.
        negate: Whether a row fails when a similar reference value exists, rather than when none exists.
        row_filter: Optional SQL expression selecting the rows to check.
        broadcast_ref: Whether to add a broadcast hint to the distinct reference keys.

    Returns:
        A tuple of the violation condition and the closure that applies the check.
    """
    key = _resolve_foreign_key_columns(columns, ref_columns, null_safe=False)
    unique_str = uuid.uuid4().hex
    condition_col = f"__{key.source_name}_{unique_str}"
    distance_col = f"__distance_{key.source_name}_{unique_str}"
    ref_key_names = [f"__ref_key_{index}_{unique_str}" for index in range(len(ref_columns))]

    def apply(
        df: DataFrame, spark: SparkSession, ref_dfs: dict[str, DataFrame], input_df: DataFrame | None = None
    ) -> DataFrame:
        """
        Apply the fuzzy reference check logic to the DataFrame.

        The distinct keys are matched on *input_df*, and only the best matches are joined onto *df*, so the
        earlier checks held in *df* are not computed twice.

        Args:
            df: The input DataFrame to validate.
            spark: SparkSession used if reading a reference table and for vector matching.
            ref_dfs: Dictionary of reference DataFrames (by name).
            input_df: Optional untouched input DataFrame to take the distinct keys from. Defaults to *df*.

        Returns:
            The DataFrame with additional condition and distance columns.
        """
        ref_df = _get_ref_df(ref_df_name, ref_table, ref_dfs, spark)
        ref_keys = ref_df.select(
            *[_get_column_expr(column).alias(name) for column, name in zip(ref_columns, ref_key_names)]
        ).distinct()
        filter_expr = safe_filter_expr(row_filter)
        matched = match_best_reference_rows(
            df, ref_keys, columns, ref_key_names, matcher, distance_col, spark, broadcast_ref, filter_expr, input_df
        )
        in_scope = reduce(
            py_operator.and_,
            [_get_column_expr(column).isNotNull() for column in columns],
            filter_expr,
        )
        has_match = F.col(distance_col).isNotNull()
        return matched.withColumn(condition_col, in_scope & (has_match if negate else ~has_match))

    alias = f"{key.source_name}_{'has_fuzzy_match' if negate else 'has_no_fuzzy_match'}_in_ref_{key.reference_name}"

    condition = make_condition(
        condition=F.col(condition_col),
        message=F.concat_ws(
            "",
            F.lit("Value '"),
            F.when(key.source_display_expression.isNull(), F.lit("null")).otherwise(
                key.source_display_expression.cast("string")
            ),
            F.lit(
                f"' in column '{key.source_display}' has {'a' if negate else 'no'} similar value in reference column '"
            ),
            F.lit(key.reference_display),
            F.lit(f"' ({matcher.method.value}"),
            F.concat(F.lit(", distance "), F.col(distance_col).cast("string")),
            F.lit(")"),
        ),
        alias=alias,
    )

    return condition, apply


def _pair_rows_exactly(
    df: DataFrame,
    ref_df: DataFrame,
    pk_column_names: list[str],
    ref_pk_column_names: list[str],
    compare_columns: list[str],
    filter_col: str,
    unique_id: str,
    null_safe_row_matching: bool | None,
    check_missing_records: bool | None,
    raise_on_duplicate_keys: bool,
    *,
    row_filter_active: bool,
) -> tuple[DataFrame, list[str], list[str]]:
    """
    Joins source rows to reference rows on equal matching keys, pairing duplicate keys one-to-one.

    Args:
        df: The source DataFrame with *filter_col*.
        ref_df: The reference DataFrame.
        pk_column_names: Source matching-key columns.
        ref_pk_column_names: Reference matching-key columns, matched to *pk_column_names* by position.
        compare_columns: Columns compared for value equality.
        filter_col: Boolean column marking in-scope source rows.
        unique_id: Run-unique suffix for helper column names.
        null_safe_row_matching: Whether matching keys treat nulls as equal.
        check_missing_records: Whether to use a full outer join so reference-only rows are reported.
        raise_on_duplicate_keys: Whether to require unique matching keys and pair rows with a single join.
        row_filter_active: Whether a row filter is set, which selects exact-value pairing.

    Returns:
        The joined DataFrame (aliased "df" and "ref_df") and the source and reference join-key columns.

    Raises:
        InvalidParameterError: If *raise_on_duplicate_keys* is True and either dataset has duplicate keys.
    """
    pairing_scope_col = f"__match_scope_{unique_id}"
    df, ref_df = (
        df.withColumn(pairing_scope_col, F.coalesce(F.col(filter_col), F.lit(False))),
        ref_df.withColumn(pairing_scope_col, F.lit(True)),
    )
    row_number_col = f"__match_row_number_{unique_id}"
    pairing_phase_col = None
    in_scope_key_col = None
    if not raise_on_duplicate_keys:
        df, ref_df, pairing_phase_col, in_scope_key_col = _add_lazy_pairing_columns(
            df,
            ref_df,
            pk_column_names,
            ref_pk_column_names,
            compare_columns,
            pairing_scope_col,
            row_number_col,
            unique_id,
            null_safe_row_matching,
            row_filter_active=row_filter_active,
        )
    else:
        match_count_col = f"__match_count_{unique_id}"
        for dataset_name, dataset, matching_columns in (
            ("source", df, pk_column_names),
            ("reference", ref_df, ref_pk_column_names),
        ):
            matchable_rows = dataset.where(F.col(pairing_scope_col)) if dataset_name == "source" else dataset
            if not null_safe_row_matching:
                matchable_rows = matchable_rows.dropna(subset=matching_columns)
            duplicate_keys = matchable_rows.groupBy(*matching_columns).agg(F.count("*").alias(match_count_col))
            if not duplicate_keys.where(F.col(match_count_col) > 1).isEmpty():
                raise InvalidParameterError(
                    f"The {dataset_name} dataset contains duplicate matching keys for columns: "
                    f"{', '.join(matching_columns)}."
                )
        df = df.withColumn(row_number_col, F.lit(1))
        ref_df = ref_df.withColumn(row_number_col, F.lit(1))

    # The source and reference key lists stay symmetric so the join keys line up.
    join_columns = [*pk_column_names, row_number_col]
    ref_join_columns = [*ref_pk_column_names, row_number_col]

    results = _match_paired_rows(
        df.alias("df"),
        ref_df.alias("ref_df"),
        pk_column_names,
        ref_pk_column_names,
        compare_columns,
        pairing_scope_col,
        in_scope_key_col,
        row_number_col,
        pairing_phase_col,
        check_missing_records,
        null_safe_row_matching,
    )
    return results, join_columns, ref_join_columns


def _pair_rows_fuzzily(
    df: DataFrame,
    ref_df: DataFrame,
    pk_column_names: list[str],
    ref_pk_column_names: list[str],
    matcher: FuzzyMatcher,
    filter_expr: Column,
    unique_id: str,
    spark: SparkSession,
    input_df: DataFrame | None = None,
) -> tuple[DataFrame, list[str], list[str]]:
    """
    Joins every in-scope source row to its best fuzzy-matching reference row. Rows outside the row filter are
    not compared with the reference.

    A constant source column and the match distance serve as the non-null join sentinels used by
    *_add_row_diffs*, so unmatched source rows are reported as extra and no row is reported as missing.

    Args:
        df: The source DataFrame.
        ref_df: The reference DataFrame.
        pk_column_names: Source matching-key columns.
        ref_pk_column_names: Reference matching-key columns, matched to *pk_column_names* by position.
        matcher: The matcher configuration.
        filter_expr: Condition selecting the in-scope source rows.
        unique_id: Run-unique suffix for helper column names.
        spark: The active SparkSession.
        input_df: Optional untouched input DataFrame with the same rows as *df*, to take the distinct keys from.

    Returns:
        The joined DataFrame (aliased "df" and "ref_df") and the source and reference join-key columns.
    """
    present_col = f"__row_present_{unique_id}"
    distance_col = f"__match_distance_{unique_id}"
    results = match_best_reference_rows(
        df.withColumn(present_col, F.lit(1)),
        ref_df,
        pk_column_names,
        ref_pk_column_names,
        matcher,
        distance_col,
        spark,
        source_filter=filter_expr,
        keys_df=input_df,
    )
    return results, [*pk_column_names, present_col], [*ref_pk_column_names, distance_col]


def _pairing_value_order(df: DataFrame, ref_df: DataFrame, compare_columns: list[str]) -> list[Column]:
    """Build the ascending sort key over compared values used to rank rows for per-key pairing.

    Numeric columns are ordered by their native value so magnitude ordering is preserved. Casting them
    to string first would sort lexicographically (e.g. "10.0" < "2.0"), which reorders the two sides
    differently and misaligns the per-key row numbers that pair source and reference rows; that mispairs
    rows which only match within *abs_tolerance*/*rel_tolerance* (see issue #1504 follow-up). A column is
    ordered natively only when it is numeric on *both* sides, so mixed-type compares fall back to the
    stable cast. Non-numeric columns keep the string cast: it is an always-orderable key whose lexical
    order matches the natural order for the types compared here (dates/timestamps as ISO text, booleans,
    strings) and gives a uniform key for complex types (arrays, structs, binary). Nulls sort first on
    both sides. Falls back to a constant when there are no compared columns so the window still has an
    ordering.
    """
    order = [
        (
            F.col(quote_column_name(col)).asc_nulls_first()
            if isinstance(df.schema[col].dataType, types.NumericType)
            and isinstance(ref_df.schema[col].dataType, types.NumericType)
            else F.col(quote_column_name(col)).cast("string").asc_nulls_first()
        )
        for col in compare_columns
    ]
    return order or [F.lit(1)]


def _add_lazy_pairing_columns(
    df: DataFrame,
    ref_df: DataFrame,
    pk_column_names: list[str],
    ref_pk_column_names: list[str],
    compare_columns: list[str],
    pairing_scope_col: str,
    row_number_col: str,
    unique_id: str,
    null_safe_row_matching: bool | None,
    *,
    row_filter_active: bool,
) -> tuple[DataFrame, DataFrame, str | None, str | None]:
    """Add per-key sequence numbers so duplicate matching keys pair without a cartesian fan-out.

    Adds *row_number_col* to both frames so _match_paired_rows can pair the n-th source row of a key
    with the n-th reference row. *row_filter_active* selects between two strategies (a filtered
    comparison must use exact-value pairing, so the single flag drives both the ordering below and the
    branch, and the two cannot diverge):

    * filtered comparisons (*row_filter_active* True): in-scope rows first claim reference rows with
      identical compared values, then remaining rows pair positionally. This preserves in-scope pairing
      priority so an excluded row cannot consume a reference an in-scope row needs (issue #1504). See
      _add_exact_value_pairing_columns; the phase and in-scope-key column names it created are returned
      so the caller need not reconstruct them.
    * unfiltered comparisons (*row_filter_active* False): a plain positional row_number per key. Every
      row is in scope here, so *pairing_scope_col* is constant and is left out of the ordering (it would
      only add a no-op sort term). Returns None for both the phase and in-scope-key column names.

    Args:
        df: The source DataFrame.
        ref_df: The reference DataFrame.
        pk_column_names: Source matching-key columns.
        ref_pk_column_names: Reference matching-key columns.
        compare_columns: Columns compared for value equality.
        pairing_scope_col: Boolean column marking in-scope source rows.
        row_number_col: Name of the per-key sequence column to add to both frames.
        unique_id: Run-unique suffix for helper column names.
        null_safe_row_matching: Whether matching keys treat nulls as equal.
        row_filter_active: Whether a row_filter is set, i.e. *pairing_scope_col* is a real predicate
            rather than a constant. True runs exact-value pairing to keep in-scope pairing priority
            (issue #1504); False uses plain positional pairing.

    Returns:
        The source and reference frames with pairing columns added, the pairing-phase column name (or
        None), and the in-scope-key column name (or None). The latter two are set together only for
        the exact-value strategy.
    """
    value_order = _pairing_value_order(df, ref_df, compare_columns)
    if row_filter_active:
        # In-scope rows sort first (scope desc) so they claim exact/positional matches ahead of
        # excluded rows; ties break on the compared values.
        return _add_exact_value_pairing_columns(
            df,
            ref_df,
            pk_column_names,
            ref_pk_column_names,
            compare_columns,
            pairing_scope_col,
            row_number_col,
            unique_id,
            null_safe_row_matching,
            [F.col(pairing_scope_col).desc(), *value_order],
        )

    # Unfiltered path: every source row is in scope, so pairing_scope_col is a constant true and would
    # only contribute a no-op ordering term; order by the compared values alone.
    df = df.withColumn(
        row_number_col,
        F.row_number().over(Window.partitionBy(*pk_column_names).orderBy(*value_order)),
    )
    ref_df = ref_df.withColumn(
        row_number_col,
        F.row_number().over(Window.partitionBy(*ref_pk_column_names).orderBy(*value_order)),
    )
    return df, ref_df, None, None


def _add_exact_value_pairing_columns(
    df: DataFrame,
    ref_df: DataFrame,
    pk_column_names: list[str],
    ref_pk_column_names: list[str],
    compare_columns: list[str],
    pairing_scope_col: str,
    row_number_col: str,
    unique_id: str,
    null_safe_row_matching: bool | None,
    order_columns: list[Column],
) -> tuple[DataFrame, DataFrame, str, str]:
    """Assign exact-value pairs first, then rank remaining rows positionally.

    Returns the source and reference frames with pairing columns added, the pairing-phase column
    name, and the in-scope-key column name (flagging keys with at least one in-scope source row). The
    caller threads both names into _match_paired_rows rather than reconstructing them.
    """
    # Compared columns are exact top-level names, so quote them to keep a dot in a name from being read as a
    # field path. Matching keys are left as given because they may be nested paths such as "struct.field".
    quoted_compare_columns = [quote_column_name(col) for col in compare_columns]
    source_value_columns = [*pk_column_names, *quoted_compare_columns]
    ref_value_columns = [*ref_pk_column_names, *quoted_compare_columns]
    source_count_col = f"__source_value_count_{unique_id}"
    ref_count_col = f"__ref_value_count_{unique_id}"
    opposite_count_col = f"__opposite_value_count_{unique_id}"

    # Rows with a null key are only counted when null keys are allowed to match.
    source_in_scope = df.where(F.col(pairing_scope_col))
    source_counts = (
        (source_in_scope if null_safe_row_matching else source_in_scope.dropna(subset=pk_column_names))
        .groupBy(*dict.fromkeys(source_value_columns))
        .agg(F.count("*").alias(source_count_col))
    )
    ref_counts = (
        (ref_df if null_safe_row_matching else ref_df.dropna(subset=ref_pk_column_names))
        .groupBy(*dict.fromkeys(ref_value_columns))
        .agg(F.count("*").alias(ref_count_col))
    )
    df = (
        df.alias("df")
        .join(
            ref_counts.alias("ref_df"),
            on=_build_join_condition(pk_column_names, ref_pk_column_names, null_safe_row_matching)
            & _build_join_condition(quoted_compare_columns, quoted_compare_columns, True),
            how="left_outer",
        )
        .select(
            "df.*",
            F.coalesce(F.col(f"ref_df.{ref_count_col}"), F.lit(0)).alias(opposite_count_col),
        )
    )
    ref_df = (
        ref_df.alias("df")
        .join(
            source_counts.alias("ref_df"),
            on=_build_join_condition(ref_pk_column_names, pk_column_names, null_safe_row_matching)
            & _build_join_condition(quoted_compare_columns, quoted_compare_columns, True),
            how="left_outer",
        )
        .select(
            "df.*",
            F.coalesce(F.col(f"ref_df.{source_count_col}"), F.lit(0)).alias(opposite_count_col),
        )
    )

    exact_rank_col = f"__exact_match_rank_{unique_id}"
    exact_pair_col = f"__is_exact_match_{unique_id}"
    residual_rank_col = f"__residual_match_rank_{unique_id}"
    pairing_phase_col = f"__match_phase_{unique_id}"
    in_scope_key_col = f"__in_scope_key_{unique_id}"
    df = df.withColumn(
        in_scope_key_col,
        F.max(F.col(pairing_scope_col).cast("int")).over(Window.partitionBy(*pk_column_names)),
    )
    df = df.withColumn(
        exact_rank_col,
        F.row_number().over(
            Window.partitionBy(*dict.fromkeys(source_value_columns)).orderBy(F.col(pairing_scope_col).desc())
        ),
    )
    ref_df = ref_df.withColumn(
        exact_rank_col,
        F.row_number().over(Window.partitionBy(*dict.fromkeys(ref_value_columns)).orderBy(F.lit(1))),
    )
    df = df.withColumn(
        exact_pair_col,
        F.col(pairing_scope_col) & (F.col(exact_rank_col) <= F.col(opposite_count_col)),
    )
    ref_df = ref_df.withColumn(exact_pair_col, F.col(exact_rank_col) <= F.col(opposite_count_col))
    df = df.withColumn(
        residual_rank_col,
        F.row_number().over(Window.partitionBy(*pk_column_names, exact_pair_col).orderBy(*order_columns)),
    )
    ref_df = ref_df.withColumn(
        residual_rank_col,
        F.row_number().over(Window.partitionBy(*ref_pk_column_names, exact_pair_col).orderBy(*order_columns)),
    )
    df = df.withColumn(pairing_phase_col, F.col(exact_pair_col).cast("int")).withColumn(
        row_number_col,
        F.when(F.col(exact_pair_col), F.col(exact_rank_col)).otherwise(F.col(residual_rank_col)),
    )
    ref_df = ref_df.withColumn(pairing_phase_col, F.col(exact_pair_col).cast("int")).withColumn(
        row_number_col,
        F.when(F.col(exact_pair_col), F.col(exact_rank_col)).otherwise(F.col(residual_rank_col)),
    )
    return df, ref_df, pairing_phase_col, in_scope_key_col


def _match_paired_rows(
    df: DataFrame,
    ref_df: DataFrame,
    pk_column_names: list[str],
    ref_pk_column_names: list[str],
    compare_columns: list[str],
    pairing_scope_col: str,
    in_scope_key_col: str | None,
    row_number_col: str,
    pairing_phase_col: str | None,
    check_missing_records: bool | None,
    null_safe_row_matching: bool | None,
) -> DataFrame:
    """Join paired source and reference rows on their matching key plus per-key sequence number.

    For the positional/eager path (*pairing_phase_col* is None) this is a plain key + row-number join
    via _match_rows. For the exact-value path it additionally requires both sides to share a pairing
    phase, lets an excluded source row absorb a reference only for keys with no in-scope source rows,
    and requires exact-phase pairs to have equal compared values.

    Preconditions: *df* and *ref_df* must already be aliased "df" and "ref_df" and, on the exact-value
    path, carry *row_number_col*, *pairing_scope_col*, *in_scope_key_col*, and *pairing_phase_col* (all
    produced by _add_lazy_pairing_columns).

    Args:
        df: The source DataFrame, aliased "df".
        ref_df: The reference DataFrame, aliased "ref_df".
        pk_column_names: Source matching-key columns.
        ref_pk_column_names: Reference matching-key columns.
        compare_columns: Columns compared for value equality.
        pairing_scope_col: Boolean column marking in-scope source rows.
        in_scope_key_col: Column flagging keys with at least one in-scope source row; None (and unused)
            on the positional path.
        row_number_col: Per-key sequence column used to pair the n-th rows of each side.
        pairing_phase_col: Pairing-phase column, or None for the positional/eager path.
        check_missing_records: When True, use a full outer join so reference-only rows are reported.
        null_safe_row_matching: Whether matching keys treat nulls as equal.

    Returns:
        The joined DataFrame.
    """
    join_columns = [*pk_column_names, row_number_col]
    ref_join_columns = [*ref_pk_column_names, row_number_col]
    if pairing_phase_col is None:
        return _match_rows(df, ref_df, join_columns, ref_join_columns, check_missing_records, null_safe_row_matching)

    join_condition = _build_join_condition(pk_column_names, ref_pk_column_names, null_safe_row_matching)
    join_condition &= F.col(f"df.{pairing_phase_col}") == F.col(f"ref_df.{pairing_phase_col}")
    join_condition &= F.col(f"df.{row_number_col}") == F.col(f"ref_df.{row_number_col}")
    # Excluded rows may absorb references only for keys with no in-scope source rows.
    join_condition &= F.col(f"df.{pairing_scope_col}") | (F.col(f"df.{in_scope_key_col}") == 0)
    for column in compare_columns:
        join_condition &= (F.col(f"df.{pairing_phase_col}") == 0) | F.col(f"df.{quote_column_name(column)}").eqNullSafe(
            F.col(f"ref_df.{quote_column_name(column)}")
        )
    return df.join(ref_df, on=join_condition, how="full_outer" if check_missing_records else "left_outer")


def _build_join_condition(
    column_names: list[str], ref_column_names: list[str], null_safe_matching: bool | None
) -> Column:
    """Build an equality join predicate over positionally paired df/ref_df columns.

    Zips *column_names* with *ref_column_names* and ANDs one equality per pair, using null-safe
    equality (eqNullSafe) when *null_safe_matching* is true and plain equality otherwise. The two
    inputs must reference columns on frames aliased "df" and "ref_df" respectively.

    Args:
        column_names: Left-side ("df") column names.
        ref_column_names: Right-side ("ref_df") column names, positionally matched to *column_names*.
        null_safe_matching: Whether to treat nulls as equal in the comparison.

    Returns:
        A boolean Column suitable as a join condition.
    """
    join_condition = F.lit(True)
    for column, ref_column in zip(column_names, ref_column_names):
        if null_safe_matching:
            join_condition &= F.col(f"df.{column}").eqNullSafe(F.col(f"ref_df.{ref_column}"))
        else:
            join_condition &= F.col(f"df.{column}") == F.col(f"ref_df.{ref_column}")
    return join_condition


def _match_rows(
    df: DataFrame,
    ref_df: DataFrame,
    pk_column_names: list[str],
    ref_pk_column_names: list[str],
    check_missing_records: bool | None,
    null_safe_row_matching: bool | None = True,
) -> DataFrame:
    """
    Perform a null-safe join between two DataFrames based on primary key columns.
    Ensure that corresponding pk columns are compared together, match by position in pk and ref pk cols.
    Use eq null safe join to ensure that:
        - 1 == 1 matches
        - NULL <=> NULL matches
        - 1 <=> NULL does not match

    Args:
        df: The input DataFrame to join.
        ref_df: The reference DataFrame to join against.
        pk_column_names: List of primary key column names in the input DataFrame.
        ref_pk_column_names: List of primary key column names in the reference DataFrame.
        check_missing_records: If True, perform a full outer join to find missing records in both DataFrames.
        null_safe_row_matching: If True, treats nulls as equal when matching rows.

    Returns:
        A DataFrame with the results of the join.
    """
    join_condition = _build_join_condition(pk_column_names, ref_pk_column_names, null_safe_row_matching)

    results = df.join(
        ref_df,
        on=join_condition,
        # full outer join allows us to find missing records in both DataFrames
        how="full_outer" if check_missing_records else "left_outer",
    )
    return results


def join_results_on_null_safe_columns(
    df: DataFrame, result_df: DataFrame, join_columns: list[str], result_columns: list[str]
) -> DataFrame:
    """
    Left-join computed result columns while matching null join keys.

    Preconditions are the caller's responsibility and are not validated here (all current callers
    satisfy them):

    - *join_columns* must be non-empty. An empty list makes the null-safe join condition reduce to a
      constant TRUE, i.e. an unconditional cross join.
    - *result_df* must have at most one row per join key. Otherwise the left join multiplies *df* rows.
    - *result_columns* must be disjoint from *df.columns*. Otherwise the final select emits two columns
      with the same name.

    The helper aliases the two sides internally as "df" and "ref_df".

    Args:
        df: The input DataFrame whose rows and columns must be preserved.
        result_df: The computed results, unique per combination of join key values.
        join_columns: Non-empty list of column names shared by both DataFrames and used for matching.
        result_columns: Non-overlapping result columns to append from *result_df*.

    Returns:
        The input rows and columns with the requested result columns appended.
    """
    joined = _match_rows(
        df.alias("df"),
        result_df.alias("ref_df"),
        join_columns,
        join_columns,
        check_missing_records=False,
    )
    return joined.select("df.*", *[F.col(f"ref_df.{column}").alias(column) for column in result_columns])


def _add_row_diffs(
    df: DataFrame, pk_column_names: list[str], ref_pk_column_names: list[str], row_missing_col: str, row_extra_col: str
) -> DataFrame:
    """
    Adds flags to the DataFrame indicating missing or extra rows during comparison.

    A row is missing if it exists in the reference DataFrame but not in the source DataFrame, and extra if it
    exists in the source DataFrame but not in the reference DataFrame. This is determined by checking whether
    all join-key columns on the respective side are null (df for missing, ref_df for extra), since an
    unmatched side of the outer join is null-filled.

    Important: *pk_column_names* and *ref_pk_column_names* are the full join-key lists, not just the real
    matching keys. Callers must append a non-null sentinel column (e.g. a per-group row number) to both
    lists. The sentinel is what distinguishes a present row whose matching-key value is legitimately null
    (matched via null-safe equality) from a null-filled absent join side; without it, such a matched row is
    wrongly flagged as both missing and extra. See the caller in *compare_datasets*.
    """
    row_missing_condition = F.lit(True)
    row_extra_condition = F.lit(True)

    # a side is absent only if every join-key column on that side (including the non-null sentinel) is null
    for df_col_name, ref_col_name in zip(pk_column_names, ref_pk_column_names):
        row_missing_condition = row_missing_condition & F.col(f"df.{df_col_name}").isNull()
        row_extra_condition = row_extra_condition & F.col(f"ref_df.{ref_col_name}").isNull()

    df = df.withColumn(row_missing_col, row_missing_condition)
    df = df.withColumn(row_extra_col, row_extra_condition)

    return df


def _add_numeric_tolerance_condition(
    col_name: str, abs_tolerance: float, rel_tolerance: float, null_safe_column_value_matching: bool | None = None
) -> Column:
    df_col = F.col(f"df.{quote_column_name(col_name)}")
    ref_col = F.col(f"ref_df.{quote_column_name(col_name)}")

    # Handle NULL cases explicitly based on null_safe_column_value_matching
    if null_safe_column_value_matching:
        # NULL safety: (NULL, NULL) should be considered equal
        both_null = df_col.isNull() & ref_col.isNull()
        either_null = df_col.isNull() | ref_col.isNull()

        # For non-NULL values, apply tolerance logic
        tolerance_match = _match_values_with_tolerance(df_col, ref_col, abs_tolerance, rel_tolerance)

        # Values are considered equal if:
        # 1. Both are NULL (null safety), OR
        # 2. Neither is NULL AND they're within tolerance
        values_match = both_null | (~either_null & tolerance_match)
    else:
        # Null safety disabled: if either value is NULL, consider them matching
        either_null = df_col.isNull() | ref_col.isNull()

        tolerance_match = _match_values_with_tolerance(df_col, ref_col, abs_tolerance, rel_tolerance)

        # Values are considered equal if: either is NULL OR both non-NULL and within tolerance
        values_match = either_null | tolerance_match

    # Return True if values are NOT within tolerance (indicating a difference)
    return ~values_match


def _match_values_with_tolerance(
    df_col: Column,
    ref_col: Column,
    abs_tolerance: float | Column,
    rel_tolerance: float | Column,
) -> Column:
    """
    Check if two numeric column values match within specified absolute and/or relative tolerance.

    This function implements a flexible tolerance-based comparison that supports both absolute
    and relative tolerance thresholds. When both tolerances are provided, values are considered
    matching if EITHER tolerance condition is satisfied (OR logic), making the comparison more
    permissive and accommodating different scales of values.

    Args:
        df_col: First column to compare (typically the data column).
        ref_col: Second column to compare (typically the reference/limit column).
        abs_tolerance: Absolute tolerance threshold, as a number or a per-row Column expression.
            Values match if abs(a - b) <= abs_tolerance. Use 0.0 to disable absolute tolerance checking.
        rel_tolerance: Relative tolerance threshold, as a number or a per-row Column expression. Values match if
            abs(a - b) <= rel_tolerance * max(abs(a), abs(b)). Use 0.0 to disable relative tolerance checking.

    Returns:
        A Spark Column expression that evaluates to True if the values match within tolerance,
        False otherwise.

    Tolerance Logic:
        - **Absolute tolerance**: Checks if the absolute difference is within a fixed threshold
        - **Relative tolerance**: Checks if the difference is within a percentage of the larger
        - **Combined (OR logic)**: When both are specified, values match if EITHER condition passes

    Examples:
        With abs_tolerance=0.01, rel_tolerance=0.0:
            - 100 vs 100.005 -> True (diff=0.005 <= 0.01)
            - 100.02 vs 100.0 -> False (diff=0.02 > 0.01)

        With abs_tolerance=0.0, rel_tolerance=0.01 (1%):
            - 100 vs 101 -> True (diff=1, rel_tolerance=1.01, 1 <= 1.01)
            - 100 vs 105 -> False (diff=5, rel_tolerance=1.05, 5 > 1.05)

        With abs_tolerance=0.5, rel_tolerance=0.01 (both specified -- OR logic):
            - 100 vs 100.3 -> True (abs: 0.3 <= 0.5 ✓, rel: 0.3 <= 1.0 ✓)
            - 100 vs 101 -> True (abs: 1 > 0.5 ✗, rel: 1 <= 1.01 ✓) -- passes via relative
            - 1 vs 1.4 -> True (abs: 0.4 <= 0.5 ✓, rel: 0.4 > 0.014 ✗) -- passes via absolute
            - 100 vs 105 -> False (abs: 5 > 0.5 ✗, rel: 5 > 1.05 ✗) -- fails both

    Note:
        The OR logic means that when both tolerances are specified, the comparison is more
        lenient than if only one tolerance were used.
        - Relative tolerance is scaled by the maximum absolute value of the two numbers,
        making it suitable for comparing values of different magnitudes
    """
    abs_diff = F.abs(df_col - ref_col)
    tolerance_val_relative = rel_tolerance * F.greatest(F.abs(df_col), F.abs(ref_col))
    return (abs_diff <= F.lit(abs_tolerance)) | (abs_diff <= tolerance_val_relative)


def _add_column_diffs(
    df: DataFrame,
    compare_columns: list[str],
    columns_changed_col: str,
    null_safe_column_value_matching: bool | None = True,
    abs_tolerance: float = 0.0,
    rel_tolerance: float = 0.0,
) -> DataFrame:
    """
    Adds a column to the DataFrame that contains a map of changed columns and their differences.

    This function compares specified columns between two datasets (*df* and *ref_df*) and identifies differences.
    For each column in *compare_columns*, it checks if the values in *df* and *ref_df* are equal.
    If a difference is found, it adds the column name and the differing values to a map stored in *columns_changed_col*.

    Args:
        df: The input DataFrame containing columns to compare.
        compare_columns: List of column names to compare between *df* and *ref_df*.
        columns_changed_col: Name of the column to store the map of changed columns and their differences.
        null_safe_column_value_matching: If True, treats nulls as equal when matching column values.
            If enabled (NULL, NULL) column values are equal and matching.
            If False, uses a standard inequality comparison (`!=`), where (NULL, NULL) values are not considered equal.
        abs_tolerance: Absolute tolerance for numeric comparisons. Differences within this absolute tolerance are ignored.
            For example, abs(a - b) <= abs_tolerance
        rel_tolerance: Relative tolerance for numeric comparisons. Differences within this relative tolerance are ignored.
            For example, abs(a - b) <= rel_tolerance * max(abs(a), abs(b))
    Returns:
        A DataFrame with the added *columns_changed_col* containing the map of changed columns and differences.
    """
    columns_changed = []
    if compare_columns:
        for col_name in compare_columns:
            is_numeric = isinstance(df.schema[col_name].dataType, types.NumericType)
            df_col = F.col(f"df.{quote_column_name(col_name)}")
            ref_col = F.col(f"ref_df.{quote_column_name(col_name)}")

            if (abs_tolerance > 0.0 or rel_tolerance > 0.0) and is_numeric:
                # Absolute and relative difference
                condition = _add_numeric_tolerance_condition(
                    col_name, abs_tolerance, rel_tolerance, null_safe_column_value_matching
                )
            else:
                condition = ~df_col.eqNullSafe(ref_col) if null_safe_column_value_matching else df_col != ref_col

            columns_changed.append(
                F.when(
                    condition,
                    F.struct(
                        F.lit(col_name).alias("col_changed"),
                        F.struct(
                            df_col.cast("string").alias("df"),
                            ref_col.cast("string").alias("ref"),
                        ).alias("diff"),
                    ),
                ).otherwise(None)
            )

        df = df.withColumn(columns_changed_col, F.array_compact(F.array(*columns_changed)))

        df = df.withColumn(
            columns_changed_col,
            F.map_from_arrays(
                F.col(columns_changed_col).getField("col_changed"),
                F.col(columns_changed_col).getField("diff"),
            ),
        )
    else:
        # No columns to compare, inject empty map
        df = df.withColumn(columns_changed_col, F.create_map())

    return df


def _add_compare_condition(
    df: DataFrame,
    condition_col: str,
    row_missing_col: str,
    row_extra_col: str,
    columns_changed_col: str,
    filter_col: str,
) -> DataFrame:
    """
    Add the condition column only for mismatched records based on filter and differences.
    This function adds a new column (*condition_col*) to the DataFrame, which contains structured information
    about mismatched records. The mismatches are determined based on the presence of missing rows, extra rows,
    and differences in specified columns.

    Args:
        df: The input DataFrame containing the comparison results.
        condition_col: The name of the column to add, which will store mismatch information.
        row_missing_col: The name of the column indicating missing rows.
        row_extra_col: The name of the column indicating extra rows.
        columns_changed_col: The name of the column containing differences in compared columns.
        filter_col: The name of the column used to filter records for comparison.

    Returns:
        The input DataFrame with the added *condition_col* containing mismatch information.
    """
    all_is_ok = ~F.col(row_missing_col) & ~F.col(row_extra_col) & (F.size(F.col(columns_changed_col)) == 0)
    return df.withColumn(
        condition_col,
        F.when(
            # Missing rows have no source-side filter value and must still be reported. A present source
            # row whose filter evaluates to NULL follows Spark filter semantics and remains out of scope.
            (F.col(row_missing_col) | F.col(f"df.{filter_col}")) & ~all_is_ok,
            F.struct(
                F.col(row_missing_col).alias("row_missing"),
                F.col(row_extra_col).alias("row_extra"),
                F.col(columns_changed_col).alias("changed"),
            ),
        ),
    )


def _build_aggregate_expression(
    aggr_type: str,
    filtered_expr: Column,
    aggr_params: dict[str, Any] | None,
) -> Column:
    """
    Build the appropriate Spark aggregate expression based on function type and parameters.

    Args:
        aggr_type: Name of the aggregate function.
        filtered_expr: Column expression with filters applied.
        aggr_params: Optional parameters for the aggregate function.

    Returns:
        Spark Column expression for the aggregate.

    Raises:
        MissingParameterError: If required parameters are missing for specific aggregates.
        InvalidParameterError: If the aggregate function is not found or parameters are invalid.
    """
    if aggr_type == "count_distinct":
        return F.countDistinct(filtered_expr)

    if aggr_type in {"percentile", "approx_percentile"}:
        if not aggr_params or "percentile" not in aggr_params:
            raise MissingParameterError(
                f"'{aggr_type}' requires aggr_params with 'percentile' key (e.g., {{'percentile': 0.95}})"
            )
        pct = aggr_params["percentile"]
        # Pass through any additional parameters to Spark (e.g., accuracy, frequency)
        # Spark will validate parameter names and types at runtime
        other_params = {k: v for k, v in aggr_params.items() if k != "percentile"}

        try:
            aggr_func = getattr(F, aggr_type)
            return aggr_func(filtered_expr, pct, **other_params)
        except Exception as exc:
            raise InvalidParameterError(f"Failed to build '{aggr_type}' expression: {exc}") from exc

    try:
        aggr_func = getattr(F, aggr_type)
        if aggr_params:
            return aggr_func(filtered_expr, **aggr_params)
        return aggr_func(filtered_expr)
    except AttributeError as exc:
        raise InvalidParameterError(
            f"Aggregate function '{aggr_type}' not found in pyspark.sql.functions. "
            f"Verify the function name is correct, or check if your Databricks Runtime version supports this function. "
            f"Some newer aggregate functions (e.g., mode, median) require DBR 15.4+ (Spark 3.5+). "
            f"See: https://docs.databricks.com/aws/en/sql/language-manual/sql-ref-functions-builtin-alpha"
        ) from exc
    except Exception as exc:
        raise InvalidParameterError(f"Failed to build '{aggr_type}' expression: {exc}") from exc


def _validate_aggregate_return_type(
    df: DataFrame,
    aggr_type: str,
    metric_col: str,
) -> None:
    """
    Validate aggregate returns a numeric type that can be compared to limits.

    This is a schema-only validation (no data scanning) that checks whether the aggregate
    function returns a type compatible with numeric comparisons.

    Args:
        df: DataFrame containing the aggregate result column.
        aggr_type: Name of the aggregate function being validated.
        metric_col: Column name containing the aggregate result.

    Raises:
        InvalidParameterError: If the aggregate returns a non-numeric type (Array, Map, Struct)
            that cannot be compared to limits.
    """
    result_type = df.schema[metric_col].dataType
    if isinstance(result_type, (types.ArrayType, types.MapType, types.StructType)):
        raise InvalidParameterError(
            f"Aggregate function '{aggr_type}' returned {result_type.typeName()} "
            f"which cannot be compared to numeric limits. "
            f"Use aggregate functions that return numeric values (e.g., count, sum, avg)."
        )


def _build_aggregate_check_metadata(
    aggr_col_str_norm: str,
    aggr_type: str,
    group_by: list[str | Column] | None,
    compare_op_name: str,
) -> tuple[str, str | None]:
    """
    Build metadata for aggregation comparison checks.

    Args:
        aggr_col_str_norm: Normalized string representation of the aggregation column.
        aggr_type: Type of aggregation (e.g., 'sum', 'avg').
        group_by: Optional list of columns or Column expressions to group by.
        compare_op_name: Name identifier for the comparison (e.g., 'greater_than').

    Returns:
        A tuple of:
            - A unique name for the aggregation comparison check.
            - A string representation of the group by columns, or None if not applicable.
    """
    group_by_list_str = (
        ", ".join(col if isinstance(col, str) else get_column_name_or_alias(col) for col in group_by)
        if group_by
        else None
    )
    group_by_str = (
        "_".join(col if isinstance(col, str) else get_column_name_or_alias(col) for col in group_by)
        if group_by
        else None
    )

    name = (
        f"{aggr_col_str_norm}_{aggr_type.lower()}_group_by_{group_by_str}_{compare_op_name}_limit".lstrip("_")
        if group_by_str
        else f"{aggr_col_str_norm}_{aggr_type.lower()}_{compare_op_name}_limit".lstrip("_")
    )

    return name, group_by_list_str


def build_aggr_condition_result(
    metric_col: Column,
    limit_expr: Column,
    compare_op: Callable[[Column, Column], Column],
    abs_tolerance: float,
    rel_tolerance: float,
    null_safe_limit_compare: bool,
) -> Column:
    """
    Compute the violation condition for an aggregate comparison, applying tolerance and/or
    null-safe matching when the comparison is an equality check (*operator.eq*/*operator.ne*).

    Args:
        metric_col: Column holding the computed aggregate metric.
        limit_expr: Column holding the limit to compare against.
        compare_op: Comparison operator (e.g., operator.gt, operator.eq, operator.ne).
        abs_tolerance: Absolute tolerance for numeric comparisons (0.0 disables it).
        rel_tolerance: Relative tolerance for numeric comparisons (0.0 disables it).
        null_safe_limit_compare: See *_is_aggr_compare*.

    Returns:
        A Spark Column expression that evaluates to True when the check is violated.
    """
    is_equality_check = compare_op in (py_operator.ne, py_operator.eq)

    if (abs_tolerance > 0.0 or rel_tolerance > 0.0) and is_equality_check:
        tolerance_match = _match_values_with_tolerance(metric_col, limit_expr, abs_tolerance, rel_tolerance)
        # is_aggr_equal (compare_op=ne) fails when values don't match within tolerance;
        # is_aggr_not_equal (compare_op=eq) fails when values match within tolerance.
        condition_result = ~tolerance_match if compare_op == py_operator.ne else tolerance_match
    else:
        condition_result = compare_op(metric_col, limit_expr)

    if null_safe_limit_compare and is_equality_check:
        # Standard SQL NULL propagation would otherwise turn a NULL metric/limit into a NULL
        # condition (no violation), silently hiding a mismatch. Treat two NULLs as equal and a
        # one-sided NULL as a mismatch.
        metric_is_null = metric_col.isNull()
        limit_is_null = limit_expr.isNull()
        violation_when_mismatch = compare_op == py_operator.ne
        condition_result = (
            F.when(metric_is_null & limit_is_null, F.lit(not violation_when_mismatch))
            .when(metric_is_null | limit_is_null, F.lit(violation_when_mismatch))
            .otherwise(condition_result)
        )

    return condition_result


DATASET_AGGREGATE_ATTRIBUTE = "dqx_dataset_aggregate"


@dataclass(frozen=True)
class DatasetAggregate:
    """
    Aggregate metric over all rows that a built-in aggregate check without *group_by* adds to the checked DataFrame.

    Such checks attach it to their closure (as the *DATASET_AGGREGATE_ATTRIBUTE* attribute) so the engine can
    compute the metrics of all of them in one aggregation and one cross join (see *add_dataset_aggregates*), and then
    only add each check's condition column with *add_condition*.

    Attributes:
        metric_col: Unique name of the column holding the metric.
        aggr_type: Aggregate function name.
        build_expression: Builds the (unaliased) aggregate expression, including the check filter. It is built lazily
            so that invalid parameters or unsafe filters raise when the checks are applied, not when the rule is
            created.
        add_condition: Adds the check's condition column to a DataFrame that already has *metric_col*.
    """

    metric_col: str
    aggr_type: str
    build_expression: Callable[[], Column]
    add_condition: Callable[[DataFrame], DataFrame]


def add_dataset_aggregates(df: DataFrame, input_df: DataFrame, aggregates: list[DatasetAggregate]) -> DataFrame:
    """
    Add the metric columns of the given aggregates to *df*, computed in one aggregation over all rows of *input_df*.

    The aggregation never includes the columns or logical plan added by earlier checks. Using a window without
    partitionBy would move all rows into a single partition, so a global aggregation is cross joined onto *df*
    instead. It returns a single row; the limit is informational only.

    Args:
        df: The DataFrame to add the metric columns to. Must hold the same rows as *input_df*.
        input_df: The untouched input DataFrame the aggregations are computed from.
        aggregates: The aggregates to add.

    Returns:
        *df* with one additional column per aggregate.
    """
    if not aggregates:
        return df
    metrics_df = input_df.select(
        *[aggregate.build_expression().alias(aggregate.metric_col) for aggregate in aggregates]
    )
    metrics_df = metrics_df.limit(1)
    # Validate that non-curated aggregates return a type that can be compared to limits (schema-only).
    for aggregate in aggregates:
        if aggregate.aggr_type not in CURATED_AGGR_FUNCTIONS:
            _validate_aggregate_return_type(metrics_df, aggregate.aggr_type, aggregate.metric_col)
    return df.crossJoin(metrics_df)  # bring the metrics across all rows


def _is_aggr_compare(
    column: str | Column,
    limit: int | float | Decimal | str | Column,
    aggr_type: str,
    aggr_params: dict[str, Any] | None,
    group_by: list[str | Column] | None,
    row_filter: str | None,
    compare_op: Callable[[Column, Column], Column],
    compare_op_label: str,
    compare_op_name: str,
    abs_tolerance: float | None = None,
    rel_tolerance: float | None = None,
    null_safe_limit_compare: bool = False,
) -> tuple[Column, Callable]:
    """
    Helper to build aggregation comparison checks with a given operator.

    Constructs a condition and closure that verify whether an aggregation on a column
    (or groups of columns) satisfies a comparison against a limit (e.g., greater than).

    Args:
        column: Column name (str) or Column expression to aggregate.
        limit: Numeric value, column name, or SQL expression for the limit. String literals must be single quoted, e.g. 'string_value'.
        aggr_type: Aggregation type. Curated functions include 'count', 'sum', 'avg', 'min', 'max',
            'count_distinct', 'stddev', 'percentile', and more. Any Databricks built-in aggregate
            function is supported (will trigger a warning for non-curated functions).
        aggr_params: Optional dictionary of parameters for aggregate functions that require them
            (e.g., percentile functions need {"percentile": 0.95}).
        group_by: Optional list of columns or Column expressions to group by.
        row_filter: Optional SQL expression to filter rows before aggregation. Auto-injected from the check filter.
        compare_op: Comparison operator (e.g., operator.gt, operator.lt).
        compare_op_label: Human-readable label for the comparison (e.g., 'greater than').
        compare_op_name: Name identifier for the comparison (e.g., 'greater_than').
        abs_tolerance: Optional absolute tolerance for numeric comparisons.
        rel_tolerance: Optional relative tolerance for numeric comparisons.
        null_safe_limit_compare: Only applies when *compare_op* is *operator.eq* or *operator.ne*. When
            True, a NULL metric or NULL limit is never left to standard SQL NULL propagation: both NULL
            is treated as a match (no violation), a one-sided NULL is treated as a mismatch (violation).
            Use this when the limit can legitimately be NULL (e.g., an aggregate computed over an
            external/reference dataset that may be empty), so a NULL limit isn't silently treated as
            "no violation".

    Returns:
        A tuple of:
            - A Spark Column representing the condition for the aggregation check.
            - A closure that applies the aggregation check logic.

    Raises:
        InvalidParameterError: If an aggregate returns non-numeric types or is not found, or if tolerances are negative.
        MissingParameterError: If required parameters for specific aggregates are not provided.
    """
    # Validate tolerance parameters
    abs_tolerance = 0.0 if abs_tolerance is None else abs_tolerance
    rel_tolerance = 0.0 if rel_tolerance is None else rel_tolerance
    if abs_tolerance < 0 or rel_tolerance < 0:
        raise InvalidParameterError("Absolute and/or relative tolerances if provided must be non-negative")

    # Warn if using non-curated aggregate function
    if aggr_type not in CURATED_AGGR_FUNCTIONS:
        warnings.warn(
            f"Using non-curated aggregate function '{aggr_type}'. "
            f"Curated functions: {', '.join(sorted(CURATED_AGGR_FUNCTIONS))}. "
            f"Non-curated aggregates must return a single numeric value per group.",
            UserWarning,
            stacklevel=3,
        )

    aggr_column = resolve_aggregate_column(column)
    # The star is aggregated via the filtered-count placeholder only when a row filter is present.
    validate_star_aggregate(aggr_column.display_name, aggr_type, uses_placeholder=bool(row_filter))
    name, group_by_list_str = _build_aggregate_check_metadata(
        aggr_column.normalized_name, aggr_type, group_by, compare_op_name
    )
    limit_expr = get_limit_expr(limit)

    unique_str = uuid.uuid4().hex  # make sure any column added to the dataframe is unique
    condition_col = f"__condition_{aggr_column.normalized_name}_{aggr_type}_{compare_op_name}_{unique_str}"
    metric_col = f"__metric_{aggr_column.normalized_name}_{aggr_type}_{compare_op_name}_{unique_str}"

    def build_aggregate_expression() -> Column:
        filtered_expr = build_filtered_aggregate_input(row_filter, aggr_column.display_name, aggr_column.expression)
        return _build_aggregate_expression(aggr_type, filtered_expr, aggr_params)

    def add_condition(df: DataFrame) -> DataFrame:
        condition_result = build_aggr_condition_result(
            F.col(metric_col),
            limit_expr,
            compare_op,
            abs_tolerance,
            rel_tolerance,
            null_safe_limit_compare,
        )
        return df.withColumn(condition_col, condition_result)

    aggregate = DatasetAggregate(metric_col, aggr_type, build_aggregate_expression, add_condition)

    def apply(df: DataFrame, input_df: DataFrame | None = None) -> DataFrame:
        """
        Apply the aggregation comparison check logic to the DataFrame.

        Computes the specified aggregation over the dataset (or groups if provided)
        and compares the result against the limit. Adds condition and metric columns
        used for check evaluation.

        Args:
            df: The DataFrame to validate.
            input_df: Optional untouched input DataFrame to compute an aggregation over all rows from. Defaults to
                *df*. Aggregations per group are computed from *df*.

        Returns:
            The DataFrame with additional condition and metric columns for aggregation validation.
        """
        if not group_by:
            df = add_dataset_aggregates(df, df if input_df is None else input_df, [aggregate])
            return add_condition(df)

        # Convert group_by to Column expressions (reused for both window and groupBy approaches)
        group_cols = [F.col(col) if isinstance(col, str) else col for col in group_by]
        aggr_expr = build_aggregate_expression()

        # Check if aggregate is incompatible with window functions (e.g., count_distinct with DISTINCT)
        if aggr_type in WINDOW_INCOMPATIBLE_AGGREGATES:
            # Use two-stage aggregation: groupBy + join (instead of window functions)
            # This is required for aggregates like count_distinct that don't support window DISTINCT operations
            agg_df = df.groupBy(*group_cols).agg(aggr_expr.alias(metric_col))

            # Join aggregated metrics back to original DataFrame to maintain row-level granularity
            # Note: Aliased Column expressions in group_by are not supported for window-incompatible
            # aggregates (e.g., count_distinct). Use string column names or simple F.col() expressions.
            join_cols = [col if isinstance(col, str) else get_column_name_or_alias(col) for col in group_by]
            df = join_results_on_null_safe_columns(df, agg_df, join_cols, [metric_col])
        else:
            # Use standard window function approach for window-compatible aggregates
            window_spec = Window.partitionBy(*group_cols)
            df = df.withColumn(metric_col, aggr_expr.over(window_spec))

            # Validate non-curated aggregates (type check only - window functions return same row count)
            if aggr_type not in CURATED_AGGR_FUNCTIONS:
                _validate_aggregate_return_type(df, aggr_type, metric_col)

        return add_condition(df)

    if not group_by:
        # Lets the engine compute this metric together with the metrics of other aggregate checks over all rows.
        setattr(apply, DATASET_AGGREGATE_ATTRIBUTE, aggregate)

    condition = make_condition(
        condition=F.col(condition_col),
        message=F.concat_ws(
            "",
            # Human-readable display name for aggregate function (including params if present)
            F.lit(f"{_get_aggregate_display_name(aggr_type, aggr_params)} value "),
            F.col(metric_col).cast("string"),
            F.lit(f" in column '{aggr_column.display_name}'"),
            F.lit(f"{' per group of columns ' if group_by_list_str else ''}"),
            F.lit(f"'{group_by_list_str}'" if group_by_list_str else ""),
            F.lit(f" is {compare_op_label} limit: "),
            limit_expr.cast("string"),
        ),
        alias=name,
    )

    return condition, apply


def _register_referenced_dataframes(
    query: str, ref_dfs: dict[str, DataFrame] | None, unique_str: str
) -> dict[str, str]:
    """Register and return replacements only for reference DataFrames used by *query*."""
    replacements: dict[str, str] = {}
    placeholders = get_template_placeholders(query)
    for ref_name, ref_df in (ref_dfs or {}).items():
        if ref_name in placeholders:
            unique_name = f"{ref_name}_{unique_str}"
            ref_df.createOrReplaceTempView(unique_name)
            replacements[ref_name] = unique_name
    return replacements


def _get_distinct_reference_values(
    ref_df_name: str | None,
    ref_table: str | None,
    ref_dfs: dict[str, DataFrame] | None,
    spark: SparkSession,
    ref_col_expr: Column,
    ref_col_key: str | None,
    reference_cache: ReferenceDataFrameCache | None,
) -> DataFrame:
    """
    Return one distinct reference projection, reusing it across compatible foreign-key checks.

    The projection is cached only when *ref_col_key* is given, i.e. when the reference key is built from column names.
    """

    def project() -> DataFrame:
        ref_df = _get_ref_df(ref_df_name, ref_table, ref_dfs, spark)
        return ref_df.select(ref_col_expr.alias(_REFERENCE_VALUE_COLUMN)).distinct()

    if reference_cache is None or ref_col_key is None:
        return project()
    source_key = f"dataframe:{ref_df_name}" if ref_df_name else f"table:{ref_table}"
    cache_key = source_key, ref_col_key
    if cache_key not in reference_cache:
        reference_cache[cache_key] = project()
    return reference_cache[cache_key]


def _resolve_foreign_key_columns(
    columns: list[str | Column], ref_columns: list[str | Column], null_safe: bool
) -> _ForeignKeyColumns:
    """Resolve source/reference key expressions and stable display names."""
    not_null_condition = F.lit(True)
    if len(columns) == 1 and not null_safe:
        join_col, join_ref_col = columns[0], ref_columns[0]
    else:
        join_col, join_ref_col, not_null_condition = _handle_fk_composite_keys(
            columns, ref_columns, not_null_condition, null_safe
        )

    display_col = columns[0] if len(columns) == 1 else join_col
    display_ref_col = ref_columns[0] if len(columns) == 1 else join_ref_col
    source_name, source_display, source_display_expression = get_normalized_column_and_expr(display_col)
    reference_name, reference_display, _ = get_normalized_column_and_expr(display_ref_col)
    _, _, source_expression = get_normalized_column_and_expr(join_col)
    _, _, reference_expression = get_normalized_column_and_expr(join_ref_col)
    return _ForeignKeyColumns(
        source_name,
        source_display,
        source_expression,
        source_display_expression,
        reference_name,
        reference_display,
        reference_expression,
        _reference_cache_key(columns, ref_columns, null_safe),
        not_null_condition,
    )


def _reference_cache_key(columns: list[str | Column], ref_columns: list[str | Column], null_safe: bool) -> str | None:
    """
    Return a key that identifies the reference expression of a foreign-key check, or None if it cannot be cached.

    The key is built only from column names. *Column* inputs are not cached: their string form is a diagnostic
    rendering, not a reliable identity, so two different expressions could share a key.
    """
    # composite and null-safe keys are structs whose field names come from the source columns
    builds_struct = len(columns) > 1 or null_safe
    key_columns = [*ref_columns, *columns] if builds_struct else ref_columns
    if not all(isinstance(column, str) for column in key_columns):
        return None
    return repr((tuple(ref_columns), null_safe, tuple(columns) if builds_struct else ()))


class RefTableDataFrames(dict[str, DataFrame]):
    """Reference DataFrames that can also supply *ref_table* reads, keyed by table name.

    The engine passes *ref_dfs* in this form when *ExtraParams.resolve_ref_tables_from_ref_dfs*
    is set, so a check's *ref_table* reads the supplied DataFrame instead of the catalog table.
    """


def _get_ref_df(
    ref_df_name: str | None, ref_table: str | None, ref_dfs: dict[str, DataFrame] | None, spark: SparkSession
) -> DataFrame:
    """
    Retrieve the reference DataFrame based on the provided parameters.

    This helper fetches the reference DataFrame either from the supplied dictionary of DataFrames
    (using *ref_df_name* as the key) or by reading a table from the Unity Catalog (using *ref_table*).
    When *ref_dfs* is a *RefTableDataFrames* holding a DataFrame under the *ref_table* name, that
    DataFrame is used instead of the catalog table.
    It raises an error if the necessary reference source is not properly specified or cannot be found.

    Args:
        ref_df_name: The key name of the reference DataFrame in the provided dictionary (optional).
        ref_table: The name of the reference table to read from the Spark catalog (optional).
        ref_dfs: A dictionary mapping reference DataFrame names to DataFrame objects.
        spark: The active SparkSession used to read the reference table if needed.

    Returns:
        A Spark DataFrame representing the reference dataset.

    Raises:
        MissingParameterError: If neither or both of *ref_df_name* and *ref_table* are provided,
            or if the specified reference DataFrame is not found, or ref_table is not provided.
        InvalidParameterError: If *ref_table* is provided but is an empty string.
    """
    if ref_df_name:
        if ref_dfs is None:
            raise MissingParameterError(
                "Reference DataFrames dictionary not provided. "
                f"Provide '{ref_df_name}' reference DataFrame when applying the checks."
            )

        if ref_df_name not in ref_dfs:
            raise MissingParameterError(
                f"Reference DataFrame with key '{ref_df_name}' not found. "
                f"Provide reference '{ref_df_name}' DataFrame when applying the checks."
            )

        return ref_dfs[ref_df_name]

    if not ref_table:
        raise InvalidParameterError("'ref_table' must be a non-empty string.")

    if isinstance(ref_dfs, RefTableDataFrames) and ref_table in ref_dfs:
        return ref_dfs[ref_table]
    return spark.table(ref_table)


def _cleanup_alias_name(column: str) -> str:
    """
    Sanitize a column name for use as an alias by replacing dots with underscores.

    This helper avoids issues when using struct field names as aliases,
    since dots in column names can cause ambiguity in Spark SQL.

    Args:
        column: The column name as a string.

    Returns:
        A sanitized column name with dots replaced by underscores.
    """
    # avoid issues with structs
    return column.replace(".", "_")


def get_limit_expr(
    limit: int | float | Decimal | datetime.date | datetime.datetime | str | Column | None = None,
) -> Column:
    """
    Generate a Spark Column expression for a limit value.

    This helper converts the provided limit (literal, string expression, or Column)
    into a Spark Column expression suitable for use in conditions.

    A timestamp, given as a datetime or an ISO string, is read in the Spark session time zone when it has no
    offset, as a SQL *TIMESTAMP* literal is, so a check flags the same rows wherever it runs. A timestamp with an
    offset is an exact instant.

    Args:
        limit: The limit to use in the condition. Can be a literal (int, float, date, datetime),
            a string SQL expression, or a Spark Column.

    Returns:
        A Spark Column expression representing the limit.

    Raises:
        MissingParameterError: If the limit is not provided (None).
    """
    if limit is None:
        raise MissingParameterError("Limit is not provided.")

    if isinstance(limit, str):
        if limit.isdigit():
            return F.expr(limit)

        try:
            clean_limit = limit[:-1] + "+00:00" if limit.endswith(("Z", "z")) else limit
            parsed_dt = datetime.datetime.fromisoformat(clean_limit)

            # Check if the string contains time component
            has_time = any(sep in clean_limit for sep in (":", "T", "t", " "))

            if has_time:
                return _get_timestamp_limit_expr(parsed_dt)
            return F.to_date(F.lit(parsed_dt.date()))
        except ValueError:
            # If parsing fails, treat as an expression
            pass

        return F.expr(limit)
    if isinstance(limit, Column):
        return limit
    if isinstance(limit, datetime.datetime):
        return _get_timestamp_limit_expr(limit)
    return F.lit(limit)


def _get_timestamp_limit_expr(value: datetime.datetime) -> Column:
    """
    Generate a Spark Column expression for a timestamp limit, read in the Spark session time zone if it has no offset.

    *F.lit* of a datetime without an offset converts it in the Python client's time zone, which can differ from the
    session time zone (e.g. over Databricks Connect), so the same check would flag different rows. Spark parses the
    ISO text in the session time zone instead, as a SQL *TIMESTAMP* literal is, so a *TIMESTAMP_NTZ* column is also
    compared as wall-clock time. A datetime with a time zone stays an exact instant: it is passed in UTC, because
    Spark only parses offsets of whole seconds up to +/-18:00, while Python allows any offset under a day. An instant
    beyond the datetime range in UTC (within a day of *datetime.min* / *datetime.max*) is clamped to the nearest end
    of the range, which compares the same against every timestamp a column can hold.
    *to_timestamp_ltz* keeps the offset even when *spark.sql.timestampType* is *TIMESTAMP_NTZ*.

    Args:
        value: The timestamp limit.

    Returns:
        A Spark Column expression representing the timestamp.
    """
    offset = value.utcoffset()
    if offset is not None:
        try:
            value = value.astimezone(datetime.timezone.utc)
        except OverflowError:
            # Its own offset may be one Spark can't parse, which would make the limit NULL. A negative offset
            # overflows past datetime.max (UTC is later than local time), a positive one past datetime.min.
            edge = datetime.datetime.max if offset < datetime.timedelta(0) else datetime.datetime.min
            value = edge.replace(tzinfo=datetime.timezone.utc)
    return F.to_timestamp_ltz(F.lit(value.isoformat(sep=" ")))


def get_normalized_column_and_expr(column: str | Column) -> tuple[str, str, Column]:
    """
    Extract the normalized column name, original column name as string, and column expression.

    This helper ensures that both a normalized string representation and a raw string representation
    of the column are available, along with the corresponding Spark Column expression.
    Useful for generating aliases, conditions, and consistent messaging.

    Args:
        column: The input column, provided as either a string column name or a Spark Column expression.

    Returns:
        A tuple containing:
            - Normalized column name as a string (suitable for use in aliases or metadata).
            - Original column name as a string.
            - Spark Column expression corresponding to the input.
    """
    col_expr = _get_column_expr(column)
    column_str = get_column_name_or_alias(column)
    col_str_norm = get_column_name_or_alias(column, normalize=True)

    return col_str_norm, column_str, col_expr


# count(*) over all rows can be provided three ways that otherwise stringify differently: the string
# "*" and F.expr("*") render as "*", while F.col("*") renders as "unresolvedstar()". These are the exact
# forms get_column_name_or_alias produces for a bare star, and are pinned by a unit test. Match them
# exactly: broadening (case-insensitive or the paren-less "unresolvedstar") would misclassify a real
# column literally named "unresolvedstar" as count(*). See #1435.
_STAR_COLUMN_FORMS = frozenset({"*", "unresolvedstar()"})


def resolve_aggregate_column(column: str | Column) -> _AggregateColumn:
    """Resolve an aggregate column like *get_normalized_column_and_expr*, canonicalizing every "*" form.

    Any bare-star form (the string *"*"*, *F.expr("*")*, or *F.col("*")*) is canonicalized to the
    *("", "*")* name pair, so a *count(*)* check produces identical names and messages regardless of
    how it was constructed, and callers can detect the star with a simple *aggr_col_str == "*"* check.
    See #1435.

    Args:
        column: Column name (str) or Column expression to aggregate.

    Returns:
        A tuple of the normalized column name, the display column name, and the Column expression.
    """
    aggr_col_str_norm, aggr_col_str, aggr_col_expr = get_normalized_column_and_expr(column)
    if aggr_col_str in _STAR_COLUMN_FORMS:
        return _AggregateColumn("", "*", aggr_col_expr)
    return _AggregateColumn(aggr_col_str_norm, aggr_col_str, aggr_col_expr)


def build_filtered_aggregate_input(row_filter: str | None, aggr_col_str: str, aggr_col_expr: Column) -> Column:
    """Build the (optionally row-filtered) column expression fed into an aggregate function.

    When *row_filter* is present the column is wrapped in a CASE WHEN. A star (*"*"*) cannot be the THEN
    value of a CASE WHEN — Spark star-expands it against every column in scope, raising
    *INVALID_USAGE_OF_STAR_OR_REGEX* — so for *count(*)* a non-null literal placeholder is used instead
    (*count()* only cares about nullness). *safe_filter_expr* rejects unsafe SQL (see #1303, #1435).

    Args:
        row_filter: Optional SQL expression to filter rows before aggregation.
        aggr_col_str: Canonicalized display name of the column (as returned by *resolve_aggregate_column*).
        aggr_col_expr: The Column expression to aggregate.

    Returns:
        The column expression to pass to the aggregate function.
    """
    if not row_filter:
        return aggr_col_expr
    then_expr = F.lit(1) if aggr_col_str == "*" else aggr_col_expr
    return F.when(safe_filter_expr(row_filter), then_expr)


# Aggregates that accept a star column when evaluated natively: count(*) always, and count(DISTINCT *)
# (count_distinct expands "*" through its varargs). Single-arg aggregates (sum, avg, min, ...) never
# accept "*".
_STAR_NATIVE_AGGREGATES = frozenset({"count", "count_distinct"})
# Through the filtered-count placeholder (F.lit(1)) only count stays correct: the literal collapses
# count_distinct to 1 and makes other aggregates meaningless. See build_filtered_aggregate_input.
_STAR_PLACEHOLDER_AGGREGATES = frozenset({"count"})


def validate_star_aggregate(aggr_col_str: str, aggr_type: str, *, uses_placeholder: bool) -> None:
    """Reject star-column/aggregate combinations that are unsupported or would be silently wrong.

    *"*"* means "all rows" and is only meaningful for counting. Two evaluation paths exist:

    - Native (*uses_placeholder=False*: no row filter, or *aggr_matches_dataset*'s reference side which
      filters the DataFrame directly): *count* and *count_distinct* both accept *"*"*; single-arg
      aggregates (sum, avg, ...) do not, so they are rejected at build time with a clear error rather than
      failing later in Spark.
    - Placeholder (*uses_placeholder=True*: a row filter on the checked/outlier side wraps the column in a
      CASE WHEN whose THEN is a non-null literal, see *build_filtered_aggregate_input*): only *count* is
      correct — the literal placeholder makes *count_distinct* collapse to 1 and other aggregates
      meaningless — so everything except *count* is rejected.

    Comparison is case-sensitive to match the case-sensitive aggregate resolution (*getattr(F, aggr_type)*).

    Args:
        aggr_col_str: Canonicalized display name of the column (as returned by *resolve_aggregate_column*).
        aggr_type: The aggregate function name.
        uses_placeholder: True when the star will be aggregated via the filtered-count placeholder.

    Raises:
        InvalidParameterError: If *aggr_col_str* is the star *"*"* and *aggr_type* is not a supported
            star aggregate for the evaluation path.
    """
    if aggr_col_str != "*":
        return
    allowed = _STAR_PLACEHOLDER_AGGREGATES if uses_placeholder else _STAR_NATIVE_AGGREGATES
    if aggr_type not in allowed:
        supported = "'count'" if uses_placeholder else "'count' or 'count_distinct'"
        qualifier = " with a row filter" if uses_placeholder else ""
        raise InvalidParameterError(
            f"Column '*'{qualifier} is only supported with {supported} (got '{aggr_type}'). "
            "Use an explicit column for other aggregates."
        )


def _get_aggregate_display_name(aggr_type: str, aggr_params: dict[str, Any] | None = None) -> str:
    """
    Get a human-readable display name for an aggregate function.

    This helper provides user-friendly names for aggregate functions in error messages,
    transforming technical function names (e.g., 'count_distinct') into readable text
    (e.g., 'Distinct value count').

    Args:
        aggr_type: The aggregate function name (e.g., 'count_distinct', 'max', 'avg').
        aggr_params: Optional parameters passed to the aggregate function.

    Returns:
        A human-readable display name for the aggregate function, including parameters
        if provided. For non-curated functions, returns the function name in quotes
        with 'value' suffix.
    """
    # Get base display name (curated functions have friendly names, others show function name in quotes)
    base_name = CURATED_AGGR_FUNCTIONS.get(aggr_type, f"'{aggr_type}'")

    # Add parameters if present
    if aggr_params:
        # Format parameters as key=value pairs
        param_str = ", ".join(f"{k}={v}" for k, v in aggr_params.items())
        return f"{base_name} ({param_str})"

    return base_name


def _get_column_expr(column: Column | str) -> Column:
    """
    Convert a column input (string or Column) into a Spark Column expression.

    String inputs are normalized via *normalize_column_expr* so that column names requiring SQL identifier
    escaping (e.g. column names with spaces, non-ASCII letters, etc.) are back-quoted and resolve correctly,
    while genuine SQL expressions are passed through unchanged.

    Args:
        column: The input column, provided as either a string column name or a Spark Column expression.

    Returns:
        A Spark Column expression corresponding to the input.
    """
    return F.expr(normalize_column_expr(column)) if isinstance(column, str) else column


def _handle_fk_composite_keys(
    columns: list[str | Column], ref_columns: list[str | Column], not_null_condition: Column, null_safe: bool
):
    """
    Construct composite key expressions and not-null condition for foreign key validation.

    This helper function builds structured column expressions for composite foreign keys
    in both the main and reference datasets. It also updates the not-null condition to skip any rows where
    any of the composite key columns are NULL, in line with SQL ANSI foreign key semantics.

    Args:
        columns: List of columns (names or expressions) from the input DataFrame forming the composite key.
        ref_columns: List of columns (names or expressions) from the reference DataFrame forming the composite key.
        not_null_condition: Existing condition Column to be combined with not-null checks for the composite key.
        null_safe: Whether to handle nullable foreign keys or skip them.

    Returns:
        A tuple containing:
            - Column expression representing the composite key in the input DataFrame.
            - Column expression representing the composite key in the reference DataFrame.
            - Updated not-null condition Column ensuring no NULLs in any composite key field.
    """
    # Extract column names from columns for consistent aliasing
    columns_names = [get_column_name_or_alias(col) if not isinstance(col, str) else col for col in columns]

    # skip nulls from comparison for ANSI standard compliance if `null_safe` is disabled.
    # if any column is Null, skip the row from the check
    if not null_safe:
        for col_name in columns_names:
            not_null_condition = not_null_condition & F.col(col_name).isNotNull()

    column = _build_fk_composite_key_struct(columns, columns_names)
    ref_column = _build_fk_composite_key_struct(ref_columns, columns_names)

    return column, ref_column, not_null_condition


def _build_fk_composite_key_struct(columns: list[str | Column], columns_names: list[str]):
    """
    Build a Spark struct expression for composite foreign key validation with consistent field aliases.

    This helper constructs a Spark expression from the provided list of columns (names or Column expressions),
    ensuring each field in the struct has a consistent alias based on the provided column names.
    This is used for comparing composite foreign keys as a single struct value.

    Args:
        columns: List of columns (names as str or Spark Column expressions) to include in the struct.
        columns_names: List of normalized column names (str) to use as aliases for the struct fields.

    Returns:
        A Spark Column representing a struct with the specified columns and aliases.
    """
    struct_fields = []
    for alias, col in zip(columns_names, columns):
        if isinstance(col, str):
            struct_fields.append(F.col(col).alias(alias))
        else:
            struct_fields.append(col.alias(alias))
    return F.struct(*struct_fields)


def _validate_ref_params(
    columns: list[str | Column], ref_columns: list[str | Column], ref_df_name: str | None, ref_table: str | None
):
    """
    Validate reference parameters to ensure correctness and prevent ambiguity.

    This helper verifies that:
    - Exactly one of *ref_df_name* or *ref_table* is provided (not both, not neither).
    - The number of columns in the input DataFrame matches the number of reference columns.

    Args:
        columns: List of columns from the input DataFrame.
        ref_columns: List of columns from the reference DataFrame or table.
        ref_df_name: Optional name of the reference DataFrame.
        ref_table: Optional name of the reference table.

    Raises:
        MissingParameterError:
            - if neither *ref_df_name* nor *ref_table* is provided.
        InvalidParameterError:
            - if both *ref_df_name* and *ref_table* are provided.
            - if the number of *columns* and *ref_columns* do not match.
    """
    if ref_df_name is not None and ref_table is not None:
        raise InvalidParameterError(
            "Both 'ref_df_name' and 'ref_table' were provided. Please provide only one to avoid ambiguity."
        )

    if not ref_df_name and not ref_table:
        raise MissingParameterError("Either 'ref_df_name' or 'ref_table' is required but neither was provided.")

    if not isinstance(columns, list) or not isinstance(ref_columns, list):
        raise InvalidParameterError("'columns' and 'ref_columns' must be lists.")

    if len(columns) != len(ref_columns):
        raise InvalidParameterError(
            f"'columns' has {len(columns)} entries but 'ref_columns' has {len(ref_columns)}. "
            "Both must have the same length to allow comparison."
        )


def _does_not_match_pattern(column: Column, pattern: DQPattern) -> Column:
    """
    Internal function that returns a Boolean Column indicating if values
    in the column do NOT match the given pattern.
    """
    col_expr = _get_column_expr(column)
    return ~col_expr.rlike(pattern.value)


def _extract_octets_to_bits(column: Column, pattern: str) -> Column:
    """Extracts 4 octets from an IP column and returns the binary string."""
    ip_match = F.regexp_extract(column, pattern, 0)
    octets = F.split(ip_match, r"\.")
    octets_bin = [F.lpad(F.conv(octets[i], 10, 2), 8, "0") for i in range(IPV4_MAX_OCTET_COUNT)]
    return F.concat(*octets_bin).alias("ip_bits")


def _convert_ipv4_to_bits(ip_col: Column) -> Column:
    """Returns 32-bit binary string from IPv4 address (no CIDR). (e.g., '11000000101010000000000100000001')."""
    return _extract_octets_to_bits(ip_col, DQPattern.IPV4_ADDRESS.value)


def _convert_ipv4_cidr_to_bits_and_prefix(cidr_col: Column) -> tuple[Column, Column]:
    """Returns binary IP and prefix length from CIDR (e.g., '192.168.1.0/24')."""
    ip_bits = _extract_octets_to_bits(cidr_col, DQPattern.IPV4_CIDR_BLOCK.value)
    # The 5th capture group in the regex pattern corresponds to the CIDR prefix length.
    prefix_length = F.regexp_extract(cidr_col, DQPattern.IPV4_CIDR_BLOCK.value, 5).cast("int").alias("prefix_length")
    return ip_bits, prefix_length


def _get_network_address(ip_bits: Column, prefix_length: Column, total_bits: int) -> Column:
    """
    Returns the network address from IP bits using the CIDR prefix length.

    Args:
        ip_bits: Binary string representation of the IP address (32 or 128 bits)
        prefix_length: Prefix length for CIDR notation
        total_bits: Total number of bits in the IP address (32 for IPv4)

    Returns:
        Network address as a binary string of the same total length
    """
    return F.rpad(F.substring(ip_bits, 1, prefix_length), total_bits, "0")


def _build_is_valid_ipv6_address_udf() -> Callable:
    """
    Build a user-defined function (UDF) to check if a string is a valid IPv6 address.

    Returns:
        Callable: A UDF that checks if a string is a valid IPv6 address
    """

    @F.pandas_udf("boolean")  # type: ignore[call-overload]
    def _is_valid_ipv6_address_udf(column: pd.Series) -> pd.Series:
        # Self-contained validation logic to avoid serialization issues
        def is_valid_ipv6_local(ip_str):
            if pd.isna(ip_str) or ip_str is None:
                return False

            try:
                # Import inside UDF to avoid serialization issues
                ipaddress.IPv6Address(str(ip_str))
                return True
            except (ipaddress.AddressValueError, TypeError):
                return False

        return column.apply(is_valid_ipv6_local)

    return _is_valid_ipv6_address_udf


def _build_is_ipv6_address_in_cidr_udf() -> Callable:
    """
    Build a user-defined function (UDF) to check if an IPv6 address is in a CIDR block.

    Returns:
        Callable: A UDF that checks if an IPv6 address is in a CIDR block
    """

    @F.pandas_udf("boolean")  # type: ignore[call-overload]
    def handler(ipv6_column: pd.Series, cidr_column: pd.Series) -> pd.Series:
        # Self-contained CIDR checking logic to avoid serialization issues
        def ipv6_in_cidr_local(ip_str, cidr_str):
            if pd.isna(ip_str) or pd.isna(cidr_str) or ip_str is None or cidr_str is None:
                return False

            try:
                # Import inside UDF to avoid serialization issues
                ip_obj = ipaddress.IPv6Address(str(ip_str))
                network = ipaddress.IPv6Network(str(cidr_str), strict=False)
                return ip_obj in network
            except (ipaddress.AddressValueError, ipaddress.NetmaskValueError, TypeError):
                return False

        return ipv6_column.combine(cidr_column, ipv6_in_cidr_local)

    return handler


def _is_valid_ipv6_cidr_block(cidr: str) -> bool:
    """Validate if the string is a valid IPv6 CIDR block.

    Args:
        cidr: The CIDR block string to validate.
    Returns:
        True if the string is a valid CIDR block, False otherwise.
    """

    try:
        if "/" not in cidr:
            return False
        ipaddress.IPv6Network(cidr, strict=False)
        return True
    except (ipaddress.AddressValueError, ipaddress.NetmaskValueError):
        return False


def _refers_to_added_columns(query: str, df: DataFrame, input_df: DataFrame) -> bool:
    """
    Check whether a SQL query refers to a column that exists on *df* but not on *input_df*.

    Column names are matched as whole identifiers, case-insensitively. This is a text match: a name in a string
    literal or a comment also counts, which only costs performance. A query that does refer to an added column reads
    the full result of the previous checks, so many such queries (e.g. warning checks on *_errors*) still double the
    Spark plan with each check. *input_df* is the result of the last check that may have changed the rows, so a run
    with such checks grows the plan with each of them as well.

    Args:
        query: The SQL query to inspect.
        df: The DataFrame with the columns added by the previous checks.
        input_df: The untouched input DataFrame.

    Returns:
        True if the query refers to any added column, False otherwise.
    """
    input_columns = {column.lower() for column in input_df.columns}
    added_columns = [column for column in df.columns if column.lower() not in input_columns]
    return any(re.search(rf"(?<!\w){re.escape(column)}(?!\w)", query, re.IGNORECASE) for column in added_columns)


def _apply_dataset_level_sql_check(
    df: DataFrame,
    spark: SparkSession,
    query_resolved: str,
    condition_column: str,
    unique_condition_column: str,
    row_filter: str | None,
) -> DataFrame:
    """
    Apply a dataset-level SQL check where all rows get the same validation result.

    Args:
        df: Input DataFrame to apply the check to.
        spark: SparkSession for executing SQL.
        query_resolved: The resolved SQL query (with placeholders replaced).
        condition_column: Name of the condition column in the query result.
        unique_condition_column: Unique name for the condition column in the output.
        row_filter: Optional SQL expression for filtering which rows receive the check result. Auto-injected from the check filter.

    Returns:
        DataFrame with the condition column added.
    """
    # Query should only return the condition column
    user_query_df = spark.sql(query_resolved).select(F.col(condition_column).alias(unique_condition_column))

    # Reduce the query result to one row inside the Spark plan instead of collecting it to the driver:
    # - no rows: condition not met (False)
    # - one row: its condition value
    # - more than one row: fail when the result is computed (Spark action), not when the check is applied
    row_count = F.count(F.lit(1))
    condition_df = user_query_df.agg(
        F.when(row_count == 0, F.lit(False))
        .when(row_count == 1, F.first(unique_condition_column))
        .otherwise(F.raise_error(F.lit(SQL_QUERY_MULTIPLE_ROWS_ERROR)))
        .alias(unique_condition_column)
    )
    result_df = df.crossJoin(condition_df)

    # Apply the condition consistently with row_filter behavior:
    # - If row_filter is provided, only rows matching the filter get the condition value
    # - Rows not matching the filter get None (consistent with row-level checks)
    if row_filter:
        filter_expr = safe_filter_expr(row_filter)
        result_df = result_df.withColumn(
            unique_condition_column, F.when(filter_expr, F.col(unique_condition_column)).otherwise(F.lit(None))
        )

    return result_df


def _validate_sql_query_params(query: str, merge_columns: list[str] | None) -> None:
    """
    Validate SQL query parameters to ensure correctness and safety.
    This helper verifies that the SQL query is safe for execution.

    Args:
        query: The SQL query string to validate.
        merge_columns: Optional list of column names (validated when provided).

    Raises:
        UnsafeSqlQueryError: If the SQL query is unsafe.
        InvalidParameterError: If merge_columns is provided but not a sequence of strings.
    """
    if not is_sql_query_safe(query):
        raise UnsafeSqlQueryError(
            "Provided SQL query is not safe for execution. Please ensure it does not contain any unsafe operations."
        )

    if merge_columns is None:
        return

    if not isinstance(merge_columns, Sequence) or isinstance(merge_columns, str):
        raise InvalidParameterError(
            "'merge_columns' must be a sequence of column names (e.g., list or tuple) when provided."
        )

    invalid_columns = [col for col in merge_columns if not isinstance(col, str) or not col]
    if invalid_columns:
        raise InvalidParameterError("'merge_columns' entries must be non-empty strings.")
