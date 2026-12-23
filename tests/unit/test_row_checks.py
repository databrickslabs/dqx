import re
from collections.abc import Callable
from datetime import date, datetime, timezone, timedelta
from decimal import Decimal
from typing import cast

import pytest
from pyspark.sql import Column, types as T
from pyspark.sql import functions as F

from databricks.labs.dqx.utils import get_column_name_or_alias, is_spark_column
from databricks.labs.dqx.check_funcs import (
    DQPattern,
    get_limit_expr,
    get_normalized_column_and_expr,
    is_equal_to,
    is_not_equal_to,
    is_similar_to,
    is_in_range,
    is_not_in_range,
    is_not_greater_than,
    is_not_less_than,
    is_greater_than,
    is_less_than,
    has_num_decimal_places,
    is_in_list,
    is_not_in_list,
    is_not_null_and_is_in_list,
    is_aggr_not_greater_than,
    has_valid_string_case,
    has_json_keys,
    has_valid_json_schema,
    is_valid_json,
    is_ipv4_address_in_cidr,
    is_ipv6_address_in_cidr,
    is_valid_national_id,
    is_valid_country_code,
    is_valid_currency_code,
    is_valid_subdivision_code,
    is_valid_language_code,
    sql_expression,
)
from databricks.labs.dqx.pii.pii_detection_funcs import does_not_contain_pii
from databricks.labs.dqx.errors import MissingParameterError, InvalidParameterError

LIMIT_VALUE_ERROR = "Limit is not provided"


@pytest.mark.parametrize(
    "column, expected_display, expected_normalized",
    [
        ("col1", "col1", "col1"),
        ("Customer Name", "Customer Name", "customer_name"),
        ("Päivämäärä", "Päivämäärä", "p_iv_m_r"),
        # A name the user already back-quoted is displayed without the quotes
        ("`Customer Name`", "Customer Name", "customer_name"),
    ],
)
def test_get_normalized_column_and_expr_names_come_from_input(column, expected_display, expected_normalized):
    """Display and normalized names come from the input string, not the back-quoted expression, so that
    escaping a name for execution does not leak back-quotes into messages and generated check names."""
    col_str_norm, column_str, _ = get_normalized_column_and_expr(column)
    assert column_str == expected_display
    assert col_str_norm == expected_normalized


@pytest.mark.parametrize("min_limit, max_limit", [(None, 1), (1, None)])
def test_col_is_in_range_missing_limits(min_limit, max_limit):
    with pytest.raises(MissingParameterError, match=LIMIT_VALUE_ERROR):
        is_in_range("a", min_limit, max_limit)


@pytest.mark.parametrize("min_limit, max_limit", [(None, 1), (1, None)])
def test_col_is_not_in_range_missing_limits(min_limit, max_limit):
    with pytest.raises(MissingParameterError, match=LIMIT_VALUE_ERROR):
        is_not_in_range("a", min_limit, max_limit)


def test_col_not_greater_than_missing_limit():
    with pytest.raises(MissingParameterError, match=LIMIT_VALUE_ERROR):
        is_not_greater_than("a", limit=None)


def test_col_not_less_than_missing_limit():
    with pytest.raises(MissingParameterError, match=LIMIT_VALUE_ERROR):
        is_not_less_than("a", limit=None)


def test_col_greater_than_missing_limit():
    with pytest.raises(MissingParameterError, match=LIMIT_VALUE_ERROR):
        is_greater_than("a", limit=None)


def test_col_less_than_missing_limit():
    with pytest.raises(MissingParameterError, match=LIMIT_VALUE_ERROR):
        is_less_than("a", limit=None)


def test_has_num_decimal_places_missing_limit():
    with pytest.raises(MissingParameterError, match=LIMIT_VALUE_ERROR):
        has_num_decimal_places("a", limit=None)


def test_col_is_not_null_and_is_in_list_missing_allowed_list():
    with pytest.raises(InvalidParameterError, match="allowed list must not be empty."):
        is_not_null_and_is_in_list("a", allowed=[])


def test_col_is_in_list_missing_allowed_list():
    with pytest.raises(InvalidParameterError, match="allowed list must not be empty."):
        is_in_list("a", allowed=[])


@pytest.mark.parametrize(
    "case, expected_message",
    [
        ("camel", "'case' must be one of ['lower', 'sentence', 'title', 'upper'], got 'camel'"),
        ("", "'case' must be one of ['lower', 'sentence', 'title', 'upper'], got ''"),
        ("Upper", "'case' must be one of ['lower', 'sentence', 'title', 'upper'], got 'Upper'"),
        (None, "'case' must be a string, got <class 'NoneType'> instead."),
        (1, "'case' must be a string, got <class 'int'> instead."),
    ],
)
def test_has_valid_string_case_rejects_invalid_case(case: object, expected_message: str):
    with pytest.raises(InvalidParameterError) as error:
        has_valid_string_case("a", cast(str, case))

    assert str(error.value) == expected_message


def test_incorrect_aggr_type():
    # With new implementation, invalid aggr_type triggers a warning (not immediate error)
    # The error occurs at runtime when the apply function is called
    with pytest.warns(UserWarning, match="non-curated.*invalid"):
        condition, apply_fn = is_aggr_not_greater_than("a", 1, aggr_type="invalid")

    # Function should return successfully (error will happen at runtime when applied to DataFrame)
    assert condition is not None
    assert apply_fn is not None


def test_col_is_ipv4_address_in_cidr_missing_cidr_block():
    with pytest.raises(MissingParameterError, match="'cidr_block' is not provided."):
        is_ipv4_address_in_cidr("a", cidr_block=None)


def test_col_is_ipv4_address_in_cidr_empty_cidr_block():
    with pytest.raises(InvalidParameterError, match="'cidr_block' must be a non-empty string."):
        is_ipv4_address_in_cidr("a", cidr_block="")


def test_col_is_ipv4_address_in_cidr_invalid_cidr_block():
    with pytest.raises(InvalidParameterError, match="CIDR block 'invalid' is not a valid IPv4 CIDR block."):
        is_ipv4_address_in_cidr("a", cidr_block="invalid")


# The six line terminators Java $ tolerates at end of input (LF, CR, CRLF, NEL, LS, PS). The DQPattern
# anchors are \A...\z, and _pattern_for_python_re maps \z to Python's \Z (absolute end), so re.match
# rejects a CIDR argument ending in any of them. See issue #1440.
_TRAILING_LINE_TERMINATORS = ["\n", "\r", "\r\n", "\u0085", "\u2028", "\u2029"]


@pytest.mark.parametrize("terminator", _TRAILING_LINE_TERMINATORS)
def test_col_is_ipv4_address_in_cidr_trailing_line_terminator_cidr_block(terminator):
    # Regression for issue #1440: an otherwise-valid CIDR with a trailing line terminator must be
    # rejected. Validated by re.match (the \Z anchor produced by _pattern_for_python_re), so this raises
    # before any Spark call - keep it at the fast unit layer.
    with pytest.raises(InvalidParameterError, match="is not a valid IPv4 CIDR block"):
        is_ipv4_address_in_cidr("a", cidr_block="192.168.1.0/24" + terminator)


@pytest.mark.parametrize(
    "value, matches",
    [
        ("1", True),
        ("-1.25", True),
        ("+1.25", True),
        (".5", True),
        ("1.", True),
        ("1.5e3", True),
        ("1.0E-4", True),
        ("100e-2", True),
        ("0e-999", True),
        ("abc", False),
        ("", False),
        (".", False),
        ("1.2.3", False),
        (" 1.25", False),
        ("1e", False),
        ("NaN", False),
        *[("1.25" + terminator, False) for terminator in _TRAILING_LINE_TERMINATORS],
    ],
)
def test_decimal_number_pattern(value, matches):
    # Python's re spells Java's absolute end anchor \z as \Z.
    pattern = DQPattern.DECIMAL_NUMBER.value.replace(r"\z", r"\Z")
    assert bool(re.match(pattern, value)) == matches


def test_col_is_ipv6_address_in_cidr_missing_cidr_block():
    with pytest.raises(MissingParameterError, match="'cidr_block' is not provided."):
        is_ipv6_address_in_cidr("a", cidr_block=None)


def test_col_is_ipv6_address_in_cidr_empty_cidr_block():
    with pytest.raises(InvalidParameterError, match="'cidr_block' must be a non-empty string."):
        is_ipv6_address_in_cidr("a", cidr_block="")


def test_col_is_ipv6_address_in_cidr_invalid_cidr_block():
    with pytest.raises(InvalidParameterError, match="CIDR block 'invalid' is not a valid IPv6 CIDR block."):
        is_ipv6_address_in_cidr("a", cidr_block="invalid")


def test_col_does_not_contain_pii_invalid_engine_config():
    nlp_engine_config = "'model': 'my_model'"
    with pytest.raises(
        InvalidParameterError, match=f"Invalid type provided for 'nlp_engine_config': {type(nlp_engine_config)}"
    ):
        does_not_contain_pii("a", nlp_engine_config=nlp_engine_config)


def test_col_does_not_contain_pii_missing_nlp_engine_name_in_config():
    nlp_engine_config = {
        "models": [{"lang_code": "en", "model_name": "en_core_web_sm"}],
    }
    with pytest.raises(MissingParameterError, match="Missing 'nlp_engine_name' key in nlp_engine_config"):
        does_not_contain_pii("a", nlp_engine_config=nlp_engine_config)


@pytest.mark.parametrize("threshold", [-10.0, -0.1, 1.1, 10.0])
def test_col_does_not_contain_pii_invalid_threshold(threshold: float):
    with pytest.raises(InvalidParameterError, match=f"Provided threshold {threshold} must be between 0.0 and 1.0"):
        does_not_contain_pii("a", threshold=threshold)


@pytest.mark.parametrize("cidr_block", ["192.1", "test", "::1/xyz", "1234:5678:9abc:def0:1234:5678:9abc:defg/300"])
def test_col_is_ipv6_address_in_cidr_invalid_cidr(cidr_block: str):
    with pytest.raises(InvalidParameterError, match=f"CIDR block '{cidr_block}' is not a valid IPv6 CIDR block."):
        is_ipv6_address_in_cidr("a", cidr_block=cidr_block)


def test_is_equal_to_missing_value():
    with pytest.raises(MissingParameterError, match=LIMIT_VALUE_ERROR):
        is_equal_to("a", value=None)


def test_is_not_equal_to_missing_value():
    with pytest.raises(MissingParameterError, match=LIMIT_VALUE_ERROR):
        is_not_equal_to("a", value=None)


@pytest.mark.parametrize(
    "check_func, kwargs, default_name, name_with_nulls_failing",
    [
        (is_equal_to, {"value": 1}, "a_not_equal_to_value", "a_is_null_or_not_equal_to_value"),
        (is_not_equal_to, {"value": 1}, "a_equal_to_value", "a_is_null_or_equal_to_value"),
        (is_not_less_than, {"limit": 1}, "a_less_than_limit", "a_is_null_or_less_than_limit"),
        (is_not_greater_than, {"limit": 1}, "a_greater_than_limit", "a_is_null_or_greater_than_limit"),
        (is_greater_than, {"limit": 1}, "a_not_greater_than_limit", "a_is_null_or_not_greater_than_limit"),
        (is_less_than, {"limit": 1}, "a_not_less_than_limit", "a_is_null_or_not_less_than_limit"),
        (is_in_range, {"min_limit": 1, "max_limit": 2}, "a_not_in_range", "a_is_null_or_not_in_range"),
        (is_not_in_range, {"min_limit": 1, "max_limit": 2}, "a_in_range", "a_is_null_or_in_range"),
        (
            has_num_decimal_places,
            {"limit": 2},
            "a_num_decimal_places_greater_than_limit",
            "a_is_null_or_num_decimal_places_greater_than_limit",
        ),
    ],
)
def test_comparison_checks_allow_nulls_auto_name(check_func, kwargs, default_name, name_with_nulls_failing):
    assert get_column_name_or_alias(check_func("a", **kwargs)) == default_name
    assert get_column_name_or_alias(check_func("a", **kwargs, allow_nulls=True)) == default_name
    assert get_column_name_or_alias(check_func("a", **kwargs, allow_nulls=False)) == name_with_nulls_failing


def test_sql_expression_complex_exists_auto_name():
    expression = "EXISTS (SELECT 1 FROM cfg WHERE cfg.val = STATUS)"
    result = sql_expression(expression)
    assert get_column_name_or_alias(result) == "not_exists_select_1_from_cfg_where_cfg_val_status"


def test_sql_expression_complex_exists_negate_auto_name():
    expression = "EXISTS (SELECT 1 FROM cfg WHERE cfg.val = STATUS)"
    result = sql_expression(expression, negate=True)
    assert get_column_name_or_alias(result) == "exists_select_1_from_cfg_where_cfg_val_status"


def test_is_valid_national_id_default_country_auto_name():
    result = is_valid_national_id("a")
    assert get_column_name_or_alias(result) == "a_does_not_match_pattern_ssn_us"


def test_is_valid_national_id_explicit_us_auto_name():
    result = is_valid_national_id("a", country="US")
    assert get_column_name_or_alias(result) == "a_does_not_match_pattern_ssn_us"


def test_is_valid_national_id_country_is_case_insensitive():
    result = is_valid_national_id("a", country="us")
    assert get_column_name_or_alias(result) == "a_does_not_match_pattern_ssn_us"


def test_is_valid_national_id_missing_country():
    with pytest.raises(MissingParameterError, match="'country' is not provided."):
        is_valid_national_id("a", country=None)


def test_is_valid_national_id_non_string_country():
    with pytest.raises(InvalidParameterError, match="'country' must be a string"):
        is_valid_national_id("a", country=123)


def test_is_valid_national_id_unsupported_country():
    with pytest.raises(InvalidParameterError, match="Unsupported country code for national ID validation"):
        is_valid_national_id("a", country="ZZ")


def test_is_valid_country_code_default_format_auto_name():
    result = is_valid_country_code("a")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_country_code"


def test_is_valid_country_code_alpha_3_format_auto_name():
    result = is_valid_country_code("a", code_format="alpha-3")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_country_code"


def test_is_valid_country_code_numeric_format_auto_name():
    result = is_valid_country_code("a", code_format="numeric")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_country_code"


def test_is_valid_country_code_format_is_case_insensitive():
    result = is_valid_country_code("a", code_format="Alpha-2")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_country_code"


def test_is_valid_country_code_missing_code_format():
    with pytest.raises(MissingParameterError, match="'code_format' is not provided."):
        is_valid_country_code("a", code_format=None)


def test_is_valid_country_code_non_string_code_format():
    with pytest.raises(InvalidParameterError, match="'code_format' must be a string"):
        is_valid_country_code("a", code_format=123)


def test_is_valid_country_code_unsupported_code_format():
    with pytest.raises(InvalidParameterError, match="Unsupported code_format for country code validation"):
        is_valid_country_code("a", code_format="alpha-4")


def test_is_valid_country_code_case_insensitive_auto_name():
    result = is_valid_country_code("a", case_sensitive=False)
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_country_code"


def test_is_valid_currency_code_default_format_auto_name():
    result = is_valid_currency_code("a")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_currency_code"


def test_is_valid_currency_code_numeric_format_auto_name():
    result = is_valid_currency_code("a", code_format="numeric")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_currency_code"


def test_is_valid_currency_code_format_is_case_insensitive():
    result = is_valid_currency_code("a", code_format="Alphabetic")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_currency_code"


def test_is_valid_currency_code_missing_code_format():
    with pytest.raises(MissingParameterError, match="'code_format' is not provided."):
        is_valid_currency_code("a", code_format=None)


def test_is_valid_currency_code_non_string_code_format():
    with pytest.raises(InvalidParameterError, match="'code_format' must be a string"):
        is_valid_currency_code("a", code_format=123)


def test_is_valid_currency_code_unsupported_code_format():
    with pytest.raises(InvalidParameterError, match="Unsupported code_format for currency code validation"):
        is_valid_currency_code("a", code_format="alpha-3")


def test_is_valid_currency_code_case_insensitive_auto_name():
    result = is_valid_currency_code("a", case_sensitive=False)
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_currency_code"


def test_is_valid_subdivision_code_default_auto_name():
    result = is_valid_subdivision_code("a")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_subdivision_code"


def test_is_valid_subdivision_code_case_insensitive_auto_name():
    result = is_valid_subdivision_code("a", case_sensitive=False)
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_subdivision_code"


def test_is_valid_subdivision_code_with_country_column_auto_name():
    result = is_valid_subdivision_code("a", country_column="b")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_subdivision_code"


def test_is_valid_language_code_default_format_auto_name():
    result = is_valid_language_code("a")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_language_code"


def test_is_valid_language_code_alpha_3_format_auto_name():
    result = is_valid_language_code("a", code_format="alpha-3")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_language_code"


def test_is_valid_language_code_format_is_case_insensitive():
    result = is_valid_language_code("a", code_format="Alpha-3")
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_language_code"


def test_is_valid_language_code_missing_code_format():
    with pytest.raises(MissingParameterError, match="'code_format' is not provided."):
        is_valid_language_code("a", code_format=None)


def test_is_valid_language_code_non_string_code_format():
    with pytest.raises(InvalidParameterError, match="'code_format' must be a string"):
        is_valid_language_code("a", code_format=123)


def test_is_valid_language_code_unsupported_code_format():
    with pytest.raises(InvalidParameterError, match="Unsupported code_format for language code validation"):
        is_valid_language_code("a", code_format="numeric")


def test_is_valid_language_code_case_insensitive_auto_name():
    result = is_valid_language_code("a", case_sensitive=False)
    assert get_column_name_or_alias(result) == "a_is_not_a_valid_language_code"


@pytest.mark.parametrize(
    "check_func, kwargs, expected_error, expected_message",
    [
        (
            is_not_null_and_is_in_list,
            {"column": "a", "allowed": None},
            MissingParameterError,
            "allowed list is not provided.",
        ),
        (is_in_list, {"column": "a", "allowed": None}, MissingParameterError, "allowed list is not provided."),
        (
            is_in_list,
            {"column": "a", "allowed": "not_a_list"},
            InvalidParameterError,
            "allowed parameter must be a list",
        ),
        (is_not_in_list, {"column": "a", "forbidden": None}, MissingParameterError, "forbidden list is not provided."),
        (
            is_not_in_list,
            {"column": "a", "forbidden": "not_a_list"},
            InvalidParameterError,
            "forbidden parameter must be a list",
        ),
        (is_not_in_list, {"column": "a", "forbidden": []}, InvalidParameterError, "forbidden list must not be empty."),
        (
            is_equal_to,
            {"column": "a", "value": 1, "abs_tolerance": -1.0},
            InvalidParameterError,
            "tolerances if provided must be non-negative",
        ),
        (
            is_equal_to,
            {"column": "a", "value": 1, "rel_tolerance": -1.0},
            InvalidParameterError,
            "tolerances if provided must be non-negative",
        ),
        (
            is_not_equal_to,
            {"column": "a", "value": 1, "abs_tolerance": -1.0},
            InvalidParameterError,
            "tolerances if provided must be non-negative",
        ),
        (
            is_not_equal_to,
            {"column": "a", "value": 1, "rel_tolerance": -1.0},
            InvalidParameterError,
            "tolerances if provided must be non-negative",
        ),
        (
            is_ipv4_address_in_cidr,
            {"column": "a", "cidr_block": 123},
            InvalidParameterError,
            "'cidr_block' must be a string",
        ),
        (
            is_ipv6_address_in_cidr,
            {"column": "a", "cidr_block": 123},
            InvalidParameterError,
            "'cidr_block' must be a string",
        ),
        (
            has_json_keys,
            {"column": "a", "keys": []},
            InvalidParameterError,
            "The 'keys' parameter must be a non-empty list of strings.",
        ),
        (
            has_json_keys,
            {"column": "a", "keys": ["valid", 1]},
            InvalidParameterError,
            "All keys must be of type string.",
        ),
    ],
)
def test_row_check_rejects_invalid_arguments(
    check_func: Callable[..., Column],
    kwargs: dict[str, object],
    expected_error: type[Exception],
    expected_message: str,
):
    with pytest.raises(expected_error, match=re.escape(expected_message)):
        check_func(**kwargs)


@pytest.mark.parametrize("check_func", [is_equal_to, is_not_equal_to])
@pytest.mark.parametrize("tolerance_arg", ["abs_tolerance", "rel_tolerance"])
@pytest.mark.parametrize(
    "tolerance, expected_message",
    [
        (-1.0, "tolerances if provided must be non-negative and finite"),
        (Decimal("-0.5"), "tolerances if provided must be non-negative and finite"),
        (float("nan"), "tolerances if provided must be non-negative and finite"),
        (float("inf"), "tolerances if provided must be non-negative and finite"),
        (float("-inf"), "tolerances if provided must be non-negative and finite"),
        (Decimal("NaN"), "tolerances if provided must be non-negative and finite"),
        (Decimal("sNaN"), "tolerances if provided must be non-negative and finite"),
        (Decimal("Infinity"), "tolerances if provided must be non-negative and finite"),
        (True, "must be a number, a column name or a Column"),
        ([0.1], "must be a number, a column name or a Column"),
        ("", "must not be an empty string"),
        ("   ", "must not be an empty string"),
    ],
)
def test_equality_check_rejects_invalid_tolerance(
    check_func: Callable[..., Column], tolerance_arg: str, tolerance: object, expected_message: str
):
    with pytest.raises(InvalidParameterError, match=re.escape(expected_message)):
        check_func(column="a", value=1, **{tolerance_arg: tolerance})


@pytest.mark.parametrize("check_func", [is_equal_to, is_not_equal_to])
@pytest.mark.parametrize("tolerance_arg", ["abs_tolerance", "rel_tolerance"])
@pytest.mark.parametrize("tolerance", [0, 0.5, Decimal("0.01"), "tol", "tol col", F.col("tol"), F.col("tol") * 2])
def test_equality_check_accepts_tolerance_types(
    check_func: Callable[..., Column], tolerance_arg: str, tolerance: object
):
    actual = check_func(column="a", value=1, **{tolerance_arg: tolerance})
    assert is_spark_column(actual)


@pytest.mark.parametrize("check_func", [is_equal_to, is_not_equal_to])
@pytest.mark.parametrize("value", [1, 1.5, Decimal("1.0")])
def test_equality_check_with_column_tolerance_accepts_numeric_value(check_func: Callable[..., Column], value: object):
    actual = check_func(column="a", value=value, abs_tolerance="tol", rel_tolerance=0.1)
    assert is_spark_column(actual)


@pytest.mark.parametrize("check_func", [is_equal_to, is_not_equal_to])
@pytest.mark.parametrize("tolerance_arg", ["abs_tolerance", "rel_tolerance"])
@pytest.mark.parametrize("tolerance", ["tol", F.col("tol")])
@pytest.mark.parametrize(
    "value", ["b", "b + 1", F.col("b"), "2025-01-01", datetime(2025, 1, 1), date(2025, 1, 1), "'x'", None, True]
)
def test_equality_check_rejects_column_tolerance_for_non_numeric_value(
    check_func: Callable[..., Column], tolerance_arg: str, tolerance: object, value: object
):
    with pytest.raises(InvalidParameterError, match="Column tolerances .* are only supported when 'value' is a number"):
        check_func(column="a", value=value, **{tolerance_arg: tolerance})


@pytest.mark.parametrize("check_func", [is_equal_to, is_not_equal_to])
@pytest.mark.parametrize("value", ["b", "b + 1", F.col("b"), "2025-01-01", "'x'", True])
def test_equality_check_accepts_numeric_tolerance_for_non_numeric_value(
    check_func: Callable[..., Column], value: object
):
    actual = check_func(column="a", value=value, abs_tolerance=0.5, rel_tolerance=0.1)
    assert is_spark_column(actual)


@pytest.mark.parametrize(
    "check_func, expected_alias", [(is_equal_to, "a_not_equal_to_value"), (is_not_equal_to, "a_equal_to_value")]
)
def test_equality_check_with_column_tolerance_keeps_alias(check_func: Callable[..., Column], expected_alias: str):
    assert get_column_name_or_alias(check_func("a", 1, abs_tolerance="tol", rel_tolerance=0.1)) == expected_alias


@pytest.mark.parametrize(
    "value, fuzzy_matching_options, error, message",
    [
        (None, {"max_distance": 1}, MissingParameterError, "'value' is required"),
        ("'a'", None, MissingParameterError, "'fuzzy_matching_options' is required"),
        ("'a'", {"method": "jaro_winkler", "max_distance": 1}, InvalidParameterError, "Invalid fuzzy match method"),
        ("'a'", {}, InvalidParameterError, "exactly one of 'max_distance' or 'min_similarity'"),
        ([0.1], {"max_distance": 1}, InvalidParameterError, "A list 'value' requires a vector method"),
        ([], {"method": "vector_l2", "max_distance": 1}, InvalidParameterError, "non-empty list of numbers"),
        (["x"], {"method": "vector_l2", "max_distance": 1}, InvalidParameterError, "non-empty list of numbers"),
        ([True], {"method": "vector_l2", "max_distance": 1}, InvalidParameterError, "non-empty list of numbers"),
        (0.5, {"method": "vector_cosine", "max_distance": 1}, InvalidParameterError, "requires an embedding 'value'"),
    ],
)
def test_is_similar_to_rejects_invalid_arguments(value, fuzzy_matching_options, error, message):
    with pytest.raises(error, match=message):
        is_similar_to("a", value, fuzzy_matching_options)


@pytest.mark.parametrize(
    "limit, expected_expr",
    [
        ("2024-01-01T10:00:00Z", F.to_timestamp_ltz(F.lit("2024-01-01 10:00:00+00:00"))),
        ("2024-01-01T10:00:00z", F.to_timestamp_ltz(F.lit("2024-01-01 10:00:00+00:00"))),
        ("2024-01-01T10:00:00+00:00", F.to_timestamp_ltz(F.lit("2024-01-01 10:00:00+00:00"))),
        ("2024-01-01T10:00:00+05:30", F.to_timestamp_ltz(F.lit("2024-01-01 04:30:00+00:00"))),
        ("2024-01-01T10:00:00-23:59", F.to_timestamp_ltz(F.lit("2024-01-02 09:59:00+00:00"))),
        ("2024-01-01T10:00:00", F.to_timestamp_ltz(F.lit("2024-01-01 10:00:00"))),
        ("2024-01-01 10:00:00.123", F.to_timestamp_ltz(F.lit("2024-01-01 10:00:00.123000"))),
        ("2020-01-01T10", F.to_timestamp_ltz(F.lit("2020-01-01 10:00:00"))),
        ("2020-01-01 10", F.to_timestamp_ltz(F.lit("2020-01-01 10:00:00"))),
        ("2024-01-01", F.to_date(F.lit(date(2024, 1, 1)))),
    ],
)
def test_get_limit_expr_temporal_strings(limit: str, expected_expr: Column):
    """A timestamp string is parsed by Spark from its canonical ISO form, so one without an offset is read in the
    session time zone (not the Python client's), and an offset is kept. A date string stays a date."""
    assert str(get_limit_expr(limit)) == str(expected_expr)


@pytest.mark.parametrize(
    "limit, expected_expr",
    [
        (datetime(2024, 1, 1, 10, 0, 0), F.to_timestamp_ltz(F.lit("2024-01-01 10:00:00"))),
        (datetime(2024, 1, 1, 10, 0, 0, 123456), F.to_timestamp_ltz(F.lit("2024-01-01 10:00:00.123456"))),
        (datetime(2024, 1, 1, 10, 0, 0, tzinfo=timezone.utc), F.to_timestamp_ltz(F.lit("2024-01-01 10:00:00+00:00"))),
        # Offsets Spark can't parse (beyond +/-18:00, or not whole seconds) are passed in UTC.
        (
            datetime(2024, 1, 1, 10, 0, 0, tzinfo=timezone(timedelta(hours=18, minutes=1))),
            F.to_timestamp_ltz(F.lit("2023-12-31 15:59:00+00:00")),
        ),
        (
            datetime(2024, 1, 1, 10, 0, 0, tzinfo=timezone(timedelta(hours=5, microseconds=1))),
            F.to_timestamp_ltz(F.lit("2024-01-01 04:59:59.999999+00:00")),
        ),
        # Beyond the datetime range in UTC, so clamped to its nearest end (also for offsets Spark can't parse).
        (
            datetime.min.replace(tzinfo=timezone(timedelta(hours=5, minutes=30))),
            F.to_timestamp_ltz(F.lit("0001-01-01 00:00:00+00:00")),
        ),
        (
            datetime.min.replace(tzinfo=timezone(timedelta(hours=19))),
            F.to_timestamp_ltz(F.lit("0001-01-01 00:00:00+00:00")),
        ),
        (
            datetime.max.replace(tzinfo=timezone(timedelta(hours=-19))),
            F.to_timestamp_ltz(F.lit("9999-12-31 23:59:59.999999+00:00")),
        ),
        (date(2024, 1, 1), F.lit(date(2024, 1, 1))),
    ],
)
def test_get_limit_expr_datetime_objects(limit: datetime | date, expected_expr: Column):
    """A datetime limit is read like a timestamp string: in the session time zone without an offset, exactly with one.

    Unquoted timestamps in YAML checks load as datetimes, so quoted and unquoted ones give the same result.
    """
    assert str(get_limit_expr(limit)) == str(expected_expr)


@pytest.mark.parametrize(
    "limit",
    ["TIMESTAMP_NTZ '2024-01-01 12:00:00'", "TIMESTAMP_NTZ '2024-01-01 12:00:00.123456'", "0.1", "-2.5", "0.0000001"],
)
def test_get_limit_expr_reads_sql_literal_strings_as_sql(limit: str):
    """A string limit that isn't an ISO date or timestamp is read as SQL, e.g. a typed literal.

    The ODCS contract generator relies on this: it passes TIMESTAMP_NTZ bounds and exact decimal bounds as SQL literals
    rendered from parsed values.
    """
    assert str(get_limit_expr(limit)) == str(F.expr(limit))


def _column_expr_text(column: Column) -> str:
    return str(column).removeprefix("Column<'").removesuffix("'>")


@pytest.mark.parametrize(
    "check_func, extra_kwargs, expected_suffix",
    [
        (is_valid_json, {}, "is_not_valid_json"),
        (has_json_keys, {"keys": ["id"]}, "does_not_have_json_keys"),
        (
            has_valid_json_schema,
            {"schema": T.StructType([T.StructField("id", T.IntegerType(), nullable=False)])},
            "has_invalid_json_schema",
        ),
    ],
)
@pytest.mark.parametrize(
    "column, expected_parse_expr, expected_display, expected_norm",
    [
        (F.col("b").alias("a"), F.col("b").alias("a"), "a", "a"),
        (F.trim(F.col("payload")), F.trim(F.col("payload")), "trim(payload)", "trim_payload"),
        ("trim(payload)", F.expr("trim(payload)"), "trim(payload)", "trim_payload"),
        ("event.raw", F.expr("event.raw"), "event.raw", "event_raw"),
        ("Payload", F.expr("Payload"), "Payload", "payload"),
        ("`user.payload`", F.expr("`user.payload`"), "user.payload", "user_payload"),
        ("raw-json", F.expr("`raw-json`"), "raw-json", "raw_json"),
        ("Customer Payload", F.expr("`Customer Payload`"), "Customer Payload", "customer_payload"),
    ],
)
def test_json_checks_parse_target_column_expr(
    check_func: Callable[..., Column],
    extra_kwargs: dict[str, object],
    expected_suffix: str,
    column: str | Column,
    expected_parse_expr: Column,
    expected_display: str,
    expected_norm: str,
) -> None:
    """All three JSON checks must pass the resolved column expression to try_parse_json and keep consistent names."""
    actual = check_func(column, **extra_kwargs)
    actual_text = str(actual)
    expected_try_parse = _column_expr_text(F.try_parse_json(expected_parse_expr))

    assert expected_try_parse in actual_text
    assert f"in Column '{expected_display}' is not a valid JSON string" in actual_text
    assert get_column_name_or_alias(actual) == f"{expected_norm}_{expected_suffix}"
