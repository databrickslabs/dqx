import itertools
from collections.abc import Callable
import pprint
import logging
import datetime
import json
import yaml
import pytest
import pyspark.sql.functions as F
from pyspark.sql import Column
import databricks.labs.dqx.utils as dqx_utils
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.geo import check_funcs as geo_check_funcs
from databricks.labs.dqx.check_funcs import (
    is_not_null,
    is_not_null_and_not_empty,
    sql_expression,
    is_in_list,
    is_not_null_and_not_empty_array,
    is_not_null_and_is_in_list,
    has_no_outliers,
    is_unique,
    is_aggr_not_greater_than,
    is_aggr_not_less_than,
    is_aggr_equal,
    is_aggr_not_equal,
    foreign_key,
    is_valid_ipv4_address,
    is_valid_email,
    is_valid_uuid,
    has_valid_string_case,
    is_ipv4_address_in_cidr,
    is_not_less_than,
    is_not_greater_than,
    is_valid_date,
    is_valid_json,
    has_json_keys,
    regex_match,
    compare_datasets,
    sql_query,
    is_data_fresh_per_time_window,
)
from databricks.labs.dqx.rule import (
    DQForEachColRule,
    DQRowRule,
    DQRule,
    CHECK_FUNC_REGISTRY,
    register_rule,
    DQDatasetRule,
    requires_dbr_version,
    CHECK_FUNC_MIN_DBR_VERSION_ATTRIBUTE,
    CHECK_FUNC_MIN_DBR_VERSION_CONDITION_ATTRIBUTE,
    CHECK_FUNC_ROW_PRESERVING_ATTRIBUTE,
    CHECK_FUNC_ROW_PRESERVING_CONDITION_ATTRIBUTE,
    row_preserving,
    not_supported_in_streaming,
    CHECK_FUNC_STREAMING_UNSUPPORTED_ATTRIBUTE,
)
from databricks.labs.dqx.checks_serializer import (
    ChecksSerializer,
    serialize_checks,
    deserialize_checks,
)
from databricks.labs.dqx.errors import InvalidCheckError, InvalidParameterError

SCHEMA = "a: int, b: int, c: int"


def test_get_for_each_rules():
    actual_rules = (
        # set of columns for the same check
        DQForEachColRule(
            columns=["a", "b"],
            check_func=is_not_null_and_not_empty,
            user_metadata={"check_type": "completeness", "check_owner": "someone@email.com"},
        ).get_rules()
        # with check function params provided as positional arguments
        + DQForEachColRule(
            columns=["c", "d"], criticality="error", check_func=is_in_list, check_func_args=[[1, 2]]
        ).get_rules()
        # with check function params provided as named arguments
        + DQForEachColRule(
            columns=["e"], criticality="warn", check_func=is_in_list, check_func_kwargs={"allowed": [3]}
        ).get_rules()
        # should be skipped
        + DQForEachColRule(columns=[], criticality="error", check_func=is_not_null_and_not_empty).get_rules()
        # set of columns for the same check
        + DQForEachColRule(columns=["a", "b"], check_func=is_not_null_and_not_empty_array).get_rules()
        # set of columns for the same check with the same custom name
        + DQForEachColRule(columns=["a", "b"], check_func=is_not_null, name="custom_common_name").get_rules()
        # set of columns for check taking as input multiple columns
        + DQForEachColRule(
            columns=[["a", "b"], ["c"]], check_func=is_unique, check_func_kwargs={"nulls_distinct": False}
        ).get_rules()
    )

    expected_rules = [
        DQRowRule(
            name="a_is_null_or_empty",
            criticality="error",
            check_func=is_not_null_and_not_empty,
            column="a",
            user_metadata={"check_type": "completeness", "check_owner": "someone@email.com"},
        ),
        DQRowRule(
            name="b_is_null_or_empty",
            criticality="error",
            check_func=is_not_null_and_not_empty,
            column="b",
            user_metadata={"check_type": "completeness", "check_owner": "someone@email.com"},
        ),
        DQRowRule(
            name="c_is_not_in_the_list",
            criticality="error",
            check_func=is_in_list,
            column="c",
            check_func_args=[[1, 2]],
        ),
        DQRowRule(
            name="d_is_not_in_the_list",
            criticality="error",
            check_func=is_in_list,
            column="d",
            check_func_args=[[1, 2]],
        ),
        DQRowRule(
            name="e_is_not_in_the_list",
            criticality="warn",
            check_func=is_in_list,
            column="e",
            check_func_kwargs={"allowed": [3]},
        ),
        DQRowRule(
            name="a_is_null_or_empty_array",
            criticality="error",
            check_func=is_not_null_and_not_empty_array,
            column="a",
        ),
        DQRowRule(
            name="b_is_null_or_empty_array",
            criticality="error",
            check_func=is_not_null_and_not_empty_array,
            column="b",
        ),
        DQRowRule(
            name="custom_common_name",
            criticality="error",
            check_func=is_not_null,
            column="a",
        ),
        DQRowRule(
            name="custom_common_name",
            criticality="error",
            check_func=is_not_null,
            column="b",
        ),
        DQDatasetRule(
            name="struct_a_b_is_not_unique",
            criticality="error",
            check_func=is_unique,
            columns=["a", "b"],
            check_func_kwargs={"nulls_distinct": False},
        ),
        DQDatasetRule(
            name="c_is_not_unique",
            criticality="error",
            check_func=is_unique,
            columns=["c"],
            check_func_kwargs={"nulls_distinct": False},
        ),
    ]

    assert pprint.pformat(actual_rules) == pprint.pformat(expected_rules)


def test_build_rules():
    actual_rules = _build_rules_foreach_col(
        # set of columns for the same check
        DQForEachColRule(
            columns=["a", "b"],
            criticality="error",
            filter="c>0",
            check_func=is_not_null_and_not_empty,
            user_metadata={"check_type": "completeness", "check_owner": "someone@email.com"},
        ),
        DQForEachColRule(columns=["c"], criticality="warn", check_func=is_not_null_and_not_empty),
        # with check function params provided as positional arguments
        DQForEachColRule(columns=["d", "e"], criticality="error", check_func=is_in_list, check_func_args=[[1, 2]]),
        # with check function params provided as named arguments
        DQForEachColRule(columns=["f"], criticality="warn", check_func=is_in_list, check_func_kwargs={"allowed": [3]}),
        # should be skipped
        DQForEachColRule(columns=[], criticality="error", check_func=is_not_null_and_not_empty),
        # set of columns for the same check
        DQForEachColRule(columns=["a", "b"], criticality="error", check_func=is_not_null_and_not_empty_array),
        DQForEachColRule(columns=["c"], criticality="warn", check_func=is_not_null_and_not_empty_array),
        # set of columns for the same check with the same custom name
        DQForEachColRule(columns=["a", "b"], check_func=is_not_null, name="custom_common_name"),
        # set of columns for check taking as input multiple columns
        DQForEachColRule(
            columns=[["a", "b"], ["c"]], check_func=is_unique, check_func_kwargs={"nulls_distinct": False}
        ),
        DQForEachColRule(
            name="is_unique_with_filter",
            columns=[["a", "b"], ["c"]],
            filter="a > b",
            check_func=is_unique,
            check_func_kwargs={"nulls_distinct": False},
        ),
        DQForEachColRule(
            name="count_aggr_greater_than",
            columns=["a", "*"],
            filter="a > b",
            check_func=is_aggr_not_greater_than,
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQForEachColRule(
            name="count_aggr_less_than",
            columns=["a", "*"],
            filter="a > b",
            check_func=is_aggr_not_less_than,
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQForEachColRule(
            name="foreign_key",
            criticality="warn",
            columns=[["a"], ["c"]],
            filter="a > b",
            check_func=foreign_key,
            check_func_kwargs={"ref_columns": ["ref_a"], "ref_df_name": "ref_df_key"},
        ),
    ) + [
        DQRowRule(
            name="g_is_null_or_empty",
            criticality="warn",
            filter="a=0",
            check_func=is_not_null_and_not_empty,
            column="g",
        ),
        DQRowRule(criticality="warn", check_func=is_in_list, column="h", check_func_args=[[1, 2]]),
        DQRowRule(
            criticality="warn",
            check_func=is_in_list,
            check_func_args=[[1, 2]],
            check_func_kwargs={"column": "h_as_kwargs"},
        ),
        DQRowRule(
            criticality="warn",
            check_func=is_in_list,
            check_func_args=[[1, 2]],
            # column field should be instead of column kwargs
            column="i",
            check_func_kwargs={"column": "i_as_kwargs"},
        ),
        DQDatasetRule(criticality="warn", check_func=has_no_outliers, column="c"),
        DQDatasetRule(criticality="warn", check_func=is_unique, columns=["g"]),
        DQDatasetRule(criticality="warn", check_func=is_unique, check_func_kwargs={"columns": ["g_as_kwargs"]}),
        # columns field should be used instead of columns kwargs
        DQDatasetRule(
            criticality="warn", check_func=is_unique, columns=["j"], check_func_kwargs={"columns": ["j_as_kwargs"]}
        ),
        DQRowRule(criticality="warn", check_func=is_valid_ipv4_address, column="g"),
        DQRowRule(
            criticality="warn", check_func=is_ipv4_address_in_cidr, column="g", check_func_args=["192.168.1.0/24"]
        ),
        DQRowRule(criticality="warn", check_func=is_valid_email, column="g"),
        DQRowRule(criticality="warn", check_func=is_valid_uuid, column="g"),
        DQDatasetRule(
            criticality="error",
            check_func=sql_query,
            filter="a > b",
            check_func_kwargs={
                "query": "SELECT COUNT(*) > 0 AS condition FROM {{input_view}}",
                "condition_column": "condition",
            },
        ),
        DQDatasetRule(
            name="count_aggr_equal",
            criticality="error",
            check_func=is_aggr_equal,
            column="a",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            name="count_aggr_not_equal",
            criticality="error",
            check_func=is_aggr_not_equal,
            column="a",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            criticality="warn",
            check_func=compare_datasets,
            columns=["a"],
            filter="a > b",
            check_func_kwargs={"ref_columns": ["ref_a"], "ref_df_name": "ref_df_key"},
        ),
        DQDatasetRule(
            criticality="error",
            check_func=is_data_fresh_per_time_window,
            column="a",
            filter="a > b",
            check_func_kwargs={"window_minutes": 60, "min_records_per_window": 1},
        ),
    ]

    expected_rules = [
        DQRowRule(
            name="a_is_null_or_empty",
            criticality="error",
            filter="c>0",
            check_func=is_not_null_and_not_empty,
            column="a",
            user_metadata={"check_type": "completeness", "check_owner": "someone@email.com"},
        ),
        DQRowRule(
            name="b_is_null_or_empty",
            criticality="error",
            filter="c>0",
            check_func=is_not_null_and_not_empty,
            column="b",
            user_metadata={"check_type": "completeness", "check_owner": "someone@email.com"},
        ),
        DQRowRule(name="c_is_null_or_empty", criticality="warn", check_func=is_not_null_and_not_empty, column="c"),
        DQRowRule(
            name="d_is_not_in_the_list",
            criticality="error",
            check_func=is_in_list,
            column="d",
            check_func_args=[[1, 2]],
        ),
        DQRowRule(
            name="e_is_not_in_the_list",
            criticality="error",
            check_func=is_in_list,
            column="e",
            check_func_args=[[1, 2]],
        ),
        DQRowRule(
            name="f_is_not_in_the_list",
            criticality="warn",
            check_func=is_in_list,
            column="f",
            check_func_kwargs={"allowed": [3]},
        ),
        DQRowRule(
            name="a_is_null_or_empty_array",
            criticality="error",
            check_func=is_not_null_and_not_empty_array,
            column="a",
        ),
        DQRowRule(
            name="b_is_null_or_empty_array",
            criticality="error",
            check_func=is_not_null_and_not_empty_array,
            column="b",
        ),
        DQRowRule(
            name="c_is_null_or_empty_array",
            criticality="warn",
            check_func=is_not_null_and_not_empty_array,
            column="c",
        ),
        DQRowRule(
            name="custom_common_name",
            criticality="error",
            check_func=is_not_null,
            column="a",
        ),
        DQRowRule(
            name="custom_common_name",
            criticality="error",
            check_func=is_not_null,
            column="b",
        ),
        DQDatasetRule(
            name="struct_a_b_is_not_unique",
            criticality="error",
            check_func=is_unique,
            columns=["a", "b"],
            check_func_kwargs={"nulls_distinct": False},
        ),
        DQDatasetRule(
            name="c_is_not_unique",
            criticality="error",
            check_func=is_unique,
            columns=["c"],
            check_func_kwargs={"nulls_distinct": False},
        ),
        DQDatasetRule(
            name="is_unique_with_filter",
            criticality="error",
            check_func=is_unique,
            columns=["a", "b"],
            filter="a > b",
            check_func_kwargs={"nulls_distinct": False},
        ),
        DQDatasetRule(
            name="is_unique_with_filter",
            criticality="error",
            check_func=is_unique,
            columns=["c"],
            filter="a > b",
            check_func_kwargs={"nulls_distinct": False},
        ),
        DQDatasetRule(
            name="count_aggr_greater_than",
            criticality="error",
            check_func=is_aggr_not_greater_than,
            column="a",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            name="count_aggr_greater_than",
            criticality="error",
            check_func=is_aggr_not_greater_than,
            column="*",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            name="count_aggr_less_than",
            criticality="error",
            check_func=is_aggr_not_less_than,
            column="a",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            name="count_aggr_less_than",
            criticality="error",
            check_func=is_aggr_not_less_than,
            column="*",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            name="foreign_key",
            criticality="warn",
            check_func=foreign_key,
            columns=["a"],
            filter="a > b",
            check_func_kwargs={
                "ref_columns": ["ref_a"],
                "ref_df_name": "ref_df_key",
            },
        ),
        DQDatasetRule(
            name="foreign_key",
            criticality="warn",
            check_func=foreign_key,
            columns=["c"],
            filter="a > b",
            check_func_kwargs={
                "ref_columns": ["ref_a"],
                "ref_df_name": "ref_df_key",
            },
        ),
        DQRowRule(
            name="g_is_null_or_empty",
            criticality="warn",
            filter="a=0",
            check_func=is_not_null_and_not_empty,
            column="g",
        ),
        DQRowRule(
            name="h_is_not_in_the_list",
            criticality="warn",
            check_func=is_in_list,
            column="h",
            check_func_args=[[1, 2]],
        ),
        DQRowRule(
            name="h_as_kwargs_is_not_in_the_list",
            criticality="warn",
            check_func=is_in_list,
            check_func_kwargs={"column": "h_as_kwargs"},
            column="h_as_kwargs",
            check_func_args=[[1, 2]],
        ),
        DQRowRule(
            name="i_is_not_in_the_list",
            criticality="warn",
            check_func=is_in_list,
            column="i",
            check_func_kwargs={"column": "i_as_kwargs"},
            check_func_args=[[1, 2]],
        ),
        DQDatasetRule(name="c_has_outliers", criticality="warn", check_func=has_no_outliers, column="c"),
        DQDatasetRule(
            name="g_is_not_unique",
            criticality="warn",
            check_func=is_unique,
            columns=["g"],
        ),
        DQDatasetRule(
            name="g_as_kwargs_is_not_unique",
            criticality="warn",
            check_func=is_unique,
            check_func_kwargs={"columns": ["g_as_kwargs"]},
            columns=["g_as_kwargs"],
        ),
        DQDatasetRule(
            name="j_is_not_unique",
            criticality="warn",
            check_func=is_unique,
            columns=["j"],
            check_func_kwargs={"columns": ["j_as_kwargs"]},
        ),
        DQRowRule(
            name="g_does_not_match_pattern_ipv4_address",
            criticality="warn",
            check_func=is_valid_ipv4_address,
            column="g",
        ),
        DQRowRule(
            name="g_is_not_ipv4_in_cidr",
            criticality="warn",
            check_func=is_ipv4_address_in_cidr,
            column="g",
            check_func_args=["192.168.1.0/24"],
        ),
        DQRowRule(
            name="g_does_not_match_pattern_email_address",
            criticality="warn",
            check_func=is_valid_email,
            column="g",
        ),
        DQRowRule(
            name="g_does_not_match_pattern_uuid",
            criticality="warn",
            check_func=is_valid_uuid,
            column="g",
        ),
        DQDatasetRule(
            criticality="error",
            check_func=sql_query,
            filter="a > b",
            check_func_kwargs={
                "query": "SELECT COUNT(*) > 0 AS condition FROM {{input_view}}",
                "condition_column": "condition",
            },
        ),
        DQDatasetRule(
            name="count_aggr_equal",
            criticality="error",
            check_func=is_aggr_equal,
            column="a",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            name="count_aggr_not_equal",
            criticality="error",
            check_func=is_aggr_not_equal,
            column="a",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            criticality="warn",
            check_func=compare_datasets,
            columns=["a"],
            filter="a > b",
            check_func_kwargs={"ref_columns": ["ref_a"], "ref_df_name": "ref_df_key"},
        ),
        DQDatasetRule(
            criticality="error",
            check_func=is_data_fresh_per_time_window,
            column="a",
            filter="a > b",
            check_func_kwargs={"window_minutes": 60, "min_records_per_window": 1},
        ),
    ]

    assert pprint.pformat(actual_rules) == pprint.pformat(expected_rules)


def _build_rules_foreach_col(*rules_col_set: DQForEachColRule) -> list[DQRule]:
    """
    Build rules for each column from DQForEachColRule sets.

    Args:
      rules_col_set: list of dq rules which define multiple columns for the same check function

    Returns:
      list of dq rules
    """
    rules_nested = [rule_set.get_rules() for rule_set in rules_col_set]
    flat_rules = list(itertools.chain(*rules_nested))

    return list(filter(None, flat_rules))


def test_build_rules_by_metadata():
    checks = [
        {
            "check": {
                "function": "is_not_null_and_not_empty",
                "for_each_column": ["a", "b"],
                "arguments": {},
            },
            "user_metadata": {"check_type": "completeness", "check_owner": "someone@email.com"},
        },
        {
            "criticality": "warn",
            "filter": "a>0",
            "check": {
                "function": "is_not_null_and_not_empty",
                "for_each_column": ["c"],
                "arguments": {"column": "another"},
            },
        },
        {
            "criticality": "error",
            "filter": "c=0",
            "check": {"function": "is_in_list", "for_each_column": ["d", "e"], "arguments": {"allowed": [1, 2]}},
        },
        {
            "criticality": "warn",
            "check": {"function": "is_in_list", "for_each_column": ["f"], "arguments": {"allowed": [3]}},
        },
        {
            "name": "g_is_null_or_empty",
            "criticality": "warn",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "g"}},
        },
        {
            "criticality": "warn",
            "check": {"function": "is_in_list", "arguments": {"column": "h", "allowed": [1, 2]}},
        },
        {
            "name": "d_not_in_a",
            "criticality": "error",
            "check": {
                "function": "sql_expression",
                "arguments": {"expression": "a != substring(b, 8, 1)", "msg": "a not found in b"},
            },
        },
        {
            "criticality": "error",
            "check": {
                "function": "sql_expression",
                "arguments": {
                    "expression": "a != substring(b, 8, 1)",
                    "msg": "a not found in b",
                    "columns": ["a", "b"],
                },
            },
        },
        {
            "check": {"function": "is_not_null_and_not_empty_array", "for_each_column": ["a", "b"]},
        },
        {
            "criticality": "warn",
            "check": {"function": "is_not_null_and_not_empty_array", "for_each_column": ["c"], "arguments": {}},
        },
        {
            "name": "custom_common_name",
            "criticality": "error",
            "check": {"function": "is_not_null", "for_each_column": ["a", "b"], "arguments": {}},
        },
        {
            "name": "c_has_no_outliers",
            "criticality": "error",
            "filter": "a=0",
            "check": {
                "function": "has_no_outliers",
                "arguments": {"column": "c"},
            },
        },
        {
            "criticality": "error",
            "check": {
                "function": "is_unique",
                "for_each_column": [["a", "b"], ["c"]],
                "arguments": {"nulls_distinct": True},
            },
        },
        {
            "name": "is_not_unique_with_filter",
            "criticality": "error",
            "filter": "a > b",
            "check": {
                "function": "is_unique",
                "for_each_column": [["a", "b"], ["c"]],
                "arguments": {"nulls_distinct": True},
            },
        },
        {
            "criticality": "error",
            "check": {
                "function": "is_aggr_not_greater_than",
                "for_each_column": ["a", "*"],
                "arguments": {"limit": 1, "aggr_type": "count", "group_by": ["c"]},
            },
        },
        {
            "name": "count_group_by_c_greater_than_limit_with_filter",
            "criticality": "error",
            "filter": "a > b",
            "check": {
                "function": "is_aggr_not_greater_than",
                "for_each_column": ["a", "*"],
                "arguments": {"limit": 1, "aggr_type": "count", "group_by": ["c"]},
            },
        },
        {
            "criticality": "error",
            "check": {
                "function": "is_aggr_not_less_than",
                "for_each_column": ["a", "*"],
                "arguments": {"limit": 1, "aggr_type": "count", "group_by": ["c"]},
            },
        },
        {
            "name": "foreign_key",
            "criticality": "warn",
            "filter": "a > b",
            "check": {
                "function": "foreign_key",
                "for_each_column": [["a"], ["c"]],
                "arguments": {"ref_columns": ["ref_a"], "ref_df_name": "ref_df_key"},
            },
        },
        {
            "name": "sql_query_with_filter",
            "criticality": "error",
            "filter": "a > b",
            "check": {
                "function": "sql_query",
                "arguments": {
                    "query": "SELECT COUNT(*) > 0 AS condition FROM {{input_view}}",
                    "condition_column": "condition",
                },
            },
        },
        {
            "name": "count_aggr_equal_with_filter",
            "criticality": "error",
            "filter": "a > b",
            "check": {
                "function": "is_aggr_equal",
                "arguments": {"column": "a", "limit": 1, "group_by": ["c"], "aggr_type": "count"},
            },
        },
        {
            "name": "count_aggr_not_equal_with_filter",
            "criticality": "error",
            "filter": "a > b",
            "check": {
                "function": "is_aggr_not_equal",
                "arguments": {"column": "a", "limit": 1, "group_by": ["c"], "aggr_type": "count"},
            },
        },
        {
            "name": "compare_datasets_with_filter",
            "criticality": "warn",
            "filter": "a > b",
            "check": {
                "function": "compare_datasets",
                "arguments": {"columns": ["a"], "ref_columns": ["ref_a"], "ref_df_name": "ref_df_key"},
            },
        },
        {
            "name": "is_data_fresh_with_filter",
            "criticality": "error",
            "filter": "a > b",
            "check": {
                "function": "is_data_fresh_per_time_window",
                "arguments": {"column": "a", "window_minutes": 60, "min_records_per_window": 1},
            },
        },
        {
            "name": "a_does_not_match_pattern_ipv4_address",
            "criticality": "error",
            "check": {"function": "is_valid_ipv4_address", "arguments": {"column": "a"}},
        },
        {
            "name": "a_is_ipv4_address_in_cidr",
            "criticality": "error",
            "check": {
                "function": "is_ipv4_address_in_cidr",
                "arguments": {"column": "a", "cidr_block": "192.168.1.0/24"},
            },
        },
        {
            "name": "a_is_valid_email",
            "criticality": "error",
            "check": {"function": "is_valid_email", "arguments": {"column": "a"}},
        },
        {
            "name": "a_is_valid_uuid",
            "criticality": "error",
            "check": {"function": "is_valid_uuid", "arguments": {"column": "a"}},
        },
        {
            "criticality": "error",
            "check": {
                "function": "has_valid_string_case",
                "arguments": {"column": "a", "case": "lower"},
            },
        },
    ]

    actual_rules = deserialize_checks(checks)

    expected_rules = [
        DQRowRule(
            name="a_is_null_or_empty",
            criticality="error",
            check_func=is_not_null_and_not_empty,
            column="a",
            user_metadata={"check_type": "completeness", "check_owner": "someone@email.com"},
        ),
        DQRowRule(
            name="b_is_null_or_empty",
            criticality="error",
            check_func=is_not_null_and_not_empty,
            column="b",
            user_metadata={"check_type": "completeness", "check_owner": "someone@email.com"},
        ),
        DQRowRule(
            name="c_is_null_or_empty",
            criticality="warn",
            filter="a>0",
            check_func=is_not_null_and_not_empty,
            column="c",
        ),
        DQRowRule(
            name="d_is_not_in_the_list",
            criticality="error",
            filter="c=0",
            check_func=is_in_list,
            column="d",
            check_func_kwargs={"allowed": [1, 2]},
        ),
        DQRowRule(
            name="e_is_not_in_the_list",
            criticality="error",
            filter="c=0",
            check_func=is_in_list,
            column="e",
            check_func_kwargs={"allowed": [1, 2]},
        ),
        DQRowRule(
            name="f_is_not_in_the_list",
            criticality="warn",
            check_func=is_in_list,
            column="f",
            check_func_kwargs={"allowed": [3]},
        ),
        DQRowRule(
            name="g_is_null_or_empty",
            criticality="warn",
            check_func=is_not_null_and_not_empty,
            column="g",
        ),
        DQRowRule(
            name="h_is_not_in_the_list",
            criticality="warn",
            check_func=is_in_list,
            column="h",
            check_func_kwargs={"allowed": [1, 2]},
        ),
        DQRowRule(
            name="d_not_in_a",
            criticality="error",
            check_func=sql_expression,
            check_func_kwargs={"expression": "a != substring(b, 8, 1)", "msg": "a not found in b"},
        ),
        DQRowRule(
            name="a_b_not_a_substring_b_8_1",
            criticality="error",
            check_func=sql_expression,
            columns=["a", "b"],
            check_func_kwargs={
                "expression": "a != substring(b, 8, 1)",
                "msg": "a not found in b",
            },
        ),
        DQRowRule(
            name="a_is_null_or_empty_array",
            criticality="error",
            check_func=is_not_null_and_not_empty_array,
            column="a",
        ),
        DQRowRule(
            name="b_is_null_or_empty_array",
            criticality="error",
            check_func=is_not_null_and_not_empty_array,
            column="b",
        ),
        DQRowRule(
            name="c_is_null_or_empty_array",
            criticality="warn",
            check_func=is_not_null_and_not_empty_array,
            column="c",
        ),
        DQRowRule(
            name="custom_common_name",
            criticality="error",
            check_func=is_not_null,
            column="a",
        ),
        DQRowRule(
            name="custom_common_name",
            criticality="error",
            check_func=is_not_null,
            column="b",
        ),
        DQDatasetRule(
            name="c_has_no_outliers",
            criticality="error",
            check_func=has_no_outliers,
            filter="a=0",
            column="c",
        ),
        DQDatasetRule(
            name="struct_a_b_is_not_unique",
            criticality="error",
            check_func=is_unique,
            columns=["a", "b"],
            check_func_kwargs={"nulls_distinct": True},
        ),
        DQDatasetRule(
            name="c_is_not_unique",
            criticality="error",
            check_func=is_unique,
            columns=["c"],
            check_func_kwargs={"nulls_distinct": True},
        ),
        DQDatasetRule(
            name="is_not_unique_with_filter",
            criticality="error",
            check_func=is_unique,
            columns=["a", "b"],
            filter="a > b",
            check_func_kwargs={"nulls_distinct": True},
        ),
        DQDatasetRule(
            name="is_not_unique_with_filter",
            criticality="error",
            check_func=is_unique,
            columns=["c"],
            filter="a > b",
            check_func_kwargs={"nulls_distinct": True},
        ),
        DQDatasetRule(
            name="a_count_group_by_c_greater_than_limit",
            criticality="error",
            check_func=is_aggr_not_greater_than,
            column="a",
            check_func_kwargs={"limit": 1, "aggr_type": "count", "group_by": ["c"]},
        ),
        DQDatasetRule(
            name="count_group_by_c_greater_than_limit",
            criticality="error",
            check_func=is_aggr_not_greater_than,
            column="*",
            check_func_kwargs={"limit": 1, "aggr_type": "count", "group_by": ["c"]},
        ),
        DQDatasetRule(
            name="count_group_by_c_greater_than_limit_with_filter",
            criticality="error",
            check_func=is_aggr_not_greater_than,
            column="a",
            filter="a > b",
            check_func_kwargs={"limit": 1, "aggr_type": "count", "group_by": ["c"]},
        ),
        DQDatasetRule(
            name="count_group_by_c_greater_than_limit_with_filter",
            criticality="error",
            check_func=is_aggr_not_greater_than,
            column="*",
            filter="a > b",
            check_func_kwargs={"limit": 1, "aggr_type": "count", "group_by": ["c"]},
        ),
        DQDatasetRule(
            name="a_count_group_by_c_less_than_limit",
            criticality="error",
            check_func=is_aggr_not_less_than,
            column="a",
            check_func_kwargs={"limit": 1, "aggr_type": "count", "group_by": ["c"]},
        ),
        DQDatasetRule(
            name="count_group_by_c_less_than_limit",
            criticality="error",
            check_func=is_aggr_not_less_than,
            column="*",
            check_func_kwargs={"limit": 1, "aggr_type": "count", "group_by": ["c"]},
        ),
        DQDatasetRule(
            name="foreign_key",
            criticality="warn",
            check_func=foreign_key,
            columns=["a"],
            filter="a > b",
            check_func_kwargs={
                "ref_columns": ["ref_a"],
                "ref_df_name": "ref_df_key",
            },
        ),
        DQDatasetRule(
            name="foreign_key",
            criticality="warn",
            check_func=foreign_key,
            columns=["c"],
            filter="a > b",
            check_func_kwargs={
                "ref_columns": ["ref_a"],
                "ref_df_name": "ref_df_key",
            },
        ),
        DQDatasetRule(
            name="sql_query_with_filter",
            criticality="error",
            check_func=sql_query,
            filter="a > b",
            check_func_kwargs={
                "query": "SELECT COUNT(*) > 0 AS condition FROM {{input_view}}",
                "condition_column": "condition",
            },
        ),
        DQDatasetRule(
            name="count_aggr_equal_with_filter",
            criticality="error",
            check_func=is_aggr_equal,
            column="a",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            name="count_aggr_not_equal_with_filter",
            criticality="error",
            check_func=is_aggr_not_equal,
            column="a",
            filter="a > b",
            check_func_kwargs={"limit": 1, "group_by": ["c"], "aggr_type": "count"},
        ),
        DQDatasetRule(
            name="compare_datasets_with_filter",
            criticality="warn",
            check_func=compare_datasets,
            columns=["a"],
            filter="a > b",
            check_func_kwargs={"ref_columns": ["ref_a"], "ref_df_name": "ref_df_key"},
        ),
        DQDatasetRule(
            name="is_data_fresh_with_filter",
            criticality="error",
            check_func=is_data_fresh_per_time_window,
            column="a",
            filter="a > b",
            check_func_kwargs={"window_minutes": 60, "min_records_per_window": 1},
        ),
        DQRowRule(
            name="a_does_not_match_pattern_ipv4_address",
            criticality="error",
            check_func=is_valid_ipv4_address,
            column="a",
        ),
        DQRowRule(
            name="a_is_ipv4_address_in_cidr",
            criticality="error",
            check_func=is_ipv4_address_in_cidr,
            column="a",
            check_func_kwargs={"cidr_block": "192.168.1.0/24"},
        ),
        DQRowRule(
            name="a_is_valid_email",
            criticality="error",
            check_func=is_valid_email,
            column="a",
        ),
        DQRowRule(
            name="a_is_valid_uuid",
            criticality="error",
            check_func=is_valid_uuid,
            column="a",
        ),
        DQRowRule(
            name="a_has_invalid_lower_string_case",
            criticality="error",
            check_func=has_valid_string_case,
            column="a",
            check_func_kwargs={"case": "lower"},
        ),
    ]

    assert pprint.pformat(actual_rules) == pprint.pformat(expected_rules)


def test_build_checks_by_metadata_when_check_spec_is_missing() -> None:
    checks: list[dict] = [{}]  # missing check spec

    with pytest.raises(InvalidCheckError, match="'check' field is missing"):
        deserialize_checks(checks)


def test_build_checks_by_metadata_when_function_spec_is_missing() -> None:
    checks: list[dict] = [{"check": {}}]  # missing func spec

    with pytest.raises(InvalidCheckError, match="'function' field is missing in the 'check' block"):
        deserialize_checks(checks)


def test_build_checks_by_metadata_when_arguments_are_missing():
    checks = [
        {
            "check": {
                "function": "is_not_null_and_not_empty"
                # missing arguments spec
            }
        }
    ]

    with pytest.raises(
        InvalidCheckError,
        match="No arguments provided for function 'is_not_null_and_not_empty' in the 'arguments' block",
    ):
        deserialize_checks(checks)


def test_build_checks_by_metadata_when_function_does_not_exist():
    checks = [{"check": {"function": "function_does_not_exists", "arguments": {"column": "a"}}}]

    with pytest.raises(InvalidCheckError, match="function 'function_does_not_exists' is not defined"):
        deserialize_checks(checks)


def test_build_checks_by_metadata_logging_debug_calls(caplog):
    checks = [
        {
            "criticality": "error",
            "check": {"function": "is_not_null_and_not_empty", "for_each_column": ["a", "b"], "arguments": {}},
        }
    ]
    logger = logging.getLogger("databricks.labs.dqx.checks_resolver")
    logger.setLevel(logging.DEBUG)
    with caplog.at_level("DEBUG"):
        deserialize_checks(checks)
        assert "Resolving function: is_not_null_and_not_empty" in caplog.text


def test_validate_check_func_arguments_too_many_positional():
    with pytest.raises(TypeError, match="takes from 2 to 3 positional arguments but 4 were given"):
        DQRowRule(
            name="col1_is_not_in_the_list",
            criticality="error",
            check_func=is_in_list,
            column="col1",
            check_func_args=[[1, 2], True, "extra_arg"],
        )


def test_validate_check_func_arguments_invalid_keyword():
    with pytest.raises(TypeError, match="got an unexpected keyword argument 'invalid_kwarg'"):
        DQRowRule(
            name="col1_is_not_in_the_list",
            criticality="error",
            check_func=is_in_list,
            column="col1",
            check_func_kwargs={"allowed": [3], "invalid_kwarg": "invalid_kwarg", "invalid_kwarg2": "invalid_kwarg2"},
        )


def test_validate_correct_dataset_rule_used():
    with pytest.raises(InvalidCheckError, match="Function 'is_not_null' is not a dataset-level rule"):
        DQDatasetRule(criticality="error", check_func=is_not_null, columns=["a"])


def test_validate_correct_row_rule_used():
    with pytest.raises(InvalidCheckError, match="Function 'is_unique' is not a row-level rule"):
        DQRowRule(criticality="error", check_func=is_unique, column="a")


def test_validate_column_and_columns_provided():
    with pytest.raises(InvalidCheckError, match="Both 'column' and 'columns' cannot be provided at the same time"):
        DQDatasetRule(check_func=is_unique, column="a", columns=["b"])


def test_validate_column_and_columns_provided_as_args():
    with pytest.raises(InvalidCheckError, match="Both 'column' and 'columns' cannot be provided at the same time"):
        DQDatasetRule(check_func=is_unique, check_func_kwargs={"column": "a", "columns": ["b"]})


def test_register_rule():
    @register_rule("single_column")
    def mock_check_func():
        pass

    # Assert that the function is registered correctly
    assert "mock_check_func" in CHECK_FUNC_REGISTRY
    assert CHECK_FUNC_REGISTRY["mock_check_func"] == "single_column"


def test_dataset_rule_row_filter_in_kwargs():
    """Test that row_filter passed in kwargs works when filter attribute is not provided."""
    rule = DQDatasetRule(
        criticality="error",
        check_func=is_unique,
        columns=["a"],
        check_func_kwargs={"row_filter": "a > 0"},
    )

    # Verify that row_filter from kwargs is passed through
    _, kwargs = rule.prepare_check_func_args_and_kwargs()
    assert "row_filter" in kwargs
    assert kwargs["row_filter"] == "a > 0"

    # Verify serialization includes row_filter in arguments but not in top-level filter
    metadata = rule.to_dict()
    assert "filter" not in metadata  # filter attribute not set, so no top-level filter
    assert metadata["check"]["arguments"]["row_filter"] == "a > 0"  # row_filter should be in arguments


def test_dataset_rule_filter_takes_precedence_over_row_filter_in_kwargs():
    """Test that filter attribute takes precedence over row_filter in kwargs when both are provided."""
    rule = DQDatasetRule(
        criticality="error",
        check_func=is_unique,
        columns=["a"],
        filter="a > 10",  # filter attribute
        check_func_kwargs={"row_filter": "a > 0"},  # row_filter in kwargs
    )

    # Verify that filter attribute takes precedence
    _, kwargs = rule.prepare_check_func_args_and_kwargs()
    assert "row_filter" in kwargs
    assert kwargs["row_filter"] == "a > 10"  # Should be from filter attribute, not kwargs
    assert kwargs["row_filter"] != "a > 0"  # Should not be from kwargs

    # Verify serialization shows filter attribute, not row_filter in arguments
    metadata = rule.to_dict()
    assert metadata["filter"] == "a > 10"  # filter attribute should be in metadata
    assert metadata["check"]["arguments"]["row_filter"] == "a > 10"  # Should be pushed down from filter


def test_row_rule_null_column():
    with pytest.raises(TypeError, match="missing 1 required positional argument: 'column'"):
        DQRowRule(
            criticality="warn",
            check_func=is_not_null,
            column=None,
        )


def test_dataset_rule_null_column():
    with pytest.raises(TypeError, match="missing 1 required positional argument: 'column'"):
        DQDatasetRule(
            criticality="warn",
            check_func=is_aggr_not_greater_than,
            column=None,
            check_func_kwargs={
                "limit": 1,
            },
        )


def test_dataset_rule_null_columns_items():
    with pytest.raises(InvalidCheckError, match="'columns' list contains a None element"):
        DQDatasetRule(
            criticality="warn",
            check_func=is_unique,
            columns=[None],
            check_func_kwargs={
                "limit": 1,
            },
        )


def test_dataset_rule_empty_columns():
    with pytest.raises(InvalidCheckError, match="'columns' cannot be empty"):
        DQDatasetRule(
            criticality="warn",
            check_func=is_unique,
            columns=[],
            check_func_kwargs={
                "limit": 1,
            },
        )


def test_row_rule_null_column_in_kwargs():
    with pytest.raises(TypeError, match="missing 1 required positional argument: 'column'"):
        DQRowRule(
            criticality="warn",
            check_func=is_not_null,
            check_func_kwargs={
                "column": None,
            },
        )


def test_dataset_rule_null_column_in_kwargs():
    with pytest.raises(TypeError, match="missing 1 required positional argument: 'column'"):
        DQDatasetRule(
            criticality="warn",
            check_func=is_aggr_not_greater_than,
            check_func_kwargs={
                "column": None,
                "limit": 1,
            },
        )


def test_dataset_rule_empty_columns_in_kwargs():
    with pytest.raises(InvalidCheckError, match="'columns' cannot be empty."):
        DQDatasetRule(
            criticality="warn",
            check_func=is_unique,
            check_func_kwargs={
                "columns": [],
                "limit": 1,
            },
        )


@pytest.mark.parametrize(
    "columns, ref_columns, exclude_columns",
    [
        ([F.col("a") + F.lit(1)], [F.col("b")], [F.col("c")]),
        ([F.col("b")], [F.col("a") + F.lit(1)], None),
        ([F.col("a")], [F.col("b")], [F.col("c") + F.lit(1)]),
    ],
)
def test_compare_datasets_when_column_expression_is_complex(
    columns: list[str | Column], ref_columns: list[str | Column], exclude_columns: list[str | Column]
) -> None:
    with pytest.raises(
        InvalidParameterError, match="Unable to interpret column expression. Only simple references are allowed"
    ):
        DQDatasetRule(
            criticality="error",
            check_func=compare_datasets,
            columns=columns,
            check_func_kwargs={
                "ref_columns": ref_columns,
                "exclude_columns": exclude_columns,
                "ref_table": "_",
            },
        )


def test_dataset_rule_null_columns_items_in_kwargs():
    with pytest.raises(InvalidCheckError, match="'columns' list contains a None element"):
        DQDatasetRule(
            criticality="warn",
            check_func=is_unique,
            check_func_kwargs={
                "columns": [None],
                "limit": 1,
            },
        )


def test_convert_dq_rules_to_metadata():
    checks = [
        DQRowRule(
            check_func=is_not_null_and_not_empty,
            column="a",
        ),
        DQRowRule(
            criticality="warn",
            check_func=is_not_null_and_is_in_list,
            column=F.col("c"),
            check_func_kwargs={"allowed": ["a", F.col("d")]},
        ),
        DQRowRule(
            criticality="warn",
            check_func=sql_expression,
            check_func_kwargs={"expression": "col1 like 'str%'", "msg": "col1 not starting with 'str'"},
        ),
        DQRowRule(criticality="error", check_func=is_not_null_and_not_empty, column="col1"),
        DQRowRule(
            name="col3_is_null_or_empty",
            criticality="warn",
            check_func=is_not_null_and_not_empty,
            column=F.col("col3"),
        ),
        DQRowRule(
            criticality="warn",
            check_func=is_not_null_and_not_empty,
            column=F.col("col3"),
            user_metadata={"check_type": "completeness", "responsible_data_steward": "someone@email.com"},
        ),
        DQRowRule(criticality="warn", check_func=regex_match, column=F.col("col3"), check_func_kwargs={"regex": "dqx"}),
        DQRowRule(criticality="warn", check_func=is_in_list, column="col1", check_func_args=[[1, 2]]),
        DQRowRule(criticality="warn", check_func=is_in_list, column="col2", check_func_kwargs={"allowed": [1, 2]}),
        DQRowRule(check_func=is_not_null, column="col7.field1"),
        DQRowRule(
            name="b_is_null_or_empty",
            criticality="error",
            check_func=is_not_null_and_not_empty,
            column="b",
            filter="a<3",
        ),
        DQRowRule(
            name="b_is_less_than",
            criticality="error",
            check_func=is_not_less_than,
            column="b",
            check_func_kwargs={"limit": datetime.date(2024, 7, 28)},
        ),
        DQRowRule(
            name="d_is_less_than",
            criticality="error",
            check_func=is_not_less_than,
            column="d",
            check_func_kwargs={"limit": "2025-01-21"},
        ),
        DQRowRule(criticality="error", check_func=is_not_greater_than, column="c", check_func_args=["2022-01-01"]),
        DQRowRule(
            criticality="error",
            check_func=is_not_greater_than,
            column="a",
            check_func_args=[datetime.datetime(2022, 1, 1, 14, 30, 0)],
        ),
        DQRowRule(
            criticality="error", check_func=is_valid_date, column="b", check_func_kwargs={"date_format": "yyyy-MM-dd"}
        ),
        DQRowRule(criticality="error", check_func=is_valid_json, column="col_json_str"),
        DQRowRule(
            criticality="error",
            check_func=has_valid_string_case,
            column="col1",
            check_func_kwargs={"case": "lower"},
        ),
        DQRowRule(
            criticality="error",
            check_func=has_json_keys,
            column="col_json_str",
            check_func_kwargs={"keys": ["key1"]},
        ),
        DQRowRule(
            name="col_json_str_has_no_json_key1_key2",
            criticality="error",
            check_func=has_json_keys,
            column="col_json_str",
            check_func_kwargs={"keys": ["key1", "key2"], "require_all": False},
        ),
        DQDatasetRule(criticality="error", check_func=is_unique, columns=["col1", "col2"]),
        DQDatasetRule(
            criticality="error",
            check_func=is_aggr_not_greater_than,
            column="col1",
            check_func_kwargs={"aggr_type": "count", "limit": 10},
        ),
        DQDatasetRule(
            criticality="error",
            check_func=is_aggr_not_less_than,
            column="col1",
            check_func_kwargs={"aggr_type": "avg", "limit": 1.2},
        ),
        *DQForEachColRule(columns=["col1", "col2"], criticality="error", check_func=is_not_null).get_rules(),
        *DQForEachColRule(
            name="common_name2",
            check_func=is_unique,
            criticality="warn",
            columns=[["a", "b"], ["c"], ["d"]],
            check_func_kwargs={"nulls_distinct": False},
        ).get_rules(),
        DQDatasetRule(criticality="error", check_func=is_unique, columns=["col1"], filter="col2 > 0"),
        DQDatasetRule(criticality="error", check_func=has_no_outliers, column="col2"),
        DQDatasetRule(
            criticality="error",
            check_func=sql_query,
            filter="col2 > 0",
            check_func_kwargs={
                "query": "SELECT COUNT(*) > 0 AS condition FROM {{input_view}}",
                "condition_column": "condition",
            },
        ),
        DQDatasetRule(
            criticality="error",
            check_func=is_aggr_equal,
            column="col1",
            filter="col2 > 0",
            check_func_kwargs={"aggr_type": "count", "limit": 10},
        ),
        DQDatasetRule(
            criticality="error",
            check_func=is_aggr_not_equal,
            column="col1",
            filter="col2 > 0",
            check_func_kwargs={"aggr_type": "count", "limit": 10},
        ),
        DQDatasetRule(
            criticality="warn",
            check_func=compare_datasets,
            columns=["col1"],
            filter="col2 > 0",
            check_func_kwargs={"ref_columns": ["ref_col1"], "ref_df_name": "ref_df_key"},
        ),
        DQDatasetRule(
            criticality="error",
            check_func=is_data_fresh_per_time_window,
            column="col1",
            filter="col2 > 0",
            check_func_kwargs={"window_minutes": 60, "min_records_per_window": 1},
        ),
    ]
    actual_metadata = serialize_checks(checks)

    expected_metadata = [
        {
            "name": "a_is_null_or_empty",
            "criticality": "error",
            "check": {
                "function": "is_not_null_and_not_empty",
                "arguments": {"column": "a"},
            },
        },
        {
            "name": "c_is_null_or_is_not_in_the_list",
            "criticality": "warn",
            "check": {
                "function": "is_not_null_and_is_in_list",
                "arguments": {"column": "c", "allowed": ["a", "d"]},
            },
        },
        {
            "name": "not_col1_like_str",
            "criticality": "warn",
            "check": {
                "function": "sql_expression",
                "arguments": {"expression": "col1 like 'str%'", "msg": "col1 not starting with 'str'"},
            },
        },
        {
            "name": "col1_is_null_or_empty",
            "criticality": "error",
            "check": {
                "function": "is_not_null_and_not_empty",
                "arguments": {"column": "col1"},
            },
        },
        {
            "name": "col3_is_null_or_empty",
            "criticality": "warn",
            "check": {
                "function": "is_not_null_and_not_empty",
                "arguments": {"column": "col3"},
            },
        },
        {
            "name": "col3_is_null_or_empty",
            "criticality": "warn",
            "check": {
                "function": "is_not_null_and_not_empty",
                "arguments": {"column": "col3"},
            },
            "user_metadata": {"check_type": "completeness", "responsible_data_steward": "someone@email.com"},
        },
        {
            "name": "col3_not_matching_regex",
            "criticality": "warn",
            "check": {
                "function": "regex_match",
                "arguments": {"column": "col3", "regex": "dqx"},
            },
        },
        {
            "name": "col1_is_not_in_the_list",
            "criticality": "warn",
            "check": {
                "function": "is_in_list",
                "arguments": {"column": "col1", "allowed": [1, 2]},
            },
        },
        {
            "name": "col2_is_not_in_the_list",
            "criticality": "warn",
            "check": {
                "function": "is_in_list",
                "arguments": {"column": "col2", "allowed": [1, 2]},
            },
        },
        {
            "name": "col7_field1_is_null",
            "criticality": "error",
            "check": {
                "function": "is_not_null",
                "arguments": {"column": "col7.field1"},
            },
        },
        {
            "name": "b_is_null_or_empty",
            "criticality": "error",
            "filter": "a<3",
            "check": {
                "function": "is_not_null_and_not_empty",
                "arguments": {"column": "b"},
            },
        },
        {
            "name": "b_is_less_than",
            "criticality": "error",
            "check": {
                "function": "is_not_less_than",
                "arguments": {"column": "b", "limit": "2024-07-28"},
            },
        },
        {
            "name": "d_is_less_than",
            "criticality": "error",
            "check": {
                "function": "is_not_less_than",
                "arguments": {"column": "d", "limit": "2025-01-21"},
            },
        },
        {
            "name": "c_greater_than_limit",
            "criticality": "error",
            "check": {
                "function": "is_not_greater_than",
                "arguments": {"column": "c", "limit": "2022-01-01"},
            },
        },
        {
            "name": "a_greater_than_limit",
            "criticality": "error",
            "check": {
                "function": "is_not_greater_than",
                "arguments": {"column": "a", "limit": "2022-01-01 14:30:00"},
            },
        },
        {
            "name": "b_is_not_valid_date",
            "criticality": "error",
            "check": {
                "function": "is_valid_date",
                "arguments": {"column": "b", "date_format": "yyyy-MM-dd"},
            },
        },
        {
            "name": "col_json_str_is_not_valid_json",
            "criticality": "error",
            "check": {
                "function": "is_valid_json",
                "arguments": {"column": "col_json_str"},
            },
        },
        {
            "name": "col1_has_invalid_lower_string_case",
            "criticality": "error",
            "check": {
                "function": "has_valid_string_case",
                "arguments": {"column": "col1", "case": "lower"},
            },
        },
        {
            "name": "col_json_str_does_not_have_json_keys",
            "criticality": "error",
            "check": {"function": "has_json_keys", "arguments": {"column": "col_json_str", "keys": ["key1"]}},
        },
        {
            "name": "col_json_str_has_no_json_key1_key2",
            "criticality": "error",
            "check": {
                "function": "has_json_keys",
                "arguments": {"column": "col_json_str", "keys": ["key1", "key2"], "require_all": False},
            },
        },
        {
            "name": "struct_col1_col2_is_not_unique",
            "criticality": "error",
            "check": {
                "function": "is_unique",
                "arguments": {"columns": ["col1", "col2"]},
            },
        },
        {
            "name": "col1_count_greater_than_limit",
            "criticality": "error",
            "check": {
                "function": "is_aggr_not_greater_than",
                "arguments": {"column": "col1", "aggr_type": "count", "limit": 10},
            },
        },
        {
            "name": "col1_avg_less_than_limit",
            "criticality": "error",
            "check": {
                "function": "is_aggr_not_less_than",
                "arguments": {"column": "col1", "aggr_type": "avg", "limit": 1.2},
            },
        },
        {
            "name": "col1_is_null",
            "criticality": "error",
            "check": {
                "function": "is_not_null",
                "arguments": {"column": "col1"},
            },
        },
        {
            "name": "col2_is_null",
            "criticality": "error",
            "check": {
                "function": "is_not_null",
                "arguments": {"column": "col2"},
            },
        },
        {
            "name": "common_name2",
            "criticality": "warn",
            "check": {
                "function": "is_unique",
                "arguments": {"columns": ["a", "b"], "nulls_distinct": False},
            },
        },
        {
            "name": "common_name2",
            "criticality": "warn",
            "check": {
                "function": "is_unique",
                "arguments": {"columns": ["c"], "nulls_distinct": False},
            },
        },
        {
            "name": "common_name2",
            "criticality": "warn",
            "check": {
                "function": "is_unique",
                "arguments": {"columns": ["d"], "nulls_distinct": False},
            },
        },
        {
            "name": "col1_is_not_unique",
            "criticality": "error",
            "filter": "col2 > 0",
            "check": {"function": "is_unique", "arguments": {"columns": ["col1"], "row_filter": "col2 > 0"}},
        },
        {
            "name": "col2_has_outliers",
            "criticality": "error",
            "check": {"function": "has_no_outliers", "arguments": {"column": "col2"}},
        },
        {
            "name": "query_condition_violation",
            "criticality": "error",
            "filter": "col2 > 0",
            "check": {
                "function": "sql_query",
                "arguments": {
                    "query": "SELECT COUNT(*) > 0 AS condition FROM {{input_view}}",
                    "condition_column": "condition",
                    "row_filter": "col2 > 0",
                },
            },
        },
        {
            "name": "col1_count_not_equal_to_limit",
            "criticality": "error",
            "filter": "col2 > 0",
            "check": {
                "function": "is_aggr_equal",
                "arguments": {"column": "col1", "aggr_type": "count", "limit": 10, "row_filter": "col2 > 0"},
            },
        },
        {
            "name": "col1_count_equal_to_limit",
            "criticality": "error",
            "filter": "col2 > 0",
            "check": {
                "function": "is_aggr_not_equal",
                "arguments": {"column": "col1", "aggr_type": "count", "limit": 10, "row_filter": "col2 > 0"},
            },
        },
        {
            "name": "datasets_diff_pk_col1_ref_ref_col1",
            "criticality": "warn",
            "filter": "col2 > 0",
            "check": {
                "function": "compare_datasets",
                "arguments": {
                    "columns": ["col1"],
                    "ref_columns": ["ref_col1"],
                    "ref_df_name": "ref_df_key",
                    "row_filter": "col2 > 0",
                },
            },
        },
        {
            "name": "col1_is_data_fresh_per_time_window",
            "criticality": "error",
            "filter": "col2 > 0",
            "check": {
                "function": "is_data_fresh_per_time_window",
                "arguments": {
                    "column": "col1",
                    "window_minutes": 60,
                    "min_records_per_window": 1,
                    "row_filter": "col2 > 0",
                },
            },
        },
    ]

    assert actual_metadata == expected_metadata


def test_convert_dq_rules_to_metadata_when_empty() -> None:
    checks: list = []
    actual_metadata = serialize_checks(checks)
    expected_metadata: list[dict] = []
    assert actual_metadata == expected_metadata


def test_convert_dq_rules_to_metadata_when_not_dq_rule() -> None:
    checks: list = [1]
    with pytest.raises(InvalidCheckError, match="Expected DQRule instance, got int"):
        serialize_checks(checks)


def test_dq_rules_to_dict_when_column_expression_is_complex() -> None:
    # to_dict() uses allow_simple_expressions_only=False so it accepts complex Column expressions,
    # serialising them as their string representation. Delta storage (to_dataframe) now builds from
    # dicts directly (like file/Lakebase), so checks with complex column expressions as strings
    # round-trip successfully.
    result = DQRowRule(
        criticality="error",
        check_func=is_not_null_and_not_empty,
        column=F.col("val") + F.lit(1),
    ).to_dict()
    assert result["check"]["function"] == "is_not_null_and_not_empty"
    assert isinstance(result["check"]["arguments"]["column"], str)


def test_dq_rules_to_dict_when_invalid_arg_type() -> None:
    with pytest.raises(InvalidParameterError, match="allowed parameter must be a list."):
        col_dict = {"key1": "col1"}
        DQRowRule(
            criticality="warn",
            check_func=is_not_null_and_is_in_list,
            column=F.col("c"),
            check_func_kwargs={"allowed": col_dict.values()},
        ).to_dict()


def test_deserialize_checks_filter_takes_precedence_over_row_filter_in_arguments():
    """Test that when metadata has both filter and row_filter in arguments, filter takes precedence."""
    checks = [
        {
            "criticality": "error",
            "filter": "a > 10",  # filter attribute
            "check": {
                "function": "is_unique",
                "arguments": {
                    "columns": ["a"],
                    "row_filter": "a > 0",  # row_filter in arguments (should be ignored)
                },
            },
        },
    ]

    actual_rules = deserialize_checks(checks)

    # Verify that filter attribute is set and row_filter in arguments is overridden
    assert len(actual_rules) == 1
    rule = actual_rules[0]
    assert rule.filter == "a > 10"

    # Verify that when preparing args/kwargs, filter takes precedence
    _, kwargs = rule.prepare_check_func_args_and_kwargs()
    assert kwargs["row_filter"] == "a > 10"  # Should be from filter attribute
    assert kwargs["row_filter"] != "a > 0"  # Should not be from arguments


def test_deserialize_checks_row_filter_in_arguments_when_no_filter():
    """Test that row_filter in arguments works when filter attribute is not provided."""
    checks = [
        {
            "criticality": "error",
            "check": {
                "function": "is_unique",
                "arguments": {
                    "columns": ["a"],
                    "row_filter": "a > 0",  # row_filter in arguments
                },
            },
        },
    ]

    actual_rules = deserialize_checks(checks)

    # Verify that rule is created without filter attribute
    assert len(actual_rules) == 1
    rule = actual_rules[0]
    assert rule.filter is None

    # Verify that row_filter from arguments is passed through
    _, kwargs = rule.prepare_check_func_args_and_kwargs()
    assert kwargs["row_filter"] == "a > 0"


def test_metadata_round_trip_conversion_preserves_rules() -> None:
    checks = [
        DQRowRule(
            check_func=is_not_null_and_not_empty,
            column="a",
        ),
        DQRowRule(
            criticality="warn",
            check_func=is_not_null_and_is_in_list,
            column=F.col("c"),
            check_func_kwargs={"allowed": ["a", F.col("d")]},
        ),
        DQRowRule(
            criticality="warn",
            check_func=sql_expression,
            check_func_kwargs={"expression": "col1 like 'str%'", "msg": "col1 not starting with 'str'"},
        ),
        DQRowRule(criticality="error", check_func=is_not_null_and_not_empty, column="col1"),
        DQRowRule(
            name="col3_is_null_or_empty",
            criticality="warn",
            check_func=is_not_null_and_not_empty,
            column=F.col("col3"),
        ),
        DQRowRule(
            criticality="warn",
            check_func=is_not_null_and_not_empty,
            column=F.col("col3"),
            user_metadata={"check_type": "completeness", "responsible_data_steward": "someone@email.com"},
        ),
        DQRowRule(criticality="warn", check_func=regex_match, column=F.col("col3"), check_func_kwargs={"regex": "dqx"}),
        DQRowRule(criticality="warn", check_func=is_in_list, column="col1", check_func_args=[[1, 2]]),
        DQRowRule(criticality="warn", check_func=is_in_list, column="col2", check_func_kwargs={"allowed": [1, 2]}),
        DQRowRule(check_func=is_not_null, column="col7.field1"),
        DQRowRule(
            name="b_is_null_or_empty",
            criticality="error",
            check_func=is_not_null_and_not_empty,
            column="b",
            filter="a<3",
        ),
        DQRowRule(
            name="b_is_less_than",
            criticality="error",
            check_func=is_not_less_than,
            column="b",
            check_func_kwargs={"limit": datetime.date(2024, 7, 28)},
        ),
        DQRowRule(
            name="d_is_less_than",
            criticality="error",
            check_func=is_not_less_than,
            column="d",
            check_func_kwargs={"limit": "2025-01-21"},
        ),
        DQRowRule(criticality="error", check_func=is_not_greater_than, column="c", check_func_args=["2022-01-01"]),
        DQRowRule(
            criticality="error",
            check_func=is_not_greater_than,
            column="a",
            check_func_args=[datetime.datetime(2022, 1, 1, 14, 30, 0)],
        ),
        DQRowRule(
            criticality="error", check_func=is_valid_date, column="b", check_func_kwargs={"date_format": "yyyy-MM-dd"}
        ),
        DQRowRule(criticality="error", check_func=is_valid_json, column="b"),
        DQDatasetRule(criticality="error", check_func=is_unique, columns=["col1", "col2"]),
        DQDatasetRule(
            criticality="error",
            check_func=is_aggr_not_greater_than,
            column="col1",
            check_func_kwargs={"aggr_type": "count", "limit": 10},
        ),
        DQDatasetRule(
            criticality="error",
            check_func=is_aggr_not_less_than,
            column="col1",
            check_func_kwargs={"aggr_type": "avg", "limit": 1.2},
        ),
        *DQForEachColRule(columns=["col1", "col2"], criticality="error", check_func=is_not_null).get_rules(),
        *DQForEachColRule(
            name="common_name2",
            check_func=is_unique,
            criticality="warn",
            columns=[["a", "b"], ["c"], ["d"]],
            check_func_kwargs={"nulls_distinct": False},
        ).get_rules(),
        DQDatasetRule(
            criticality="error",
            check_func=is_unique,
            columns=["col1"],
            filter="col2 > 0",
        ),
        DQDatasetRule(
            criticality="error",
            check_func=is_unique,
            columns=["col2"],
            check_func_kwargs={"row_filter": "col3 > 0"},
        ),
    ]

    checks_dict = serialize_checks(checks)
    converted_checks = deserialize_checks(checks_dict)

    assert serialize_checks(converted_checks) == serialize_checks(checks)


@pytest.mark.parametrize(
    "checks, file_path_suffix, expected_output",
    [
        ([{"key": "value"}], ".json", json.dumps([{"key": "value"}]).encode("utf-8")),
        ([{"key": "value"}], ".yaml", yaml.safe_dump([{"key": "value"}]).encode("utf-8")),
        ([{"key": "value"}], ".yml", yaml.safe_dump([{"key": "value"}]).encode("utf-8")),
        ([{"key": "value"}], "", yaml.safe_dump([{"key": "value"}]).encode("utf-8")),  # Default to YAML if no extension
    ],
)
def test_serialize_checks_to_bytes(checks, file_path_suffix, expected_output):
    result = ChecksSerializer.serialize_to_bytes(checks, file_path_suffix)
    assert result == expected_output


def test_dq_rule_rule_fingerprint_returns_64_char_hex():
    """DQRule.rule_fingerprint is a 64-character lowercase hex string (SHA-256)."""
    rule = DQRowRule(check_func=is_not_null, column="id")
    fingerprint = rule.rule_fingerprint
    assert len(fingerprint) == 64
    assert all(char in "0123456789abcdef" for char in fingerprint)


def test_dq_rule_rule_fingerprint_deterministic():
    """Same DQRule instance produces the same rule_fingerprint every time (cached)."""
    rule = DQRowRule(name="id_not_null", criticality="error", check_func=is_not_null, column="id")
    assert rule.rule_fingerprint == rule.rule_fingerprint


def test_dq_rule_rule_fingerprint_different_rules_different_fingerprints():
    """Different rules produce different rule_fingerprint values."""
    rule_1 = DQRowRule(check_func=is_not_null, column="id")
    rule_2 = DQRowRule(check_func=is_not_null, column="name")
    rule_3 = DQRowRule(criticality="warn", check_func=is_not_null, column="id")
    fp1, fp2, fp3 = rule_1.rule_fingerprint, rule_2.rule_fingerprint, rule_3.rule_fingerprint
    assert len({fp1, fp2, fp3}) == 3


def test_dq_dataset_rule_rule_fingerprint():
    """DQDatasetRule has rule_fingerprint (same contract as DQRowRule)."""
    rule = DQDatasetRule(check_func=is_unique, columns=["a", "b"])
    fingerprint = rule.rule_fingerprint
    assert len(fingerprint) == 64
    assert all(char in "0123456789abcdef" for char in fingerprint)


# ---------------------------------------------------------------------------
# Regression: Connect-column acceptance (Task 2)
# ---------------------------------------------------------------------------


def test_spark_column_annotation_accepts_connect_column_type(monkeypatch):
    """SparkColumn validator must accept objects whose type is ConnectColumn even when
    it is NOT an instance of the classic pyspark.sql.Column.

    In CI (Python 3.10/3.11) F.lit()/F.col() return pyspark.sql.connect.column.Column
    which is a *different* class from pyspark.sql.Column.  Before the SparkColumn fix,
    those environments raised pydantic_core.ValidationError: 'Input should be an instance
    of Column'.  This regression simulates that CI environment deterministically via
    monkeypatching — _validate_spark_column reads ConnectColumn at call time, so the patch
    takes effect immediately for all rule constructors.
    """

    class FakeConnectColumn:
        """Simulates pyspark.sql.connect.column.Column — not a subclass of classic Column."""

    monkeypatch.setattr(dqx_utils, "ConnectColumn", FakeConnectColumn)

    fake_col = FakeConnectColumn()
    rule = DQRowRule(check_func=is_not_null, column="id", message_expr=fake_col)
    assert rule.message_expr is fake_col


def test_spark_column_annotation_rejects_non_column():
    """SparkColumn validator must reject integers and other non-Column objects, raising
    InvalidCheckError (wrapped from pydantic ValidationError by DQRule.__init__)."""
    with pytest.raises(InvalidCheckError):
        DQRowRule(check_func=is_not_null, column=42)  # int is not a Column or str


# ---------------------------------------------------------------------------
# json_schema generation (Task 3)
# ---------------------------------------------------------------------------


def test_dq_row_rule_model_json_schema():
    """DQRowRule.model_json_schema() must not raise PydanticInvalidForJsonSchema.

    Before the fix, Callable and Column fields caused: 'Cannot generate a JsonSchema for
    core_schema.CallableSchema / IsInstanceSchema'.  WithJsonSchema annotations on check_func
    and SparkColumn's __get_pydantic_json_schema__ resolve this.
    """
    schema = DQRowRule.model_json_schema()
    assert isinstance(schema, dict)
    assert "properties" in schema


def test_dq_dataset_rule_model_json_schema():
    """DQDatasetRule.model_json_schema() must not raise."""
    schema = DQDatasetRule.model_json_schema()
    assert isinstance(schema, dict)


def test_dq_for_each_col_rule_model_json_schema():
    """DQForEachColRule.model_json_schema() must not raise."""

    schema = DQForEachColRule.model_json_schema()
    assert isinstance(schema, dict)


# ---------------------------------------------------------------------------
# ValidationError → InvalidCheckError wrapping (Task 4)
# ---------------------------------------------------------------------------


def test_dq_row_rule_wrong_type_raises_invalid_check_error():
    """Constructing DQRowRule with a wrong-typed field must raise InvalidCheckError, not the
    raw pydantic_core.ValidationError.  DQX callers should never need to import pydantic to
    handle construction errors from rule models.
    """
    with pytest.raises(InvalidCheckError):
        DQRowRule(check_func=is_not_null, column="id", criticality=12345)  # int where str expected


def test_dq_dataset_rule_wrong_type_raises_invalid_check_error():
    """Same contract for DQDatasetRule."""
    with pytest.raises(InvalidCheckError):
        DQDatasetRule(check_func=is_unique, columns="not_a_list")  # str where list expected


def test_dq_for_each_col_rule_wrong_type_raises_invalid_check_error():
    """DQForEachColRule must wrap pydantic ValidationError into InvalidCheckError too, so all
    public rule-construction entry points raise the same DQX error type for bad input."""
    with pytest.raises(InvalidCheckError):
        DQForEachColRule(check_func=is_not_null, columns=42)  # int where list expected


def test_requires_dbr_version_sets_attribute():
    @requires_dbr_version("15.0")
    def my_check():
        pass

    assert getattr(my_check, CHECK_FUNC_MIN_DBR_VERSION_ATTRIBUTE) == (15, 0)


def test_requires_dbr_version_stacked_with_register_rule():
    @requires_dbr_version("14.0")
    @register_rule("row")
    def my_versioned_check():
        pass

    assert getattr(my_versioned_check, CHECK_FUNC_MIN_DBR_VERSION_ATTRIBUTE) == (14, 0)
    assert CHECK_FUNC_REGISTRY.get("my_versioned_check") == "row"


def test_requires_register_rule_stacked_with_dbr_version_stacked():
    @register_rule("row")
    @requires_dbr_version("14.1")
    def my_versioned_check():
        pass

    assert getattr(my_versioned_check, CHECK_FUNC_MIN_DBR_VERSION_ATTRIBUTE) == (14, 1)
    assert CHECK_FUNC_REGISTRY.get("my_versioned_check") == "row"


def test_requires_dbr_version_sets_condition():
    def applies(arguments: dict[str, object]) -> bool:
        return bool(arguments.get("strict"))

    @requires_dbr_version("15.0", when=applies)
    def my_check():
        pass

    assert getattr(my_check, CHECK_FUNC_MIN_DBR_VERSION_ATTRIBUTE) == (15, 0)
    assert getattr(my_check, CHECK_FUNC_MIN_DBR_VERSION_CONDITION_ATTRIBUTE) is applies


def test_row_preserving_sets_condition():
    def keeps_rows(arguments: dict[str, object]) -> bool:
        return not arguments.get("add_rows")

    @row_preserving(when=keeps_rows)
    def my_check():
        pass

    assert getattr(my_check, CHECK_FUNC_ROW_PRESERVING_ATTRIBUTE) is True
    assert getattr(my_check, CHECK_FUNC_ROW_PRESERVING_CONDITION_ATTRIBUTE) is keeps_rows


def test_row_preserving_without_condition_sets_no_condition():
    @row_preserving
    def my_check():
        pass

    assert getattr(my_check, CHECK_FUNC_ROW_PRESERVING_ATTRIBUTE) is True
    assert not hasattr(my_check, CHECK_FUNC_ROW_PRESERVING_CONDITION_ATTRIBUTE)


def test_requires_dbr_version_without_condition_sets_no_condition():
    @requires_dbr_version("15.0")
    def my_check():
        pass

    assert not hasattr(my_check, CHECK_FUNC_MIN_DBR_VERSION_CONDITION_ATTRIBUTE)


def test_requires_dbr_version_returns_same_function():
    def my_check():
        pass

    decorated = requires_dbr_version("12.0")(my_check)
    assert decorated is my_check


def test_not_supported_in_streaming_sets_attribute_and_returns_same_function():
    def my_check():
        pass

    decorated = not_supported_in_streaming(my_check)

    assert decorated is my_check
    assert getattr(my_check, CHECK_FUNC_STREAMING_UNSUPPORTED_ATTRIBUTE) is True


def test_not_supported_in_streaming_stacked_with_register_rule():
    @not_supported_in_streaming
    @register_rule("dataset")
    def my_streaming_unsupported_check():
        pass

    assert getattr(my_streaming_unsupported_check, CHECK_FUNC_STREAMING_UNSUPPORTED_ATTRIBUTE) is True
    assert CHECK_FUNC_REGISTRY.get("my_streaming_unsupported_check") == "dataset"


# Every dataset-level check in the core and geo check modules must declare whether it runs on a streaming DataFrame,
# so a new check cannot skip the decision. True means marked with not_supported_in_streaming. The anomaly check
# (has_no_row_anomalies) lives in an optional module and is left out: the anomaly docs support scoring streams.
STREAMING_UNSUPPORTED_DATASET_CHECKS = {
    "is_unique": True,
    "is_aggr_not_greater_than": True,
    "is_aggr_not_less_than": True,
    "is_aggr_equal": True,
    "is_aggr_not_equal": True,
    "aggr_matches_dataset": True,
    "has_no_outliers": True,
    "has_no_aggr_outliers": True,
    "is_in_distribution": True,
    "is_data_fresh_per_time_window": True,
    "has_no_gaps_per_time_window": True,
    "are_polygons_mutually_disjoint": True,
    # Matches distinct keys of the whole input, which a stream doesn't have.
    "has_fuzzy_match": True,
    # Run on streaming DataFrames: foreign_key is a stream-static join, has_valid_schema reads the schema only.
    "foreign_key": False,
    "has_valid_schema": False,
    # Raises its own error for streaming inputs (it also checks the reference side).
    "compare_datasets": False,
    # Raises its own error only when the query reads the streaming input; a static-reference query runs.
    "sql_query": False,
}


def _registered_dataset_check_functions() -> dict[str, Callable]:
    # Resolve registry names against the production modules only: other tests register their own dummy checks.
    return {
        name: function
        for module in (check_funcs, geo_check_funcs)
        for name, rule_type in CHECK_FUNC_REGISTRY.items()
        if rule_type == "dataset" and (function := getattr(module, name, None)) is not None
    }


def test_streaming_support_is_declared_for_every_dataset_check():
    assert set(STREAMING_UNSUPPORTED_DATASET_CHECKS) == set(_registered_dataset_check_functions())


@pytest.mark.parametrize("check_name, unsupported", STREAMING_UNSUPPORTED_DATASET_CHECKS.items())
def test_dataset_checks_streaming_support_marker(check_name, unsupported):
    check_func = _registered_dataset_check_functions()[check_name]

    assert getattr(check_func, CHECK_FUNC_STREAMING_UNSUPPORTED_ATTRIBUTE, False) is unsupported


@pytest.mark.parametrize("bad_version", ["15", "15.4.1", "abc.def", "-1.0", "15.-1", ""])
def test_requires_dbr_version_raises_on_invalid_version(bad_version):
    with pytest.raises(ValueError):
        requires_dbr_version(bad_version)
