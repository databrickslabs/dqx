import pytest
from pyspark.sql.functions import col
from databricks.labs.dqx.engine import DQEngine, DQEngineCore


def dummy_func(column):
    return col(column)


def dummy_func_with_optional_args(column, arg1: bool | str = True):
    assert arg1
    return col(column)


def test_valid_checks():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "is_not_null", "for_each_column": ["col1", "col2"], "arguments": {}},
        },
        {
            "criticality": "warn",
            "check": {"function": "dummy_func", "for_each_column": ["col1", "col2"], "arguments": {}},
        },
        {
            "criticality": "warn",
            "check": {
                "function": "dummy_func_with_optional_args",
                "for_each_column": ["col1", "col2"],
                "arguments": {},
            },
        },
    ]
    custom_check_functions = {"dummy_func": dummy_func, "dummy_func_with_optional_args": dummy_func_with_optional_args}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert not status.has_errors
    assert "No errors found" in str(status)


def test_valid_equality_checks_with_column_tolerances():
    checks = [
        {
            "criticality": "error",
            "check": {
                "function": function,
                "arguments": {"column": "a", "value": 10, "abs_tolerance": "tol", "rel_tolerance": "rel"},
            },
        }
        for function in ("is_equal_to", "is_not_equal_to")
    ]
    status = DQEngine.validate_checks(checks)
    assert not status.has_errors


def test_valid_multiple_checks():
    checks = [
        {
            "name": "col_a_is_null_or_empty",
            "criticality": "error",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "a"}},
        },
        {
            "name": "col_b_is_null_or_empty",
            "criticality": "warn",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "b"}},
        },
        {
            "name": "col_a_is_not_in_the_list",
            "criticality": "warn",
            "check": {"function": "is_in_list", "arguments": {"column": "a", "allowed": [1, 3, 4]}},
        },
        {
            "name": "col_a_is_null_or_empty_array",
            "criticality": "error",
            "check": {"function": "is_not_null_and_not_empty_array", "arguments": {"column": "a"}},
        },
        {
            "criticality": "warn",
            "check": {
                "function": "is_unique",
                "for_each_column": [["col1", "col2"], ["col3"]],
                "arguments": {"nulls_distinct": True},
            },
        },
        {
            "criticality": "warn",
            "check": {
                "function": "is_aggr_not_greater_than",
                "for_each_column": ["col1", "*"],
                "arguments": {"limit": 1, "group_by": ["c"], "aggr_type": "count"},
            },
        },
    ]
    status = DQEngine.validate_checks(checks)
    assert not status.has_errors


def test_invalid_multiple_checks():
    checks = [
        {
            "name": "col_a_is_null_or_empty",
            "criticality": "warn",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {}},
        },
        {
            "name": "col_b_is_null_or_empty",
            "criticality": "test",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "b"}},
        },
        {
            "name": "col_a_is_not_in_the_list",
            "criticality": "warn",
            "check": {"function": "is_in_list", "arguments": {"column": "a", "allowed": 2}},
        },
        {
            "name": "col_b_is_null_or_empty",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "b"}},
        },
        {
            "name": "col_b_is_null_or_empty",
            "check_invalid_field": {"function": "is_not_null_and_not_empty", "arguments": {"column": "b"}},
        },
        {
            "criticality": "warn",
            "check": {
                "function": "is_unique",
                "for_each_column": ["col1", "col2"],
                "arguments": {"nulls_distinct": True},
            },
        },
        {
            "criticality": "warn",
            "check": {
                "function": "is_aggr_not_greater_than",
                "for_each_column": ["col1", "*"],
                "arguments": {"limit": 1, "group_by": "c"},
            },
        },
    ]

    status = DQEngine.validate_checks(checks)
    assert status.has_errors

    expected_errors = [
        "No arguments provided for function 'is_not_null_and_not_empty' in the 'arguments' block",
        "Invalid 'criticality' value",
        "Argument 'allowed' should be of type 'list' for function 'is_in_list' in the 'arguments' block",
        "'check' field is missing",
        "Argument 'columns' should be of type 'list' for function 'is_unique' in the 'arguments' block",
        "Argument 'columns' should be of type 'list' for function 'is_unique' in the 'arguments' block",
        "Argument 'group_by' should be of type 'list[str | pyspark.sql.column.Column] | None' for function 'is_aggr_not_greater_than' in the 'arguments' block",
        "Argument 'group_by' should be of type 'list[str | pyspark.sql.column.Column] | None' for function 'is_aggr_not_greater_than' in the 'arguments' block",
    ]
    assert len(status.errors) == len(expected_errors)
    for e in expected_errors:
        assert any(e in error for error in status.errors)


def test_invalid_criticality():
    checks = [
        {
            "criticality": "invalid",
            "check": {"function": "dummy_func", "for_each_column": ["col1", "col2"], "arguments": {}},
        }
    ]
    custom_check_functions = {"dummy_func": dummy_func}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert "Invalid 'criticality' value" in status.to_string()


def test_missing_check_key():
    checks = [{"criticality": "warn"}]
    status = DQEngine.validate_checks(checks)
    assert "'check' field is missing" in str(status)


def test_check_not_dict():
    checks = [{"criticality": "warn", "check": "not_a_dict"}]
    status = DQEngine.validate_checks(checks)
    assert "'check' field should be a dictionary" in str(status)


def test_missing_function_key():
    checks = [{"criticality": "warn", "check": {"for_each_column": ["col1", "col2"], "arguments": {}}}]
    status = DQEngine.validate_checks(checks)
    assert "'function' field is missing in the 'check' block" in str(status)


def test_undefined_function():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "undefined_func", "for_each_column": ["col1", "col2"], "arguments": {}},
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "function 'undefined_func' is not defined" in str(status)


def test_undefined_function_disable_custom_check_funcs_validation():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "undefined_func", "for_each_column": ["col1", "col2"], "arguments": {}},
        }
    ]
    status = DQEngine.validate_checks(checks, validate_custom_check_functions=False)
    assert not status.has_errors


def test_missing_arguments_key():
    checks = [{"criticality": "warn", "check": {"function": "dummy_func"}}]
    custom_check_functions = {"dummy_func": dummy_func}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert "No arguments provided for function 'dummy_func' in the 'arguments' block" in str(status)


def test_arguments_not_dict():
    checks = [{"criticality": "warn", "check": {"function": "dummy_func", "arguments": "not_a_dict"}}]
    custom_check_functions = {"dummy_func": dummy_func}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert "'arguments' should be a dictionary in the 'check' block" in str(status)


def test_for_each_column_not_list():
    checks = [
        {"criticality": "warn", "check": {"function": "dummy_func", "for_each_column": "not_a_list", "arguments": {}}}
    ]
    custom_check_functions = {"dummy_func": dummy_func}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert "'for_each_column' should be a list in the 'check' block" in str(status)


def test_for_each_column_empty_list():
    checks = [{"criticality": "warn", "check": {"function": "dummy_func", "for_each_column": [], "arguments": {}}}]
    custom_check_functions = {"dummy_func": dummy_func}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert "'for_each_column' should not be empty in the 'check' block" in str(status)


def test_define_column_and_columns_for_a_check():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "is_not_null", "arguments": {"column": "col1", "columns": ["col2"]}},
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Unexpected argument 'columns' for function 'is_not_null' in the 'arguments' block" in str(status)


def test_unexpected_argument_for_check_taking_column_as_arg():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"columns": ["col1"]}},
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Unexpected argument 'columns' for function 'is_not_null_and_not_empty' in the 'arguments' block" in str(
        status
    )


def test_unexpected_argument_for_check_taking_columns_as_arg():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "is_unique", "arguments": {"column": "col1"}},
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Unexpected argument 'column' for function 'is_unique' in the 'arguments' block" in str(status)


def test_unexpected_argument_for_check_not_taking_column_as_arg():
    checks = [
        {
            "criticality": "warn",
            "check": {
                "function": "sql_expression",
                "arguments": {"expression": "a", "msg": "a not found", "column": "a"},
            },
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Unexpected argument 'column' for function 'sql_expression' in the 'arguments' block" in str(status)


def test_unexpected_argument_for_check_not_taking_columns_as_arg():
    checks = [
        {
            "criticality": "warn",
            "check": {
                "function": "is_not_null",
                "arguments": {"columns": "a"},
            },
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Unexpected argument 'columns' for function 'is_not_null' in the 'arguments' block" in str(status)


def test_column_null():
    checks = [
        {
            "criticality": "warn",
            "check": {
                "function": "is_aggr_not_greater_than",
                "arguments": {"limit": 1, "column": None},
            },
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Argument 'column' should be of type 'str | pyspark.sql.column.Column'" in str(status)


def test_columns_null():
    checks = [
        {
            "criticality": "warn",
            "check": {
                "function": "foreign_key",
                "arguments": {"ref_columns": ["a"], "ref_df_name": "ref_name", "columns": None},
            },
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Argument 'columns' should be of type 'list'" in str(status)


def test_items_in_columns_null():
    checks = [
        {
            "criticality": "warn",
            "check": {
                "function": "foreign_key",
                "arguments": {"ref_columns": ["a"], "ref_df_name": "ref_name", "columns": [None]},
            },
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Item 0 in argument 'columns' should be of type 'str | pyspark.sql.column.Column'" in str(status)


def test_argument_type_mismatch():
    def dummy_func(arg1: int):
        return col("test").isin(arg1)

    checks = [{"criticality": "warn", "check": {"function": "dummy_func", "arguments": {"arg1": "not_an_int"}}}]
    custom_check_functions = {"dummy_func": dummy_func}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert "Argument 'arg1' should be of type 'int' for function 'dummy_func' in the 'arguments' block" in str(status)


def test_argument_type_mismatch_optional_args():
    checks = [{"criticality": "warn", "check": {"function": "dummy_func", "arguments": {"column": "x", "arg1": 1}}}]
    custom_check_functions = {"dummy_func": dummy_func_with_optional_args}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert (
        "Argument 'arg1' should be of type 'bool | str' for function "
        "'dummy_func_with_optional_args' in the 'arguments' block" in str(status)
    )


def test_regex_match_missing_required_column():
    checks = [
        {
            "criticality": "error",
            "check": {
                "function": "regex_match",
                "arguments": {"negate": False, "regex": "^a"},
            },
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert status.has_errors
    assert any("Missing required argument 'column'" in e for e in status.errors)


def test_regex_match_missing_required_regex():
    checks = [
        {
            "criticality": "error",
            "check": {
                "function": "regex_match",
                "arguments": {"column": "name", "negate": False},
            },
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert status.has_errors
    assert any("Missing required argument 'regex'" in e for e in status.errors)


def test_for_each_column_argument_type_list():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "is_in_list", "for_each_column": ["a", "b"], "arguments": {"allowed": [1, 3, 4]}},
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert not status.has_errors


def test_check_funcs_argument_mismatch_type():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "is_in_list", "arguments": {"column": "a", "allowed": 2}},
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Argument 'allowed' should be of type 'list' for function 'is_in_list' in the 'arguments' block" in str(
        status
    )


def test_for_each_column_function_mismtach():
    checks = [
        {
            "criticality": "warn",
            "check": {
                "function": "is_older_than_col2_for_n_days",
                "for_each_column": ["a", "b"],
                "arguments": {"days": 2},
            },
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Unexpected argument 'column' for function 'is_older_than_col2_for_n_days' in the 'arguments' block" in str(
        status
    )


def test_col_position_arguments_function():
    checks = [
        {
            "criticality": "error",
            "check": {
                "function": "is_older_than_col2_for_n_days",
                "arguments": {"column2": "a", "column1": "b", "days": 1},
            },
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert not status.has_errors


def test_unsupported_check_type():
    checks = ["unsupported_type"]
    status = DQEngine.validate_checks(checks)
    assert "Unsupported check type" in str(status)


def test_argument_type_list_mismatch():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "is_unique", "arguments": {"columns": "a"}},
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert "Argument 'columns' should be of type 'list' for function 'is_unique' in the 'arguments' block" in str(
        status
    )


def test_argument_type_list_mismatch_args():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "is_unique", "arguments": {"columns": ["a", 1]}},
        }
    ]
    status = DQEngine.validate_checks(checks)
    assert (
        "Item 1 in argument 'columns' should be of type 'str | pyspark.sql.column.Column' "
        "for function 'is_unique' in the 'arguments' block" in str(status)
    )


def test_is_in_range_float_arguments():
    checks = [
        {
            "criticality": "warn",
            "check": {"function": "is_in_range", "arguments": {"column": "a", "min_limit": 1.5, "max_limit": 2.5}},
        },
        {
            "criticality": "warn",
            "check": {"function": "is_in_range", "arguments": {"column": "b", "min_limit": 0.1, "max_limit": 0.9}},
        },
        {
            "criticality": "warn",
            "check": {"function": "is_not_in_range", "arguments": {"column": "c", "min_limit": 1.5, "max_limit": 2.5}},
        },
        {
            "criticality": "warn",
            "check": {"function": "is_not_in_range", "arguments": {"column": "c", "min_limit": 0.1, "max_limit": 0.9}},
        },
    ]
    status = DQEngine.validate_checks(checks)
    assert not status.has_errors


def test_validate_checks_with_variables(tmp_path):
    checks_yaml = """
        - criticality: "{{ crit }}"
          check:
            function: is_not_null
            arguments:
              column: "{{ col }}"
        """
    checks_file = tmp_path / "checks.yml"
    checks_file.write_text(checks_yaml, encoding="utf-8")
    checks = DQEngineCore.load_checks_from_local_file(str(checks_file), variables={"crit": "error", "col": "b"})

    status = DQEngine.validate_checks(checks)
    assert not status.has_errors


def test_validate_checks_with_variables_invalid_after_substitution(tmp_path):
    checks_yaml = """
        - criticality: "{{ crit }}"
          check:
            function: is_not_null
            arguments:
              column: b
        """
    checks_file = tmp_path / "checks.yml"
    checks_file.write_text(checks_yaml, encoding="utf-8")
    checks = DQEngineCore.load_checks_from_local_file(str(checks_file), variables={"crit": "not_a_valid_criticality"})

    status = DQEngine.validate_checks(checks)
    expected_error = (
        "Invalid 'criticality' value: 'not_a_valid_criticality'. Expected 'warn' or 'error'. "
        "Check details: {'criticality': 'not_a_valid_criticality', "
        "'check': {'function': 'is_not_null', 'arguments': {'column': 'b'}}}"
    )
    assert status.errors[0] == expected_error


def test_validate_checks_without_variables_fails_on_placeholders():
    checks = [
        {
            "criticality": "{{ crit }}",
            "check": {
                "function": "is_not_null",
                "arguments": {"column": "b"},
            },
        },
    ]

    status = DQEngine.validate_checks(checks)
    expected_error = (
        "Invalid 'criticality' value: '{{ crit }}'. Expected 'warn' or 'error'. "
        "Check details: {'criticality': '{{ crit }}', "
        "'check': {'function': 'is_not_null', 'arguments': {'column': 'b'}}}"
    )
    assert status.errors[0] == expected_error


def test_bool_argument_accepted_for_int_and_int_union_params():
    # A bool is a subclass of int, so the pre-migration isinstance validator accepted it wherever
    # int was valid. Strict pydantic rejects bool-for-int; the bool carve-out restores acceptance
    # so a stored check carrying a true/false literal on an integer parameter still loads.
    def scalar_int(column, arg1: int = 1):
        return col(column).isin(arg1)

    def int_union(column, arg1: int | str = 1):
        return col(column).isin(arg1)

    checks = [
        {"criticality": "warn", "check": {"function": "scalar_int", "arguments": {"column": "x", "arg1": True}}},
        {"criticality": "warn", "check": {"function": "int_union", "arguments": {"column": "x", "arg1": False}}},
    ]
    custom_check_functions = {"scalar_int": scalar_int, "int_union": int_union}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert not status.has_errors, status


def test_bool_accepted_for_scalar_int_and_list_int_consistently():
    # Scalar int and list[int] must agree: both accept a bool via the same _matches_type path
    # (previously scalar used strict TypeAdapter -> rejected, list used isinstance -> accepted).
    def scalar_int(column, arg1: int = 1):
        return col(column).isin(arg1)

    def bare_list_int(arg1: list[int]):
        return col("x").isin(arg1)

    checks = [
        {"criticality": "warn", "check": {"function": "scalar_int", "arguments": {"column": "x", "arg1": True}}},
        {"criticality": "warn", "check": {"function": "bare_list_int", "arguments": {"arg1": [True, 2]}}},
    ]
    custom_check_functions = {"scalar_int": scalar_int, "bare_list_int": bare_list_int}
    status = DQEngine.validate_checks(checks, custom_check_functions)
    assert not status.has_errors, status


def test_string_still_rejected_for_int_param():
    # Strict validation is retained: the bool carve-out must not re-open lax coercion such as
    # a stringy "5" passing an int parameter.
    def scalar_int(column, arg1: int = 1):
        return col(column).isin(arg1)

    checks = [{"criticality": "warn", "check": {"function": "scalar_int", "arguments": {"column": "x", "arg1": "5"}}}]
    status = DQEngine.validate_checks(checks, {"scalar_int": scalar_int})
    assert "Argument 'arg1' should be of type 'int' for function 'scalar_int' in the 'arguments' block" in str(status)


def test_unhashable_annotation_stays_lenient():
    # An unhashable parameter annotation makes the lru_cache-keyed _type_adapter raise TypeError
    # before a schema is built; that must fall back to the lenient "treated as satisfied" path
    # rather than crashing validation.
    def custom(column, arg1=1):
        return col(column).isin(arg1)

    custom.__annotations__ = {"arg1": [int]}  # a list is unhashable -> TypeError from the cache key

    checks = [{"criticality": "warn", "check": {"function": "custom", "arguments": {"column": "x", "arg1": 1}}}]
    status = DQEngine.validate_checks(checks, {"custom": custom})
    assert not status.has_errors, status


@pytest.mark.parametrize(
    "query",
    [
        "CALL system.fn()",
        "SELECT 1 AS condition; DROP TABLE c.s.t",
        "WITH x AS (SELECT 1 AS a) INSERT INTO c.s.t SELECT a FROM x",
    ],
)
def test_sql_query_with_unsafe_query(query):
    checks = [{"criticality": "error", "check": {"function": "sql_query", "arguments": {"query": query}}}]
    status = DQEngine.validate_checks(checks)
    assert status.has_errors
    assert "Argument 'query' for function 'sql_query' is not a single read-only SQL query" in str(status)


def test_sql_query_with_read_only_query():
    query = "WITH x AS (SELECT count(*) AS n FROM {{ input_view }}) SELECT n = 0 AS condition FROM x -- empty input"
    checks = [{"criticality": "error", "check": {"function": "sql_query", "arguments": {"query": query}}}]
    assert not DQEngine.validate_checks(checks).has_errors
