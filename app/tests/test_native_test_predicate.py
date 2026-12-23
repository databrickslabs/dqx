"""Tests for native_test_predicate — compile dqx_native checks to SQL test predicates."""

import pytest

from databricks_labs_dqx_app.backend.native_test_predicate import (
    NativeTestCompileError,
    NativeTestNotSupportedError,
    compile_native_test_predicate,
    is_native_rule_testable,
)


class TestIsNativeRuleTestable:
    def test_row_check_is_testable(self):
        assert is_native_rule_testable("is_not_null") is True

    def test_dataset_check_is_not_testable(self):
        assert is_native_rule_testable("is_unique") is False

    def test_geo_check_is_not_testable(self):
        assert is_native_rule_testable("is_point") is False

    @pytest.mark.parametrize("function", ["is_greater_than", "is_less_than"])
    def test_strict_comparison_check_is_testable(self, function):
        assert is_native_rule_testable(function) is True


class TestCompileNativeTestPredicate:
    def test_is_in_list(self):
        pred = compile_native_test_predicate(
            "is_in_list",
            {"column": "{{status}}", "allowed": ["1", "2", "3"], "case_sensitive": False},
        )
        assert "IN (" in pred
        assert "{{status}}" in pred

    def test_is_in_list_rejects_missing_allowed(self):
        with pytest.raises(NativeTestCompileError, match="non-empty allowed list"):
            compile_native_test_predicate("is_in_list", {"column": "{{status}}"})

    def test_is_not_null(self):
        pred = compile_native_test_predicate("is_not_null", {"column": "{{column_1}}"})
        assert pred == "({{column_1}} IS NOT NULL)"

    def test_is_in_range(self):
        pred = compile_native_test_predicate(
            "is_in_range",
            {"column": "{{amount}}", "min_limit": 0, "max_limit": 100},
        )
        assert pred == "({{amount}} >= 0 AND {{amount}} <= 100)"

    def test_is_greater_than(self):
        pred = compile_native_test_predicate("is_greater_than", {"column": "{{amount}}", "limit": 0})
        assert pred == "({{amount}} > 0)"

    def test_is_less_than(self):
        pred = compile_native_test_predicate("is_less_than", {"column": "{{amount}}", "limit": 100})
        assert pred == "({{amount}} < 100)"

    @pytest.mark.parametrize("function", ["is_greater_than", "is_less_than"])
    def test_strict_comparison_rejects_missing_limit(self, function):
        with pytest.raises(NativeTestCompileError, match=f"{function} requires limit"):
            compile_native_test_predicate(function, {"column": "{{amount}}"})

    def test_is_equal_to_exact(self):
        pred = compile_native_test_predicate("is_equal_to", {"column": "{{amount}}", "value": 10})
        assert pred == "({{amount}} = 10)"

    def test_is_equal_to_scalar_tolerance(self):
        pred = compile_native_test_predicate(
            "is_equal_to", {"column": "{{amount}}", "value": 10, "abs_tolerance": 0.5, "rel_tolerance": 0}
        )
        assert pred == "(ABS({{amount}} - 10) <= 0.5)"

    def test_is_equal_to_slot_tolerance(self):
        pred = compile_native_test_predicate(
            "is_equal_to",
            {"column": "{{a}}", "value": 10, "abs_tolerance": "{{tol}}", "rel_tolerance": 0.01},
        )
        tol = "TRY_CAST({{tol}} AS DOUBLE)"
        guard = f"COALESCE({tol} BETWEEN 0 AND 1.7976931348623157E308, FALSE)"
        match = f"((ABS({{{{a}}}} - 10) <= {tol}) OR (ABS({{{{a}}}} - 10) <= 0.01 * GREATEST(ABS({{{{a}}}}), ABS(10))))"
        assert pred == f"({guard} AND {match})"

    def test_is_not_equal_to_slot_tolerance_keeps_guard_unnegated(self):
        pred = compile_native_test_predicate(
            "is_not_equal_to", {"column": "{{a}}", "value": 10, "rel_tolerance": "{{rel}}"}
        )
        rel = "TRY_CAST({{rel}} AS DOUBLE)"
        assert pred.startswith(f"(COALESCE({rel} BETWEEN 0 AND ")
        assert pred.endswith(f" AND NOT (ABS({{{{a}}}} - 10) <= {rel} * GREATEST(ABS({{{{a}}}}), ABS(10))))")

    @pytest.mark.parametrize("value", ["{{b}}", "2025-01-01", "x", True])
    def test_is_equal_to_ignores_numeric_tolerance_for_non_numeric_value(self, value):
        pred = compile_native_test_predicate(
            "is_equal_to", {"column": "{{a}}", "value": value, "abs_tolerance": 0.5, "rel_tolerance": 0.1}
        )
        assert pred.startswith("({{a}} = ") and "ABS" not in pred

    @pytest.mark.parametrize("function", ["is_equal_to", "is_not_equal_to"])
    @pytest.mark.parametrize("value", ["{{b}}", "2025-01-01", "x", True])
    @pytest.mark.parametrize("tolerance", ["{{tol}}", "tol"])
    def test_rejects_column_tolerance_for_non_numeric_value(self, function, value, tolerance):
        # the value is checked first, so a slot or a bare name fails for the same reason as in DQX
        with pytest.raises(NativeTestCompileError, match="only supported when 'value' is a number"):
            compile_native_test_predicate(function, {"column": "{{a}}", "value": value, "abs_tolerance": tolerance})

    @pytest.mark.parametrize("function", ["is_equal_to", "is_not_equal_to"])
    @pytest.mark.parametrize("param", ["abs_tolerance", "rel_tolerance"])
    def test_requires_column_name_tolerance_as_slot(self, function, param):
        # DQX accepts a bare column name, but column-bearing arguments reach the Test tab as {{slot}} placeholders
        with pytest.raises(NativeTestCompileError, match=r"must be passed as a \{\{slot\}\} placeholder"):
            compile_native_test_predicate(function, {"column": "{{a}}", "value": 1, param: "tol"})

    def test_is_not_equal_to_scalar_tolerance(self):
        pred = compile_native_test_predicate(
            "is_not_equal_to", {"column": "{{amount}}", "value": 10, "abs_tolerance": 1}
        )
        assert pred == "(NOT (ABS({{amount}} - 10) <= 1.0))"

    @pytest.mark.parametrize("tolerance", [-1, float("nan"), float("inf"), True, "tol", "0.01", [0.1]])
    @pytest.mark.parametrize("param", ["abs_tolerance", "rel_tolerance"])
    def test_is_equal_to_rejects_invalid_tolerance(self, param, tolerance):
        with pytest.raises(NativeTestCompileError, match=param):
            compile_native_test_predicate("is_equal_to", {"column": "{{a}}", "value": 1, param: tolerance})

    def test_sql_expression(self):
        pred = compile_native_test_predicate(
            "sql_expression",
            {"expression": "{{column_1}} > 0"},
        )
        assert pred == "({{column_1}} > 0)"

    def test_dataset_check_rejected(self):
        with pytest.raises(NativeTestNotSupportedError):
            compile_native_test_predicate("is_unique", {"columns": ["{{a}}"]})

    def test_missing_slot_rejected(self):
        with pytest.raises(NativeTestCompileError):
            compile_native_test_predicate("is_not_null", {"column": "customer_id"})
