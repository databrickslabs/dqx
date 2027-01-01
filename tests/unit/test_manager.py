from unittest.mock import create_autospec, PropertyMock

import pytest

from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql.conf import RuntimeConfig
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.errors import UnsafeSqlQueryError
from databricks.labs.dqx.executor import DQCheckResult
from databricks.labs.dqx.manager import (
    DQRuleManager,
    KnownInputSchema,
    KnownInputSchemaCache,
    build_known_input_schema,
    get_check_sql_expressions,
)
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule


def _make_manager_with_missing_column(df: DataFrame, spark: SparkSession, *, suppress_skipped: bool) -> DQRuleManager:
    return DQRuleManager(
        check=DQRowRule(check_func=check_funcs.is_not_null, column="missing_col"),
        df=df,
        spark=spark,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
        suppress_skipped=suppress_skipped,
    )


def test_rule_manager_suppress_skipped_returns_null_condition_for_invalid_column():
    """When suppress_skipped=True and a column cannot be resolved, process() returns a null-cast Column
    so the check produces no entry in _errors/_warnings."""
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    type(df_mock.select.return_value).schema = PropertyMock(
        side_effect=AnalysisException("Column 'missing_col' not found")
    )

    manager = _make_manager_with_missing_column(df_mock, spark_mock, suppress_skipped=True)
    result = manager.process()

    assert isinstance(result, DQCheckResult)
    assert result.condition is not None
    assert "CAST(NULL AS STRUCT" in str(result.condition)
    assert result.check_df is df_mock


def test_rule_manager_suppress_skipped_false_returns_struct_for_invalid_column():
    """When suppress_skipped=False and a column cannot be resolved, process() returns a result struct
    (not null) so the skipped check is recorded in _errors/_warnings."""
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    type(df_mock.select.return_value).schema = PropertyMock(
        side_effect=AnalysisException("Column 'missing_col' not found")
    )

    manager = _make_manager_with_missing_column(df_mock, spark_mock, suppress_skipped=False)
    result = manager.process()

    assert isinstance(result, DQCheckResult)
    assert result.condition is not None
    assert "skipped" in str(result.condition).lower()
    assert result.check_df is df_mock


def test_rule_manager_validates_columns_against_original_input_schema():
    current_df = create_autospec(DataFrame)
    input_df = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    type(input_df.select.return_value).schema = PropertyMock(
        side_effect=AnalysisException("Column 'derived_col' not found")
    )
    manager = DQRuleManager(
        check=DQRowRule(check_func=check_funcs.is_not_null, column="derived_col"),
        df=current_df,
        input_df=input_df,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
    )

    result = manager.process()

    assert "skipped" in str(result.condition).lower()
    input_df.select.assert_called()
    current_df.select.assert_not_called()  # columns resolve against input_df; no filter to analyze


def test_rule_manager_validates_filter_against_current_dataframe():
    current_df = create_autospec(DataFrame)
    input_df = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    type(current_df.select.return_value).schema = PropertyMock(
        side_effect=AnalysisException("Column 'derived_col' not found")
    )
    manager = DQRuleManager(
        check=DQRowRule(check_func=check_funcs.is_not_null, column="base_col", filter="derived_col > 0"),
        df=current_df,
        input_df=input_df,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
    )
    assert manager.has_invalid_filter is True
    current_df.select.assert_called()
    input_df.select.assert_not_called()


def test_rule_manager_is_skipped_for_invalid_column():
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    type(df_mock.select.return_value).schema = PropertyMock(
        side_effect=AnalysisException("Column 'missing_col' not found")
    )

    manager = _make_manager_with_missing_column(df_mock, spark_mock, suppress_skipped=False)

    assert manager.is_skipped is True


def test_rule_manager_is_not_skipped_for_valid_check():
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    manager = DQRuleManager(
        check=DQRowRule(check_func=check_funcs.is_not_null, column="col1"),
        df=df_mock,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
    )
    assert manager.is_skipped is False


def test_rule_manager_validates_message_expression_against_current_dataframe():
    current_df = create_autospec(DataFrame)
    input_df = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    type(current_df.select.return_value).schema = PropertyMock(
        side_effect=AnalysisException("Column 'derived_message' not found")
    )
    manager = DQRuleManager(
        check=DQRowRule(
            check_func=check_funcs.is_not_null,
            column="base_col",
            message_expr="derived_message",
        ),
        df=current_df,
        input_df=input_df,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
    )
    assert manager.has_invalid_custom_message is True
    current_df.select.assert_called()
    input_df.select.assert_not_called()


def test_rule_manager_is_skipped_for_unresolvable_row_filter_kwarg(caplog):
    df_mock = create_autospec(DataFrame)

    def _select(column):
        if "missing_col" in str(column):
            raise AnalysisException("Column 'missing_col' not found")
        return df_mock

    df_mock.select.side_effect = _select
    spark_mock = create_autospec(SparkSession)
    manager = DQRuleManager(
        check=DQDatasetRule(
            check_func=check_funcs.is_unique, columns=["col1"], check_func_kwargs={"row_filter": "missing_col > 1"}
        ),
        df=df_mock,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
    )
    assert manager.has_invalid_columns is False
    assert manager.has_invalid_filter is True
    assert manager.is_skipped is True
    manager.process()
    assert "due to invalid check filter: 'missing_col > 1'" in caplog.text


def _make_manager_with_filter(df: DataFrame, spark: SparkSession, check: DQRowRule | DQDatasetRule) -> DQRuleManager:
    return DQRuleManager(
        check=check,
        df=df,
        spark=spark,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
        suppress_skipped=False,
    )


def test_rule_manager_skips_check_with_destructive_filter():
    """A check whose filter contains a destructive statement (e.g. DROP) is skipped (not evaluated) rather
    than aborting the whole rule set; the skip message identifies the unsafe filter."""
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    manager = _make_manager_with_filter(
        df_mock,
        spark_mock,
        DQRowRule(check_func=check_funcs.is_not_null, column="col1", filter="id = 1 OR DROP TABLE users"),
    )

    assert manager.has_unsafe_filter is True
    # process() returns a skipped result struct instead of raising or running the executor
    result = manager.process()
    assert isinstance(result, DQCheckResult)
    condition_str = str(result.condition)
    assert "skipped" in condition_str.lower()
    assert "unsafe check filter" in condition_str


def test_rule_manager_suppress_skipped_removes_check_with_destructive_filter():
    """With suppress_skipped=True, a check with an unsafe filter produces no _errors/_warnings entry."""
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    manager = DQRuleManager(
        check=DQRowRule(check_func=check_funcs.is_not_null, column="col1", filter="id = 1 OR DROP TABLE users"),
        df=df_mock,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
        suppress_skipped=True,
    )
    result = manager.process()
    assert "CAST(NULL AS STRUCT" in str(result.condition)


def test_rule_manager_allows_safe_filter():
    """A normal predicate filter passes the guard (does not raise)."""
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    manager = DQRuleManager(
        check=DQRowRule(
            check_func=check_funcs.is_not_null,
            column="col1",
            filter="country = 'US'",
        ),
        df=df_mock,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
        suppress_skipped=False,
    )
    # accessing filter_condition compiles the filter; a safe one must not raise
    assert manager.filter_condition is not None


def test_rule_manager_allows_select_filter():
    """A filter with a SELECT subquery is allowed (referential filters are a valid feature)."""
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    manager = DQRuleManager(
        check=DQRowRule(
            check_func=check_funcs.is_not_null,
            column="email",
            filter="customer_id IN (SELECT customer_id FROM main.ref.active_customers)",
        ),
        df=df_mock,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
        suppress_skipped=False,
    )
    # a SELECT/subquery filter must not raise — compiling filter_condition is enough to prove it
    assert manager.filter_condition is not None


def test_rule_manager_skips_dataset_check_with_destructive_filter():
    """A dataset check's filter is pushed down to row_filter; a destructive one causes the check to be
    skipped (not evaluated) rather than aborting the whole rule set."""
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    manager = _make_manager_with_filter(
        df_mock,
        spark_mock,
        DQDatasetRule(check_func=check_funcs.is_unique, columns=["col1"], filter="id = 1 OR DROP TABLE users"),
    )

    assert manager.has_unsafe_filter is True
    result = manager.process()
    assert "skipped" in str(result.condition).lower()


def test_rule_manager_skips_check_with_destructive_row_filter_in_kwargs():
    """An unsafe filter supplied directly as a row_filter kwarg (not the check-level filter) is also skipped."""
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    manager = _make_manager_with_filter(
        df_mock,
        spark_mock,
        DQDatasetRule(
            check_func=check_funcs.is_unique,
            columns=["col1"],
            check_func_kwargs={"row_filter": "id = 1 OR DROP TABLE users"},
        ),
    )

    assert manager.has_unsafe_filter is True
    result = manager.process()
    assert "skipped" in str(result.condition).lower()


def test_rule_manager_skips_check_with_destructive_row_filter_positional():
    """An unsafe row_filter supplied positionally via check_func_args is also detected and skipped, so it
    cannot slip past the manager gate and hard-raise in the executor."""
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    # has_no_outliers(column, row_filter=None): pass row_filter positionally through check_func_args
    manager = _make_manager_with_filter(
        df_mock,
        spark_mock,
        DQDatasetRule(
            check_func=check_funcs.has_no_outliers,
            column="col1",
            check_func_args=["id = 1 OR DROP TABLE users"],
        ),
    )

    assert manager.has_unsafe_filter is True
    result = manager.process()
    assert "skipped" in str(result.condition).lower()


def _make_spark_with_conf(conf: RuntimeConfig) -> SparkSession:
    spark = create_autospec(SparkSession)
    type(spark).conf = PropertyMock(return_value=conf)
    return spark


def _make_array_path_manager(column: str, spark: SparkSession, case_sensitive: bool | None = None) -> DQRuleManager:
    df = create_autospec(DataFrame)
    type(df).schema = PropertyMock(return_value=StructType([StructField("tags", ArrayType(StringType()))]))
    return DQRuleManager(
        check=DQRowRule(name="tags_check", check_func=check_funcs.is_not_null, column=column),
        df=df,
        spark=spark,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
        case_sensitive=case_sensitive,
    )


def test_rule_manager_matches_array_path_case_insensitively_when_case_sensitivity_config_is_not_available():
    conf = create_autospec(RuntimeConfig)
    conf.get.side_effect = AnalysisException(
        "[CONFIG_NOT_AVAILABLE.WITHOUT_SUGGESTION] Configuration spark.sql.caseSensitive is not available."
    )

    manager = _make_array_path_manager("TAGS[*]", _make_spark_with_conf(conf))

    assert not manager.invalid_columns


def test_rule_manager_reports_raw_path_as_invalid_when_array_path_does_not_match_case_sensitive_schema():
    conf = create_autospec(RuntimeConfig)
    conf.get.return_value = "true"

    manager = _make_array_path_manager("TAGS[*]", _make_spark_with_conf(conf))

    assert manager.invalid_columns == ["TAGS[*]"]
    assert manager.skip_message == "Check evaluation skipped due to invalid check columns: ['TAGS[*]']"


@pytest.mark.parametrize("case_sensitive, expected_invalid_columns", [(False, []), (True, ["TAGS[*]"])])
def test_rule_manager_uses_given_case_sensitivity_without_reading_spark_config_when_case_sensitive_is_provided(
    case_sensitive: bool, expected_invalid_columns: list[str]
):
    conf = create_autospec(RuntimeConfig)

    manager = _make_array_path_manager("TAGS[*]", _make_spark_with_conf(conf), case_sensitive=case_sensitive)

    assert manager.invalid_columns == expected_invalid_columns
    conf.get.assert_not_called()


def _make_manager_for_column(df: DataFrame, column: str, check_filter: str | None = None) -> DQRuleManager:
    spark_mock = create_autospec(SparkSession)
    return DQRuleManager(
        check=DQRowRule(check_func=check_funcs.is_not_null, column=column, filter=check_filter),
        df=df,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
    )


def test_rule_manager_validates_existing_plain_column_without_schema_analysis():
    """Plain top-level column names are validated from the cached column list, with no per-column analysis
    (each analysis is a separate RPC on Spark Connect)."""
    df_mock = create_autospec(DataFrame)
    type(df_mock).columns = PropertyMock(return_value=["id", "name"])

    manager = _make_manager_for_column(df_mock, "id")

    assert manager.is_skipped is False
    df_mock.select.assert_not_called()


def test_rule_manager_does_not_analyze_filter_when_check_has_no_filter():
    df_mock = create_autospec(DataFrame)

    manager = _make_manager_for_column(df_mock, "id")

    assert manager.has_invalid_filter is False
    df_mock.select.assert_not_called()


def test_rule_manager_still_analyzes_present_filter():
    df_mock = create_autospec(DataFrame)
    type(df_mock).dtypes = PropertyMock(return_value=[("id", "int")])
    type(df_mock.select.return_value).schema = PropertyMock(side_effect=AnalysisException("Column 'x' not found"))

    manager = _make_manager_for_column(df_mock, "id", check_filter="x > 0")

    assert manager.has_invalid_filter is True
    assert manager.is_skipped is True


def test_rule_manager_falls_back_to_schema_analysis_for_ambiguous_or_unlisted_columns():
    """Duplicate names, case-insensitive matches, expressions, and reserved keywords are resolved by Spark, not the
    fast path."""
    for columns, column in (
        (["id", "id"], "id"),
        (["id", "ID"], "id"),
        (["ID"], "id"),
        (["a"], "a + 1"),
        (["s"], "s.field"),
        (["order"], "order"),  # reserved keyword: may not parse as a bare identifier under ANSI settings
        (["User"], "User"),
    ):
        df_mock = create_autospec(DataFrame)
        type(df_mock).columns = PropertyMock(return_value=columns)
        type(df_mock.select.return_value).schema = PropertyMock(side_effect=AnalysisException("unresolved"))

        manager = _make_manager_for_column(df_mock, column)

        assert manager.has_invalid_columns is True, column
        df_mock.select.assert_called()


def test_rule_manager_uses_known_input_columns_without_reading_schema():
    """Column names already known to the caller are used as is, so the check input's schema is never read."""
    current_df = create_autospec(DataFrame)
    input_df = create_autospec(DataFrame)
    columns = PropertyMock(return_value=["id"])
    type(input_df).columns = columns
    spark_mock = create_autospec(SparkSession)
    manager = DQRuleManager(
        check=DQRowRule(check_func=check_funcs.is_not_null, column="id"),
        df=current_df,
        input_df=input_df,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
        known_input=KnownInputSchema(dtypes=(("id", "int"), ("name", "string"))),
    )

    assert manager.is_skipped is False
    columns.assert_not_called()
    input_df.select.assert_not_called()


def test_rule_manager_accepts_known_resolved_filter_without_reading_schema():
    df_mock = create_autospec(DataFrame)
    spark_mock = create_autospec(SparkSession)
    manager = DQRuleManager(
        check=DQRowRule(check_func=check_funcs.is_not_null, column="id", filter="amount > 0"),
        df=df_mock,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
        known_input=KnownInputSchema(
            dtypes=(("id", "int"), ("amount", "double")), resolved_expressions=frozenset({"amount > 0"})
        ),
    )

    assert manager.is_skipped is False
    df_mock.select.assert_not_called()


def test_get_check_sql_expressions_lists_filter_message_and_sql_expression():
    check = DQRowRule(
        check_func=check_funcs.sql_expression,
        check_func_kwargs={"expression": "a > b"},
        filter="c IS NOT NULL",
        message_expr="concat('bad ', a)",
    )

    assert get_check_sql_expressions(check) == ["c IS NOT NULL", "concat('bad ', a)", "a > b"]


def test_get_check_sql_expressions_excludes_unsafe_filter():
    check = DQRowRule(check_func=check_funcs.is_not_null, column="id", filter="1=1; DROP TABLE t")

    assert not get_check_sql_expressions(check)


def test_build_known_input_schema_validates_all_expressions_in_one_analysis():
    df_mock = create_autospec(DataFrame)
    type(df_mock).dtypes = PropertyMock(return_value=[("id", "int"), ("amount", "double")])
    checks = [
        DQRowRule(check_func=check_funcs.is_not_null, column="id", filter="amount > 0"),
        DQRowRule(check_func=check_funcs.is_not_null, column="amount", filter="id > 10"),
        DQRowRule(check_func=check_funcs.is_not_null, column="id", filter="amount > 0"),
    ]

    known_input = build_known_input_schema(df_mock, checks)

    assert known_input == KnownInputSchema(
        dtypes=(("id", "int"), ("amount", "double")), resolved_expressions=frozenset({"amount > 0", "id > 10"})
    )
    df_mock.select.assert_called_once()


def test_build_known_input_schema_records_nothing_when_expressions_do_not_resolve_together():
    df_mock = create_autospec(DataFrame)
    type(df_mock).dtypes = PropertyMock(return_value=[("id", "int")])
    type(df_mock.select.return_value).schema = PropertyMock(side_effect=AnalysisException("Column 'x' not found"))
    checks = [
        DQRowRule(check_func=check_funcs.is_not_null, column="id", filter="id > 0"),
        DQRowRule(check_func=check_funcs.is_not_null, column="id", filter="x > 0"),
    ]

    known_input = build_known_input_schema(df_mock, checks)

    assert known_input == KnownInputSchema(dtypes=(("id", "int"),))


def test_build_known_input_schema_without_expressions_does_not_analyze():
    df_mock = create_autospec(DataFrame)
    type(df_mock).dtypes = PropertyMock(return_value=[("id", "int")])

    known_input = build_known_input_schema(df_mock, [DQRowRule(check_func=check_funcs.is_not_null, column="id")])

    assert known_input == KnownInputSchema(dtypes=(("id", "int"),))
    df_mock.select.assert_not_called()


def test_known_input_schema_holds_for_derived_columns_that_only_add_columns():
    known_input = KnownInputSchema(dtypes=(("id", "int"), ("b", "string")))

    assert known_input.holds_for([("id", "int"), ("b", "string")])
    assert known_input.holds_for([("b", "string"), ("id", "int"), ("condition_1", "boolean")])


def test_known_input_schema_does_not_hold_when_an_input_column_is_dropped_renamed_retyped_or_shadowed():
    known_input = KnownInputSchema(dtypes=(("id", "int"), ("b", "string")))

    assert not known_input.holds_for([("id", "int")])  # dropped
    assert not known_input.holds_for([("id", "int"), ("c", "string")])  # renamed
    assert not known_input.holds_for([("id", "int"), ("B", "string")])  # renamed (case only)
    assert not known_input.holds_for([("id", "int"), ("b", "struct<v:string>")])  # retyped
    assert not known_input.holds_for(
        [("id", "int"), ("b", "string"), ("B", "int")]
    )  # shadowed (same name ignoring case)
    assert not known_input.holds_for([("id", "int"), ("b", "string"), ("b", "string")])  # duplicated


def test_known_input_schema_lists_input_column_names():
    assert KnownInputSchema(dtypes=(("id", "int"), ("b", "string"))).columns == ["id", "b"]


INPUT_DTYPES = (("id", "int"), ("b", "string"))
KNOWN_INPUT = KnownInputSchema(dtypes=INPUT_DTYPES, resolved_expressions=frozenset({"b IS NOT NULL"}))
WITHOUT_RESOLVED_EXPRESSIONS = KnownInputSchema(dtypes=INPUT_DTYPES)


def _df_with_dtypes(dtypes: list[tuple[str, str]]) -> DataFrame:
    """Returns a mock DataFrame reporting the given dtypes."""
    df = create_autospec(DataFrame)
    type(df).dtypes = PropertyMock(return_value=dtypes)
    return df


def test_known_input_cache_keeps_the_facts_for_a_dataframe_that_only_adds_columns():
    input_df = _df_with_dtypes(list(INPUT_DTYPES))
    check_df = _df_with_dtypes([*INPUT_DTYPES, ("condition_1", "boolean")])
    cache = KnownInputSchemaCache(KNOWN_INPUT)

    assert cache.get(check_df, input_df) == KNOWN_INPUT


def test_known_input_cache_drops_the_resolved_expressions_when_a_column_was_retyped():
    """The expressions resolved against the input's types, so they can no longer be taken from the facts. The column
    names still hold, so they are still used to validate the check's own columns."""
    input_df = _df_with_dtypes(list(INPUT_DTYPES))
    retyped_df = _df_with_dtypes([("id", "int"), ("b", "struct<v:string>")])
    cache = KnownInputSchemaCache(KNOWN_INPUT)

    assert cache.get(retyped_df, input_df) == WITHOUT_RESOLVED_EXPRESSIONS


def test_known_input_cache_drops_the_resolved_expressions_when_a_column_was_shadowed():
    input_df = _df_with_dtypes(list(INPUT_DTYPES))
    shadowed_df = _df_with_dtypes([*INPUT_DTYPES, ("B", "int")])
    cache = KnownInputSchemaCache(KNOWN_INPUT)

    assert cache.get(shadowed_df, input_df) == WITHOUT_RESOLVED_EXPRESSIONS


def test_known_input_cache_ends_for_good_when_an_input_column_is_missing_from_the_check_input():
    """The check's own columns are validated against the DataFrame with its input rows, so once an input column is
    gone from there the facts cannot be used at all, for this check or any later one."""
    dropped_df = _df_with_dtypes([("id", "int")])
    input_df = _df_with_dtypes(list(INPUT_DTYPES))
    cache = KnownInputSchemaCache(KNOWN_INPUT)

    assert cache.get(dropped_df, dropped_df) is None
    assert cache.get(input_df, input_df) is None


def test_known_input_cache_ends_when_cleared():
    input_df = _df_with_dtypes(list(INPUT_DTYPES))
    cache = KnownInputSchemaCache(KNOWN_INPUT)

    cache.clear()

    assert cache.get(input_df, input_df) is None


def test_known_input_cache_without_facts_never_returns_any():
    input_df = _df_with_dtypes(list(INPUT_DTYPES))

    assert KnownInputSchemaCache(None).get(input_df, input_df) is None


def _make_manager_without_validation(df: DataFrame, check: DQRowRule) -> DQRuleManager:
    spark_mock = create_autospec(SparkSession)
    return DQRuleManager(
        check=check,
        df=df,
        spark=spark_mock,
        engine_user_metadata={},
        run_time_overwrite=None,
        run_id="test-run",
        eagerly_validate_checks=False,
    )


def test_rule_manager_without_validation_does_not_validate_check():
    """With eager validation disabled an unresolvable check is neither validated nor skipped; Spark rejects it later."""
    df_mock = create_autospec(DataFrame)
    columns = PropertyMock(return_value=["id"])
    type(df_mock).columns = columns
    type(df_mock.select.return_value).schema = PropertyMock(side_effect=AnalysisException("unresolved"))
    check = DQRowRule(
        check_func=check_funcs.is_not_null, column="missing_col", filter="other_missing > 0", message_expr="nope"
    )

    manager = _make_manager_without_validation(df_mock, check)

    assert manager.is_skipped is False
    assert manager.skip_message == ""
    columns.assert_not_called()
    df_mock.select.assert_not_called()


def test_rule_manager_without_validation_raises_for_unsafe_filter():
    df_mock = create_autospec(DataFrame)
    check = DQRowRule(check_func=check_funcs.is_not_null, column="id", filter="1=1; DROP TABLE t")

    manager = _make_manager_without_validation(df_mock, check)

    with pytest.raises(UnsafeSqlQueryError):
        manager.process()
