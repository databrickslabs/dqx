from databricks.labs.dqx.engine import DQEngine
from datetime import datetime, timezone
from databricks.labs.dqx.rule import DQRowRule, DQDatasetRule, DQForEachColRule
from databricks.labs.dqx.config import ExtraParams
import pytest
import pyspark.sql.functions as F
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.geo import check_funcs as geo_check_funcs
from tests.perf.conftest import DEFAULT_ROWS, DISTRIBUTION_VALUE_COUNT

RUN_TIME = datetime(2025, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc)
RUN_ID = "2f9120cf-e9f2-446a-8278-12d508b00639"
EXTRA_PARAMS = ExtraParams(run_time_overwrite=RUN_TIME.isoformat(), run_id_overwrite=RUN_ID)
EXPECTED_ROWS = DEFAULT_ROWS


def test_benchmark_apply_checks_all_row_checks(benchmark, ws, all_row_checks, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checked_df = dq_engine.apply_checks_by_metadata(generated_df, all_row_checks)
    actual_count = benchmark(lambda: checked_df.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_apply_checks_all_dataset_checks(benchmark, ws, all_dataset_checks, generated_df, make_ref_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    refs_df = {"ref_df_key": make_ref_df}
    checked_df = dq_engine.apply_checks_by_metadata(generated_df, all_dataset_checks, ref_dfs=refs_df)
    actual_count = benchmark(lambda: checked_df.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3", "col4", "col5", "col6", "col7", "col8"])
@pytest.mark.benchmark(group="test_benchmark_is_not_null_and_not_empty")
def test_benchmark_is_not_null_and_not_empty(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_null_or_empty",
            criticality="warn",
            check_func=check_funcs.is_not_null_and_not_empty,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_null_and_not_empty")
def test_benchmark_foreach_is_not_null_and_not_empty(benchmark, ws, generated_string_df):
    columns, df, n_rows = generated_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_not_null_and_not_empty,
            columns=columns,
            criticality="error",
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3", "col4", "col5", "col6", "col7", "col8"])
@pytest.mark.benchmark(group="test_benchmark_is_not_empty")
def test_benchmark_is_not_empty(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_not_empty",
            criticality="warn",
            check_func=check_funcs.is_not_empty,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_empty")
def test_benchmark_foreach_is_not_empty(benchmark, ws, generated_string_df):
    columns, df, n_rows = generated_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_not_empty,
            columns=columns,
            criticality="error",
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3", "col4", "col5", "col6", "col7", "col8"])
@pytest.mark.benchmark(group="test_benchmark_is_not_null")
def test_benchmark_is_not_null(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_not_null",
            criticality="warn",
            check_func=check_funcs.is_not_null,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5, "percentNulls": 0.20}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_null")
def test_benchmark_foreach_is_not_null(benchmark, ws, generated_string_df):
    columns, df, n_rows = generated_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_not_null,
            columns=columns,
            criticality="error",
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3", "col4", "col5", "col6", "col7", "col8"])
@pytest.mark.benchmark(group="test_benchmark_is_null")
def test_benchmark_is_null(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_null",
            criticality="warn",
            check_func=check_funcs.is_null,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5, "percentNulls": 0.20}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_null")
def test_benchmark_foreach_is_null(benchmark, ws, generated_string_df):
    columns, df, n_rows = generated_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_null,
            columns=columns,
            criticality="error",
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3", "col4", "col5", "col6", "col7", "col8"])
@pytest.mark.benchmark(group="test_benchmark_is_empty")
def test_benchmark_is_empty(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_empty",
            criticality="warn",
            check_func=check_funcs.is_empty,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_empty")
def test_benchmark_foreach_is_empty(benchmark, ws, generated_string_df):
    columns, df, n_rows = generated_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_empty,
            columns=columns,
            criticality="error",
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3", "col4", "col5", "col6", "col7", "col8"])
@pytest.mark.benchmark(group="test_benchmark_is_null_or_empty")
def test_benchmark_is_null_or_empty(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_null_or_empty",
            criticality="warn",
            check_func=check_funcs.is_null_or_empty,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_null_or_empty")
def test_benchmark_foreach_is_null_or_empty(benchmark, ws, generated_string_df):
    columns, df, n_rows = generated_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_null_or_empty,
            columns=columns,
            criticality="error",
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3"])
@pytest.mark.benchmark(group="test_benchmark_is_not_null_and_is_in_list")
def test_benchmark_is_not_null_and_is_in_list(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_not_null_and_is_in_list",
            criticality="warn",
            check_func=check_funcs.is_not_null_and_is_in_list,
            check_func_kwargs={"allowed": [1, 2, 3, 5, 6, 7, 8, 9, 10]},
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_null_and_is_in_list")
def test_benchmark_foreach_is_not_null_and_is_in_list(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_not_null_and_is_in_list,
            columns=columns,
            criticality="warn",
            check_func_kwargs={"allowed": [1, 2, 3, 5, 6, 7, 8, 9, 10]},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3"])
@pytest.mark.benchmark(group="test_benchmark_is_in_list")
def test_benchmark_is_in_list(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_in_list",
            criticality="warn",
            check_func=check_funcs.is_in_list,
            check_func_kwargs={"allowed": [1, 2, 3, 5, 6, 7, 8, 9, 10]},
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_in_list")
def test_benchmark_foreach_is_in_list(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_in_list,
            columns=columns,
            criticality="warn",
            check_func_kwargs={"allowed": [1, 2, 3, 5, 6, 7, 8, 9, 10]},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3"])
@pytest.mark.benchmark(group="test_benchmark_is_not_in_list")
def test_benchmark_is_not_in_list(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_not_in_list",
            criticality="warn",
            check_func=check_funcs.is_not_in_list,
            check_func_kwargs={"forbidden": [1, 2, 3, 5, 6, 7, 8, 9, 10]},
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_in_list")
def test_benchmark_foreach_is_not_in_list(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_not_in_list,
            columns=columns,
            criticality="warn",
            check_func_kwargs={"forbidden": [1, 2, 3, 5, 6, 7, 8, 9, 10]},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize("column", ["col1", "col2", "col3", "col5", "col6"])
@pytest.mark.benchmark(group="test_benchmark_sql_expression")
def test_benchmark_sql_expression(benchmark, ws, generated_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_sql_expression",
            criticality="warn",
            check_func=check_funcs.sql_expression,
            check_func_kwargs={"expression": f"{column} not like \"val%\""},
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_sql_expression")
def test_benchmark_foreach_sql_expression(benchmark, ws, generated_string_df):
    columns, df, n_rows = generated_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = []
    for col in columns:
        checks.extend(
            DQForEachColRule(
                check_func=check_funcs.sql_expression,
                columns=[col],
                criticality="warn",
                check_func_kwargs={"expression": f"{col} NOT LIKE 'val%'"},
            ).get_rules()
        )
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_older_than_col2_for_n_days(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_older_than_col2_for_n_days,
            check_func_kwargs={"column1": "col5", "column2": "col5", "days": 1},
            user_metadata={"tag1": "value4"},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_date_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 2}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_older_than_col2_for_n_days")
def test_benchmark_foreach_is_older_than_col2_for_n_days(benchmark, ws, generated_date_df):
    columns, df, n_rows = generated_date_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_older_than_col2_for_n_days,
            columns=columns,
            check_func_kwargs={"column1": "col1", "column2": "col2", "days": 1},
            user_metadata={"tag2": "value5"},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_older_than_n_days(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_older_than_n_days,
            column="col5",
            check_func_kwargs={"days": 1},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_date_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 1}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_older_than_n_days")
def test_benchmark_foreach_is_older_than_n_days(benchmark, ws, generated_date_df):
    columns, df, n_rows = generated_date_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_older_than_n_days,
            columns=columns,
            check_func_kwargs={"days": 1},
            user_metadata={"tag2": "value5"},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_not_in_future(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_not_in_future,
            column="col6",
            check_func_kwargs={"offset": 10000},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_timestamp_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 1}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_in_future")
def test_benchmark_foreach_is_not_in_future(benchmark, ws, generated_timestamp_df):
    columns, df, n_rows = generated_timestamp_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_not_in_future,
            columns=columns,
            check_func_kwargs={"offset": 10000},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_not_in_near_future(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_not_in_near_future,
            column="col6",
            check_func_kwargs={"offset": 10000},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_timestamp_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 1}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_in_near_future")
def test_benchmark_foreach_is_not_in_near_future(benchmark, ws, generated_timestamp_df):
    columns, df, n_rows = generated_timestamp_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_not_in_near_future,
            columns=columns,
            check_func_kwargs={"offset": 10000},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_equal_to(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_equal_to,
            column="col1",
            check_func_kwargs={"value": 1},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_equal_to")
def test_benchmark_foreach_is_equal_to(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_equal_to,
            columns=columns,
            check_func_kwargs={"value": 1},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_not_equal_to(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_not_equal_to,
            column="col1",
            check_func_kwargs={"value": 1},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_equal_to")
def test_benchmark_foreach_is_not_equal_to(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_not_equal_to,
            columns=columns,
            check_func_kwargs={"value": 1},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_not_less_than(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_not_less_than,
            column="col6",
            check_func_kwargs={"limit": datetime(2025, 1, 1, 1, 0, 0)},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_less_than")
def test_benchmark_foreach_is_not_less_than(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_not_less_than,
            columns=columns,
            check_func_kwargs={"limit": 1000},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_not_greater_than(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_not_greater_than,
            column="col5",
            check_func_kwargs={"limit": datetime(2025, 8, 19).date()},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_greater_than")
def test_benchmark_foreach_is_not_greater_than(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_not_greater_than,
            columns=columns,
            check_func_kwargs={"limit": 1000},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_greater_than(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_greater_than,
            column="col6",
            check_func_kwargs={"limit": datetime(2025, 1, 1, 1, 0, 0)},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_less_than(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_less_than,
            column="col5",
            check_func_kwargs={"limit": datetime(2025, 8, 19).date()},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_has_num_decimal_places(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.has_num_decimal_places,
            column="col2",
            check_func_kwargs={"limit": 2},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_in_range(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_in_range,
            column="col1",
            check_func_kwargs={"min_limit": 5, "max_limit": 100_000},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_in_range")
def test_benchmark_foreach_is_in_range(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_in_range,
            columns=columns,
            check_func_kwargs={"min_limit": 5, "max_limit": 100_000},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_not_in_range(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_not_in_range,
            column="col2",
            check_func_kwargs={"min_limit": 1_000_000, "max_limit": 1_000_000},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_in_range")
def test_benchmark_foreach_is_not_in_range(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_not_in_range,
            columns=columns,
            check_func_kwargs={"min_limit": 1_000_000, "max_limit": 1_000_000},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_regex_match(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.regex_match,
            column="col2",
            check_func_kwargs={"regex": "[0-9]+", "negate": False},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_regex_match")
def test_benchmark_foreach_regex_match(benchmark, ws, generated_string_df):
    columns, df, n_rows = generated_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.regex_match,
            columns=columns,
            check_func_kwargs={"regex": "[0-9]+", "negate": False},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_not_null_and_not_empty_array(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_not_null_and_not_empty_array,
            column="col4",
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_array_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5, "array_length": 2}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}_array_length_{param['array_length']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_null_and_not_empty_array")
def test_benchmark_foreach_is_not_null_and_not_empty_array(benchmark, ws, generated_array_string_df):
    columns, df, n_rows = generated_array_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_not_null_and_not_empty_array,
            columns=columns,
            check_func_kwargs={},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_valid_date(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_valid_date,
            column="col5",
            check_func_kwargs={"date_format": "yyyy-MM-dd"},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_date_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_valid_date")
def test_benchmark_foreach_is_valid_date(benchmark, ws, generated_date_df):
    columns, df, n_rows = generated_date_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_valid_date,
            columns=columns,
            check_func_kwargs={"date_format": "yyyy-MM-dd"},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_valid_timestamp(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_valid_timestamp,
            column="col6",
            check_func_kwargs={"timestamp_format": "yyyy-MM-dd HH:mm:ss"},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_timestamp_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_valid_timestamp")
def test_benchmark_foreach_is_valid_timestamp(benchmark, ws, generated_timestamp_df):
    columns, df, n_rows = generated_timestamp_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_valid_timestamp,
            columns=columns,
            check_func_kwargs={"timestamp_format": "yyyy-MM-dd HH:mm:ss"},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_data_fresh(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_data_fresh,
            column="col5",
            check_func_kwargs={"max_age_minutes": 1440},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_data_fresh")
def test_benchmark_foreach_is_data_fresh(benchmark, ws, generated_string_df):
    columns, df, n_rows = generated_string_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.is_data_fresh,
            columns=columns,
            check_func_kwargs={"max_age_minutes": 1440},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


def test_benchmark_is_unique(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            filter="col2 > 1 or col2 is null",
            check_func=check_funcs.is_unique,
            columns=["col1", "col2"],
            check_func_kwargs={"nulls_distinct": False},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_unique")
def test_benchmark_foreach_is_unique(benchmark, ws, generated_string_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    columns, df, n_rows = generated_string_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_unique,
            criticality="warn",
            columns=[[col] for col in columns],
            check_func_kwargs={"nulls_distinct": False},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_foreign_key(benchmark, ws, generated_df, make_ref_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.foreign_key,
            columns=["col1", "col2"],
            check_func_kwargs={
                "ref_columns": ["ref_col1", "ref_col2"],
                "ref_df_name": "ref_df",
            },
        ),
    ]
    ref_dfs = {"ref_df": make_ref_df}
    checked = dq_engine.apply_checks(generated_df, checks, ref_dfs=ref_dfs)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_foreign_key")
def test_benchmark_foreach_foreign_key(benchmark, ws, generated_string_df, make_ref_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    columns, df, n_rows = generated_string_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.foreign_key,
            criticality="warn",
            columns=[[col] for col in columns],
            check_func_kwargs={
                "ref_columns": ["ref_col1"],
                "ref_df_name": "ref_df",
            },
        ).get_rules()
    ]
    ref_dfs = {"ref_df": make_ref_df}
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks, ref_dfs=ref_dfs).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_sql_query(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    query = "SELECT col2, SUM(col1) > 1 AS condition FROM {{input_view}} GROUP BY col2"

    checks = [
        DQDatasetRule(
            criticality="error",
            check_func=check_funcs.sql_query,
            check_func_kwargs={
                "query": query,
                "merge_columns": ["col2"],
                "condition_column": "condition",
                "negate": True,
            },
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_many_independent_sql_queries(benchmark, ws, generated_df):
    # Independent queries read the untouched input, so the plan grows linearly rather than doubling with each check.
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            name=f"sql_query_{index}",
            criticality="error",
            check_func=check_funcs.sql_query,
            check_func_kwargs={
                "query": f"SELECT col2, SUM(col1) > {index} AS condition FROM {{{{input_view}}}} GROUP BY col2",
                "merge_columns": ["col2"],
                "condition_column": "condition",
                "negate": True,
            },
        )
        for index in range(10)
    ]
    actual_count = benchmark(lambda: dq_engine.apply_checks(generated_df, checks).count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_sql_query")
def test_benchmark_foreach_sql_query(benchmark, ws, generated_integer_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    query = "SELECT col2, SUM(col1) > 1 AS condition FROM {{input_view}} GROUP BY col2"
    columns, df, n_rows = generated_integer_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.sql_query,
            criticality="warn",
            columns=columns,
            check_func_kwargs={
                "query": query,
                "merge_columns": ["col2"],
                "condition_column": "condition",
                "negate": True,
            },
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_aggr_not_greater_than(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="error",
            check_func=check_funcs.is_aggr_not_greater_than,
            column="col1",
            check_func_kwargs={"aggr_type": "count", "limit": 10},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_aggr_not_greater_than")
def test_benchmark_foreach_is_aggr_not_greater_than(benchmark, ws, generated_integer_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    columns, df, n_rows = generated_integer_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_aggr_not_greater_than,
            criticality="warn",
            columns=columns,
            check_func_kwargs={"aggr_type": "count", "limit": 10},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_aggr_not_less_than(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="error",
            check_func=check_funcs.is_aggr_not_less_than,
            column="col2",
            check_func_kwargs={"aggr_type": "count", "limit": 1},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_aggr_not_less_than")
def test_benchmark_foreach_is_aggr_not_less_than(benchmark, ws, generated_integer_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    columns, df, n_rows = generated_integer_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_aggr_not_less_than,
            criticality="warn",
            columns=columns,
            check_func_kwargs={"aggr_type": "count", "limit": 1},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_aggr_equal(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="error",
            check_func=check_funcs.is_aggr_equal,
            column="col2",
            check_func_kwargs={"aggr_type": "avg", "limit": 10.0},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_aggr_equal")
def test_benchmark_foreach_is_aggr_equal(benchmark, ws, generated_integer_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    columns, df, n_rows = generated_integer_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_aggr_equal,
            criticality="warn",
            columns=columns,
            check_func_kwargs={"aggr_type": "avg", "limit": 10.0},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_aggr_not_equal(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="error",
            check_func=check_funcs.is_aggr_not_equal,
            column="col2",
            check_func_kwargs={"aggr_type": "avg", "limit": 10.0},
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_aggr_not_equal")
def test_benchmark_foreach_is_aggr_not_equal(benchmark, ws, generated_integer_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    columns, df, n_rows = generated_integer_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_aggr_not_equal,
            criticality="warn",
            columns=columns,
            check_func_kwargs={"aggr_type": "avg", "limit": 10.0},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize("raise_on_duplicate_keys", [False, True], ids=["lazy_pairing", "strict"])
def test_benchmark_compare_datasets(benchmark, ws, generated_df, make_ref_df, raise_on_duplicate_keys):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.compare_datasets,
            columns=["col1", "col2"],
            check_func_kwargs={
                "ref_columns": ["ref_col1", "ref_col2"],
                "ref_df_name": "ref_df",
                "raise_on_duplicate_keys": raise_on_duplicate_keys,
            },
        ),
    ]
    refs_df = {"ref_df": make_ref_df}
    actual_count = benchmark(lambda: dq_engine.apply_checks(generated_df, checks, refs_df).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_compare_datasets_filtered(benchmark, ws, generated_df, make_ref_df):
    # Exercises the filtered exact-value pairing path: the check `filter` is pushed down as `row_filter`,
    # routing duplicate-key groups through _add_exact_value_pairing_columns (two value-group aggregations,
    # two count joins, and exact/residual/in-scope ranking windows) instead of the plain positional pairing
    # measured by test_benchmark_compare_datasets[lazy_pairing]. col1/col2 keys are heavily duplicated at
    # 100M rows, so the extra machinery does real work.
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.compare_datasets,
            columns=["col1", "col2"],
            filter="col3 > 0",
            check_func_kwargs={
                "ref_columns": ["ref_col1", "ref_col2"],
                "ref_df_name": "ref_df",
            },
        ),
    ]
    refs_df = {"ref_df": make_ref_df}
    actual_count = benchmark(lambda: dq_engine.apply_checks(generated_df, checks, refs_df).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_aggr_matches_dataset(benchmark, ws, generated_df, make_ref_df):
    """Benchmark dataset-wide row-count comparison against a reference DataFrame (crossJoin path)."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.aggr_matches_dataset,
            column="*",
            check_func_kwargs={
                "aggr_type": "count",
                "ref_df_name": "ref_df",
            },
        ),
    ]
    refs_df = {"ref_df": make_ref_df}
    checked = dq_engine.apply_checks(generated_df, checks, refs_df)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_aggr_matches_dataset_count_distinct_with_group_by(benchmark, ws, generated_df, make_ref_df):
    """Benchmark count_distinct with group_by (window-incompatible aggregate -> two-stage groupBy + join)."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.aggr_matches_dataset,
            column="col2",
            check_func_kwargs={
                "aggr_type": "count_distinct",
                "group_by": ["col3"],
                "ref_column": "ref_col2",
                "ref_group_by": ["ref_col3"],
                "ref_df_name": "ref_df",
            },
        ),
    ]
    refs_df = {"ref_df": make_ref_df}
    checked = dq_engine.apply_checks(generated_df, checks, refs_df)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_compare_datasets")
def test_benchmark_foreach_compare_datasets(benchmark, ws, generated_integer_df, make_ref_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    columns, df, n_rows = generated_integer_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.compare_datasets,
            criticality="warn",
            columns=[[col] for col in columns],
            check_func_kwargs={
                "ref_columns": ["ref_col1"],
                "ref_df_name": "ref_df",
            },
        ).get_rules()
    ]
    refs_df = {"ref_df": make_ref_df}
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks, refs_df).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_data_fresh_per_time_window(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="error",
            check_func=check_funcs.is_data_fresh_per_time_window,
            column="col6",
            check_func_kwargs={"window_minutes": 1, "min_records_per_window": 1, "lookback_windows": 3},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_has_no_gaps_per_time_window(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="error",
            check_func=check_funcs.has_no_gaps_per_time_window,
            column="col6",
            check_func_kwargs={"window_minutes": 1440},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_timestamp_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_data_fresh_per_time_window")
def test_benchmark_foreach_is_data_fresh_per_time_window(benchmark, ws, generated_timestamp_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    columns, df, n_rows = generated_timestamp_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.is_data_fresh_per_time_window,
            criticality="warn",
            columns=columns,
            check_func_kwargs={"window_minutes": 1, "min_records_per_window": 1, "lookback_windows": 3},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_has_no_outliers(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.has_no_outliers,
            column="col2",
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_integer_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_is_not_greater_than")
def test_benchmark_foreach_has_no_outliers(benchmark, ws, generated_integer_df):
    columns, df, n_rows = generated_integer_df
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        *DQForEachColRule(
            criticality="error",
            check_func=check_funcs.has_no_outliers,
            columns=columns,
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    result = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert result == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_ipv4_standard",
        "col2_ipv4_with_leading_zeros",
        "col3_ipv4_partial",
        "col4_ipv4_mixed",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_ipv4_address")
def test_benchmark_is_valid_ipv4_address(benchmark, ws, generated_ipv4_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_ipv4_address",
            criticality="warn",
            check_func=check_funcs.is_valid_ipv4_address,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_ipv4_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_ipv4_standard",
        "col2_ipv4_with_leading_zeros",
        "col3_ipv4_partial",
        "col4_ipv4_mixed",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_ipv4_address_in_cidr")
def test_benchmark_is_ipv4_address_in_cidr(benchmark, ws, generated_ipv4_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_ipv4_address_in_cidr,
            column=column,
            check_func_kwargs={"cidr_block": "192.168.0.0/24"},
        )
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_ipv4_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_ipv6_u_upper",
        "col2_ipv6_u_lower",
        "col3_ipv6_c_min1",
        "col4_ipv6_c_r3",
        "col5_ipv6_c_l3",
        "col6_ipv6_c_mid1",
        "col7_ipv6_c_mid4",
        "col8_ipv6_u_prefix",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_ipv6_address")
def test_benchmark_is_valid_ipv6_address(benchmark, ws, generated_ipv6_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_ipv6_address",
            criticality="warn",
            check_func=check_funcs.is_valid_ipv6_address,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_ipv6_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_ipv6_u_upper",
        "col2_ipv6_u_lower",
        "col3_ipv6_c_min1",
        "col4_ipv6_c_r3",
        "col5_ipv6_c_l3",
        "col6_ipv6_c_mid1",
        "col7_ipv6_c_mid4",
        "col8_ipv6_u_prefix",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_ipv6_address_in_cidr")
def test_benchmark_is_ipv6_address_in_cidr(benchmark, ws, generated_ipv6_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_ipv6_address_in_cidr,
            column=column,
            check_func_kwargs={"cidr_block": "2001:0db8:85a3:0000:0000:8a2e:0370:7334/128"},
        )
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_ipv6_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_latitude(benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_latitude,
            column="point_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_longitude(benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_longitude,
            column="point_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_geometry(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_geometry,
            column="point_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_geography(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_geography,
            column="point_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_point(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_point,
            column="point_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_linestring(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_linestring,
            column="linestring_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_polygon(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_polygon,
            column="polygon_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_multipoint(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_multipoint,
            column="multipoint_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_multilinestring(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_multilinestring,
            column="multilinestring_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_multipolygon(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_multipolygon,
            column="multipolygon_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_geometrycollection(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_geometrycollection,
            column="geometrycollection_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_ogc_valid(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_ogc_valid,
            column="point_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_non_empty_geometry(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_non_empty_geometry,
            column="point_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_not_null_island(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_not_null_island,
            column="point_geom",
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_has_dimension(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.has_dimension,
            column="polygon_geom",
            check_func_kwargs={"dimension": 2},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_has_x_coordinate_between(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.has_x_coordinate_between,
            column="polygon_geom",
            check_func_kwargs={"min_value": 0.0, "max_value": 10.0},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_has_y_coordinate_between(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.has_y_coordinate_between,
            column="polygon_geom",
            check_func_kwargs={"min_value": 0.0, "max_value": 10.0},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_area_not_greater_than(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_area_not_greater_than,
            column="polygon_geom",
            check_func_kwargs={"value": 1.0},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_area_not_less_than(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_area_not_less_than,
            column="polygon_geom",
            check_func_kwargs={"value": 1.0},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_area_equal_to(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_area_equal_to,
            column="polygon_geom",
            check_func_kwargs={"value": 1.0},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_area_not_equal_to(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_area_not_equal_to,
            column="polygon_geom",
            check_func_kwargs={"value": 1.0},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_num_points_not_greater_than(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_num_points_not_greater_than,
            column="polygon_geom",
            check_func_kwargs={"value": 1},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_num_points_not_less_than(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_num_points_not_less_than,
            column="polygon_geom",
            check_func_kwargs={"value": 1},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_num_points_equal_to(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_num_points_equal_to,
            column="polygon_geom",
            check_func_kwargs={"value": 1},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_num_points_not_equal_to(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=geo_check_funcs.is_num_points_not_equal_to,
            column="polygon_geom",
            check_func_kwargs={"value": 1},
        )
    ]
    checked = dq_engine.apply_checks(generated_geo_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_are_polygons_mutually_disjoint(skip_if_runtime_not_geo_compatible, benchmark, ws, generated_geo_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    geo_df_with_geom = generated_geo_df.withColumn("geom", F.col("polygon_geom"))
    checks = [
        DQDatasetRule(
            criticality="error",
            check_func=geo_check_funcs.are_polygons_mutually_disjoint,
            column="geom",
        )
    ]
    checked = dq_engine.apply_checks(geo_df_with_geom, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.benchmark(group="test_benchmark_has_valid_schema")
def test_benchmark_has_valid_schema(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.has_valid_schema,
            check_func_kwargs={"expected_schema": generated_df.schema},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "generated_string_df",
    [{"n_rows": DEFAULT_ROWS, "n_columns": 5}],
    indirect=True,
    ids=lambda param: f"n_rows_{param['n_rows']}_n_columns_{param['n_columns']}",
)
@pytest.mark.benchmark(group="test_benchmark_foreach_has_valid_schema")
def test_benchmark_foreach_has_valid_schema(benchmark, ws, generated_string_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    columns, df, n_rows = generated_string_df
    checks = [
        *DQForEachColRule(
            check_func=check_funcs.has_valid_schema,
            criticality="warn",
            columns=[[col] for col in columns],
            check_func_kwargs={"expected_schema": df.schema},
        ).get_rules()
    ]
    benchmark.group += f"_{n_rows}_rows_{len(columns)}_columns"
    actual_count = benchmark(lambda: dq_engine.apply_checks(df, checks).count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.benchmark(group="test_benchmark_is_valid_json")
def test_benchmark_is_valid_json(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.is_valid_json,
            column="col_json_str",
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.benchmark(group="test_benchmark_has_json_keys")
def test_benchmark_has_json_keys_require_at_least_one(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.has_json_keys,
            column="col_json_str",
            check_func_kwargs={"keys": ["key1", "key2"], "require_all": False},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.benchmark(group="test_benchmark_has_json_keys")
def test_benchmark_has_json_keys_require_all_true(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.has_json_keys,
            column="col_json_str",
            check_func_kwargs={"keys": ["key1", "key2"]},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.benchmark(group="test_benchmark_has_valid_json_schema")
def test_benchmark_has_valid_json_schema(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="error",
            check_func=check_funcs.has_valid_json_schema,
            column="col_json_str",
            check_func_kwargs={"schema": "STRUCT<key1: STRING, key2: STRING>"},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_aggr_count_distinct_with_group_by(benchmark, ws, generated_df):
    """Benchmark count_distinct with group_by (uses two-stage aggregation: groupBy + join)."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.is_aggr_not_greater_than,
            column="col2",
            check_func_kwargs={
                "aggr_type": "count_distinct",
                "group_by": ["col3"],
                "limit": 1000000,
            },
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_aggr_approx_count_distinct_with_group_by(benchmark, ws, generated_df):
    """Benchmark approx_count_distinct with group_by (uses window functions - should be faster)."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.is_aggr_not_greater_than,
            column="col2",
            check_func_kwargs={
                "aggr_type": "approx_count_distinct",
                "group_by": ["col3"],
                "limit": 1000000,
            },
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_aggr_count_distinct_no_group_by(benchmark, ws, generated_df):
    """Benchmark count_distinct without group_by (baseline - uses standard aggregation)."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.is_aggr_not_greater_than,
            column="col2",
            check_func_kwargs={
                "aggr_type": "count_distinct",
                "limit": 1000000,
            },
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_has_no_aggr_outliers(benchmark, ws, generated_df):
    """Benchmark rolling-window sigma outlier check on a time-series aggregate.

    Uses col6 (timestamp spanning 1900–2025 at 1-second intervals) bucketed by day,
    averaging col2 per day. With 100M rows and ~45k day-buckets the rolling-window
    aggregation exercises both the groupBy/Window path and the broadcast join back to
    every row in df.
    """
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.has_no_aggr_outliers,
            column="col2",
            check_func_kwargs={
                "time_column": "col6",
                "aggr_type": "avg",
                "time_interval": "day",
                "lookback_num_intervals": 14,
                "warmup_num_intervals": 7,
                "sigma": 3.0,
            },
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_geo_covers_precise(benchmark, ws, generated_df):
    """Benchmark `is_geo_covers`  precise version.

    Uses col_geo_point with point geometry to benchmark it against polygon geometry value with `precise=True`
    configuration to use ST_* family of functions.
    """
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="warn",
            check_func=geo_check_funcs.is_geo_covers,
            column="col_geo_point",
            check_func_kwargs={
                "reference_geometry": "POLYGON((4.73 52.28, 5.05 52.28, 5.05 52.43, 4.73 52.43, 4.73 52.28))",
                "precise": True,
                "convert_column": True,
                "convert_reference_geometry": True,
            },
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_geo_within_distance(benchmark, ws, generated_df):
    """Benchmark `is_geo_within_distance`.

    Uses col_geo_point against a reference point with a 1 km radius to benchmark the geodesic
    `st_distancespheroid` path.
    """
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="warn",
            check_func=geo_check_funcs.is_geo_within_distance,
            column="col_geo_point",
            check_func_kwargs={
                "reference_geometry": "POINT(4.90 52.37)",
                "distance": 1000,
                "convert_column": True,
                "convert_reference_geometry": True,
            },
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_geo_covers_approximate(benchmark, ws, generated_df):
    """Benchmark `is_geo_covers`  approximate version.

    Uses col_geo_point with point geometry to benchmark it against polygon geometry value with `precise=False`
    configuration to use H3 family of functions.
    """
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="warn",
            check_func=geo_check_funcs.is_geo_covers,
            column="col_geo_point",
            check_func_kwargs={
                "reference_geometry": "POLYGON((4.73 52.28, 5.05 52.28, 5.05 52.43, 4.73 52.43, 4.73 52.28))",
                "resolution": 7,
            },
        )
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_email_standard",
        "col2_email_with_quoted_local_part",
        "col3_email_with_ip_domain",
        "col4_email_with_multi_part_domain",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_email")
def test_benchmark_is_valid_email(benchmark, ws, generated_email_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_email_address",
            criticality="warn",
            check_func=check_funcs.is_valid_email,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_email_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_url_standard",
        "col2_url_with_path_and_query",
        "col3_url_with_userinfo_and_port",
        "col4_url_with_pct_encoding",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_url")
def test_benchmark_is_valid_url(benchmark, ws, generated_url_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_url",
            criticality="warn",
            check_func=check_funcs.is_valid_url,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_url_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "case, generated_string_df",
    [
        pytest.param(
            "upper",
            {"n_rows": DEFAULT_ROWS, "n_columns": 1, "template": "VALID UPPER CASE"},
            id="upper",
        ),
        pytest.param(
            "lower",
            {"n_rows": DEFAULT_ROWS, "n_columns": 1, "template": "valid lower case"},
            id="lower",
        ),
        pytest.param(
            "title",
            {"n_rows": DEFAULT_ROWS, "n_columns": 1, "template": "Notes From IEEE Meeting"},
            id="title",
        ),
        pytest.param(
            "sentence",
            {"n_rows": DEFAULT_ROWS, "n_columns": 1, "template": "First segment. Second segment."},
            id="sentence",
        ),
    ],
    indirect=["generated_string_df"],
)
@pytest.mark.benchmark(group="test_benchmark_has_valid_string_case")
def test_benchmark_has_valid_string_case(benchmark, ws, generated_string_df, case):
    columns, df, _ = generated_string_df
    column = columns[0]
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_has_invalid_{case}_string_case",
            criticality="warn",
            check_func=check_funcs.has_valid_string_case,
            column=column,
            check_func_kwargs={"case": case},
        ),
    ]
    benchmark.group += f" {case}"
    checked = dq_engine.apply_checks(df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_ssn_dashed",
        "col2_ssn_plain",
        "col3_ssn_valid_area",
        "col4_ssn_spaced",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_national_id")
def test_benchmark_is_valid_national_id(benchmark, ws, generated_national_id_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_national_id",
            criticality="warn",
            check_func=check_funcs.is_valid_national_id,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_national_id_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_uuid_v4_lowercase",
        "col2_uuid_v4_uppercase",
        "col3_uuid_v1_lowercase",
        "col4_uuid_mixed_case",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_uuid")
def test_benchmark_is_valid_uuid(benchmark, ws, generated_uuid_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_uuid",
            criticality="warn",
            check_func=check_funcs.is_valid_uuid,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_uuid_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_country_code",
        "col2_country_code",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_country_code")
def test_benchmark_is_valid_country_code(benchmark, ws, generated_country_code_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_country_code",
            criticality="warn",
            check_func=check_funcs.is_valid_country_code,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_country_code_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_currency_code",
        "col2_currency_code",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_currency_code")
def test_benchmark_is_valid_currency_code(benchmark, ws, generated_currency_code_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_currency_code",
            criticality="warn",
            check_func=check_funcs.is_valid_currency_code,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_currency_code_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_subdivision_code",
        "col2_subdivision_code",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_subdivision_code")
def test_benchmark_is_valid_subdivision_code(benchmark, ws, generated_subdivision_code_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_subdivision_code",
            criticality="warn",
            check_func=check_funcs.is_valid_subdivision_code,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_subdivision_code_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "column",
    [
        "col1_language_code",
        "col2_language_code",
    ],
)
@pytest.mark.benchmark(group="test_benchmark_is_valid_language_code")
def test_benchmark_is_valid_language_code(benchmark, ws, generated_language_code_df, column):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            name=f"{column}_is_valid_language_code",
            criticality="warn",
            check_func=check_funcs.is_valid_language_code,
            column=column,
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(generated_language_code_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


def test_benchmark_is_in_distribution(benchmark, ws, generated_distribution_df):
    """Benchmark is_in_distribution against a 20-value categorical column.

    Expected distribution is uniform over the same 20 int values dbldatagen draws from, and
    distance=1.0 (the TVD upper bound) keeps the check passing regardless of small sampling
    skew introduced by the generator, so the benchmark measures the full aggregation path
    without failing on synthetic noise."""
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    uniform_distribution = {i: 1.0 / DISTRIBUTION_VALUE_COUNT for i in range(1, DISTRIBUTION_VALUE_COUNT + 1)}
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.is_in_distribution,
            column="col_categorical",
            check_func_kwargs={"distribution": uniform_distribution, "distance": 1.0},
        )
    ]
    checked = dq_engine.apply_checks(generated_distribution_df, checks)
    actual_count = benchmark(lambda: checked.count())
    assert actual_count == EXPECTED_ROWS


# Levenshtein fuzzy matching compares every distinct source key with every distinct reference key, so the
# dataset-level fuzzy benchmarks run on bounded inputs to keep the candidate join tractable.
FUZZY_ROWS = 100_000
FUZZY_REF_ROWS = 1_000


def _count_rows_and_warnings(checked):
    """Counts rows and non-NULL *_warnings*, so the check results are computed rather than pruned."""
    totals = checked.agg(F.count(F.lit(1)).alias("rows"), F.count("_warnings").alias("warnings")).first()
    return totals["rows"]


def test_benchmark_is_similar_to(benchmark, ws, generated_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQRowRule(
            criticality="warn",
            check_func=check_funcs.is_similar_to,
            column="col11",
            check_func_kwargs={"value": "'12345'", "fuzzy_matching_options": {"max_distance": 1}},
        ),
    ]
    checked = dq_engine.apply_checks(generated_df, checks)
    actual_count = benchmark(lambda: _count_rows_and_warnings(checked))
    assert actual_count == EXPECTED_ROWS


@pytest.mark.parametrize(
    "fuzzy_matching_options",
    [{"max_distance": 1}, {"min_similarity": 0.8}],
    ids=["max_distance", "min_similarity"],
)
def test_benchmark_has_fuzzy_match(benchmark, ws, generated_df, make_ref_df, fuzzy_matching_options):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.has_fuzzy_match,
            columns=["col1"],
            check_func_kwargs={
                "ref_columns": ["ref_col1"],
                "ref_df_name": "ref_df",
                "fuzzy_matching_options": fuzzy_matching_options,
                "broadcast_ref": True,
            },
        ),
    ]
    ref_dfs = {"ref_df": make_ref_df.limit(FUZZY_REF_ROWS)}
    checked = dq_engine.apply_checks(generated_df.limit(FUZZY_ROWS), checks, ref_dfs=ref_dfs)
    actual_count = benchmark(lambda: _count_rows_and_warnings(checked))
    assert actual_count == FUZZY_ROWS


def test_benchmark_compare_datasets_fuzzy(benchmark, ws, generated_df, make_ref_df):
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    checks = [
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.compare_datasets,
            columns=["col1"],
            check_func_kwargs={
                "ref_columns": ["ref_col1"],
                "ref_df_name": "ref_df",
                "fuzzy_matching_options": {"max_distance": 1},
            },
        ),
    ]
    ref_dfs = {"ref_df": make_ref_df.limit(FUZZY_REF_ROWS)}
    checked = dq_engine.apply_checks(generated_df.limit(FUZZY_ROWS), checks, ref_dfs=ref_dfs)
    actual_count = benchmark(lambda: _count_rows_and_warnings(checked))
    assert actual_count == FUZZY_ROWS


@pytest.mark.parametrize("column", ["event_date", "users[*].events[*].event_date"])
@pytest.mark.benchmark(group="test_benchmark_array_path_is_valid_date")
def test_benchmark_array_path_is_valid_date(benchmark, ws, generated_df, column):
    """Compares a plain-column check with the same check on 10 array elements per row (2 users x 5 events).

    The array path variant checks 10x as many values, across two array levels, so it exercises the nested
    transform, the null-array filter and flatten.
    """
    dq_engine = DQEngine(workspace_client=ws, extra_params=EXTRA_PARAMS)
    event_date = F.date_format("col5", "yyyy-MM-dd")
    events = F.array_repeat(F.struct(event_date.alias("event_date")), 5)
    nested_df = generated_df.select(
        event_date.alias("event_date"),
        F.array_repeat(F.struct(events.alias("events")), 2).alias("users"),
    )
    checks = [
        DQRowRule(
            criticality="warn",
            check_func=check_funcs.is_valid_date,
            column=column,
            check_func_kwargs={"date_format": "yyyy-MM-dd"},
        ),
    ]
    benchmark.group += f" {column}"
    checked = dq_engine.apply_checks(nested_df, checks)
    # Filter on the result column so the check is evaluated; a plain count() lets Spark prune it from the plan.
    # All generated dates are valid, so no row has warnings.
    rows_with_warnings = checked.where(F.col("_warnings").isNotNull())
    actual_count = benchmark(lambda: rows_with_warnings.count())
    assert actual_count == 0
