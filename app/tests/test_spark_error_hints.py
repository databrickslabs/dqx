"""Spark error classes read from warehouse errors, and the hints Studio shows for them.

The row-filter validation endpoint and the task runner must give the same hint for
the same Spark error class; the runner ships as its own wheel, so the app keeps a
copy of the hint table and these tests keep the two in step.
"""

import importlib
import sys
from pathlib import Path
from types import ModuleType
from unittest.mock import create_autospec

import pytest
from databricks.sdk import WorkspaceClient
from databricks.sdk.service.sql import (
    ServiceError,
    StatementExecutionAPI,
    StatementResponse,
    StatementState,
    StatementStatus,
)

from databricks_labs_dqx_app.backend import spark_error_hints
from databricks_labs_dqx_app.backend.sql_executor import SqlExecutor, SqlStatementError

_TASKS_SRC = Path(__file__).resolve().parent.parent / "tasks" / "src"
if str(_TASKS_SRC) not in sys.path:
    sys.path.insert(0, str(_TASKS_SRC))


@pytest.fixture(scope="module")
def evaluated_rows() -> ModuleType:
    return importlib.import_module("dqx_task_runner.evaluated_rows")


def test_hint_table_matches_the_task_runner(evaluated_rows: ModuleType) -> None:
    assert spark_error_hints.ERROR_HINTS == evaluated_rows.ERROR_HINTS


def test_datetime_unit_hint_matches_the_task_runner(evaluated_rows: ModuleType) -> None:
    assert spark_error_hints.DATETIME_UNIT_HINT == evaluated_rows.DATETIME_UNIT_HINT


def test_known_error_class_has_the_runner_hint() -> None:
    assert spark_error_hints.error_hint("INVALID_PARAMETER_VALUE.DATETIME_UNIT") == spark_error_hints.DATETIME_UNIT_HINT


@pytest.mark.parametrize("error_class", [None, "UNRESOLVED_COLUMN.WITH_SUGGESTION", "UNKNOWN"])
def test_error_class_without_a_known_fix_has_no_hint(error_class: str | None) -> None:
    assert spark_error_hints.error_hint(error_class) is None


@pytest.mark.parametrize(
    ("message", "expected"),
    [
        (
            "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column, variable, or function parameter with name `regon` "
            "cannot be resolved. Did you mean one of the following? [`region`]. SQLSTATE: 42703",
            "UNRESOLVED_COLUMN.WITH_SUGGESTION",
        ),
        (
            "[INVALID_PARAMETER_VALUE.DATETIME_UNIT] The value of parameter(s) `unit` in `dateadd` is invalid: "
            "expects one of the units without quotes YEAR, ..., but got the string literal 'year'.",
            "INVALID_PARAMETER_VALUE.DATETIME_UNIT",
        ),
        ("  [PARSE_SYNTAX_ERROR] Syntax error at or near ')'.", "PARSE_SYNTAX_ERROR"),
    ],
)
def test_error_class_is_read_from_the_start_of_the_message(message: str, expected: str) -> None:
    assert spark_error_hints.spark_error_class(message) == expected


@pytest.mark.parametrize(
    "message",
    [
        None,
        "",
        "Unknown error",
        # A bracketed token later in the message can be a quoted literal, so it is never read.
        "Something failed near '[SECRET_VALUE]'",
        "[lowercase_class] not an error class",
        "[] empty",
    ],
)
def test_message_without_a_leading_error_class_has_none(message: str | None) -> None:
    assert spark_error_hints.spark_error_class(message) is None


def test_failed_query_carries_the_warehouse_error_class() -> None:
    statements = create_autospec(StatementExecutionAPI, instance=True)
    statements.execute_statement.return_value = StatementResponse(
        statement_id="statement-1",
        status=StatementStatus(
            state=StatementState.FAILED,
            error=ServiceError(message="[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column ... cannot be resolved."),
            sql_state="42703",
        ),
    )
    ws = create_autospec(WorkspaceClient, instance=True)
    ws.statement_execution = statements

    with pytest.raises(SqlStatementError) as error:
        SqlExecutor(ws, "test-wh", "dqx", "public").query("SELECT 1")

    assert error.value.error_class == "UNRESOLVED_COLUMN.WITH_SUGGESTION"
    assert error.value.sqlstate == "42703"


def test_statement_error_without_an_error_class_keeps_none() -> None:
    assert SqlStatementError("SQL query failed: boom\nSQL: SELECT 1", None).error_class is None
