"""Spark error classes, and the fix hints Studio gives for the ones with a known fix.

When a filtered check's filter can't be analysed, the task runner
(``app/tasks/src/dqx_task_runner/evaluated_rows.py``) fails the run naming the
Spark error class, plus a hint for classes in its hint table. The row-filter
validation endpoint shows the same hint while the author is still typing, so the
editor and a failed run give the same advice.

The runner ships as its own wheel and the app can't import it, and DQX itself is
pinned to the published release, so neither side can hold the table for the other.
It is therefore kept here as well; ``tests/test_spark_error_hints.py`` fails when
this table and the runner's drift apart.
"""

import re

DATETIME_UNIT_HINT = (
    "a date-part unit such as YEAR must be written without quotes, e.g. dateadd(YEAR, -3, current_date())"
)
ERROR_HINTS: dict[str, str] = {"INVALID_PARAMETER_VALUE.DATETIME_UNIT": DATETIME_UNIT_HINT}
UNKNOWN_ERROR_CLASS = "UNKNOWN"

# A Databricks SQL error message opens with its error class in brackets, e.g.
# "[UNRESOLVED_COLUMN.WITH_SUGGESTION] A column ...". Only that leading token is
# read: the rest of the message can quote the statement and its literals.
_LEADING_ERROR_CLASS = re.compile(r"\A\s*\[([A-Z][A-Z0-9_]{0,127}(?:\.[A-Z][A-Z0-9_]{0,127}){0,3})\]")


def spark_error_class(message: str | None) -> str | None:
    """Return the Spark error class a Databricks SQL error message opens with.

    Args:
        message: The error message the warehouse returned for a failed statement.

    Returns:
        The error class (an identifier such as *UNRESOLVED_COLUMN.WITH_SUGGESTION*, never
        statement text or data), or None when the message doesn't open with one.
    """
    if not message:
        return None
    match = _LEADING_ERROR_CLASS.match(message)
    return match.group(1) if match else None


def error_hint(error_class: str | None) -> str | None:
    """Return the fix hint for a Spark error class, or None when there is none.

    Args:
        error_class: A Spark error class, e.g. *INVALID_PARAMETER_VALUE.DATETIME_UNIT*.

    Returns:
        The hint the task runner adds to a failed run's message for this class, or None.
    """
    if error_class is None:
        return None
    return ERROR_HINTS.get(error_class)
