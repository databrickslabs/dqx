"""Consistent time coordinates for fitting and replaying temporal baselines."""

from pyspark.sql import Column, DataFrame
from pyspark.sql import functions as F
from pyspark.sql import types as T

from databricks.labs.dqx.anomaly.column_names import resolve_column_field
from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.utils import quote_column_name, sanitize_for_logging


def time_column_type(df: DataFrame, time_column: str) -> T.DataType:
    """Return the data type of *time_column*, resolved as Spark resolves column names.

    Raises:
        InvalidParameterError: When *df* has no such column, naming it rather than failing on a
            bare schema lookup.
    """
    field = resolve_column_field(df.schema, time_column)
    if field is None:
        raise InvalidParameterError(
            f"Input DataFrame is missing the time column '{sanitize_for_logging(time_column)}' the model "
            f"compares against (baseline_over_time). Available columns: {df.columns}."
        )
    return field.dataType


def temporal_axis_seconds(df: DataFrame, time_column: str) -> Column:
    """Return whole seconds on the input column's time axis.

    Timestamps with a time zone represent absolute instants. Dates and timestamps
    without a time zone represent calendar values: interpreting them in a session
    time zone would move a persisted model's axis when another session scores it.
    Casting dates to timestamp_ntz gives midnight on that same calendar axis.
    Nulls remain null, and whole-second precision matches temporal model fitting.
    """
    value = F.col(quote_column_name(time_column))
    if isinstance(time_column_type(df, time_column), T.DateType):
        value = value.cast(T.TimestampNTZType())
    return F.unix_timestamp(value).cast(T.DoubleType())
