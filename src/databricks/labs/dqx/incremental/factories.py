"""Factories that build the state of a dataset check from its bound arguments."""

from collections.abc import Callable
from decimal import Decimal

import pyspark.sql.functions as F
from pyspark.sql import Column, types

from databricks.labs.dqx.check_funcs import (
    build_filtered_aggregate_input,
    resolve_aggregate_column,
    _IS_IN_DISTRIBUTION_SUPPORTED_SPARK_TYPES,
    _is_in_distribution_validate_column_key_compatibility,
)
from databricks.labs.dqx.rule import DQDatasetRule
from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.incremental.state import DatasetCheckState, UniqueState, DistributionState, AggregateState
from databricks.labs.dqx.incremental.sketches import QuantileSketchState, DistinctCountSketchState


_QUANTILE_AGGREGATES = {"median", "percentile", "approx_percentile"}
_DISTINCT_AGGREGATES = {"count_distinct", "approx_count_distinct"}
_INTEGRAL_TYPES = (types.ByteType, types.ShortType, types.IntegerType, types.LongType)
_DISTINCT_VALUE_TYPES = (
    *_INTEGRAL_TYPES,
    types.BooleanType,
    types.FloatType,
    types.DoubleType,
    types.DecimalType,
    types.StringType,
    types.DateType,
    types.TimestampType,
)


def unique_state(rule: DQDatasetRule, args: dict[str, object], schema: types.StructType) -> DatasetCheckState | None:
    """Builds the state of an *is_unique* check.

    Args:
        rule: The rule.
        args: The check function's bound arguments, defaults applied.
        schema: Schema of the data the rule checks.

    Returns:
        The state, or None when a key column isn't a top-level column of *schema* or is float or double.
    """
    columns = _plain_columns(args.get("columns"), schema)
    if columns is None:
        return None
    return UniqueState(
        rule,
        columns,
        bool(args.get("nulls_distinct", True)),
        _str_or_none(args.get("row_filter")),
        bool(args.get("trim_strings", False)),
        schema,
    )


def distribution_state(
    rule: DQDatasetRule, args: dict[str, object], schema: types.StructType
) -> DatasetCheckState | None:
    """Builds the state of an *is_in_distribution* check.

    Args:
        rule: The rule.
        args: The check function's bound arguments, defaults applied.
        schema: Schema of the data the rule checks.

    Returns:
        The state, or None when the column isn't a supported top-level column, the distribution is empty or its
        keys don't match the column type, or the distance isn't a number.
    """
    columns = _plain_columns([args.get("column")], schema)
    distribution = args.get("distribution")
    distance = args.get("distance")
    if columns is None or not isinstance(distribution, dict) or not distribution:
        return None
    if not isinstance(distance, (int, float)) or isinstance(distance, bool):
        return None
    column_type = schema[columns[0]].dataType
    if not isinstance(column_type, _IS_IN_DISTRIBUTION_SUPPORTED_SPARK_TYPES):
        return None
    try:
        _is_in_distribution_validate_column_key_compatibility(column_type, distribution, columns[0])
    except InvalidParameterError:
        return None
    return DistributionState(
        rule,
        columns[0],
        distribution,
        float(distance),
        bool(args.get("case_sensitive", True)),
        _str_or_none(args.get("row_filter")),
        column_type,
    )


def aggregate_state(
    rule: DQDatasetRule,
    args: dict[str, object],
    schema: types.StructType,
    *,
    compare_op: Callable[[Column, Column], Column],
) -> DatasetCheckState | None:
    """Builds the exact state of an *is_aggr_** check.

    Args:
        rule: The rule.
        args: The check function's bound arguments, defaults applied.
        schema: Schema of the data the rule checks.
        compare_op: Operator that is True when the check fails, given the aggregate and the limit.

    Returns:
        The state, or None unless the aggregate is count, count_if, sum of an integer or decimal column, or avg
        of an integer column, with a numeric limit, no *aggr_params*, and plain group columns.
    """
    column = args.get("column")
    aggr_type = args.get("aggr_type", "count")
    limit = _numeric_literal(args.get("limit"))
    group_by = _plain_columns(args.get("group_by"), schema) if args.get("group_by") else []
    if aggr_type not in {"count", "count_if", "sum", "avg"} or args.get("aggr_params"):
        return None
    if limit is None or group_by is None or not isinstance(column, (str, Column)):
        return None
    if resolve_aggregate_column(column).display_name == "*" and aggr_type != "count":
        return None
    value_type = None
    if aggr_type in {"sum", "avg"}:
        if not isinstance(column, str) or column not in schema.fieldNames():
            return None
        value_type = schema[column].dataType
        allowed = _INTEGRAL_TYPES if aggr_type == "avg" else (*_INTEGRAL_TYPES, types.DecimalType)
        if not isinstance(value_type, allowed):
            return None
    return AggregateState(
        rule,
        column,
        limit,
        str(aggr_type),
        group_by,
        _str_or_none(args.get("row_filter")),
        compare_op,
        (_number(args.get("abs_tolerance")), _number(args.get("rel_tolerance"))),
        value_type,
    )


def sketch_state(
    rule: DQDatasetRule,
    args: dict[str, object],
    schema: types.StructType,
    *,
    compare_op: Callable[[Column, Column], Column],
) -> DatasetCheckState | None:
    """Builds the sketch state of an *is_aggr_** check on a quantile or distinct count.

    Args:
        rule: The rule.
        args: The check function's bound arguments, defaults applied.
        schema: Schema of the data the rule checks.
        compare_op: Operator that is True when the check fails, given the estimate and the limit.

    Returns:
        A *QuantileSketchState* for median, percentile or approx_percentile of a numeric column, a
        *DistinctCountSketchState* for count_distinct or approx_count_distinct without *aggr_params*, or None for
        other arguments.
    """
    column = args.get("column")
    aggr_type = str(args.get("aggr_type", "count"))
    limit = _numeric_literal(args.get("limit"))
    group_by = _plain_columns(args.get("group_by"), schema) if args.get("group_by") else []
    if limit is None or group_by is None or not isinstance(column, str) or column not in schema.fieldNames():
        return None
    value_type = schema[column].dataType
    aggregate_column = resolve_aggregate_column(column)
    value = build_filtered_aggregate_input(
        _str_or_none(args.get("row_filter")), aggregate_column.display_name, aggregate_column.expression
    )
    params = args.get("aggr_params")
    if aggr_type in _QUANTILE_AGGREGATES:
        percentile = _percentile(aggr_type, params)
        if percentile is None or not isinstance(
            value_type, (*_INTEGRAL_TYPES, types.FloatType, types.DoubleType, types.DecimalType)
        ):
            return None
        return QuantileSketchState(
            rule,
            value,
            limit,
            group_by,
            compare_op,
            percentile,
            interpolated=aggr_type != "approx_percentile",
            integral=isinstance(value_type, _INTEGRAL_TYPES),
        )
    if aggr_type in _DISTINCT_AGGREGATES and not params and isinstance(value_type, _DISTINCT_VALUE_TYPES):
        return DistinctCountSketchState(rule, _distinct_value(value, value_type), limit, group_by, compare_op)
    return None


def _percentile(aggr_type: str, params: object) -> float | None:
    """Returns the quantile rank a quantile check targets.

    Args:
        aggr_type: median, percentile or approx_percentile.
        params: The check's *aggr_params*.

    Returns:
        0.5 for the median, the *percentile* parameter when it is the only one and lies in [0, 1], else None.
    """
    if aggr_type == "median":
        return 0.5 if not params else None
    if not isinstance(params, dict) or set(params) != {"percentile"}:
        return None
    rank = params["percentile"]
    if isinstance(rank, bool) or not isinstance(rank, (int, float)) or not 0 <= rank <= 1:
        return None
    return float(rank)


def _distinct_value(value: Column, value_type: types.DataType) -> Column:
    """Maps *value* to a type the Theta sketch hashes, keeping distinct values distinct.

    Args:
        value: The value expression.
        value_type: Spark type of the value.

    Returns:
        Dates as day numbers, timestamps as microseconds, decimals and strings as strings, floats as doubles,
        and other values as bigints.
    """
    if isinstance(value_type, types.DateType):
        return F.unix_date(value)
    if isinstance(value_type, types.TimestampType):
        return F.unix_micros(value)
    if isinstance(value_type, (types.DecimalType, types.StringType)):
        return value.cast("string")
    if isinstance(value_type, (types.FloatType, types.DoubleType)):
        return value.cast("double")
    return value.cast("bigint")


def _plain_columns(columns: object, schema: types.StructType) -> list[str] | None:
    """Returns *columns* when each is a top-level column of *schema* that isn't float or double.

    Args:
        columns: The column argument of a check.
        schema: Schema of the data the rule checks.

    Returns:
        The column names, or None.
    """
    if not isinstance(columns, (list, tuple)) or not columns:
        return None
    fields = {f.name: f.dataType for f in schema.fields}
    names = [c for c in columns if isinstance(c, str) and c in fields]
    if len(names) != len(columns):
        return None
    if any(t in fields[c].simpleString() for c in names for t in ("float", "double")):
        return None
    return names


def _numeric_literal(value: object) -> int | float | Decimal | str | None:
    """Returns *value* when it is a number or a string of digits.

    Args:
        value: The limit argument of a check.

    Returns:
        The value, or None.
    """
    if isinstance(value, bool):
        return None
    if isinstance(value, (int, float, Decimal)) or (isinstance(value, str) and value.isdigit()):
        return value
    return None


def _number(value: object) -> float:
    """Returns *value* as a float when it is a number.

    Args:
        value: A tolerance argument of a check.

    Returns:
        The value as a float, or 0.0.
    """
    return float(value) if isinstance(value, (int, float)) and not isinstance(value, bool) else 0.0


def _str_or_none(value: object) -> str | None:
    """Returns *value* when it is a non-empty string.

    Args:
        value: An argument of a check.

    Returns:
        The string, or None.
    """
    return value if isinstance(value, str) and value else None
