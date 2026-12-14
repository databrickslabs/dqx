"""Exact mergeable states of dataset checks, and the state schema every state uses."""

import abc
import operator as py_operator
from collections.abc import Callable
from decimal import Decimal
from functools import reduce

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, types

from databricks.labs.dqx.check_funcs import (
    _build_aggr_condition_result,
    build_filtered_aggregate_input,
    get_limit_expr,
    is_in_distribution_grouping,
    is_in_distribution_key_literals,
    is_in_distribution_verdict,
    resolve_aggregate_column,
)
from databricks.labs.dqx.rule import DQDatasetRule
from databricks.labs.dqx.utils import safe_filter_expr
from databricks.labs.dqx.incremental.expressions import json_key, null_sketch


STATE_SCHEMA = "group_key STRING, item STRING, count BIGINT, sum STRING, sketch BINARY"
STATE_COLUMNS = ("group_key", "item", "count", "sum", "sketch")
SIGN_COLUMN = "_dqx_sign"
GLOBAL_GROUP = "{}"
ROWS_ITEM = "rows"
VALUE_ITEM = "value"
RESIDUAL_ITEM = "residual"
DELETED_ITEM = "deleted"


class DatasetCheckState(abc.ABC):
    """Mergeable state of one dataset check.

    A state has one row per verdict group (*group_key*) and item, with the schema *STATE_SCHEMA*.

    Attributes:
        rule: The dataset rule the state belongs to.
        is_global: Whether the check has one verdict for the whole dataset.
        is_approximate: Whether verdicts are estimated from a sketch.
    """

    is_global: bool = False

    is_approximate: bool = False

    def __init__(self, rule: DQDatasetRule) -> None:
        """Initializes the state of *rule*.

        Args:
            rule: The dataset rule the state belongs to.
        """
        self.rule = rule

    def initialize(self, df: DataFrame) -> DataFrame:
        """Builds the state of every row of *df*.

        Args:
            df: The rows to build the state from.

        Returns:
            The state.
        """
        return self.delta(df.withColumn(SIGN_COLUMN, F.lit(1)))

    @abc.abstractmethod
    def delta(self, changes: DataFrame) -> DataFrame:
        """Builds the state delta of a batch of changed rows.

        Args:
            changes: Changed rows with a *SIGN_COLUMN* of +1 for an added row and -1 for a removed row.

        Returns:
            The delta. Every group with a changed row is in it.
        """

    def merge(self, state: DataFrame, delta: DataFrame) -> DataFrame:
        """Adds *delta* to *state*.

        Args:
            state: The current state.
            delta: A delta built by *delta*.

        Returns:
            The merged state, without the items whose count drops to 0.
        """
        total = F.sum(F.col("sum").cast(self.sum_type)).cast(self.sum_type) if self.sum_type else F.lit(None)
        return (
            state.select(*STATE_COLUMNS)
            .unionByName(delta.select(*STATE_COLUMNS))
            .groupBy("group_key", "item")
            .agg(F.sum("count").cast("bigint").alias("count"), total.cast("string").alias("sum"), null_sketch())
            .where(F.col("count") != 0)
            .select(*STATE_COLUMNS)
        )

    @abc.abstractmethod
    def evaluate(self, state: DataFrame) -> DataFrame:
        """Evaluates the check on each group of *state*.

        Args:
            state: The state to evaluate.

        Returns:
            One row per group that has rows: *group_key*, *failed* (boolean), *metric* (the group's aggregate as a
            string) and *p_wrong* (the probability that *failed* differs from a full evaluation; 0 for exact states).
        """

    @abc.abstractmethod
    def group_key(self) -> Column:
        """Returns the expression that puts a row in its verdict group.

        Returns:
            A string column matching the *group_key* column of the state.
        """

    @property
    def sum_type(self) -> types.DataType | None:
        """Spark type of the exact sum the state keeps, or None when it keeps no sum."""
        return None


class UniqueState(DatasetCheckState):
    """State of *is_unique*: the number of rows of each key that take part in the check.

    A row takes part when it matches the filter and, with *nulls_distinct*, its key has no nulls.
    """

    def __init__(
        self,
        rule: DQDatasetRule,
        columns: list[str],
        nulls_distinct: bool,
        row_filter: str | None,
        trim_strings: bool,
        schema: types.StructType,
    ) -> None:
        """Initializes the state of an *is_unique* check.

        Args:
            rule: The dataset rule the state belongs to.
            columns: The key columns.
            nulls_distinct: Whether rows with a null key column are left out of the check.
            row_filter: The check's filter, or None.
            trim_strings: Whether string key values are trimmed.
            schema: Schema of the data the rule checks.
        """
        super().__init__(rule)
        trimmed = {f.name for f in schema.fields if isinstance(f.dataType, types.StringType)} if trim_strings else set()
        self._keys = [F.trim(F.col(c)) if c in trimmed else F.col(c) for c in columns]
        member = safe_filter_expr(row_filter)
        if nulls_distinct:
            member = reduce(py_operator.and_, [F.col(c).isNotNull() for c in columns], member)
        self._member = F.coalesce(member, F.lit(False))

    def delta(self, changes: DataFrame) -> DataFrame:
        """Counts the signed changed rows of each key.

        Args:
            changes: Changed rows with a *SIGN_COLUMN*.

        Returns:
            One *ROWS_ITEM* item per changed key.
        """
        return (
            changes.where(self._member)
            .groupBy(self.group_key().alias("group_key"))
            .agg(F.sum(SIGN_COLUMN).cast("bigint").alias("count"))
            .select(
                "group_key",
                F.lit(ROWS_ITEM).alias("item"),
                "count",
                F.lit(None).cast("string").alias("sum"),
                null_sketch(),
            )
        )

    def evaluate(self, state: DataFrame) -> DataFrame:
        """Fails each key that more than one row takes part in.

        Args:
            state: The state to evaluate.

        Returns:
            The verdicts (see *DatasetCheckState.evaluate*); *metric* is the key's row count.
        """
        return state.where(F.col("item") == ROWS_ITEM).select(
            "group_key",
            (F.col("count") > 1).alias("failed"),
            F.col("count").cast("string").alias("metric"),
            F.lit(0.0).alias("p_wrong"),
        )

    def group_key(self) -> Column:
        """Returns the row's key values as JSON, trimmed when the check trims strings.

        Returns:
            A string column.
        """
        return json_key(self._keys)


class DistributionState(DatasetCheckState):
    """State of *is_in_distribution*: the number of non-null values equal to each distribution key, and of the rest."""

    is_global = True

    def __init__(
        self,
        rule: DQDatasetRule,
        column: str,
        distribution: dict,
        distance: float,
        case_sensitive: bool,
        row_filter: str | None,
        column_type: types.DataType,
    ) -> None:
        """Initializes the state of an *is_in_distribution* check.

        Args:
            rule: The dataset rule the state belongs to.
            column: The checked column.
            distribution: The expected distribution.
            distance: The maximum allowed total variation distance.
            case_sensitive: Whether string values are compared case-sensitively.
            row_filter: The check's filter, or None.
            column_type: Spark type of the checked column.
        """
        super().__init__(rule)
        self._value, self._distribution = is_in_distribution_grouping(
            F.col(column), column_type, distribution, case_sensitive
        )
        self._keys = is_in_distribution_key_literals(self._distribution, column_type)
        self._distance = distance
        self._column = column
        self._filter = F.coalesce(safe_filter_expr(row_filter), F.lit(False))

    def delta(self, changes: DataFrame) -> DataFrame:
        """Counts the signed non-null changed values equal to each distribution key, and the rest.

        Args:
            changes: Changed rows with a *SIGN_COLUMN*.

        Returns:
            One item per distribution key, named by its position ("0", "1", ...), and a *RESIDUAL_ITEM*, all in
            the *GLOBAL_GROUP*.
        """
        bucket = reduce(
            lambda acc, item: acc.when(self._value == item[1], F.lit(str(item[0]))),
            enumerate(self._keys[1:], start=1),
            F.when(self._value == self._keys[0], F.lit("0")),
        ).otherwise(F.lit(RESIDUAL_ITEM))
        return (
            changes.where(self._filter & self._value.isNotNull())
            .groupBy(bucket.alias("item"))
            .agg(F.sum(SIGN_COLUMN).cast("bigint").alias("count"))
            .select(
                F.lit(GLOBAL_GROUP).alias("group_key"),
                "item",
                "count",
                F.lit(None).cast("string").alias("sum"),
                null_sketch(),
            )
        )

    def evaluate(self, state: DataFrame) -> DataFrame:
        """Computes the total variation distance from the expected distribution.

        Args:
            state: The state to evaluate.

        Returns:
            The verdict of the *GLOBAL_GROUP* (see *DatasetCheckState.evaluate*); *metric* is the distance.
        """
        counts = [
            F.coalesce(F.sum(F.when(F.col("item") == str(i), F.col("count"))), F.lit(0)) for i in range(len(self._keys))
        ]
        aliases = [f"c{i}" for i in range(len(self._keys))]
        totals = state.agg(
            *[count.alias(alias) for count, alias in zip(counts, aliases)],
            F.coalesce(F.sum("count"), F.lit(0)).alias("total"),
        )
        tvd, violation, _ = is_in_distribution_verdict(
            self._distribution, [F.col(a) for a in aliases], F.col("total"), self._distance, self._column
        )
        return totals.select(
            F.lit(GLOBAL_GROUP).alias("group_key"),
            violation.alias("failed"),
            tvd.cast("string").alias("metric"),
            F.lit(0.0).alias("p_wrong"),
        )

    def group_key(self) -> Column:
        """Returns the *GLOBAL_GROUP*; the check has one verdict for the whole dataset.

        Returns:
            A string literal column.
        """
        return F.lit(GLOBAL_GROUP)


class AggregateState(DatasetCheckState):
    """State of an *is_aggr_** check: per group, its row count and the count (and exact sum) of aggregated values."""

    def __init__(
        self,
        rule: DQDatasetRule,
        column: str | Column,
        limit: int | float | Decimal | str,
        aggr_type: str,
        group_by: list[str],
        row_filter: str | None,
        compare_op: Callable[[Column, Column], Column],
        tolerances: tuple[float, float],
        value_type: types.DataType | None,
    ) -> None:
        """Initializes the state of an *is_aggr_** check.

        Args:
            rule: The dataset rule the state belongs to.
            column: The aggregated column, or "*" for a row count.
            limit: The check's numeric limit.
            aggr_type: count, count_if, sum or avg.
            group_by: The group columns; empty for one verdict for the whole dataset.
            row_filter: The check's filter, or None.
            compare_op: Operator that is True when the check fails, given the aggregate and the limit.
            tolerances: Absolute and relative tolerance of an equality check.
            value_type: Spark type of the summed or averaged column; None for counts.
        """
        super().__init__(rule)
        aggregate_column = resolve_aggregate_column(column)
        if aggregate_column.display_name == "*":
            self._value = F.when(safe_filter_expr(row_filter), F.lit(1))
        else:
            self._value = build_filtered_aggregate_input(
                row_filter, aggregate_column.display_name, aggregate_column.expression
            )
        self._aggr_type = aggr_type
        self._group_by = group_by
        self.is_global = not self._group_by
        self._limit = get_limit_expr(limit)
        self._compare_op = compare_op
        self._tolerances = tolerances
        self._value_type = value_type

    def delta(self, changes: DataFrame) -> DataFrame:
        """Counts the signed changed rows and values of each group, and sums the signed values.

        Args:
            changes: Changed rows with a *SIGN_COLUMN*.

        Returns:
            A *ROWS_ITEM* and a *VALUE_ITEM* (value count and exact sum) per changed group.
        """
        sign = F.col(SIGN_COLUMN)
        counted = F.coalesce(self._value, F.lit(False)) if self._aggr_type == "count_if" else self._value.isNotNull()
        if self.sum_type is not None:
            value = self._value.cast(self.sum_type)
            signed_value = F.when(counted, F.when(sign > 0, value).otherwise(-value))
        else:
            signed_value = F.lit(None).cast("bigint")
        per_group = (
            changes.select(
                self.group_key().alias("group_key"),
                sign.alias("rows"),
                F.when(counted, sign).alias("values"),
                signed_value.alias("total"),
            )
            .groupBy("group_key")
            .agg(F.sum("rows").alias("rows"), F.sum("values").alias("values"), F.sum("total").alias("total"))
        )
        total = F.col("total").cast(self.sum_type) if self.sum_type else F.col("total")
        rows = per_group.select(
            "group_key",
            F.lit(ROWS_ITEM).alias("item"),
            F.col("rows").cast("bigint").alias("count"),
            F.lit(None).cast("string").alias("sum"),
            null_sketch(),
        )
        values = per_group.select(
            "group_key",
            F.lit(VALUE_ITEM).alias("item"),
            F.coalesce(F.col("values"), F.lit(0)).cast("bigint").alias("count"),
            total.cast("string").alias("sum"),
            null_sketch(),
        )
        return rows.unionByName(values)

    def evaluate(self, state: DataFrame) -> DataFrame:
        """Computes each group's aggregate and compares it with the limit.

        Args:
            state: The state to evaluate.

        Returns:
            The verdicts (see *DatasetCheckState.evaluate*); *metric* is the aggregate.
        """
        groups = (
            state.groupBy("group_key")
            .agg(
                F.max(F.when(F.col("item") == ROWS_ITEM, F.col("count"))).alias("rows"),
                F.max(F.when(F.col("item") == VALUE_ITEM, F.col("count"))).alias("values"),
                F.max(F.when(F.col("item") == VALUE_ITEM, F.col("sum"))).alias("total"),
            )
            .where(F.col("rows").isNotNull())
        )
        metric = self._metric(F.coalesce(F.col("values"), F.lit(0)), F.col("total"))
        condition = _build_aggr_condition_result(metric, self._limit, self._compare_op, *self._tolerances, False)
        return groups.select(
            "group_key",
            F.coalesce(condition, F.lit(False)).alias("failed"),
            metric.cast("string").alias("metric"),
            F.lit(0.0).alias("p_wrong"),
        )

    def group_key(self) -> Column:
        """Returns the row's *group_by* values as JSON, or the *GLOBAL_GROUP* without *group_by*.

        Returns:
            A string column.
        """
        if not self._group_by:
            return F.lit(GLOBAL_GROUP)
        return json_key([F.col(c) for c in self._group_by])

    @property
    def sum_type(self) -> types.DataType | None:
        """Spark type of the exact sum (a decimal 10 digits wider for decimals, else long), or None for counts."""
        if self._aggr_type not in {"sum", "avg"}:
            return None
        if isinstance(self._value_type, types.DecimalType):
            return types.DecimalType(min(38, self._value_type.precision + 10), self._value_type.scale)
        return types.LongType()

    def _metric(self, count: Column, total: Column) -> Column:
        """Computes the aggregate from a group's value count and exact sum.

        Args:
            count: Number of aggregated values.
            total: Exact sum of the values, as a string.

        Returns:
            The count, the sum, or the average; null for the sum or average of no values.
        """
        if self._aggr_type in {"count", "count_if"}:
            return count
        exact_sum = total.cast(self.sum_type or types.LongType())
        if self._aggr_type == "sum":
            return F.when(count > 0, exact_sum)
        return F.when(count > 0, exact_sum.cast("double") / count.cast("double"))
