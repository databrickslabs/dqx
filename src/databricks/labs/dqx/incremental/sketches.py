"""Sketch-backed states of dataset checks, and the sketch sizes they use."""

import abc
import operator as py_operator
import math
from collections.abc import Callable
from decimal import Decimal
from functools import reduce

import pyspark.sql.functions as F
from pyspark.sql import Column, DataFrame, Window

from databricks.labs.dqx.check_funcs import _build_aggr_condition_result, get_limit_expr
from databricks.labs.dqx.rule import DQDatasetRule
from databricks.labs.dqx.incremental.expressions import json_key, verdict_error_probability_column
from databricks.labs.dqx.incremental.state import (
    STATE_COLUMNS,
    SIGN_COLUMN,
    GLOBAL_GROUP,
    ROWS_ITEM,
    VALUE_ITEM,
    DELETED_ITEM,
    DatasetCheckState,
)


KLL_K = 200
KLL_RANK_ERROR = 2.296 / KLL_K**0.9723
THETA_LG_NOM_ENTRIES = 12
THETA_NOMINAL_ENTRIES = 2**THETA_LG_NOM_ENTRIES
Z_99 = 2.5758293035489


class SketchState(DatasetCheckState):
    """State of an aggregate check kept as a sketch per group.

    Per group it keeps a *ROWS_ITEM* (row count), a *VALUE_ITEM* (value count and sketch) and a *DELETED_ITEM*
    (values deleted since the sketch was built). A sketch can't remove a value, so deleted values stay in it.
    """

    is_approximate = True

    def __init__(
        self,
        rule: DQDatasetRule,
        value: Column,
        limit: int | float | Decimal | str,
        group_by: list[str],
        compare_op: Callable[[Column, Column], Column],
    ) -> None:
        """Initializes the sketch state of an aggregate check.

        Args:
            rule: The dataset rule the state belongs to.
            value: The filtered expression the sketch aggregates.
            limit: The check's numeric limit.
            group_by: The group columns; empty for one verdict for the whole dataset.
            compare_op: Operator that is True when the check fails, given the estimate and the limit.
        """
        super().__init__(rule)
        self._value = value
        self._group_by = group_by
        self.is_global = not group_by
        self._limit = float(limit)
        self._limit_expr = get_limit_expr(limit)
        self._compare_op = compare_op

    def delta(self, changes: DataFrame) -> DataFrame:
        """Counts the signed changed rows, values and deleted values of each group, and sketches the added values.

        Args:
            changes: Changed rows with a *SIGN_COLUMN*.

        Returns:
            A *ROWS_ITEM*, a *VALUE_ITEM* holding the sketch of the added values, and a *DELETED_ITEM* per changed
            group.
        """
        sign = F.col(SIGN_COLUMN)
        counted = self._value.isNotNull()
        per_group = (
            changes.select(
                self.group_key().alias("group_key"),
                sign.alias("rows"),
                F.when(counted, sign).alias("values"),
                F.when(counted & (sign < 0), F.lit(1)).alias("deleted"),
                F.when(counted & (sign > 0), self._value).alias("added"),
            )
            .groupBy("group_key")
            .agg(
                F.sum("rows").alias("rows"),
                F.sum("values").alias("values"),
                F.sum("deleted").alias("deleted"),
                self._sketch(F.col("added")).alias("sketch"),
            )
        )
        items = [
            (ROWS_ITEM, F.col("rows"), F.lit(None).cast("binary")),
            (VALUE_ITEM, F.col("values"), F.col("sketch")),
            (DELETED_ITEM, F.col("deleted"), F.lit(None).cast("binary")),
        ]
        parts = [
            per_group.select(
                "group_key",
                F.lit(item).alias("item"),
                F.coalesce(count, F.lit(0)).cast("bigint").alias("count"),
                F.lit(None).cast("string").alias("sum"),
                sketch.alias("sketch"),
            )
            for item, count, sketch in items
        ]
        return reduce(DataFrame.unionByName, parts)

    def merge(self, state: DataFrame, delta: DataFrame) -> DataFrame:
        """Adds *delta* to *state*, merging the sketches.

        Args:
            state: The current state.
            delta: A delta built by *delta*.

        Returns:
            The merged state, without groups that have no rows, and without the sketch and deleted count of groups
            that have no values.
        """
        group = Window.partitionBy("group_key")
        rows = F.coalesce(F.max(F.when(F.col("item") == ROWS_ITEM, F.col("count"))).over(group), F.lit(0))
        values = F.coalesce(F.max(F.when(F.col("item") == VALUE_ITEM, F.col("count"))).over(group), F.lit(0))
        merged = (
            state.select(*STATE_COLUMNS)
            .unionByName(delta.select(*STATE_COLUMNS))
            .groupBy("group_key", "item")
            .agg(F.sum("count").cast("bigint").alias("count"), self._union(F.col("sketch")).alias("sketch"))
            .select(
                "group_key",
                "item",
                "count",
                F.lit(None).cast("string").alias("sum"),
                F.when(F.col("item") == VALUE_ITEM, F.col("sketch")).alias("sketch"),
            )
        )
        keep = (F.col("_dqx_rows") != 0) & (
            (F.col("item") == ROWS_ITEM) | ((F.col("_dqx_values") != 0) & (F.col("count") != 0))
        )
        return merged.withColumn("_dqx_rows", rows).withColumn("_dqx_values", values).where(keep).select(*STATE_COLUMNS)

    def evaluate(self, state: DataFrame) -> DataFrame:
        """Evaluates each group's estimate and the probability that its verdict is wrong.

        Args:
            state: The state to evaluate.

        Returns:
            The verdicts (see *DatasetCheckState.evaluate*); *metric* is the estimate, and *p_wrong* is 0 for a group
            without values.
        """
        groups = (
            state.groupBy("group_key")
            .agg(
                F.max(F.when(F.col("item") == ROWS_ITEM, F.col("count"))).alias("rows"),
                F.coalesce(F.max(F.when(F.col("item") == VALUE_ITEM, F.col("count"))), F.lit(0)).alias("values"),
                F.coalesce(F.max(F.when(F.col("item") == DELETED_ITEM, F.col("count"))), F.lit(0)).alias("deleted"),
                F.max(F.when(F.col("item") == VALUE_ITEM, F.col("sketch"))).alias("sketch"),
            )
            .where(F.col("rows").isNotNull())
        )
        estimate, distance, band, sigma = self._estimate(F.col("sketch"), F.col("values"), F.col("deleted"))
        condition = _build_aggr_condition_result(estimate, self._limit_expr, self._compare_op, 0.0, 0.0, False)
        p_wrong = F.when(F.col("values") == 0, F.lit(0.0)).otherwise(
            verdict_error_probability_column(distance, band, sigma)
        )
        return groups.select(
            "group_key",
            F.coalesce(condition, F.lit(False)).alias("failed"),
            estimate.cast("string").alias("metric"),
            p_wrong.alias("p_wrong"),
        )

    def group_key(self) -> Column:
        """Returns the row's *group_by* values as JSON, or the *GLOBAL_GROUP* without *group_by*.

        Returns:
            A string column.
        """
        if not self._group_by:
            return F.lit(GLOBAL_GROUP)
        return json_key([F.col(c) for c in self._group_by])

    @abc.abstractmethod
    def _sketch(self, values: Column) -> Column:
        """Aggregates *values* into a sketch.

        Args:
            values: The values to sketch.

        Returns:
            A binary sketch column.
        """

    @abc.abstractmethod
    def _union(self, sketches: Column) -> Column:
        """Merges sketches into one.

        Args:
            sketches: A binary sketch column.

        Returns:
            The merged binary sketch column.
        """

    @abc.abstractmethod
    def _estimate(self, sketch: Column, values: Column, deleted: Column) -> tuple[Column, Column, Column, Column]:
        """Estimates a group's aggregate and the terms of its verdict error.

        Args:
            sketch: The group's sketch.
            values: Number of values the group has now.
            deleted: Number of values deleted since the sketch was built.

        Returns:
            The estimate, and the *distance*, *band* and *sigma* of *verdict_error_probability_column*.
        """


class QuantileSketchState(SketchState):
    """Sketch state of a median, percentile or approx_percentile check: a KLL sketch of *KLL_K* per group."""

    def __init__(
        self,
        rule: DQDatasetRule,
        value: Column,
        limit: int | float | Decimal | str,
        group_by: list[str],
        compare_op: Callable[[Column, Column], Column],
        percentile: float,
        interpolated: bool,
        integral: bool,
    ) -> None:
        """Initializes the sketch state of a quantile check.

        Args:
            rule: The dataset rule the state belongs to.
            value: The filtered expression the sketch aggregates.
            limit: The check's numeric limit.
            group_by: The group columns; empty for one verdict for the whole dataset.
            compare_op: Operator that is True when the check fails, given the estimate and the limit.
            percentile: The quantile's rank (0.5 for the median).
            interpolated: Whether the check interpolates between two values (median and percentile).
            integral: Whether the column is an integer column, sketched as bigint rather than double.
        """
        self._kind = "bigint" if integral else "double"
        super().__init__(rule, value.cast(self._kind), limit, group_by, compare_op)
        self._percentile = percentile
        self._interpolated = interpolated
        upper_check = compare_op is py_operator.gt
        if integral:
            rank_at = math.floor(self._limit) if upper_check else math.ceil(self._limit) - 1
            self._rank_at = F.lit(int(rank_at)).cast("bigint")
        else:
            self._rank_at = F.lit(self._limit if upper_check else math.nextafter(self._limit, -math.inf))

    def _sketch(self, values: Column) -> Column:
        """Aggregates *values* into a KLL sketch of *KLL_K*.

        Args:
            values: The values to sketch.

        Returns:
            A binary KLL sketch column.
        """
        return F.call_function(f"kll_sketch_agg_{self._kind}", values, F.lit(KLL_K))

    def _union(self, sketches: Column) -> Column:
        """Merges KLL sketches into one of *KLL_K*.

        Args:
            sketches: A binary KLL sketch column.

        Returns:
            The merged binary KLL sketch column.
        """
        return F.call_function(f"kll_merge_agg_{self._kind}", sketches, F.lit(KLL_K))

    def _estimate(self, sketch: Column, values: Column, deleted: Column) -> tuple[Column, Column, Column, Column]:
        """Estimates the quantile and compares the limit's rank with the quantile's rank.

        A sketch of at most *KLL_K* values is exact. Without deletes, an exact median or percentile is uncertain only
        when the limit lies between the two values it interpolates between.

        Args:
            sketch: The group's KLL sketch.
            values: Number of values the group has now.
            deleted: Number of values deleted since the sketch was built.

        Returns:
            The estimate, and the *distance*, *band* and *sigma* of *verdict_error_probability_column* in rank units.
        """
        has_values = values > 0
        estimate = F.when(
            has_values, F.call_function(f"kll_sketch_get_quantile_{self._kind}", sketch, F.lit(self._percentile))
        )
        rank = F.when(has_values, F.call_function(f"kll_sketch_get_rank_{self._kind}", sketch, self._rank_at))
        exact = values + deleted <= KLL_K
        distance = F.abs(rank - F.lit(self._percentile))
        band = (deleted + F.lit(2 if self._interpolated else 0)) / values
        if self._interpolated:
            position = (values - 1) * F.lit(self._percentile)
            count = F.round(rank * values)
            ambiguous = (F.floor(position) < count) & (count <= F.ceil(position))
            exact_cell = exact & (deleted == 0)
            distance = F.when(exact_cell, F.lit(0.0)).otherwise(distance)
            band = F.when(exact_cell, F.when(ambiguous, F.lit(1.0)).otherwise(F.lit(0.0))).otherwise(band)
        sigma = F.when(exact, F.lit(0.0)).otherwise(F.lit(KLL_RANK_ERROR / Z_99))
        return estimate, distance, band, sigma


class DistinctCountSketchState(SketchState):
    """Sketch state of a count_distinct or approx_count_distinct check: a Theta sketch per group."""

    def _sketch(self, values: Column) -> Column:
        """Aggregates *values* into a Theta sketch of *THETA_NOMINAL_ENTRIES*.

        Args:
            values: The values to sketch.

        Returns:
            A binary Theta sketch column.
        """
        return F.call_function("theta_sketch_agg", values, F.lit(THETA_LG_NOM_ENTRIES))

    def _union(self, sketches: Column) -> Column:
        """Merges Theta sketches into one of *THETA_NOMINAL_ENTRIES*.

        Args:
            sketches: A binary Theta sketch column.

        Returns:
            The merged binary Theta sketch column.
        """
        return F.call_function("theta_union_agg", sketches, F.lit(THETA_LG_NOM_ENTRIES))

    def _estimate(self, sketch: Column, values: Column, deleted: Column) -> tuple[Column, Column, Column, Column]:
        """Estimates the distinct count and the band that deletes put around it.

        Values deleted since the sketch was built stay in it, so the band is [estimate - *deleted*, estimate].
        The sketch's own estimation error is the separate *sigma* term, which is 0 below *THETA_NOMINAL_ENTRIES*
        distinct values.

        Args:
            sketch: The group's Theta sketch.
            values: Number of values the group has now.
            deleted: Number of values deleted since the sketch was built.

        Returns:
            The estimate, and the *distance*, *band* and *sigma* of *verdict_error_probability_column*.
        """
        estimate = F.when(values > 0, F.call_function("theta_sketch_estimate", sketch)).otherwise(F.lit(0))
        center = estimate - deleted / 2
        sigma = F.when(estimate < THETA_NOMINAL_ENTRIES, F.lit(0.0)).otherwise(
            estimate / math.sqrt(THETA_NOMINAL_ENTRIES)
        )
        return estimate, F.abs(F.lit(self._limit) - center), deleted / 2, sigma
