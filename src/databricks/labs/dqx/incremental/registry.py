"""Registries that map dataset check functions to the factories that build their states."""

import operator as py_operator
from collections.abc import Callable
from functools import partial

from pyspark.sql import types

from databricks.labs.dqx.rule import DQDatasetRule
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.incremental.state import DatasetCheckState
from databricks.labs.dqx.incremental.factories import unique_state, distribution_state, aggregate_state, sketch_state


DatasetCheckStateFactory = Callable[[DQDatasetRule, dict[str, object], types.StructType], DatasetCheckState | None]
DATASET_CHECK_STATES: dict[Callable, DatasetCheckStateFactory] = {
    check_funcs.is_unique: unique_state,
    check_funcs.is_in_distribution: distribution_state,
    check_funcs.is_aggr_not_greater_than: partial(aggregate_state, compare_op=py_operator.gt),
    check_funcs.is_aggr_not_less_than: partial(aggregate_state, compare_op=py_operator.lt),
    check_funcs.is_aggr_equal: partial(aggregate_state, compare_op=py_operator.ne),
    check_funcs.is_aggr_not_equal: partial(aggregate_state, compare_op=py_operator.eq),
}
SKETCH_CHECK_STATES: dict[Callable, DatasetCheckStateFactory] = {
    check_funcs.is_aggr_not_greater_than: partial(sketch_state, compare_op=py_operator.gt),
    check_funcs.is_aggr_not_less_than: partial(sketch_state, compare_op=py_operator.lt),
}
