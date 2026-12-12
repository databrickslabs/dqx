"""Lookup of a rule's dataset-check state, and detection of the sketch functions at runtime."""

import inspect
import re

from pyspark.sql import types, SparkSession
from pyspark.errors import PySparkException

from databricks.labs.dqx.rule import DQDatasetRule, DQRule
from databricks.labs.dqx.incremental.registry import DATASET_CHECK_STATES, SKETCH_CHECK_STATES
from databricks.labs.dqx.incremental.state import DatasetCheckState


_SUBQUERY = re.compile(r"\bselect\b", re.IGNORECASE)
_SKETCH_PROBE = (
    "SELECT kll_sketch_get_quantile_bigint(kll_merge_agg_bigint(b), 0.5D), "
    "kll_sketch_get_rank_double(kll_merge_agg_double(d), 0D), theta_sketch_estimate(theta_union_agg(t)) "
    "FROM (SELECT kll_sketch_agg_bigint(1L) AS b, kll_sketch_agg_double(1D) AS d, theta_sketch_agg(1L) AS t)"
)


def get_dataset_check_state(rule: DQRule, schema: types.StructType, sketches: bool = False) -> DatasetCheckState | None:
    """Returns the mergeable state of *rule* on data with *schema*.

    Args:
        rule: The rule.
        schema: Schema of the data the rule checks.
        sketches: Whether the runtime has the sketch functions (see *sketch_functions_available*); sketch states
            are only returned when it does.

    Returns:
        The rule's exact state, else its sketch state when *sketches* is set, or None for row rules, checks
        without a state, unsupported arguments, and filters with a subquery.
    """
    if not isinstance(rule, DQDatasetRule):
        return None
    factories = [
        DATASET_CHECK_STATES.get(rule.check_func),
        SKETCH_CHECK_STATES.get(rule.check_func) if sketches else None,
    ]
    row_filter = rule.effective_filter
    if not any(factories) or (row_filter and _SUBQUERY.search(row_filter)):
        return None
    args, kwargs = rule.prepare_check_func_args_and_kwargs()
    bound = inspect.signature(rule.check_func).bind_partial(*args, **kwargs)
    bound.apply_defaults()
    arguments = dict(bound.arguments)
    states = (factory(rule, arguments, schema) for factory in factories if factory is not None)
    return next((state for state in states if state is not None), None)


def sketch_functions_available(spark: SparkSession) -> bool:
    """Checks whether *spark* has the KLL and Theta sketch functions the sketch states use.

    Runs one small query; call it once per session.

    Args:
        spark: The Spark session.

    Returns:
        True when the probe query succeeds.
    """
    try:
        spark.sql(_SKETCH_PROBE).collect()
    except PySparkException:
        return False
    return True
