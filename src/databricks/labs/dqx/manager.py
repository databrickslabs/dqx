import inspect
import logging
from collections import Counter
from datetime import datetime
from dataclasses import dataclass, replace
from functools import cached_property

import pyspark.sql.functions as F
from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import DataFrame, Column, SparkSession

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.check_funcs import DATASET_AGGREGATE_ATTRIBUTE, DatasetAggregate
from databricks.labs.dqx.errors import DQXError
from databricks.labs.dqx.executor import DQCheckResult, DQRuleExecutorFactory
from databricks.labs.dqx.rule import (
    CHECK_FUNC_COLUMN_NAME_RESOLUTION_ATTRIBUTE,
    DQDatasetRule,
    DQRule,
)
from databricks.labs.dqx.schema.dq_result_schema import dq_result_item_schema
from databricks.labs.dqx.utils import (
    get_column_name_or_alias,
    is_simple_column_expression,
    normalize_column_expr,
    quote_column_name,
    is_sql_query_safe,
    safe_filter_expr,
    VALID_UNQUOTED_IDENTIFIER_PATTERN,
    ANSI_RESERVED_KEYWORDS,
    sanitize_for_logging,
)

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class KnownInputSchema:
    """
    Facts about the untouched input DataFrame of a run, gathered up front so that each check can be validated
    without its own schema analysis (an RPC on Spark Connect).

    Whether they still hold for the DataFrames that later checks are validated against is decided by
    *KnownInputSchemaCache*: never after a check that may have changed the rows, and otherwise only while the input's
    column names and types are unchanged (see *holds_for*).

    Attributes:
        dtypes: Top-level column names and type strings of the input DataFrame, as returned by *DataFrame.dtypes*.
        resolved_expressions: SQL expressions (filters, custom messages, *sql_expression* expressions) known to resolve
            against the input DataFrame.
    """

    dtypes: tuple[tuple[str, str], ...]
    resolved_expressions: frozenset[str] = frozenset()

    @property
    def columns(self) -> list[str]:
        """Top-level column names of the input DataFrame."""
        return [name for name, _ in self.dtypes]

    def holds_for(self, dtypes: list[tuple[str, str]]) -> bool:
        """
        Returns True if these facts still hold for a DataFrame with the given top-level *dtypes*, derived from the
        input with the same rows (e.g. by a dataset-level check that only adds columns).

        That is the case when every input column is still present under the same name and with the same type, as
        often as in the input, and no added column has the same name ignoring case (which would make references to
        the input column ambiguous). A column replaced with a different type invalidates the resolved expressions,
        as an expression that resolved against the input type may not resolve against the new one.

        Args:
            dtypes: Top-level column names and type strings of the derived DataFrame.

        Returns:
            True if the input's column names and resolved expressions are still valid for the derived DataFrame.
        """
        input_counts = Counter(name.casefold() for name, _ in self.dtypes)
        derived_counts = Counter(name.casefold() for name, _ in dtypes)
        if any(derived_counts[name] != count for name, count in input_counts.items()):
            return False
        derived_fields = Counter(dtypes)
        return all(derived_fields[field] >= count for field, count in Counter(self.dtypes).items())


def get_check_sql_expressions(check: DQRule) -> list[str]:
    """
    Returns the SQL expressions of a check that are resolved against the DataFrame it is applied to: its filter
    (unless unsafe, as unsafe SQL is never compiled), custom message expression, and *sql_expression* expression.

    Args:
        check: The check to inspect.

    Returns:
        The SQL expression strings of the check.
    """
    expressions = []
    filter_expr = check.effective_filter
    if filter_expr and is_sql_query_safe(filter_expr):
        expressions.append(filter_expr)
    if isinstance(check.message_expr, str):
        expressions.append(check.message_expr)
    sql_expression = _get_sql_expression_argument(check)
    if sql_expression:
        expressions.append(sql_expression)
    return expressions


def build_known_input_schema(df: DataFrame, checks: list[DQRule]) -> KnownInputSchema:
    """
    Gathers the column names and types of *df* and validates the SQL expressions of all *checks* against it together, in a
    single schema analysis instead of one per expression.

    If the expressions do not all resolve together (e.g. one is invalid, or refers to a column added by an earlier
    check), none is recorded as resolved and every check validates its expressions on its own instead.

    Args:
        df: The untouched input DataFrame. Its schema is read here (one schema analysis on Spark Connect, unless
            already read), and later reads of it on the same DataFrame are served from the client's cache.
        checks: The checks that are going to be applied to *df*.

    Returns:
        The known schema facts of *df*.
    """
    dtypes = tuple(df.dtypes)
    expressions = list(dict.fromkeys(expression for check in checks for expression in get_check_sql_expressions(check)))
    if not expressions:
        return KnownInputSchema(dtypes=dtypes)
    try:
        # The expressions are wrapped in one struct, rather than selected as aliased siblings, so that an expression
        # cannot resolve a missing column against the alias of another one (lateral column alias resolution).
        _ = df.select(F.struct(*[F.expr(expression) for expression in expressions])).schema
    except AnalysisException as e:
        logger.debug("Check expressions do not resolve together, validating them one by one", exc_info=e)
        return KnownInputSchema(dtypes=dtypes)
    return KnownInputSchema(dtypes=dtypes, resolved_expressions=frozenset(expressions))


class KnownInputSchemaCache:
    """
    Decides, check by check, whether the schema facts of the input (*KnownInputSchema*) can be reused to validate a
    check.

    A check's columns are validated against the DataFrame with its input rows, and its SQL expressions (filters,
    custom messages, *sql_expression* expressions) against the DataFrame it is applied to. The *row_preserving*
    marker only concerns rows, so it is not relied on for the columns: the column names and types of those
    DataFrames are compared with the input's, and the facts are not used if an input column is missing, renamed,
    has a different type or is shadowed. The Spark Connect client caches a DataFrame's schema after the first read,
    so this costs at most one schema analysis per DataFrame, and none for the checks that return their input
    unchanged (e.g. row-level checks).

    Args:
        known_input: Schema facts of the input, or None if they can't be reused.
    """

    def __init__(self, known_input: KnownInputSchema | None):
        self._known_input = known_input

    def get(self, check_df: DataFrame, check_input_df: DataFrame) -> KnownInputSchema | None:
        """
        Returns the schema facts that hold for validating a check, or None if they can't be reused.

        Args:
            check_df: DataFrame the check is applied to; its SQL expressions are validated against it.
            check_input_df: DataFrame with the check's input rows; its columns are validated against it.

        Returns:
            The schema facts, without the resolved expressions if they don't hold for *check_df*, or None if they
            don't hold for *check_input_df*.
        """
        if self._known_input is None:
            return None
        if not self._known_input.holds_for(check_input_df.dtypes):
            self._known_input = None
            return None
        if self._known_input.holds_for(check_df.dtypes):
            return self._known_input
        return replace(self._known_input, resolved_expressions=frozenset())

    def clear(self) -> None:
        """Clears the schema facts, e.g. after a check that may have changed the rows."""
        self._known_input = None


def _get_sql_expression_argument(check: DQRule) -> str | None:
    """Returns the expression argument of a *sql_expression* check, or None for other checks."""
    if check.check_func is not check_funcs.sql_expression:
        return None
    if "expression" in check.check_func_kwargs:
        expression = check.check_func_kwargs["expression"]
    elif check.check_func_args:
        expression = check.check_func_args[0]
    else:
        return None  # should never happen, as it is validated for correct args when building rules
    return expression if isinstance(expression, str) else None


@dataclass(frozen=True)
class CheckColumnArguments:
    """
    The column(s) a check is applied to, and where the check defines them.

    Attributes:
        columns: The check columns, as defined in the check.
        is_list: True if they are the *columns* argument (a list), False if the *column* argument.
        args_index: Index in *check_func_args* if they are supplied positionally, otherwise None (the *column* /
            *columns* field of the check).
    """

    columns: list[str | Column]
    is_list: bool
    args_index: int | None = None


@dataclass(frozen=True)
class DQRuleManager:
    """
    Orchestrates the application of a data quality rule to a DataFrame and builds the final check result.

    The manager is responsible for:
    - Executing the rule using the appropriate row or dataset executor.
    - Applying any filter condition specified in the rule to the check result.
    - Combining user-defined and engine-provided metadata into the result.
    - Constructing the final structured output (including check name, function, columns, metadata, etc.)
      as a DQCheckResult.

    The manager does not implement the logic of individual checks. Instead, it delegates
    rule application to the appropriate DQRuleExecutor based on the rule type (row-level or dataset-level).

    Attributes:
        check: The DQRule instance that defines the check to apply.
        df: The DataFrame on which to apply the check (unless *process* is given another one).
        engine_user_metadata: Metadata provided by the engine (overridden by check.user_metadata if present).
        run_time_overwrite: Optional timestamp override. If None, current_timestamp() is used for per-micro-batch timestamps.
        ref_dfs: Optional reference DataFrames for dataset-level checks.
        run_id: Optional unique run id.
        input_df: Optional untouched input DataFrame (defaults to *df*). Check columns are validated against it,
            and dataset-level checks compute their aggregates from it.
        reference_cache: Optional per-run cache of compatible reference projections.
        known_input: Optional schema facts of the untouched input that still hold for *df* and *input_df*, i.e. no
            earlier check may have changed the rows. Plain check column names and SQL expressions found there are
            accepted without a schema analysis (an RPC on Spark Connect); everything else is still resolved by Spark.
    """

    check: DQRule
    df: DataFrame
    spark: SparkSession
    engine_user_metadata: dict[str, str]
    run_time_overwrite: datetime | None
    run_id: str
    ref_dfs: dict[str, DataFrame] | None = None
    suppress_skipped: bool = False
    rule_fingerprint: str | None = None
    rule_set_fingerprint: str | None = None
    input_df: DataFrame | None = None
    reference_cache: dict[tuple[str, str], DataFrame] | None = None
    known_input: KnownInputSchema | None = None

    @cached_property
    def user_metadata(self) -> dict[str, str]:
        """
        Returns user metadata as a dictionary.
        """
        if self.check.user_metadata is not None:
            # Checks defined in the user metadata override checks defined in the engine
            return (self.engine_user_metadata or {}) | self.check.user_metadata
        return self.engine_user_metadata or {}

    @cached_property
    def filter_condition(self) -> Column:
        """
        Returns the filter condition for the check.
        """
        return safe_filter_expr(self.check.filter)

    @cached_property
    def has_unsafe_filter(self) -> bool:
        """
        Returns True if the check filter contains unsafe SQL (e.g. a destructive statement keyword).

        This is a non-raising check: an unsafe filter causes the check to be skipped (like any other
        invalid filter) rather than aborting evaluation of the whole rule set. Note this does not apply to
        the *sql_query* check, whose query runs via *spark.sql* and is still hard-rejected in the executor.
        """
        filter_expr = self.check.effective_filter
        if not filter_expr:
            return False
        return not is_sql_query_safe(filter_expr)

    @cached_property
    def invalid_columns(self) -> list[str]:
        """
        Returns list of invalid check columns in the input DataFrame.

        Column names that contain characters requiring SQL identifier escaping (e.g. spaces, such as
        "Customer Name") are back-quoted so they are unambiguous in the skip / error messages.

        Only the *column* / *columns* fields of the check are validated. A column supplied positionally via
        *check_func_args* is not: the check is executed with it (and fails if it is invalid), as before.
        """
        arguments = self.check_column_arguments
        if arguments is None or arguments.args_index is not None:
            return []
        return [
            self._display_column_name(column)
            for column, resolved in zip(arguments.columns, self._resolved_check_columns)
            if resolved is None
        ]

    @cached_property
    def check_column_arguments(self) -> CheckColumnArguments | None:
        """
        Returns the column(s) the check is applied to, or None if it has none.

        These are the *column* or *columns* field of the check. For check functions registered with
        *register_for_column_name_resolution*, a *column* / *columns* argument supplied positionally via
        *check_func_args* is included too, so the column name fallback applies to it (see *execution_check*).
        """
        if self.check.column is not None:
            return CheckColumnArguments(columns=[self.check.column], is_list=False)
        if self.check.columns is not None:  # either column or columns can be provided, but not both
            return CheckColumnArguments(columns=list(self.check.columns), is_list=True)
        if self._resolves_column_names:
            return self._get_positional_column_arguments()
        return None

    @cached_property
    def execution_check(self) -> DQRule:
        """
        Returns the check to execute.

        For check functions registered with *register_for_column_name_resolution*, a check column that does not
        resolve as defined but names a top-level column (e.g. "amount (usd)", or a column literally named "a.b") is
        replaced with a reference to that column (see *_name_resolved_check*).
        Otherwise, and for all other check functions (including custom checks), this is *check* itself.

        The returned check is only used to compute the check condition. Reported check details and fingerprints
        come from *check*.
        """
        return self._name_resolved_check or self.check

    @cached_property
    def _name_resolved_check(self) -> DQRule | None:
        """
        Returns the check with each check column that resolves only by its name replaced with a reference to that
        column. Returns None if no check column is resolved by name, or if the resulting check cannot be resolved
        (e.g. there is no column with that name, or the name is ambiguous).

        Without name resolution such a check is skipped due to its invalid column (or, if the column is supplied
        positionally, fails), so its other arguments, e.g. limits or reference columns, are never evaluated. If one
        of them is invalid, the check with the resolved columns cannot be resolved either: None is returned and the
        check behaves exactly as without name resolution, with the same skip message.
        """
        arguments = self.check_column_arguments
        if arguments is None or not self._resolves_column_names:
            return None
        candidates = self._name_resolution_candidates
        if all(resolved is None or resolved is column for column, resolved in zip(arguments.columns, candidates)):
            return None

        columns = [column if resolved is None else resolved for column, resolved in zip(arguments.columns, candidates)]
        value: list[str | Column] | str | Column = columns if arguments.is_list else columns[0]
        if arguments.args_index is not None:
            check_func_args = list(self.check.check_func_args)
            check_func_args[arguments.args_index] = value
            name_resolved_check = self.check.replace(check_func_args=check_func_args)
        else:
            name_resolved_check = self.check.replace(**{"columns" if arguments.is_list else "column": value})
        return name_resolved_check if self._is_resolvable_check(name_resolved_check) else None

    def _is_resolvable_check(self, check: DQRule) -> bool:
        """
        Returns True if the condition of *check* can be built and resolved on the input DataFrame, otherwise False.

        This performs logical plan validation only, without triggering computation. Errors that only occur when the
        data is processed (e.g. an invalid regular expression) are not detected. For a dataset-level check, the
        check closure is applied with a copy of the reference cache, so the cache shared by the run is not modified.
        """
        try:
            if isinstance(check, DQDatasetRule):
                reference_cache = None if self.reference_cache is None else dict(self.reference_cache)
                result = DQRuleExecutorFactory.create(check).apply(
                    self.df, self.spark, self.ref_dfs, self.input_df, reference_cache
                )
                _ = result.check_df.select(result.condition).schema
            else:
                _ = self.df.select(check.get_check_condition()).schema
        except (PySparkException, DQXError, ValueError, TypeError) as e:
            logger.debug(
                "Check with columns resolved by name cannot be resolved; it is evaluated as defined", exc_info=e
            )
            return False
        return True

    @cached_property
    def _resolves_column_names(self) -> bool:
        return bool(getattr(self.check.check_func, CHECK_FUNC_COLUMN_NAME_RESOLUTION_ATTRIBUTE, False))

    @cached_property
    def _resolved_check_columns(self) -> list[str | Column | None]:
        """
        Returns each check column as it is used to compute the check condition, in the same order as
        *check_column_arguments*, or None if it cannot be resolved in the input DataFrame.

        Columns resolved by name are only used if the check with them can be resolved (see *_name_resolved_check*).
        """
        arguments = self.check_column_arguments
        if arguments is None:
            return []
        candidates = self._name_resolution_candidates
        if self._name_resolved_check is not None:
            return candidates
        return [resolved if resolved is column else None for column, resolved in zip(arguments.columns, candidates)]

    @cached_property
    def _name_resolution_candidates(self) -> list[str | Column | None]:
        """
        Returns each check column unchanged if it resolves as defined, a reference to the column it names otherwise
        (see *_resolve_check_column*), or None if it cannot be resolved.
        """
        arguments = self.check_column_arguments
        if arguments is None:
            return []
        return [self._resolve_check_column(column) for column in arguments.columns]

    def _resolve_check_column(self, column: str | Column) -> str | Column | None:
        """
        Returns the check column unchanged if it resolves in the input DataFrame. Otherwise, for check functions
        registered with *register_for_column_name_resolution*, returns a reference to the top-level column with that
        name (see *_get_column_name_reference*). Returns None if it cannot be resolved.

        Plain identifiers (e.g. "order") are not looked up by name: they are resolved by Spark only, as before.
        """
        if not self._is_invalid_check_column(column):
            return column
        if (
            self._resolves_column_names
            and isinstance(column, str)
            and not VALID_UNQUOTED_IDENTIFIER_PATTERN.fullmatch(column)
        ):
            return self._get_column_name_reference(column)
        return None

    @staticmethod
    def _get_column_name_reference(name: str) -> Column:
        """
        Returns a reference to the top-level column named *name*, which Spark resolves with the case sensitivity of
        the session (*spark.sql.caseSensitive*), as it does for any other column name.

        Whether such a column exists, and is the only one with that name, is decided when the check with the
        reference is resolved (see *_name_resolved_check*): a missing or ambiguous column (e.g. two columns whose
        names differ only in case) makes the check unresolvable, and it is skipped as without name resolution. The
        name is back-quoted when it contains a dot or a backtick, which Spark would otherwise read as a nested field
        or a quote.
        """
        if "." in name or "`" in name:
            return F.col(quote_column_name(name))
        return F.col(name)

    def _get_positional_column_arguments(self) -> CheckColumnArguments | None:
        """
        Returns the *column* or *columns* argument of the check function if it is supplied positionally via
        *check_func_args*, otherwise None.
        """
        if not self.check.check_func_args:
            return None
        signature = inspect.signature(self.check.check_func)
        try:
            bound = signature.bind_partial(*self.check.check_func_args)
        except TypeError:
            return None  # the check function rejects these arguments; it fails when the check is executed
        parameter_names = list(signature.parameters)
        column = bound.arguments.get("column")
        if isinstance(column, (str, Column)):
            return CheckColumnArguments(columns=[column], is_list=False, args_index=parameter_names.index("column"))
        columns = bound.arguments.get("columns")
        if isinstance(columns, (list, tuple)) and columns and all(isinstance(c, (str, Column)) for c in columns):
            return CheckColumnArguments(
                columns=list(columns), is_list=True, args_index=parameter_names.index("columns")
            )
        return None

    @staticmethod
    def _display_column_name(column: str | Column) -> str:
        """
        Returns the column name for use in skip / error messages, back-quoting names that require SQL
        identifier escaping (e.g. "Customer Name" -> "`Customer Name`").
        """
        name = get_column_name_or_alias(column)
        if is_simple_column_expression(name) or (name.startswith("`") and name.endswith("`")):
            return name
        return quote_column_name(name)

    @cached_property
    def has_invalid_columns(self) -> bool:
        """
        Returns a boolean indicating whether any of the specified check columns are invalid in the input DataFrame.
        """
        return bool(self.invalid_columns)

    @cached_property
    def has_invalid_filter(self) -> bool:
        """
        Returns a boolean indicating whether the filter is invalid in the input DataFrame.

        An unsafe filter is short-circuited here so that ``filter_condition`` (which rejects unsafe SQL by
        raising) is never compiled for it; the check is reported as skipped via ``_get_invalid_cols_message``.
        """
        filter_expr = self.check.effective_filter
        if not filter_expr:
            return False  # no filter to resolve; avoids a schema analysis round trip (an RPC on Spark Connect)
        if self.has_unsafe_filter:
            return True
        return self._is_invalid_column(filter_expr)

    @cached_property
    def has_invalid_custom_message(self) -> bool:
        """
        Returns a boolean indicating whether the custom message expression is invalid in the input DataFrame.
        """
        if self.check.message_expr is None:
            return False
        return self._is_invalid_column(self.check.message_expr)

    @cached_property
    def invalid_sql_expression(self) -> str | None:
        """
        Returns an invalid expression for sql expression check.
        """
        field_value = _get_sql_expression_argument(self.check)
        if field_value is not None and self._is_invalid_column(field_value):
            return field_value
        return None

    @cached_property
    def skip_message(self) -> str:
        """
        Returns the message explaining why the check evaluation is skipped, or an empty string if it is not skipped.
        """
        return self._get_invalid_cols_message()

    @cached_property
    def dataset_aggregate(self) -> DatasetAggregate | None:
        """
        Returns the aggregate of a built-in aggregate check that is not skipped, otherwise None.

        The engine adds the aggregates of all such checks to the DataFrame up front, computing compatible ones
        together, and then calls *process* with *aggregate_added=True*.
        """
        if not isinstance(self.check, DQDatasetRule) or self.skip_message:
            return None
        execution_check = self.execution_check
        if not isinstance(execution_check, DQDatasetRule):  # replace() keeps the type, this narrows it for typing
            return None
        _, closure, _ = execution_check.check
        return getattr(closure, DATASET_AGGREGATE_ATTRIBUTE, None)

    def process(self, df: DataFrame | None = None, aggregate_added: bool = False) -> DQCheckResult:
        """
        Process the data quality rule (check) and return results as DQCheckResult containing:
        - Column with the check result
        - optional DataFrame with the results of the check

        Skip the check evaluation if column or columns, or filter in the check cannot be resolved in the input
        DataFrame. Return the check result preserving all fields with message identifying invalid fields.

        Args:
            df: Optional DataFrame to apply the check to, e.g. the result of the previous checks. Defaults to *df*.
            aggregate_added: Whether *df* already has the metric column of *dataset_aggregate*, so only the
                condition column must be added.
        """
        df = self.df if df is None else df
        if self.skip_message:
            logger.warning(f"Skipping check '{self.check.name}': {self.skip_message}")
            if self.suppress_skipped:
                # return null condition so this check produces no entry in _errors/_warnings
                return DQCheckResult(condition=F.lit(None).cast(dq_result_item_schema), check_df=df)
            # overwrite message but preserve all other fields in the result, marking the check as skipped
            result_struct = self._build_result_struct(condition=F.lit(self.skip_message), skipped=True)
            return DQCheckResult(condition=result_struct, check_df=df)

        if aggregate_added and self.dataset_aggregate is not None:
            raw_result = DQCheckResult(
                condition=self.execution_check.get_check_condition(),
                check_df=self.dataset_aggregate.add_condition(df),
            )
        else:
            executor = DQRuleExecutorFactory.create(self.execution_check)
            raw_result = executor.apply(df, self.spark, self.ref_dfs, self.input_df, self.reference_cache)
        return self._wrap_result(raw_result)

    def _wrap_result(self, raw_result: DQCheckResult) -> DQCheckResult:
        result_struct = self._build_result_struct(raw_result.condition)
        check_result = F.when(self.filter_condition & raw_result.condition.isNotNull(), result_struct)
        return DQCheckResult(
            condition=check_result, check_df=raw_result.check_df, info_column_name=raw_result.info_column_name
        )

    def _build_result_struct(self, condition: Column, skipped: bool = False) -> Column:
        # Use current_timestamp() to make sure streaming gets per-micro-batch timestamps,
        # or use literal run time if explicitly overridden
        run_time_expr = F.current_timestamp() if self.run_time_overwrite is None else F.lit(self.run_time_overwrite)

        message_col = self._build_message_col(condition, skipped=skipped)

        values = {
            "name": F.lit(self.check.name),
            "message": message_col,
            "columns": self.check.columns_as_string_expr,
            "filter": F.lit(self.check.filter or None),
            "function": F.lit(self.check.check_func.__name__),
            "run_time": run_time_expr,
            "run_id": F.lit(self.run_id),
            # Cast keys and values to string so a mixed-type user_metadata (e.g. {"k": 2}) still
            # produces a MAP<STRING, STRING> matching dq_result_item_schema. Without the cast,
            # create_map infers a single value type (e.g. BIGINT) and fails to cast string values
            # (CAST_INVALID_INPUT) when the dict mixes strings and numbers.
            "user_metadata": F.create_map(
                *[
                    item
                    for key, value in self.user_metadata.items()
                    for item in (F.lit(key).cast("string"), F.lit(value).cast("string"))
                ]
            ),
            "rule_fingerprint": F.lit(self.rule_fingerprint),
            "rule_set_fingerprint": F.lit(self.rule_set_fingerprint),
            "skipped": F.lit(skipped or None),
        }

        # Cast each field to its target type instead of casting the whole struct to dq_result_item_schema:
        # Photon does not support struct-to-struct casts that change field types or nullability, so the
        # outer cast forced the projection building the result columns to fall back to the JVM.
        return F.struct(*[values[field.name].cast(field.dataType).alias(field.name) for field in dq_result_item_schema])

    def _build_message_col(self, condition: Column, skipped: bool = False) -> Column:
        """
        Builds the message column, using the default message or the user-supplied ``message_expr`` from the
        rule definition. The expression is evaluated as-is. Accepts either a Spark SQL expression string or a
        Spark Column.

        Args:
            condition: Default DQX condition message returned by evaluating the DQX check function
            skipped: Whether the check was skipped (default False)

        Returns:
            The custom DQX condition message if ``message_expr`` is set on the rule and the check was not skipped,
            otherwise the default DQX condition message.
        """
        if skipped:
            return condition

        if self.check.message_expr is None:
            return condition

        _max_message_length = 500
        message_expr = F.substr(
            F.expr(self.check.message_expr) if isinstance(self.check.message_expr, str) else self.check.message_expr,
            F.lit(1),
            F.lit(_max_message_length),
        )

        return F.when(condition.isNotNull(), message_expr).otherwise(F.lit(None).cast("string"))

    @cached_property
    def is_skipped(self) -> bool:
        """
        Returns True if the check evaluation is skipped, e.g. due to invalid columns, filter, or custom message.
        """
        return bool(
            self.has_invalid_columns
            or self.has_invalid_filter
            or self.has_invalid_custom_message
            or self.invalid_sql_expression
        )

    def _get_invalid_cols_message(self) -> str:
        """
        Returns invalid columns message containing info about invalid columns to check should be applied to or filter.
        """
        invalid_cols_message_parts = []

        if self.has_invalid_columns:
            invalid_cols_message_parts.append(
                f"Check evaluation skipped due to invalid check columns: {self.invalid_columns}"
            )

        if self.has_unsafe_filter:
            safe_filter = sanitize_for_logging(self.check.effective_filter or "")
            invalid_cols_message_parts.append(f"Check evaluation skipped due to unsafe check filter: '{safe_filter}'")
        elif self.has_invalid_filter:
            safe_filter = sanitize_for_logging(self.check.effective_filter or "")
            invalid_cols_message_parts.append(f"Check evaluation skipped due to invalid check filter: '{safe_filter}'")

        if self.has_invalid_custom_message:
            if isinstance(self.check.message_expr, str):
                custom_message_detail = f": '{self.check.message_expr}'"
            else:
                custom_message_detail = ""
            invalid_cols_message_parts.append(
                f"Check evaluation skipped due to invalid custom message expression{custom_message_detail}"
            )

        if self.invalid_sql_expression:
            invalid_cols_message_parts.append(
                f"Check evaluation skipped due to invalid sql expression: '{self.invalid_sql_expression}'"
            )

        invalid_cols_message = "; ".join(invalid_cols_message_parts)

        return invalid_cols_message

    def _is_invalid_check_column(self, column: str | Column) -> bool:
        """
        Returns True if a check column cannot be resolved in the input DataFrame, otherwise False.

        A string column is validated exactly as it will be executed: it is passed through
        *normalize_column_expr* (which back-quotes names requiring SQL identifier escaping, e.g.
        "Customer Name") first, so validation and execution agree and an unresolvable name is skipped
        rather than aborting the run.
        """
        if isinstance(column, str) and self._is_existing_top_level_column(column):
            return False
        resolved: str | Column = normalize_column_expr(column) if isinstance(column, str) else column
        return not self._resolves(self._check_input_df, resolved)

    @property
    def _check_input_df(self) -> DataFrame:
        return self.df if self.input_df is None else self.input_df

    @cached_property
    def _check_input_column_names(self) -> list[str]:
        if self.known_input is not None:
            return self.known_input.columns
        # On Spark Connect the schema is cached per DataFrame instance, and the managers of a run share their input
        # DataFrame, so this costs at most one schema analysis per DataFrame instead of one per check column.
        return self._check_input_df.columns

    def _is_existing_top_level_column(self, column: str) -> bool:
        """
        Returns True if *column* is a bare identifier that names exactly one top-level column of the input DataFrame.

        This lets plain column names skip the per-column schema analysis only when exactly one column matches both
        exactly and ignoring case. Expressions, nested paths, back-quoted names, case-insensitive matches (including
        case-variant column names), and ambiguous duplicates return False and are resolved by Spark. So are reserved
        keywords, which may not parse as bare identifiers (depending on the session's ANSI settings).
        """
        if not VALID_UNQUOTED_IDENTIFIER_PATTERN.fullmatch(column) or column.lower() in ANSI_RESERVED_KEYWORDS:
            return False
        columns = self._check_input_column_names
        return columns.count(column) == 1 and sum(name.casefold() == column.casefold() for name in columns) == 1

    def _is_invalid_column(self, column: str | Column) -> bool:
        """
        Returns True if the specified column or expression is invalid (i.e., cannot be resolved in the
        input DataFrame), otherwise False.

        Filters, custom message expressions, and SQL expressions are resolved against the current DataFrame,
        preserving support for columns added by an earlier check. Only the check's own columns are resolved
        against the untouched *input_df* (see *_is_invalid_check_column*).
        """
        if isinstance(column, str) and self.known_input is not None and column in self.known_input.resolved_expressions:
            return False
        return not self._resolves(self.df, column)

    def _resolves(self, df: DataFrame, column: str | Column) -> bool:
        """
        Returns True if the specified column or expression can be resolved in the given DataFrame.
        """
        try:
            col_expr = F.expr(column) if isinstance(column, str) else column
            _ = df.select(col_expr).schema  # perform logical plan validation without triggering computation
        except AnalysisException as e:
            # If column is not accessible or column expression cannot be evaluated, an AnalysisException is thrown.
            # Note: This does not cover all error conditions. Some issues only appear during a Spark action.
            logger.debug(
                f"Invalid column '{column}' provided in the check '{self.check.name}'",
                exc_info=e,
            )
            return False
        return True
