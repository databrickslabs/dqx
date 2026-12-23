import copy
import inspect
import itertools
import logging
import os
import threading
import re
import sys
from concurrent import futures
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime, timezone
from functools import cached_property
from typing import Any, cast
from uuid import uuid4

import pyspark.sql.functions as F
from pyspark.errors import AnalysisException
from pyspark.sql import DataFrame, Observation, SparkSession
from pyspark.sql.streaming import StreamingQuery

from databricks.labs.dqx.base import DQEngineBase, DQEngineCoreBase
from databricks.labs.dqx.checks_resolver import resolve_custom_check_functions_from_path
from databricks.labs.dqx.checks_serializer import deserialize_checks
from databricks.labs.dqx.rule_fingerprint import (
    compute_rule_set_fingerprint,
    compute_rule_set_fingerprint_by_metadata,
)
from databricks.labs.dqx.config_serializer import ConfigSerializer
from databricks.labs.dqx.checks_storage import (
    FileChecksStorageHandler,
    BaseChecksStorageHandlerFactory,
    ChecksStorageHandlerFactory,
    is_table_location,
)
from databricks.labs.dqx.config import (
    InputConfig,
    OutputConfig,
    FileChecksStorageConfig,
    BaseChecksStorageConfig,
    RunConfig,
    ExtraParams,
    ActionEventsConfig,
    TableActionsStorageConfig,
    LakebaseActionsStorageConfig,
)
from databricks.labs.dqx.check_funcs import RefTableDataFrames, add_dataset_aggregates
from databricks.labs.dqx.manager import (
    DQRuleManager,
    KnownInputSchema,
    KnownInputSchemaCache,
    build_known_input_schema,
    is_case_sensitive_resolution,
)
from databricks.labs.dqx.reporting_columns import ColumnArguments, DefaultColumnNames, merge_info_columns
from databricks.labs.dqx.rule import (
    Criticality,
    CHECK_FUNC_MIN_DBR_VERSION_ATTRIBUTE,
    CHECK_FUNC_MIN_DBR_VERSION_CONDITION_ATTRIBUTE,
    CHECK_FUNC_ROW_PRESERVING_ATTRIBUTE,
    CHECK_FUNC_ROW_PRESERVING_CONDITION_ATTRIBUTE,
    CHECK_FUNC_STREAMING_UNSUPPORTED_ATTRIBUTE,
    DQDatasetRule,
    DQRule,
    DQRowRule,
    CHECK_FUNC_REGISTRY_ORIGINAL_COLUMNS_PRESELECTION,
)
from databricks.labs.dqx.checks_validator import ChecksValidator, ChecksValidationStatus
from databricks.labs.dqx.schema import dq_result_schema
from databricks.labs.dqx.metrics_observer import DQMetricsObservation, DQMetricsObserver
from databricks.labs.dqx.metrics_listener import StreamingMetricsListener
from databricks.labs.dqx.io import read_input_data, save_dataframe_as_table, get_reference_dataframes
from databricks.labs.dqx.telemetry import telemetry_logger, log_telemetry, log_dataframe_telemetry, is_dlt_pipeline
from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.errors import (
    InvalidCheckError,
    InvalidConfigError,
    InvalidParameterError,
    TerminalActionError,
)
from databricks.labs.dqx.utils import (
    list_tables,
    safe_strip_file_from_path,
    resolve_variables,
    sanitize_for_logging,
    VariableValue,
)
from databricks.labs.dqx.io import is_one_time_trigger
from databricks.labs.dqx.actions.base import ActionContext, ActionResult, ActionServices
from databricks.labs.dqx.actions.dq_action import DQAction
from databricks.labs.dqx.actions.manager import DQActionManager
from databricks.labs.dqx.actions.evaluator import ActionEvaluator
from databricks.labs.dqx.actions.serializer import ActionSerializer
from databricks.labs.dqx.actions.state import ActionStateStore
from databricks.labs.dqx.actions.event_storage import ActionEventStoreFactory
from databricks.labs.dqx.secrets import SecretResolver
from databricks.labs.dqx.actions.delivery import WebhookClient
from databricks.labs.dqx.actions.log_sanitize import sanitize_for_log
from databricks.labs.dqx.checks_semantic_validator import ChecksSemanticValidator, ChecksSemanticValidationMode

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class UnobservedChecks:
    """Checked DataFrame whose summary metrics are not observed yet.

    Created by *DQEngineCore.apply_checks_unobserved*, and turned into the checked DataFrame with its observation by
    *observe_checked_df*. The observation is deferred so that the DataFrame can be cached before the metrics are
    attached on top of the cache.

    Attributes:
        df: The DataFrame with the result columns of the applied checks.
        checks: The applied checks, or None when there are none.
        skipped_checks: Fingerprints of the checks whose evaluation was skipped, or None when there are none.
    """

    df: DataFrame
    checks: list[DQRule] | None
    skipped_checks: set[str] | None


class DQEngineCore(DQEngineCoreBase):
    """Core engine to apply data quality checks to a DataFrame.

    Args:
        workspace_client: WorkspaceClient instance used to access the workspace.
        spark: Optional SparkSession to use. If not provided, the active session is used.
        extra_params: Optional extra parameters for the engine, such as result column names and run metadata.
        observer: Optional DQMetricsObserver for tracking data quality summary metrics.
        actions: Optional list of *DQAction* instances to evaluate after checks are applied.
    """

    def __init__(
        self,
        workspace_client: WorkspaceClient,
        spark: SparkSession | None = None,
        extra_params: ExtraParams | None = None,
        observer: DQMetricsObserver | None = None,
        actions: list[DQAction] | None = None,
    ):
        super().__init__(workspace_client)

        extra_params = extra_params or ExtraParams()

        self._result_column_names = {
            ColumnArguments.ERRORS: extra_params.result_column_names.get(
                ColumnArguments.ERRORS.value, DefaultColumnNames.ERRORS.value
            ),
            ColumnArguments.WARNINGS: extra_params.result_column_names.get(
                ColumnArguments.WARNINGS.value, DefaultColumnNames.WARNINGS.value
            ),
            ColumnArguments.INFO: extra_params.result_column_names.get(
                ColumnArguments.INFO.value, DefaultColumnNames.INFO.value
            ),
        }

        self.spark = SparkSession.builder.getOrCreate() if spark is None else spark
        self.run_time_overwrite = (
            datetime.fromisoformat(extra_params.run_time_overwrite) if extra_params.run_time_overwrite else None
        )
        self.engine_user_metadata = extra_params.user_metadata
        self.suppress_skipped = extra_params.suppress_skipped
        self.eagerly_validate_checks = extra_params.eagerly_validate_checks
        self.resolve_ref_tables_from_ref_dfs = extra_params.resolve_ref_tables_from_ref_dfs

        self.observer = observer
        if self.observer:
            self.observer.set_column_names(
                error_column_name=self._result_column_names[ColumnArguments.ERRORS],
                warning_column_name=self._result_column_names[ColumnArguments.WARNINGS],
            )
            self.observer.id_overwrite = extra_params.run_id_overwrite
            # run id is globally assigned for each engine instance
            self.run_id = self.observer.id
        else:
            self.run_id = extra_params.run_id_overwrite or str(uuid4())  # auto-generate if not provided

        self._actions = actions or []
        # Stored for construction-time validation (see below) and reserved for lower-level use.
        # Batch action evaluation is orchestrated by DQEngine, not DQEngineCore.
        if self._actions and self.observer is None:
            raise InvalidParameterError("Actions require a metrics observer; provide observer=...")

    @cached_property
    def result_column_names(self) -> dict[ColumnArguments, str]:
        return self._result_column_names

    def apply_checks(
        self, df: DataFrame, checks: list[DQRule], ref_dfs: dict[str, DataFrame] | None = None
    ) -> DataFrame | tuple[DataFrame, Observation]:
        """Apply data quality checks to the given DataFrame.

        Args:
            df: Input DataFrame to check.
            checks: List of checks to apply. Each check must be a *DQRule* instance.
            ref_dfs: Optional reference DataFrames to use in the checks.

        Returns:
            A DataFrame with errors and warnings result columns and an optional Observation which tracks data quality
            summary metrics. Summary metrics are returned by any `DQEngine` with an `observer` specified.

        Raises:
            InvalidCheckError: If any of the checks are invalid.
        """
        unobserved = self.apply_checks_unobserved(df, checks, ref_dfs)
        return self._observe_metrics(unobserved.df, unobserved.checks, unobserved.skipped_checks)

    def apply_checks_unobserved(
        self, df: DataFrame, checks: list[DQRule], ref_dfs: dict[str, DataFrame] | None = None
    ) -> UnobservedChecks:
        """Apply data quality checks to the given DataFrame without observing its summary metrics.

        Pass the result to *observe_checked_df* to attach the summary metrics. Observing is a separate step so that
        the checked DataFrame can be cached first: metrics observed below a cache are not reported to the caller.

        Args:
            df: Input DataFrame to check.
            checks: List of checks to apply. Each check must be a *DQRule* instance.
            ref_dfs: Optional reference DataFrames to use in the checks.

        Returns:
            The checked DataFrame with the result columns, and the details needed to observe its summary metrics.

        Raises:
            InvalidCheckError: If any of the checks are invalid.
        """
        self._validate_result_column_collisions(df)
        if ref_dfs is not None and self.resolve_ref_tables_from_ref_dfs:
            ref_dfs = RefTableDataFrames(ref_dfs)

        if not checks:
            return UnobservedChecks(df=self._append_empty_checks(df), checks=None, skipped_checks=None)

        if not DQEngineCore._all_are_dq_rules(checks):
            raise InvalidCheckError(
                "All elements in the 'checks' list must be instances of DQRule. "
                "Use 'apply_checks_by_metadata' to pass checks as list of dicts instead."
            )

        self._validate_dbr_version_requirements(checks)
        self._validate_streaming_support(df, checks)

        warning_checks = self._get_check_columns(checks, Criticality.WARN.value)
        error_checks = self._get_check_columns(checks, Criticality.ERROR.value)

        rule_set_fingerprint = compute_rule_set_fingerprint(checks) if checks else None
        reference_cache: dict[tuple[str, str], DataFrame] = {}
        case_sensitive = _read_case_sensitivity_for_array_paths(self.spark, checks)
        # One schema analysis validates the SQL expressions of every check that sees the input's rows and columns.
        # Without eager validation, checks are not validated at all, so there is nothing to resolve up front.
        known_input = (
            build_known_input_schema(df, _checks_validated_before_row_changes(error_checks + warning_checks))
            if self.eagerly_validate_checks
            else None
        )
        checks_before_row_changes = itertools.takewhile(_keeps_input_rows, error_checks + warning_checks)
        input_managers = {
            id(check): DQRuleManager(
                check=self._preselect_original_columns(df, check),
                df=df,
                spark=self.spark,
                run_id=self.run_id,
                engine_user_metadata=self.engine_user_metadata,
                run_time_overwrite=self.run_time_overwrite,
                ref_dfs=ref_dfs,
                suppress_skipped=self.suppress_skipped,
                eagerly_validate_checks=self.eagerly_validate_checks,
                rule_fingerprint=check.rule_fingerprint,
                rule_set_fingerprint=rule_set_fingerprint,
                input_df=df,
                reference_cache=reference_cache,
                case_sensitive=case_sensitive,
                known_input=known_input,
            )
            for check in checks_before_row_changes
            if isinstance(check, DQDatasetRule)
        }

        input_managers = {key: manager for key, manager in input_managers.items() if not manager.skip_message}
        shared_aggregates = [
            manager.dataset_aggregate for manager in input_managers.values() if manager.dataset_aggregate is not None
        ]
        result_df = add_dataset_aggregates(df, df, shared_aggregates)

        result_df, skipped_error_checks, known_input_cache_after_errors = self._create_results_array(
            result_df,
            error_checks,
            self._result_column_names[ColumnArguments.ERRORS],
            self._result_column_names[ColumnArguments.INFO],
            ref_dfs,
            rule_set_fingerprint=rule_set_fingerprint,
            input_df=df,
            reference_cache=reference_cache,
            input_managers=input_managers,
            case_sensitive=case_sensitive,
            # The shared aggregates only add columns, so the input's schema facts still hold for result_df
            known_input_cache=KnownInputSchemaCache(known_input),
        )
        result_df, skipped_warning_checks, _ = self._create_results_array(
            result_df,
            warning_checks,
            self._result_column_names[ColumnArguments.WARNINGS],
            self._result_column_names[ColumnArguments.INFO],
            ref_dfs,
            rule_set_fingerprint=rule_set_fingerprint,
            input_df=df,
            reference_cache=reference_cache,
            input_managers=input_managers,
            case_sensitive=case_sensitive,
            known_input_cache=known_input_cache_after_errors,
        )
        if shared_aggregates:
            result_df = result_df.drop(*[aggregate.metric_col for aggregate in shared_aggregates])

        # Duplicate check names are intentionally preserved — if two rules share a name,
        # check_metrics will report each occurrence separately so the user can spot the overlap.
        return UnobservedChecks(
            df=result_df,
            checks=checks,
            skipped_checks=skipped_error_checks | skipped_warning_checks,
        )

    def _validate_result_column_collisions(self, df: DataFrame) -> None:
        df_columns = set(df.columns)
        errors_col = self._result_column_names[ColumnArguments.ERRORS]
        warnings_col = self._result_column_names[ColumnArguments.WARNINGS]
        info_col = self._result_column_names[ColumnArguments.INFO]

        result_collisions = [col for col in (errors_col, warnings_col, info_col) if col in df_columns]
        if result_collisions:
            collisions_str = ", ".join(result_collisions)
            raise InvalidParameterError(
                "Input DataFrame contains reserved DQX result columns: "
                f"{collisions_str}. Rename input columns or configure extra params in 'DQEngine' for 'result_column_names'."
            )

    def apply_checks_and_split(
        self, df: DataFrame, checks: list[DQRule], ref_dfs: dict[str, DataFrame] | None = None
    ) -> tuple[DataFrame, DataFrame] | tuple[DataFrame, DataFrame, Observation]:
        """Apply data quality checks to the given DataFrame and split the results into two DataFrames
        ("good" and "bad").

        Args:
            df: Input DataFrame to check.
            checks: List of checks to apply. Each check must be a *DQRule* instance.
            ref_dfs: Optional reference DataFrames to use in the checks.

        Returns:
            A tuple of two DataFrames: "good" (may include rows with warnings but no result columns) and "bad" (rows
            with errors or warnings and the corresponding result columns) and an optional Observation which tracks data
            quality summary metrics. Summary metrics are returned by any `DQEngine` with an `observer` specified.

        Raises:
            InvalidCheckError: If any of the checks are invalid.
        """
        if not DQEngineCore._all_are_dq_rules(checks):
            raise InvalidCheckError(
                "All elements in the 'checks' list must be instances of DQRule. Use 'apply_checks_by_metadata_and_split' to pass checks as list of dicts instead."
            )

        observed_result = self.apply_checks(df, checks, ref_dfs)

        if isinstance(observed_result, tuple):
            checked_df, observation = observed_result
            good_df = self.get_valid(checked_df)
            bad_df = self.get_invalid(checked_df)
            return good_df, bad_df, observation

        good_df = self.get_valid(observed_result)
        bad_df = self.get_invalid(observed_result)
        return good_df, bad_df

    def apply_checks_by_metadata(
        self,
        df: DataFrame,
        checks: list[dict],
        custom_check_functions: dict[str, Callable] | None = None,
        ref_dfs: dict[str, DataFrame] | None = None,
    ) -> DataFrame | tuple[DataFrame, Observation]:
        """Apply data quality checks defined as metadata to the given DataFrame.

        Args:
            df: Input DataFrame to check.
            checks: List of dictionaries describing checks. Each check dictionary must contain the following:
                - *check* - A check definition including check function and arguments to use.
                - *name* - Optional name for the resulting column. Auto-generated if not provided.
                - *criticality* - Optional; either *error* (rows go only to the "bad" DataFrame) or *warn*
                  (rows appear in both DataFrames).
            custom_check_functions: Optional dictionary with custom check functions (e.g., *globals()* of the calling module).
            ref_dfs: Optional reference DataFrames to use in the checks.

        Returns:
            A DataFrame with errors and warnings result columns and an optional Observation which tracks data quality
            summary metrics. Summary metrics are returned by any `DQEngine` with an `observer` specified.
        """
        dq_rule_checks = deserialize_checks(checks, custom_check_functions)
        return self.apply_checks(df, dq_rule_checks, ref_dfs)

    def apply_checks_by_metadata_and_split(
        self,
        df: DataFrame,
        checks: list[dict],
        custom_check_functions: dict[str, Callable] | None = None,
        ref_dfs: dict[str, DataFrame] | None = None,
    ) -> tuple[DataFrame, DataFrame] | tuple[DataFrame, DataFrame, Observation]:
        """Apply data quality checks defined as metadata to the given DataFrame and split the results into
        two DataFrames ("good" and "bad").

        Args:
            df: Input DataFrame to check.
            checks: List of dictionaries describing checks. Each check dictionary must contain the following:
                - *check* - A check definition including check function and arguments to use.
                - *name* - Optional name for the resulting column. Auto-generated if not provided.
                - *criticality* - Optional; either *error* (rows go only to the "bad" DataFrame) or *warn*
                  (rows appear in both DataFrames).
            custom_check_functions: Optional dictionary with custom check functions (e.g., *globals()* of the calling module).
            ref_dfs: Optional reference DataFrames to use in the checks.

        Returns:
            A tuple of two DataFrames: "good" (may include rows with warnings but no result columns) and "bad" (rows
            with errors or warnings and the corresponding result columns) and an optional Observation which tracks data
            quality summary metrics. Summary metrics are returned by any `DQEngine` with an `observer` specified.

        Raises:
            InvalidCheckError: If any of the checks are invalid.
        """
        dq_rule_checks = deserialize_checks(checks, custom_check_functions)

        good_df, bad_df, *observations = self.apply_checks_and_split(df, dq_rule_checks, ref_dfs)

        # An observation is only returned when observe() was actually wired (an observer is set and we
        # are not inside a Spark Declarative Pipeline, where it is skipped). Key off the returned shape
        # rather than self.observer so the SDP path (observer set, observe() skipped) does not raise.
        if observations:
            return good_df, bad_df, observations[0]

        return good_df, bad_df

    @staticmethod
    def validate_checks(
        checks: list[dict],
        custom_check_functions: dict[str, Callable] | None = None,
        validate_custom_check_functions: bool = True,
        semantic_validation_mode: str | None = ChecksSemanticValidationMode.WARN,
    ) -> ChecksValidationStatus:
        """
        Validate checks defined as metadata to ensure they conform to the expected
        structure and types, and are semantically consistent as a ruleset.

        Structural validation checks for required keys, callable functions, and
        correct argument types. Semantic validation detects duplicate rules and
        similar rules with conflicting arguments (e.g. two is_in_range checks on
        the same column with different thresholds).

        Note:
            Rules using raw Spark SQL expressions are not deeply inspected during
            semantic validation — only structured metadata is compared.

        Args:
            checks: List of checks to apply to the DataFrame. Each check should be a dictionary.
            custom_check_functions: Optional dictionary with custom check functions
                (e.g., *globals()* of the calling module).
            validate_custom_check_functions: If True, validate custom check functions.
            semantic_validation_mode: Controls how semantic issues are surfaced.
                Use *ChecksSemanticValidationMode.WARN* (default) to log warnings,
                *ChecksSemanticValidationMode.FAIL* to raise on any issue, or
                *None* to skip semantic validation entirely.

        Returns:
            ChecksValidationStatus indicating the structural validation result.

        Raises:
            ValueError: If semantic_validation_mode is FAIL and issues are found.
        """
        status = ChecksValidator.validate_checks(checks, custom_check_functions, validate_custom_check_functions)

        if semantic_validation_mode is not None:
            ChecksSemanticValidator.apply(checks, mode=semantic_validation_mode)

        return status

    def get_invalid(self, df: DataFrame) -> DataFrame:
        """
        Return records that violate data quality checks (rows with warnings or errors).

        Args:
            df: Input DataFrame.

        Returns:
            DataFrame with rows that have errors or warnings and the corresponding result columns.
        """
        return df.where(
            F.col(self._result_column_names[ColumnArguments.ERRORS]).isNotNull()
            | F.col(self._result_column_names[ColumnArguments.WARNINGS]).isNotNull()
        )

    def get_valid(self, df: DataFrame) -> DataFrame:
        """
        Return records that do not violate data quality checks (rows with warnings but no errors).

        Args:
            df: Input DataFrame.

        Returns:
            DataFrame with warning rows but without the results columns.
        """
        return df.where(F.col(self._result_column_names[ColumnArguments.ERRORS]).isNull()).drop(
            self._result_column_names[ColumnArguments.ERRORS], self._result_column_names[ColumnArguments.WARNINGS]
        )

    @staticmethod
    def load_checks_from_local_file(filepath: str, variables: dict[str, VariableValue] | None = None) -> list[dict]:
        """
        Load DQ rules (checks) from a local JSON or YAML file.

        The returned checks can be used as input to *apply_checks_by_metadata*.

        **Security note:** variable values substituted into **sql_expression** checks are
        not sanitized. Callers must ensure that variable values come from trusted sources.

        Args:
            filepath: Path to a file containing checks definitions.
            variables: Optional mapping of placeholder names to replacement values. Replaces placeholders
                in all string values of the check definitions before returning.

        Returns:
            List of DQ rules.
        """
        checks = FileChecksStorageHandler().load(FileChecksStorageConfig(location=filepath))
        return resolve_variables(checks=checks, variables=variables)

    @staticmethod
    def save_checks_in_local_file(checks: list[dict], filepath: str):
        """
        Save DQ rules (checks) to a local YAML or JSON file.

        Args:
            checks: List of DQ rules (checks) to save.
            filepath: Path to a file where the checks definitions will be saved.
        """
        return FileChecksStorageHandler().save(checks, FileChecksStorageConfig(location=filepath))

    @staticmethod
    def _get_check_columns(checks: list[DQRule], criticality: str) -> list[DQRule]:
        """Get check columns based on criticality.

        Args:
            checks: list of checks to apply to the DataFrame
            criticality: criticality

        Returns:
            list of check columns
        """
        return [check for check in checks if check.criticality == criticality]

    @staticmethod
    def _all_are_dq_rules(checks: list[DQRule]) -> bool:
        """Check if all elements in the checks list are instances of DQRule."""
        return all(isinstance(check, DQRule) for check in checks)

    @staticmethod
    def _validate_streaming_support(df: DataFrame, checks: list[DQRule]) -> None:
        """Raise InvalidCheckError if *df* is streaming and any check cannot run on a streaming DataFrame.

        A check function declares this by being decorated with *not_supported_in_streaming*. Failing here names
        the checks up front, instead of the streaming query failing later with a Spark error that does not
        mention them.

        Args:
            df: Input DataFrame the checks are applied to.
            checks: List of DQRule instances to validate.

        Raises:
            InvalidCheckError: If *df* is streaming and any check function is marked as not supported in streaming.
        """
        flagged = [
            check for check in checks if getattr(check.check_func, CHECK_FUNC_STREAMING_UNSUPPORTED_ATTRIBUTE, False)
        ]
        # Reading df.isStreaming is an RPC on Spark Connect, so it is skipped when no check needs it.
        if flagged and df.isStreaming:
            unsupported = sorted({f"{check.name} ({check.check_func.__name__})" for check in flagged})
            raise InvalidCheckError(
                "These dataset-level checks are not supported on streaming DataFrames, because Structured "
                "Streaming cannot run the window functions or aggregations they use: "
                f"{sanitize_for_logging(', '.join(unsupported))}. Apply them to a batch DataFrame, or to each "
                "micro-batch inside foreachBatch."
            )

    def _validate_dbr_version_requirements(self, checks: list[DQRule]) -> None:
        """Raise InvalidCheckError if the current Databricks Runtime version is below the version required by any check.

        The requirement is declared by decorating a check function with *requires_dbr_version("major.minor")*,
        optionally with a *when* condition that limits it to rules whose arguments satisfy the condition.
        The current DBR version is resolved via the *current_version().dbr_version* Spark SQL function and compared
        as a *(major, minor)* tuple. The version string may carry a suffix (for example *"18.2.x-photon-scala2.13"*
        on serverless or *"15.4 LTS"*), and in Lakeflow Spark Declarative Pipelines it carries a runtime prefix
        (for example *"dlt:18.3.8-delta-pipelines-photon-..."*); the *"dlt:"* prefix is ignored only when running
        inside a pipeline, and only the leading *major* and optional *minor* are used. A bare-major
        serverless form such as *"17.x-photon-scala2.13"* has no numeric minor, so only the major is compared
        (for example *"17.x"* satisfies a *"17.1"* requirement).

        When the version cannot be determined - *current_version().dbr_version* returns null or empty - the
        requirement is not enforced rather than blocking an environment that may well support the check.

        Args:
            checks: List of DQRule instances to validate.

        Raises:
            InvalidCheckError: If the current DBR version is below the maximum required version, if the
                *current_version()* function is unavailable (non-Databricks environment), or if a non-empty
                version string has no leading *major.minor* and cannot be parsed.
        """
        versioned = {
            c.check_func.__name__: required for c in checks if (required := _required_dbr_version(c)) is not None
        }

        if not versioned:
            return

        required = max(versioned.values())
        try:
            rows = self.spark.sql("select current_version().dbr_version as dbr_version").collect()
            dbr_version_str = rows[0]["dbr_version"] if rows else None
        except AnalysisException as e:
            raise InvalidCheckError(
                "Check functions with a DBR version requirement can only run on Databricks Runtime. "
                f"Failed to resolve the current DBR version: {e}"
            ) from e

        # When the version cannot be determined (null or empty), skip enforcement rather than blocking an
        # environment that may well support the check.
        if dbr_version_str is None or not dbr_version_str.strip():
            return

        version_pattern = r"\s*(\d+)(?:\.(\d+))?"
        if is_dlt_pipeline(self.spark):
            # Lakeflow Spark Declarative Pipelines report the runtime with a "dlt:" prefix before the version.
            version_pattern = r"\s*(?:dlt:)?(\d+)(?:\.(\d+))?"
        match = re.match(version_pattern, dbr_version_str)
        if match is None:
            raise InvalidCheckError(f"Cannot parse Databricks Runtime version: '{dbr_version_str}'.")
        minor = int(match.group(2)) if match.group(2) is not None else sys.maxsize
        current = (int(match.group(1)), minor)

        if current < required:
            check_names = ", ".join(sorted(versioned))
            required_str = f"{required[0]}.{required[1]}"
            raise InvalidCheckError(
                f"Check functions [{check_names}] require Databricks Runtime >= {required_str}, "
                f"but the current version is {dbr_version_str}."
            )

    def _preselect_original_columns(self, df: DataFrame, check: DQRule) -> DQRule:
        """
        Certain data quality checks (such as has_valid_schema) require access to the DataFrame's original schema—before
        any DQX metadata columns, e.g.
         * DQX result columns (e.g. '_warnings' and '_errors')
         * Internal columns added by dataset-level checks
        To enable this, check functions that need the original schema must be registered with
        the register_for_original_columns_preselection decorator.

        Args:
            df: Input DataFrame
            check: Updated DQRule
        """
        # check func does not require original columns
        if check.check_func.__name__ not in CHECK_FUNC_REGISTRY_ORIGINAL_COLUMNS_PRESELECTION:
            return check

        # columns already provided in the check func kwargs
        if check.check_func_kwargs.get("columns"):
            return check

        # columns already provided in the check func args
        if check.check_func_args:
            check_func_signature = inspect.signature(check.check_func)
            if check_func_signature.parameters.get("columns"):
                return check

        # preselect original columns
        rule_kwargs = check.check_func_kwargs.copy()
        rule_kwargs["columns"] = [col for col in df.columns if col not in set(self._result_column_names.values())]
        return check.replace(check_func_kwargs=rule_kwargs)

    def _append_empty_checks(self, df: DataFrame) -> DataFrame:
        """Append empty checks at the end of DataFrame.

        Args:
            df: DataFrame without checks

        Returns:
            DataFrame with checks
        """
        return df.select(
            "*",
            F.lit(None).cast(dq_result_schema).alias(self._result_column_names[ColumnArguments.ERRORS]),
            F.lit(None).cast(dq_result_schema).alias(self._result_column_names[ColumnArguments.WARNINGS]),
        )

    def _create_results_array(
        self,
        df: DataFrame,
        checks: list[DQRule],
        dest_col: str,
        dest_info_col: str,
        ref_dfs: dict[str, DataFrame] | None = None,
        rule_set_fingerprint: str | None = None,
        input_df: DataFrame | None = None,
        reference_cache: dict[tuple[str, str], DataFrame] | None = None,
        input_managers: dict[int, DQRuleManager] | None = None,
        case_sensitive: bool | None = None,
        known_input_cache: KnownInputSchemaCache | None = None,
    ) -> tuple[DataFrame, set[str], KnownInputSchemaCache]:
        """
        Apply a list of data quality checks to a DataFrame and assemble their results into an array column.

        This method:
        - Applies each check using a DQRuleManager.
        - Collects the individual check conditions into an array, filtering out empty results.
        - Adds a new array column that contains only failing checks (if any), or null otherwise.

        Args:
            df: The input DataFrame to which checks are applied.
            checks: List of DQRule instances representing the checks to apply.
            dest_col: Name of the output column where the check results map will be stored.
            dest_info_col: Name of the output column where the check info struct will be stored.
            ref_dfs: Optional dictionary of reference DataFrames, keyed by name, for use by dataset-level checks.
            rule_set_fingerprint: Fingerprint of the rule set
            input_df: Untouched input DataFrame (without result columns). Defaults to *df*.
            reference_cache: Optional per-run cache of compatible reference projections.
            input_managers: Managers of the checks that read *input_df*, keyed by check id. The metric columns of
                their built-in aggregates must already be present in *df*. Other checks read *df*, or the result of
                the last check that may have changed the rows.
            case_sensitive: Optional case sensitivity of name resolution, read once per run and used to match array
                paths against the schema.
            known_input_cache: Cache of the schema facts of *input_df* used to validate checks without a schema
                analysis (an RPC on Spark Connect). Reuse ends once a check may have changed the rows, and the facts
                are only used for a DataFrame whose column names and types still match the input's.

        Returns:
            DataFrame with an added array column (*dest_col*) containing the results of the applied checks, the
            fingerprints of checks whose evaluation was skipped, and the cache of the input's schema facts for
            checks validated against the returned DataFrame.
        """
        known_input_cache = known_input_cache or KnownInputSchemaCache(None)
        if not checks:
            # No checks then just append a null array result
            return df.select("*", F.lit(None).cast(dq_result_schema).alias(dest_col)), set(), known_input_cache

        check_conditions = []
        skipped_checks: set[str] = set()
        info_col_names: list[str] = []
        input_df = df if input_df is None else input_df

        def build_manager(
            check: DQRule, manager_df: DataFrame, check_input_df: DataFrame, check_known_input: KnownInputSchema | None
        ) -> DQRuleManager:
            return DQRuleManager(
                # each check pass may add new columns to the df and certain checks require original columns
                check=self._preselect_original_columns(input_df, check),
                df=manager_df,
                spark=self.spark,
                run_id=self.run_id,
                engine_user_metadata=self.engine_user_metadata,
                run_time_overwrite=self.run_time_overwrite,
                ref_dfs=ref_dfs,
                suppress_skipped=self.suppress_skipped,
                eagerly_validate_checks=self.eagerly_validate_checks,
                rule_fingerprint=check.rule_fingerprint,
                rule_set_fingerprint=rule_set_fingerprint,
                input_df=check_input_df,
                reference_cache=reference_cache,
                case_sensitive=case_sensitive,
                known_input=check_known_input,
            )

        current_df = df
        rows_df = df
        input_managers = input_managers or {}
        for check in checks:
            reads_input = id(check) in input_managers
            manager = (
                input_managers[id(check)]
                if reads_input
                else build_manager(check, current_df, rows_df, known_input_cache.get(current_df, rows_df))
            )
            log_telemetry(self.ws, "check", manager.check.check_func.__name__)
            result = manager.process(current_df, aggregate_added=reads_input)
            check_conditions.append(result.condition)
            if manager.is_skipped:
                skipped_checks.add(check.rule_fingerprint)
            if result.info_column_name:
                # dataset-level checks can optionally add an info column to the result DataFrame
                info_col_names.append(result.info_column_name)
            # The DataFrame should contain any new columns added by the dataset-level checks
            # to satisfy the check condition.
            current_df = result.check_df
            if not _keeps_input_rows(check):
                rows_df = current_df  # later checks must see the rows this check may have changed
                known_input_cache.clear()

        # Build array of non-null results
        combined_result_array = F.array_compact(F.array(*check_conditions))

        # Add array column with failing checks, or null if none
        result_df = current_df.withColumn(
            dest_col,
            F.when(F.size(combined_result_array) > 0, combined_result_array).otherwise(
                F.lit(None).cast(dq_result_schema)
            ),
        )

        result_df = merge_info_columns(dest_info_col, result_df, info_col_names=info_col_names)
        # Only checks that return a new DataFrame (e.g. dataset-level checks) can add temporary columns, so skip reading
        # the result schema (an RPC on Spark Connect) when every check returned the input DataFrame unchanged.
        if current_df is not df:
            result_df = self._drop_temporary_columns(result_df, df, dest_col, dest_info_col)

        # The result and info columns are added and only temporary columns dropped, so the facts hold for result_df if
        # they were found to hold for current_df.
        return result_df, skipped_checks, known_input_cache

    def _drop_temporary_columns(
        self, result_df: DataFrame, df: DataFrame, dest_col: str, dest_info_col: str
    ) -> DataFrame:
        """
        Drop the temporary columns that checks added to build their conditions, preserving the result columns.

        Args:
            result_df: DataFrame with the check results.
            df: DataFrame the checks were applied to; its columns are kept.
            dest_col: Name of the result column being built.
            dest_info_col: Name of the info column being built.

        Returns:
            *result_df* without the temporary columns.
        """
        original_columns = set(df.columns)
        kept_columns = {
            dest_col,
            dest_info_col,
            self._result_column_names[ColumnArguments.ERRORS],
            self._result_column_names[ColumnArguments.WARNINGS],
        }
        columns_to_drop = [col for col in result_df.columns if col not in original_columns and col not in kept_columns]
        return result_df.drop(*columns_to_drop) if columns_to_drop else result_df

    def _observe_metrics(
        self, df: DataFrame, checks: list[DQRule] | None = None, skipped_checks: set[str] | None = None
    ) -> DataFrame | tuple[DataFrame, Observation]:
        """
        Adds Spark observable metrics to the input DataFrame.

        Args:
            df: Input DataFrame
            checks: Optional list of applied checks to include per-check metrics.
            skipped_checks: Optional fingerprints of checks whose evaluation was skipped.

        Returns:
            The unmodified DataFrame with observed metrics and the corresponding Spark Observation
        """
        return observe_checked_df(self.observer, self.spark, df, checks, skipped_checks)


def observe_checked_df(
    observer: DQMetricsObserver | None,
    spark: SparkSession,
    df: DataFrame,
    checks: list[DQRule] | None = None,
    skipped_checks: set[str] | None = None,
) -> DataFrame | tuple[DataFrame, Observation]:
    """Attach the summary metrics of checked data to its DataFrame as a Spark Observation.

    Args:
        observer: The metrics observer of the engine, or None when the engine has no observer.
        spark: The Spark session the DataFrame belongs to, used to detect a Spark Declarative Pipeline.
        df: The checked DataFrame with its result columns.
        checks: Optional list of applied checks to include per-check metrics.
        skipped_checks: Optional fingerprints of checks whose evaluation was skipped.

    Returns:
        The DataFrame with the observed metrics and the corresponding Spark Observation. Only the DataFrame is
        returned when there is no observer, when no metrics apply, or in a Spark Declarative Pipeline.
    """
    if observer is None:
        return df

    # Inside a Spark Declarative Pipeline (SDP / Lakeflow / DLT) the runtime — not the caller —
    # triggers the write, so an attached observe() never has an accessible result (observation.get
    # stalls, the streaming listener receives no events). Skip wiring observe() there: apply_checks*
    # returns the DataFrame unchanged (no tuple, no wasted/inaccessible observation), and metrics are
    # instead computed by DQEngine.compute_summary_metrics over the checked table. The engine's
    # observer (incl. its custom_metrics) is still used by that method.
    if is_dlt_pipeline(spark):
        logger.warning(
            "Spark Declarative Pipeline detected: observe()-based summary metrics are disabled. "
            "Compute metrics with DQEngine.compute_summary_metrics(...) instead (e.g. in a materialized view or a foreachBatch sink)."
        )
        return df

    metric_exprs = [F.expr(m) for m in observer.get_metrics(checks, df, skipped_checks)]
    if not metric_exprs:
        return df

    observation = observer.observation
    if df.isStreaming:
        return df.observe(observer.id, *metric_exprs), observation

    return df.observe(observation, *metric_exprs), observation


def _checks_validated_before_row_changes(checks: list[DQRule]) -> list[DQRule]:
    """
    Return the leading *checks* that are validated before any check may have changed the rows, i.e. up to and
    including the first check that may change them (it is validated before it is applied).
    """
    validated = []
    for check in checks:
        validated.append(check)
        if not _keeps_input_rows(check):
            break
    return validated


def _read_case_sensitivity_for_array_paths(spark: SparkSession, checks: list[DQRule]) -> bool | None:
    """Reads the case sensitivity of name resolution once per run, if any check uses an array path.

    Array paths are matched against the schema with it. Reading it once rather than once per rule avoids a
    round trip per rule on compute that does not expose the setting.

    Args:
        spark: The Spark session.
        checks: The checks to apply.

    Returns:
        True or False if a check uses an array path, otherwise None (not read).
    """
    if any(isinstance(check, DQRowRule) and check.array_path is not None for check in checks):
        return is_case_sensitive_resolution(spark)
    return None


def _keeps_input_rows(check: DQRule) -> bool:
    """
    Return True if applying *check* keeps the rows of its input DataFrame (it may still add columns).

    Row-level checks always keep the rows. Dataset-level checks keep them only if their check function is marked
    with the *row_preserving* decorator, and its *when* condition, if any, holds for the check's arguments;
    unmarked (e.g. custom) checks are treated as possibly changing the rows.
    """
    if isinstance(check, DQRowRule):
        return True
    if not getattr(check.check_func, CHECK_FUNC_ROW_PRESERVING_ATTRIBUTE, False):
        return False
    condition = getattr(check.check_func, CHECK_FUNC_ROW_PRESERVING_CONDITION_ATTRIBUTE, None)
    return condition is None or bool(condition(_check_arguments(check)))


def _check_arguments(check: DQRule) -> dict[str, object]:
    """
    Returns the check function arguments of *check*, bound by parameter name.

    Args:
        check: The rule to inspect.

    Returns:
        The arguments given to the check function, by parameter name; defaults are not included.
    """
    args, kwargs = check.prepare_check_func_args_and_kwargs()
    return dict(inspect.signature(check.check_func).bind_partial(*args, **kwargs).arguments)


def _required_dbr_version(check: DQRule) -> tuple[int, int] | None:
    """
    Returns the minimum Databricks Runtime version that *check* requires, or None if it has no requirement.

    A requirement declared with a *when* condition applies only when the condition holds for the check's
    arguments, bound by parameter name.

    Args:
        check: The rule to inspect.

    Returns:
        The required *(major, minor)* version, or None.
    """
    required = getattr(check.check_func, CHECK_FUNC_MIN_DBR_VERSION_ATTRIBUTE, None)
    condition = getattr(check.check_func, CHECK_FUNC_MIN_DBR_VERSION_CONDITION_ATTRIBUTE, None)
    if required is None or condition is None:
        return required
    return required if condition(_check_arguments(check)) else None


def persist_if_supported(df: DataFrame, spark: SparkSession) -> bool:
    """
    Cache the input *df* with *persist()* so that several outputs derived from it compute it only once.

    Streaming DataFrames and DataFrames inside a Spark Declarative Pipeline are not cached. Where caching is not
    supported (e.g. serverless compute), *df* is left uncached and is computed again for each output.

    Pass the DataFrame before its summary metrics are observed, and attach them on top of the cache. Metrics observed
    below the cache are computed while the cache is filled, but they are not reported to the caller.

    Args:
        df: DataFrame to cache.
        spark: Spark session the DataFrame belongs to.

    Returns:
        True if *df* was cached, otherwise False.
    """
    if df.isStreaming or is_dlt_pipeline(spark):
        return False
    try:
        df.persist()
    except Exception:  # caching is an optimization, so any failure falls back to computing df for each output

        logger.debug(
            "Could not persist the checked DataFrame; it will be computed for each output",
            exc_info=True,
        )
        return False
    return True


def _is_core_method_overridden(core: DQEngineCoreBase, method_name: str) -> bool:
    """
    Check whether a core engine provides its own version of a *DQEngineCore* method.

    The method itself is compared, because a subclass that overrides it is still an instance of *DQEngineCore*.

    Args:
        core: The core engine used by *DQEngine*.
        method_name: Name of the *DQEngineCore* method.

    Returns:
        True if calling the method on *core* runs something other than the *DQEngineCore* implementation.
    """
    return getattr(getattr(core, method_name), "__func__", None) is not getattr(DQEngineCore, method_name)


def _populate_batch_observation(
    metrics_config: OutputConfig | None,
    batch_observation: Observation | None,
    metrics_only_df: DataFrame | None,
) -> None:
    """Force an action so the Observation is populated; otherwise Observation.get blocks in metrics-only mode."""
    if metrics_config is not None and batch_observation is not None and metrics_only_df is not None:
        metrics_only_df.count()


class DQEngine(DQEngineBase):
    """High-level engine to apply data quality checks and manage IO.

    This class delegates core checking logic to *DQEngineCore* while providing helpers to
    read inputs, persist results, and work with different storage backends for checks.

    Args:
        workspace_client: WorkspaceClient instance used to access the Databricks workspace.
        spark: Optional SparkSession to use. If not provided, the active session is used.
        engine: Optional DQEngineCore instance to use. If not provided, a new instance is created.
        extra_params: Optional extra parameters for the engine, such as result column names and run metadata.
        checks_handler_factory: Optional factory to create checks storage handlers. If not provided,
            a default factory is created.
        config_serializer: Optional ConfigSerializer instance to use. If not provided, a new instance is created.
        observer: Optional DQMetricsObserver for tracking data quality summary metrics.
        actions: Optional list of *DQAction* instances or raw action dicts to evaluate after checks
            are applied in the batch path.  Dict entries are deserialized to *DQAction* via
            *ActionSerializer.from_dict* at construction time; mixed lists are supported.
            Requires an *observer* to be provided (actions need observed metrics to evaluate
            conditions).  When provided without an *observer*, raises *InvalidParameterError* at
            construction time.
        action_evaluator_factory: Optional factory callable that receives the list of *DQAction* instances and
            returns an *ActionEvaluator*. Used to inject a custom or test evaluator. When *None*, the default
            factory builds a real *ActionEvaluator* with *ActionStateStore*, *SecretResolver*, and
            *WebhookClient*.
        action_events_config: Optional *ActionEventsConfig* (or *LakebaseActionsStorageConfig*) for a persistent
            action-events table. When provided, the action state store is seeded from it on first use and every
            fired action is appended to it, so frequency (*HOURLY* / *DAILY*) and *STATUS_CHANGE* suppression
            survive engine restarts. When *None*, alert state is in-memory only for the engine's lifetime.
    """

    def __init__(
        self,
        workspace_client: WorkspaceClient,
        spark: SparkSession | None = None,
        engine: DQEngineCore | None = None,
        extra_params: ExtraParams | None = None,
        checks_handler_factory: BaseChecksStorageHandlerFactory | None = None,
        config_serializer: ConfigSerializer | None = None,
        observer: DQMetricsObserver | None = None,
        actions: list[DQAction | dict[str, object]] | None = None,
        action_evaluator_factory: Callable[[list[DQAction]], ActionEvaluator] | None = None,
        action_events_config: ActionEventsConfig | LakebaseActionsStorageConfig | None = None,
    ):
        super().__init__(workspace_client)

        self._actions = [a if isinstance(a, DQAction) else ActionSerializer.from_dict(a) for a in (actions or [])]
        if self._actions and observer is None:
            raise InvalidParameterError("Actions require a metrics observer; construct DQEngine with observer=...")

        self._extra_params = extra_params or ExtraParams()
        self.spark = SparkSession.builder.getOrCreate() if spark is None else spark
        self._engine = engine or DQEngineCore(workspace_client, spark, self._extra_params, observer, self._actions)
        self._config_serializer = config_serializer or ConfigSerializer(workspace_client)
        self._checks_handler_factory: BaseChecksStorageHandlerFactory = (
            checks_handler_factory or ChecksStorageHandlerFactory(self.ws, self.spark)
        )
        self._action_evaluator_factory = action_evaluator_factory
        # Optional persistent event store. When set, the action state store is seeded from it on
        # first use so frequency / status-change suppression survives engine restarts.
        self._action_events_config = action_events_config
        self._action_evaluator: ActionEvaluator | None = None
        self._action_evaluator_lock = threading.Lock()

    @telemetry_logger("engine", "apply_checks")
    def apply_checks(
        self, df: DataFrame, checks: list[DQRule], ref_dfs: dict[str, DataFrame] | None = None
    ) -> DataFrame | tuple[DataFrame, Observation]:
        """Apply data quality checks to the given DataFrame.

        Args:
            df: Input DataFrame to check.
            checks: List of checks to apply. Each check must be a *DQRule* instance.
            ref_dfs: Optional reference DataFrames to use in the checks.

        Returns:
            A DataFrame with errors and warnings result columns and an optional Observation which tracks data quality
            summary metrics. Summary metrics are returned by any `DQEngine` with an `observer` specified.
        """
        log_dataframe_telemetry(self.ws, self.spark, df)
        return self._engine.apply_checks(df, checks, ref_dfs)

    @telemetry_logger("engine", "apply_checks_and_split")
    def apply_checks_and_split(
        self, df: DataFrame, checks: list[DQRule], ref_dfs: dict[str, DataFrame] | None = None
    ) -> tuple[DataFrame, DataFrame] | tuple[DataFrame, DataFrame, Observation]:
        """Apply data quality checks to the given DataFrame and split the results into two DataFrames
        ("good" and "bad").

        Args:
            df: Input DataFrame to check.
            checks: List of checks to apply. Each check must be a *DQRule* instance.
            ref_dfs: Optional reference DataFrames to use in the checks.

        Returns:
            A tuple of two DataFrames: "good" (may include rows with warnings but no result columns) and "bad" (rows
            with errors or warnings and the corresponding result columns) and an optional Observation which tracks data
            quality summary metrics. Summary metrics are returned by any `DQEngine` with an `observer` specified.

        Raises:
            InvalidCheckError: If any of the checks are invalid.
        """
        log_dataframe_telemetry(self.ws, self.spark, df)
        return self._engine.apply_checks_and_split(df, checks, ref_dfs)

    @telemetry_logger("engine", "apply_checks_by_metadata")
    def apply_checks_by_metadata(
        self,
        df: DataFrame,
        checks: list[dict],
        custom_check_functions: dict[str, Callable] | None = None,
        ref_dfs: dict[str, DataFrame] | None = None,
    ) -> DataFrame | tuple[DataFrame, Observation]:
        """Apply data quality checks defined as metadata to the given DataFrame.

        Args:
            df: Input DataFrame to check.
            checks: List of dictionaries describing checks. Each check dictionary must contain the following:
                - *check* - A check definition including check function and arguments to use.
                - *name* - Optional name for the resulting column. Auto-generated if not provided.
                - *criticality* - Optional; either *error* (rows go only to the "bad" DataFrame) or *warn*
                  (rows appear in both DataFrames).
            custom_check_functions: Optional dictionary with custom check functions (e.g., *globals()* of the calling module).
            ref_dfs: Optional reference DataFrames to use in the checks.

        Returns:
            A DataFrame with errors and warnings result columns and an optional Observation which tracks data quality
            summary metrics. Summary metrics are returned by any `DQEngine` with an `observer` specified.
        """
        log_dataframe_telemetry(self.ws, self.spark, df)
        return self._engine.apply_checks_by_metadata(
            df=df, checks=checks, custom_check_functions=custom_check_functions, ref_dfs=ref_dfs
        )

    @telemetry_logger("engine", "apply_checks_by_metadata_and_split")
    def apply_checks_by_metadata_and_split(
        self,
        df: DataFrame,
        checks: list[dict],
        custom_check_functions: dict[str, Callable] | None = None,
        ref_dfs: dict[str, DataFrame] | None = None,
    ) -> tuple[DataFrame, DataFrame] | tuple[DataFrame, DataFrame, Observation]:
        """Apply data quality checks defined as metadata to the given DataFrame and split the results into
        two DataFrames ("good" and "bad").

        Args:
            df: Input DataFrame to check.
            checks: List of dictionaries describing checks. Each check dictionary must contain the following:
                - *check* - A check definition including check function and arguments to use.
                - *name* - Optional name for the resulting column. Auto-generated if not provided.
                - *criticality* - Optional; either *error* (rows go only to the "bad" DataFrame) or *warn*
                  (rows appear in both DataFrames).
            custom_check_functions: Optional dictionary with custom check functions (e.g., *globals()* of the calling module).
            ref_dfs: Optional reference DataFrames to use in the checks.

        Returns:
            A tuple of two DataFrames: "good" (may include rows with warnings but no result columns) and "bad" (rows
            with errors or warnings and the corresponding result columns) and an optional Observation which tracks data
            quality summary metrics. Summary metrics are returned by any `DQEngine` with an `observer` specified.
        """
        log_dataframe_telemetry(self.ws, self.spark, df)
        return self._engine.apply_checks_by_metadata_and_split(
            df=df, checks=checks, custom_check_functions=custom_check_functions, ref_dfs=ref_dfs
        )

    @telemetry_logger("engine", "apply_checks_and_split")
    def _apply_checks_for_split(
        self, df: DataFrame, checks: list[DQRule], ref_dfs: dict[str, DataFrame] | None = None
    ) -> UnobservedChecks | DataFrame | tuple[DataFrame, Observation]:
        log_dataframe_telemetry(self.ws, self.spark, df)
        # A custom core may apply the checks in its own way, so its override must not be bypassed.
        if _is_core_method_overridden(self._engine, "apply_checks"):
            return self._engine.apply_checks(df, checks, ref_dfs)
        return self._engine.apply_checks_unobserved(df, checks, ref_dfs)

    @telemetry_logger("engine", "apply_checks_by_metadata_and_split")
    def _apply_checks_by_metadata_for_split(
        self,
        df: DataFrame,
        checks: list[dict],
        custom_check_functions: dict[str, Callable] | None = None,
        ref_dfs: dict[str, DataFrame] | None = None,
    ) -> UnobservedChecks | DataFrame | tuple[DataFrame, Observation]:
        log_dataframe_telemetry(self.ws, self.spark, df)
        # DQEngineCore.apply_checks_by_metadata delegates to apply_checks, so calling it runs an override of either.
        if _is_core_method_overridden(self._engine, "apply_checks_by_metadata") or _is_core_method_overridden(
            self._engine, "apply_checks"
        ):
            return self._engine.apply_checks_by_metadata(df, checks, custom_check_functions, ref_dfs)
        dq_rule_checks = deserialize_checks(checks, custom_check_functions)
        return self._engine.apply_checks_unobserved(df, dq_rule_checks, ref_dfs)

    def _get_action_evaluator(self) -> ActionEvaluator | None:
        """Return the cached *ActionEvaluator*, building it on first call.

        Returns *None* when no actions are configured (no-op path).
        """
        if not self._actions:
            return None
        # Double-checked locking: apply_checks_and_save_in_tables evaluates run configs on a thread
        # pool, so without this lock each thread would build its own evaluator (and its own
        # ActionStateStore), defeating frequency/status-change deduplication.
        if self._action_evaluator is None:
            with self._action_evaluator_lock:
                if self._action_evaluator is None:
                    if self._action_evaluator_factory is not None:
                        self._action_evaluator = self._action_evaluator_factory(self._actions)
                    else:
                        self._action_evaluator = ActionEvaluator(
                            self._actions,
                            state_store=self._build_action_state_store(),
                            services=ActionServices(
                                secret_resolver=SecretResolver(self.ws),
                                webhook_client=WebhookClient(),
                                ws=self.ws,
                                spark=self.spark,
                            ),
                        )
        return self._action_evaluator

    def _build_action_state_store(self) -> ActionStateStore:
        """Build the action state store, backed by a persistent event store when configured.

        When *action_events_config* is set, the store is seeded from the events table so that
        frequency (*HOURLY* / *DAILY*) and *STATUS_CHANGE* suppression survive engine restarts;
        otherwise an in-memory-only store is returned.
        """
        if self._action_events_config is None:
            return ActionStateStore()
        event_store = ActionEventStoreFactory.create(self._action_events_config, self.spark, self.ws)
        state_store = ActionStateStore(event_store=event_store)
        state_store.seed()
        return state_store

    @telemetry_logger("engine", "evaluate_actions")
    def evaluate_actions(
        self,
        observed_metrics: dict[str, object],
        *,
        input_location: str | None = None,
        output_location: str | None = None,
        quarantine_location: str | None = None,
        checks_location: str | None = None,
        rule_set_fingerprint: str | None = None,
    ) -> list[ActionResult]:
        """Evaluate all configured actions against the observed metrics from the latest batch run.

        Builds an *ActionContext* from *observed_metrics* plus the engine's run metadata and
        the supplied location hints, then delegates to the lazily constructed *ActionEvaluator*.

        When no actions are configured this is a no-op that returns an empty list immediately.

        Note: action evaluation requires that the engine was constructed with an *observer* and
        that *observed_metrics* was obtained from a triggered Spark *Observation*. If the
        *batch_observation* was never triggered (e.g. no output table was written and the
        metrics-only path was skipped), the metrics will be empty and actions will not receive
        meaningful values — avoid calling *evaluate_actions* in that case.

        Args:
            observed_metrics: Mapping of metric name to value collected from a Spark *Observation*.
            input_location: Source path/URI of the data being checked, or *None*.
            output_location: Destination path/URI of checked output, or *None*.
            quarantine_location: Path/URI where quarantined rows are written, or *None*.
            checks_location: Path/URI of the checks definition file, or *None*.
            rule_set_fingerprint: Fingerprint of the rule set applied, or *None*.

        Returns:
            List of *ActionResult* instances for every action that actually fired.  Returns an
            empty list when no actions are configured.

        Raises:
            PipelineFailedError: When a *FailPipeline* action's condition is met, after all
                other actions have been evaluated and their notifications delivered.
        """
        evaluator = self._get_action_evaluator()
        if evaluator is None:
            return []

        run_time = self._engine.run_time_overwrite or datetime.now(timezone.utc)
        context = ActionContext(
            metrics=observed_metrics,
            run_id=self._engine.run_id,
            run_time=run_time,
            run_name="dqx",
            input_location=input_location,
            output_location=output_location,
            quarantine_location=quarantine_location,
            checks_location=checks_location,
            rule_set_fingerprint=rule_set_fingerprint,
            user_metadata=self._engine.engine_user_metadata,
        )
        return evaluator.evaluate(context)

    def _finalize_batch(
        self,
        *,
        batch_observation: Observation | None,
        metrics_only_df: DataFrame | None,
        target_streaming_query: StreamingQuery | None,
        metrics_config: OutputConfig | None,
        input_config: InputConfig,
        output_config: OutputConfig | None,
        quarantine_config: OutputConfig | None,
        checks_location: str | None,
        rule_set_fingerprint: str | None,
    ) -> None:
        """Save metrics and evaluate actions for a completed batch run.

        This helper is called by both *apply_checks_and_save_in_table* and
        *apply_checks_by_metadata_and_save_in_table* after all data writes have been
        submitted. It handles:

        1. Triggering the Spark *Observation* via a ``count()`` when actions are
           configured but *metrics_config* is absent and no output/quarantine write
           has triggered the observation yet (metrics-only-for-actions path).
        2. Persisting summary metrics to *metrics_config* (batch path only, no
           streaming query active).
        3. Evaluating all configured *DQAction* instances (batch path only, when
           *batch_observation* is populated).

        Note: When *batch_observation* is *None* (no observer configured), actions
        are not evaluated because observed metrics are unavailable.

        Args:
            batch_observation: Spark *Observation* carrying collected metrics, or *None*.
            metrics_only_df: The checked DataFrame used in the metrics-only path
                (no output/quarantine write), or *None* when an output write was done.
            target_streaming_query: The active streaming query, or *None* for batch.
            metrics_config: Destination config for writing summary metrics, or *None*.
            input_config: Source configuration (provides *input_location* for context).
            output_config: Output configuration, or *None*.
            quarantine_config: Quarantine configuration, or *None*.
            checks_location: Path/URI of the checks file, or *None*.
            rule_set_fingerprint: Fingerprint of the applied rule set, or *None*.
        """
        # Actions-only path: when actions are configured but metrics_config is absent, the Spark
        # Observation has not yet been triggered (no output/quarantine write was done, and
        # _populate_batch_observation only fires count() when metrics_config is set).  The two
        # count() triggers are therefore mutually exclusive — this branch handles the complementary
        # actions-only path to ensure the observation is populated before evaluate_actions reads it.
        if self._actions and batch_observation is not None and metrics_config is None and metrics_only_df is not None:
            metrics_only_df.count()

        if metrics_config and batch_observation is not None and target_streaming_query is None:
            observed_metrics = batch_observation.get
            if not observed_metrics:
                logger.warning(
                    "No summary metrics were observed for the batch run, so the metrics table will not receive "
                    "the run's metrics. Check that the checked data is written by the run."
                )
            self.save_summary_metrics(
                observed_metrics=observed_metrics,
                metrics_config=metrics_config,
                input_config=input_config,
                output_config=output_config,
                quarantine_config=quarantine_config,
                checks_location=checks_location,
                rule_set_fingerprint=rule_set_fingerprint,
            )

        if self._actions and batch_observation is not None and target_streaming_query is None:
            self.evaluate_actions(
                batch_observation.get,
                input_location=input_config.location,
                output_location=output_config.location if output_config else None,
                quarantine_location=quarantine_config.location if quarantine_config else None,
                checks_location=checks_location,
                rule_set_fingerprint=rule_set_fingerprint,
            )

    @staticmethod
    def _validate_save_destination_configs(
        output_config: OutputConfig | None,
        quarantine_config: OutputConfig | None,
        metrics_config: OutputConfig | None,
    ) -> None:
        if output_config is None and quarantine_config is None and metrics_config is None:
            raise InvalidParameterError(
                "At least one of 'output_config', 'quarantine_config' or 'metrics_config' must be provided"
            )

    def _validate_metrics_observer(self, metrics_config: OutputConfig | None) -> None:
        """Validate that summary metrics can be collected whenever they are requested.

        Summary metrics come from a Spark Observation that only exists when the engine is constructed with an
        observer. If *metrics_config* is provided without one, the metrics table would be silently skipped -
        regardless of whether output/quarantine tables are also written - so fail fast instead.

        Args:
            metrics_config: Configuration for writing summary metrics, if any.

        Raises:
            InvalidParameterError: If *metrics_config* is provided but the engine has no observer.
        """
        if metrics_config is not None and not self._engine.observer:
            raise InvalidParameterError("Metrics cannot be collected for engine with no observer")

    def _validate_metrics_only_save(
        self,
        input_config: InputConfig,
        output_config: OutputConfig | None,
        quarantine_config: OutputConfig | None,
        metrics_config: OutputConfig | None,
    ) -> None:
        if output_config is not None or quarantine_config is not None or metrics_config is None:
            return

        if input_config.is_streaming:
            raise InvalidParameterError(
                "Metrics-only writes are not supported for streaming input. Provide 'output_config' or "
                "'quarantine_config' to run a streaming query that can emit summary metrics."
            )

    def _save_valid_and_invalid(
        self,
        check_result: UnobservedChecks | DataFrame | tuple[DataFrame, Observation],
        output_config: OutputConfig | None,
        quarantine_config: OutputConfig,
        metrics_config: OutputConfig | None,
        use_cached_result: bool,
    ) -> tuple[Observation | None, StreamingQuery | None, StreamingQuery | None]:
        """
        Save valid rows using *output_config* (skipped when not provided) and invalid rows using *quarantine_config*.

        The checked DataFrame is cached (see *persist_if_supported*) before its summary metrics are observed. The
        observation is attached on top of the cache, so the writes compute and report the metrics. Both writes read
        the full checked data, because the valid and invalid rows are split after the observation.

        A core engine that overrides the methods applying the checks returns its own DataFrame, which is not observed
        again. If it is already observed, it is not cached, because metrics observed below a cache are not reported.
        Each write then computes the checks.

        Args:
            check_result: The checked DataFrame, whose summary metrics are not observed yet, or the result of a core
                engine that overrides the methods applying the checks: a DataFrame, optionally with its Observation.
            output_config: Optional configuration for writing valid records.
            quarantine_config: Configuration for writing invalid records.
            metrics_config: Optional configuration for writing summary metrics, used to warn when a custom core engine
                returned no Observation to collect them from.
            use_cached_result: Whether to cache the checked data while both outputs are written
                (see *persist_if_supported*).

        Returns:
            The Spark Observation of the summary metrics (None without an observer), and the output and quarantine
            streaming queries (None for batch writes or when not written).
        """
        observation: Observation | None = None
        if isinstance(check_result, UnobservedChecks):
            checked_df = check_result.df
        elif isinstance(check_result, tuple):
            checked_df, observation = check_result
        else:
            checked_df = check_result

        # Streaming is included: the listener finds no metrics in the query progress if the DataFrame is not observed.
        # In a Spark Declarative Pipeline metrics are never observed, and observe_checked_df logs its own warning.
        if (
            metrics_config is not None
            and observation is None
            and not isinstance(check_result, UnobservedChecks)
            and not is_dlt_pipeline(self.spark)
        ):
            logger.warning("No summary metrics are saved, because the custom core engine returned no Observation.")

        use_cache = use_cached_result and output_config is not None
        # Metrics observed below a cache are not reported, so data that is already observed is left uncached.
        already_observed = observation is not None
        if use_cache and already_observed and not checked_df.isStreaming:
            logger.info(
                "The checked data is not cached, because the custom core engine already observed its summary metrics. "
                "The checks are computed for each output. To cache the data, override only "
                "'apply_checks_unobserved' of 'DQEngineCore': overrides of 'apply_checks' and "
                "'apply_checks_by_metadata' take precedence over it."
            )
        # Caching only takes effect on serverless environment version 5+ and classic compute, so observe on top of it.
        persisted = use_cache and not already_observed and persist_if_supported(checked_df, self.spark)
        cached_df = checked_df if persisted else None
        try:
            if isinstance(check_result, UnobservedChecks):
                observed = observe_checked_df(
                    self._engine.observer, self.spark, checked_df, check_result.checks, check_result.skipped_checks
                )
                checked_df, observation = observed if isinstance(observed, tuple) else (observed, None)
            output_query = None
            if output_config is not None:
                output_query = save_dataframe_as_table(self.get_valid(checked_df), output_config)
            quarantine_query = save_dataframe_as_table(self.get_invalid(checked_df), quarantine_config)
        finally:
            if cached_df is not None:
                cached_df.unpersist()
        return observation, output_query, quarantine_query

    @telemetry_logger("engine", "apply_checks_and_save_in_table")
    def apply_checks_and_save_in_table(
        self,
        input_config: InputConfig,
        output_config: OutputConfig | None = None,
        checks: list[DQRule] | None = None,
        quarantine_config: OutputConfig | None = None,
        metrics_config: OutputConfig | None = None,
        ref_dfs: dict[str, DataFrame] | None = None,
        checks_location: str | None = None,
        run_config_name: str = "default",
        use_cached_result: bool = True,
    ) -> None:
        """
        Apply data quality checks to input data and save results.

        If *quarantine_config* is provided, the data is split into valid and invalid records:
        - valid records are written using *output_config* (skipped when *output_config* is not provided).
        - invalid records are written using *quarantine_config*.

        If *quarantine_config* is not provided and *output_config* is provided, all rows (including result columns)
        are written using *output_config*.

        If *metrics_config* is provided and the `DQEngine` has a valid `observer`, data quality summary metrics are
        tracked and written using *metrics_config*.

        Args:
            input_config: Input configuration (e.g., table/view or file location and read options).
            output_config: Output configuration (e.g., table name, mode, and write options). Optional when
                *quarantine_config* is provided, in which case valid records are not written, or when only
                *metrics_config* is provided for batch summary metrics.
            checks: Optional list of *DQRule* checks to apply. If not provided, checks_location must be provided.
            quarantine_config: Optional configuration for writing invalid records.
            metrics_config: Optional configuration for writing summary metrics.
            ref_dfs: Optional reference DataFrames used by checks.
            checks_location: Optional location of the checks.  At least one of the parameters 'checks' or 'checks_location' must be provided.
                - If 'checks' parameter is provided, it is only used for reporting purposes
                - If 'checks' parameter is not provided, it is used for loading checks from the storage.
            run_config_name: Name of the run configuration to use when loading checks from a table.
            use_cached_result: Whether to cache the checked data while the valid and invalid records are written.
                Applies only when both *output_config* and *quarantine_config* are provided. Set to False to skip
                caching, e.g. to avoid the memory and disk use on large inputs. Caching is skipped for streaming
                input, in Spark Declarative Pipelines, and where it is not supported (e.g. serverless). It is also
                skipped when a custom core engine overrides *apply_checks* and returns an Observation.
                Defaults to True.

        Raises:
            InvalidParameterError: If both *checks* and *checks_location* are not specified, if none of
                *output_config*, *quarantine_config*, and *metrics_config* are specified, if *metrics_config* is
                provided while the engine has no observer to collect metrics, or if metrics-only is requested for
                streaming.
        """
        logger.info(f"Applying checks to {input_config.location}")

        if checks is None and checks_location is None:
            raise InvalidParameterError("Either 'checks_location' or 'checks' must be provided")

        self._validate_save_destination_configs(output_config, quarantine_config, metrics_config)
        self._validate_metrics_observer(metrics_config)
        self._validate_metrics_only_save(input_config, output_config, quarantine_config, metrics_config)

        if checks is None and checks_location:
            storage_handler, storage_config = self._checks_handler_factory.create_for_location(
                location=checks_location, run_config_name=run_config_name
            )
            # raise an error if checks location not found
            checks_metadata = storage_handler.load(storage_config)
            checks = deserialize_checks(checks_metadata)

        df = read_input_data(self.spark, input_config)

        batch_observation = None
        output_streaming_query = None
        quarantine_streaming_query = None
        metrics_only_df: DataFrame | None = None

        if quarantine_config:
            split_result = self._apply_checks_for_split(df, checks, ref_dfs)
            batch_observation, output_streaming_query, quarantine_streaming_query = self._save_valid_and_invalid(
                split_result, output_config, quarantine_config, metrics_config, use_cached_result
            )
            target_streaming_query = quarantine_streaming_query
        else:
            check_result = self.apply_checks(df, checks, ref_dfs)
            if self._engine.observer:
                checked_df, batch_observation = check_result
            else:
                checked_df = check_result
            if output_config is not None:
                output_streaming_query = save_dataframe_as_table(checked_df, output_config)
            else:
                metrics_only_df = checked_df
            target_streaming_query = output_streaming_query

        assert checks is not None  # guaranteed: either provided or loaded from checks_location above
        rule_set_fingerprint = compute_rule_set_fingerprint(checks) if checks else None

        _populate_batch_observation(metrics_config, batch_observation, metrics_only_df)

        # Add listener for streaming metrics, targeting the specific query to avoid duplicates
        if self._engine.observer and (metrics_config or self._actions) and target_streaming_query is not None:
            listener = self.get_streaming_metrics_listener(
                input_config=input_config,
                output_config=output_config,
                quarantine_config=quarantine_config,
                metrics_config=metrics_config,
                checks_location=checks_location,
                rule_set_fingerprint=rule_set_fingerprint,
                target_query_id=target_streaming_query.id,
            )
            self.spark.streams.addListener(listener)

        self._wait_for_one_time_trigger_streaming_queries(
            output_config, output_streaming_query, quarantine_config, quarantine_streaming_query
        )

        self._finalize_batch(
            batch_observation=batch_observation,
            metrics_only_df=metrics_only_df,
            target_streaming_query=target_streaming_query,
            metrics_config=metrics_config,
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            checks_location=checks_location,
            rule_set_fingerprint=rule_set_fingerprint,
        )

    @telemetry_logger("engine", "apply_checks_by_metadata_and_save_in_table")
    def apply_checks_by_metadata_and_save_in_table(
        self,
        input_config: InputConfig,
        output_config: OutputConfig | None = None,
        checks: list[dict] | None = None,
        quarantine_config: OutputConfig | None = None,
        metrics_config: OutputConfig | None = None,
        custom_check_functions: dict[str, Callable] | None = None,
        ref_dfs: dict[str, DataFrame] | None = None,
        checks_location: str | None = None,
        run_config_name: str = "default",  # required for checks stored in a table
        use_cached_result: bool = True,
    ) -> None:
        """
        Apply metadata-defined data quality checks to input data and save results.

        If *quarantine_config* is provided, the data is split into valid and invalid records:
        - valid records are written using *output_config* (skipped when *output_config* is not provided).
        - invalid records are written using *quarantine_config*.

        If *quarantine_config* is not provided and *output_config* is provided, all rows (including result columns)
        are written using *output_config*.

        If *metrics_config* is provided and the `DQEngine` has a valid `observer`, data quality summary metrics are
        tracked and written using *metrics_config*.

        Args:
            input_config: Input configuration (e.g., table/view or file location and read options).
            output_config: Output configuration (e.g., table name, mode, and write options). Optional when
                *quarantine_config* is provided, in which case valid records are not written, or when only
                *metrics_config* is provided for batch summary metrics.
            checks: Optional list of dicts containing checks to apply. If not provided, checks_location must be provided.
                Each check dictionary must contain the following:
                - *check* - A check definition including check function and arguments to use.
                - *name* - Optional name for the resulting column. Auto-generated if not provided.
                - *criticality* - Optional; either *error* (rows go only to the "bad" DataFrame) or *warn*
                  (rows appear in both DataFrames).
            quarantine_config: Optional configuration for writing invalid records.
            metrics_config: Optional configuration for writing summary metrics.
            custom_check_functions: Optional mapping of custom check function names
                to callables/modules (e.g., globals()).
            ref_dfs: Optional reference DataFrames used by checks.
            checks_location: Optional location of the checks. At least one of the parameters 'checks' or 'checks_location' must be provided.
                - If 'checks' param is provided, the parameter is only used for reporting purposes.
                - If 'checks' param is not provided, the parameter is used for loading checks from the storage.
            run_config_name: Name of the run configuration to use when loading checks from a table.
            use_cached_result: Whether to cache the checked data while the valid and invalid records are written.
                Applies only when both *output_config* and *quarantine_config* are provided. Set to False to skip
                caching, e.g. to avoid the memory and disk use on large inputs. Caching is skipped for streaming
                input, in Spark Declarative Pipelines, and where it is not supported (e.g. serverless). It is also
                skipped when a custom core engine overrides *apply_checks_by_metadata* or *apply_checks* and returns
                an Observation.
                Defaults to True.

        Raises:
            InvalidParameterError: If both *checks* and *checks_location* are not specified, if none of
                *output_config*, *quarantine_config*, and *metrics_config* are specified, if *metrics_config* is
                provided while the engine has no observer to collect metrics, or if metrics-only is requested for
                streaming.
        """
        logger.info(f"Applying checks to {input_config.location}")

        if checks is None and checks_location is None:
            raise InvalidParameterError("Either 'checks_location' or 'checks' must be provided")

        self._validate_save_destination_configs(output_config, quarantine_config, metrics_config)
        self._validate_metrics_observer(metrics_config)
        self._validate_metrics_only_save(input_config, output_config, quarantine_config, metrics_config)

        if checks is None and checks_location:
            storage_handler, storage_config = self._checks_handler_factory.create_for_location(
                location=checks_location, run_config_name=run_config_name
            )
            # raise an error if checks location not found
            checks = storage_handler.load(storage_config)

        df = read_input_data(self.spark, input_config)

        batch_observation = None
        output_streaming_query = None
        quarantine_streaming_query = None
        metrics_only_df: DataFrame | None = None

        if quarantine_config:
            split_result = self._apply_checks_by_metadata_for_split(
                df=df, checks=checks, custom_check_functions=custom_check_functions, ref_dfs=ref_dfs
            )
            batch_observation, output_streaming_query, quarantine_streaming_query = self._save_valid_and_invalid(
                split_result, output_config, quarantine_config, metrics_config, use_cached_result
            )
            target_streaming_query = quarantine_streaming_query
        else:
            check_result = self.apply_checks_by_metadata(
                df=df, checks=checks, custom_check_functions=custom_check_functions, ref_dfs=ref_dfs
            )
            if self._engine.observer:
                checked_df, batch_observation = check_result
            else:
                checked_df = check_result
            if output_config is not None:
                output_streaming_query = save_dataframe_as_table(checked_df, output_config)
            else:
                metrics_only_df = checked_df
            target_streaming_query = output_streaming_query

        assert checks is not None  # guaranteed: either provided or loaded from checks_location above
        rule_set_fingerprint = (
            compute_rule_set_fingerprint_by_metadata(checks, custom_check_functions) if checks else None
        )

        _populate_batch_observation(metrics_config, batch_observation, metrics_only_df)

        # Add listener for streaming metrics, targeting the specific query to avoid duplicates
        if self._engine.observer and (metrics_config or self._actions) and target_streaming_query is not None:
            listener = self.get_streaming_metrics_listener(
                input_config=input_config,
                output_config=output_config,
                quarantine_config=quarantine_config,
                metrics_config=metrics_config,
                checks_location=checks_location,
                rule_set_fingerprint=rule_set_fingerprint,
                target_query_id=target_streaming_query.id,
            )
            self.spark.streams.addListener(listener)

        self._wait_for_one_time_trigger_streaming_queries(
            output_config, output_streaming_query, quarantine_config, quarantine_streaming_query
        )

        self._finalize_batch(
            batch_observation=batch_observation,
            metrics_only_df=metrics_only_df,
            target_streaming_query=target_streaming_query,
            metrics_config=metrics_config,
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            checks_location=checks_location,
            rule_set_fingerprint=rule_set_fingerprint,
        )

    @telemetry_logger("engine", "apply_checks_and_save_in_tables")
    def apply_checks_and_save_in_tables(
        self,
        run_configs: list[RunConfig],
        max_parallelism: int | None = os.cpu_count(),
    ) -> None:
        """
        Apply data quality checks to multiple tables or views and write the results to output and/or metrics table(s).

        If quarantine tables are provided in the run configuration, the data will be split into
        good and bad records, with good records written to the output table and bad records to the
        quarantine table. If quarantine tables are not provided and output tables are provided, all records
        (with error/warning columns) will be written to the output table. If only metrics tables are provided,
        only summary metrics will be written.

        Args:
            run_configs (list[RunConfig]): List of run configurations containing input configs, output configs,
                quarantine configs, metrics configs, and a checks file location.
            max_parallelism (int, optional): Maximum number of tables to check in parallel. Defaults to the
                number of CPU cores.

        Returns:
            None
        """
        logger.info(f"Applying checks to {len(run_configs)} tables with parallelism {max_parallelism}")
        with futures.ThreadPoolExecutor(max_workers=max_parallelism) as executor:
            apply_checks_runs = [
                executor.submit(self._apply_checks_for_run_config, run_config) for run_config in run_configs
            ]
            for future in futures.as_completed(apply_checks_runs):
                # Retrieve the result to propagate any exceptions
                future.result()

    @telemetry_logger("engine", "apply_checks_and_save_in_tables_for_patterns")
    def apply_checks_and_save_in_tables_for_patterns(
        self,
        patterns: list[str],  # can use wildcard e.g. catalog.schema.*
        checks_location: str,  # use as prefix for checks defined in files
        exclude_patterns: list[str] | None = None,
        exclude_matched: bool = False,
        run_config_template: RunConfig = RunConfig(),
        max_parallelism: int | None = os.cpu_count(),
        output_table_suffix: str = "_dq_output",
        quarantine_table_suffix: str = "_dq_quarantine",
    ) -> None:
        """
        Apply data quality checks to tables or views matching a pattern and write the results to output table(s).

        If quarantine option is enabled the data is split into good and bad records, with good
        records written to the output table (under the same name as input table and "_dq" suffix)
        and bad records to the quarantine table (under the same name as input table and
        "_quarantine" suffix). When *output_config* is omitted on the template and
        *quarantine_config* is provided, valid records are not written and only the quarantine
        table is produced per matched table. When only *metrics_config* is provided on the template,
        only summary metrics are written. If quarantine is not enabled and metrics-only is not configured,
        all records (with error/warning columns) will be written to the output table.

        Checks are expected to be available under the same name as the table, with a .yml extension.

        Args:
            patterns: List of table names or filesystem-style wildcards (e.g. 'schema.*') to include.
                If None, all tables are included. By default, tables matching the pattern are included.
            checks_location: Location of the checks files (e.g., absolute workspace or volume directory, or delta table).
                For file based locations, checks are expected to be found under checks_location/table_name.yml.
            exclude_matched (bool): Specifies whether to include tables matched by the pattern.
                If True, matched tables are excluded. If False, matched tables are included.
            exclude_patterns: List of table names or filesystem-style wildcards to exclude.
                If None, no tables are excluded.
            run_config_template: Run configuration template to use for all tables.
                Skip location in the input_config, output_config, and quarantine_config as it is derived from patterns.
                Skip checks_location of the run config as it is derived separately.
                Autogenerate input_config and output_config if not provided.
            max_parallelism (int): Maximum number of tables to check in parallel.
            output_table_suffix: Suffix to append to the original table name for the output table.
            quarantine_table_suffix: Suffix to append to the original table name for the quarantine table.

        Returns:
            None
        """
        metrics_only = (
            run_config_template.metrics_config is not None
            and run_config_template.output_config is None
            and run_config_template.quarantine_config is None
        )
        write_output = not metrics_only and (
            run_config_template.output_config is not None or run_config_template.quarantine_config is None
        )
        if write_output and not output_table_suffix:
            raise InvalidParameterError("Output table suffix cannot be empty.")

        if run_config_template.quarantine_config and not quarantine_table_suffix:
            raise InvalidParameterError("Quarantine table suffix cannot be empty.")

        if run_config_template.input_config is None:
            run_config_template.input_config = InputConfig(location="")  # location derived from patterns

        if write_output and run_config_template.output_config is None:
            run_config_template.output_config = OutputConfig(location="")  # location derived from patterns

        tables = list_tables(
            workspace_client=self.ws,
            patterns=patterns,
            exclude_matched=exclude_matched,
            exclude_patterns=exclude_patterns,
        )

        run_configs = []
        for table in tables:
            run_config = copy.deepcopy(run_config_template)

            assert run_config.input_config  # to satisfy linter

            run_config.name = table
            run_config.input_config.location = table

            if run_config.output_config:
                run_config.output_config.location = f"{table}{output_table_suffix}"

            if run_config.quarantine_config:
                run_config.quarantine_config.location = f"{table}{quarantine_table_suffix}"

            run_config.checks_location = (
                checks_location
                if is_table_location(checks_location)
                # for file based checks expecting a file per table
                else f"{safe_strip_file_from_path(checks_location)}/{table}.yml"
            )
            run_configs.append(run_config)

        self.apply_checks_and_save_in_tables(run_configs, max_parallelism)

    @staticmethod
    def validate_checks(
        checks: list[dict],
        custom_check_functions: dict[str, Callable] | None = None,
        validate_custom_check_functions: bool = True,
        semantic_validation_mode: str | None = ChecksSemanticValidationMode.WARN,
    ) -> ChecksValidationStatus:
        """
        Validate checks defined as metadata to ensure they conform to the expected structure and types.

        This method validates the presence of required keys, the existence and callability of functions,
        and the types of arguments passed to those functions. It also runs semantic validation across the
        ruleset to detect duplicate and conflicting rules.

        Args:
            checks: List of checks to apply to the DataFrame. Each check should be a dictionary.
            custom_check_functions: Optional dictionary with custom check functions (e.g., *globals()* of the calling module).
            validate_custom_check_functions: If True, validate custom check functions.
            semantic_validation_mode: Controls how semantic issues are surfaced.
                Use *ChecksSemanticValidationMode.WARN* (default) to log warnings,
                *ChecksSemanticValidationMode.FAIL* to raise on any issue, or
                *None* to skip semantic validation entirely.

        Returns:
            ChecksValidationStatus indicating the validation result.

        Raises:
            ValueError: If semantic_validation_mode is FAIL and issues are found.
        """
        return DQEngineCore.validate_checks(
            checks=checks,
            custom_check_functions=custom_check_functions,
            validate_custom_check_functions=validate_custom_check_functions,
            semantic_validation_mode=semantic_validation_mode,
        )

    def get_invalid(self, df: DataFrame) -> DataFrame:
        """
        Return records that violate data quality checks (rows with warnings or errors).

        Args:
            df: Input DataFrame.

        Returns:
            DataFrame with rows that have errors or warnings and the corresponding result columns.
        """
        return self._engine.get_invalid(df)

    def get_valid(self, df: DataFrame) -> DataFrame:
        """
        Return records that do not violate data quality checks (rows with warnings but no errors).

        Args:
            df: Input DataFrame.

        Returns:
            DataFrame with warning rows but without the results columns.
        """
        return self._engine.get_valid(df)

    @telemetry_logger("engine", "save_results_in_table")
    def save_results_in_table(
        self,
        output_df: DataFrame | None = None,
        quarantine_df: DataFrame | None = None,
        observation: Observation | None = None,
        output_config: OutputConfig | None = None,
        quarantine_config: OutputConfig | None = None,
        metrics_config: OutputConfig | None = None,
        run_config_name: str | None = "default",
        product_name: str = "dqx",
        assume_user: bool = True,
        install_folder: str | None = None,
        rule_set_fingerprint: str | None = None,
    ):
        """
        Persist result DataFrames using explicit configs or the named run configuration.

        Behavior:
        - If *output_df* is provided and *output_config* is None, load the run config and use its *output_config*.
        - If *quarantine_df* is provided and *quarantine_config* is None, load the run config and use its *quarantine_config*.
        - If *observation* is provided and *metrics_config* is None, load the run config and use its *metrics_config*
        - A write occurs only when both a DataFrame and its corresponding config are available.
        - If only *observation* and *metrics_config* are provided, only summary metrics are written.

        Args:
            output_df: DataFrame with valid rows to be saved (optional).
            quarantine_df: DataFrame with invalid rows to be saved (optional).
            observation: Spark Observation with data quality summary metrics (optional). Supported for batch only. Requires run_config_name or metrics_config to be provided.
            output_config: Configuration describing where/how to write the valid rows. If omitted, falls back to the run config (requires run_config_name).
            quarantine_config: Configuration describing where/how to write the invalid rows (optional). If omitted, falls back to the run config (requires run_config_name).
            metrics_config: Configuration describing where/how to write the summary metrics (optional). If omitted, falls back to the run config (requires run_config_name).
            run_config_name: Name of the run configuration to load when a config parameter is omitted, e.g. input table or job name (use "default" if not provided).
            product_name: Product/installation identifier used to resolve installation paths for config loading in install_folder is not provided (use "dqx" if not provided).
            assume_user: Whether to assume a per-user installation when loading the run configuration (use *True* if not provided, skipped if install_folder is provided).
            install_folder: Custom workspace installation folder. Required if DQX is installed in a custom folder.
            rule_set_fingerprint: Optional SHA-256 fingerprint of the rule set used. Included in summary metrics when metrics_config is provided.

        Returns:
            None
        """
        if output_df is None and quarantine_df is None and observation is None:
            raise InvalidConfigError(
                "At least one of 'output_df' or 'quarantine_df' Dataframe must be present. "
                "For metrics-only writes, provide 'observation'."
            )

        if output_df is not None and output_config is None:
            run_config = self._config_serializer.load_run_config(
                run_config_name=run_config_name,
                assume_user=assume_user,
                product_name=product_name,
                install_folder=install_folder,
            )
            output_config = run_config.output_config

        if quarantine_df is not None and quarantine_config is None:
            run_config = self._config_serializer.load_run_config(
                run_config_name=run_config_name,
                assume_user=assume_user,
                product_name=product_name,
                install_folder=install_folder,
            )
            quarantine_config = run_config.quarantine_config

        if observation is not None and metrics_config is None:
            run_config = self._config_serializer.load_run_config(
                run_config_name=run_config_name,
                assume_user=assume_user,
                product_name=product_name,
                install_folder=install_folder,
            )
            metrics_config = run_config.metrics_config

        if output_df is None and quarantine_df is None and metrics_config is None:
            raise InvalidConfigError(
                "At least one of 'output_config', 'quarantine_config' or 'metrics_config' must be provided"
            )

        output_query = None
        quarantine_query = None

        if output_df is not None and output_config is not None:
            output_query = save_dataframe_as_table(output_df, output_config)

        if quarantine_df is not None and quarantine_config is not None:
            quarantine_query = save_dataframe_as_table(quarantine_df, quarantine_config)

        # Determine which query to monitor for metrics (prefer quarantine if exists)
        target_query = quarantine_query if quarantine_query else output_query

        # Add listener for streaming metrics, targeting the specific query to avoid duplicates
        if self._engine.observer and (metrics_config is not None or self._actions) and target_query is not None:
            listener = self.get_streaming_metrics_listener(
                output_config=output_config,
                quarantine_config=quarantine_config,
                metrics_config=metrics_config,
                rule_set_fingerprint=rule_set_fingerprint,
                target_query_id=target_query.id,
            )
            self.spark.streams.addListener(listener)

        self._wait_for_one_time_trigger_streaming_queries(
            output_config, output_query, quarantine_config, quarantine_query
        )

        if observation is not None and metrics_config is not None and target_query is None:
            self.save_summary_metrics(
                observed_metrics=observation.get,
                metrics_config=metrics_config,
                output_config=output_config,
                quarantine_config=quarantine_config,
                rule_set_fingerprint=rule_set_fingerprint,
            )

    @telemetry_logger("engine", "load_checks")
    def load_checks(
        self,
        config: BaseChecksStorageConfig,
        variables: dict[str, VariableValue] | None = None,
        semantic_validation_mode: str | None = ChecksSemanticValidationMode.WARN,
    ) -> list[dict]:
        """Load DQ rules (checks) from the storage backend described by *config*.

        This method delegates to a storage handler selected by the factory
        based on the concrete type of *config* and returns the parsed list
        of checks (as dictionaries) ready for *apply_checks_by_metadata*.

        Supported storage configurations include, for example:
        - *FileChecksStorageConfig* (local file);
        - *WorkspaceFileChecksStorageConfig* (Databricks workspace file);
        - *TableChecksStorageConfig* (table-backed storage);
        - *LakebaseChecksStorageConfig* (Lakebase table);
        - *InstallationChecksStorageConfig* (installation directory);
        - *VolumeFileChecksStorageConfig* (Unity Catalog volume file);

        Per-call *variables* are merged with engine-level defaults from
        *ExtraParams.variables* (per-call values take precedence on conflict).

        **Security note:** variable values substituted into **sql_expression** checks are
        not sanitized. Callers must ensure that variable values come from trusted sources.

        Args:
            config: Configuration object describing the storage backend.
            variables: Optional mapping of placeholder names to replacement values. Replaces placeholders
                in all string values of the check definitions before returning.
            semantic_validation_mode: Controls semantic validation behavior after loading.
                Use *ChecksSemanticValidationMode.WARN* (default) to log warnings and continue,
                *ChecksSemanticValidationMode.FAIL* to raise if issues are found, or
                *None* to skip semantic validation entirely.

        Returns:
            List of DQ rules (checks) represented as dictionaries.

        Raises:
            InvalidConfigError: If the configuration type is unsupported.
            ValueError: If semantic_validation_mode is FAIL and issues are found.
        """
        handler = self._checks_handler_factory.create(config)
        checks = handler.load(config)
        merged_variables = self._merge_variables(variables)
        resolved = resolve_variables(checks=checks, variables=merged_variables)
        if semantic_validation_mode is not None:
            ChecksSemanticValidator.apply(resolved, mode=semantic_validation_mode)
        return resolved

    def _merge_variables(self, per_call: dict[str, VariableValue] | None) -> dict[str, VariableValue] | None:
        """Merge engine-level default variables with per-call overrides.

        Per-call values take precedence over engine-level defaults.
        """
        defaults = self._extra_params.variables
        if not defaults and not per_call:
            return None
        if not defaults:
            return per_call
        if not per_call:
            return defaults
        return {**defaults, **per_call}

    @telemetry_logger("engine", "save_checks")
    def save_checks(
        self,
        checks: list[dict],
        config: BaseChecksStorageConfig,
        variables: dict[str, VariableValue] | None = None,
        semantic_validation_mode: str | None = ChecksSemanticValidationMode.WARN,
        custom_check_functions: dict[str, Callable] | None = None,
    ) -> None:
        """Persist DQ rules (checks) to the storage backend described by *config*.

        The appropriate storage handler is resolved from the configuration
        type and used to write the provided checks. Any write semantics
        (e.g., append/overwrite) are controlled by fields on *config*
        such as *mode* where applicable.

        Supported storage configurations include, for example:
        - *FileChecksStorageConfig* (local file);
        - *WorkspaceFileChecksStorageConfig* (Databricks workspace file);
        - *TableChecksStorageConfig* (table-backed storage);
        - *LakebaseChecksStorageConfig* (Lakebase table);
        - *InstallationChecksStorageConfig* (installation directory);
        - *VolumeFileChecksStorageConfig* (Unity Catalog volume file);

        Per-call *variables* are merged with engine-level defaults from
        *ExtraParams.variables* (per-call values take precedence on conflict).
        Variables are resolved before computing fingerprints and persisting,
        ensuring that stored checks and their fingerprints are consistent.

        Args:
            checks: List of DQ rules (checks) to save (as dictionaries).
            config: Configuration object describing the storage backend and write options.
            variables: Optional mapping of placeholder names to replacement values. Replaces placeholders
                in all string values of the check definitions before saving.
            semantic_validation_mode: Controls semantic validation behavior before saving.
                Use *ChecksSemanticValidationMode.WARN* (default) to log warnings and continue,
                *ChecksSemanticValidationMode.FAIL* to abort saving if issues are found, or
                *None* to skip semantic validation entirely.
            custom_check_functions: Optional dictionary with custom check functions (e.g., *globals()* of the calling module).
                Used by table and Lakebase storage to validate and fingerprint checks that reference custom functions.
                Ignored by file-based storage.

        Returns:
            None

        Raises:
            InvalidConfigError: If the configuration type is unsupported.
            ValueError: If semantic_validation_mode is FAIL and issues are found.
        """
        merged_variables = self._merge_variables(variables)
        resolved_checks = resolve_variables(checks=checks, variables=merged_variables)
        if semantic_validation_mode is not None:
            ChecksSemanticValidator.apply(resolved_checks, mode=semantic_validation_mode)
        handler = self._checks_handler_factory.create(config)
        if custom_check_functions is None:
            handler.save(resolved_checks, config)
        else:
            handler.save(resolved_checks, config, custom_check_functions)

    def _build_metrics_observation(
        self,
        observed_metrics: dict[str, Any] | None = None,
        input_config: InputConfig | None = None,
        output_config: OutputConfig | None = None,
        quarantine_config: OutputConfig | None = None,
        checks_location: str | None = None,
        rule_set_fingerprint: str | None = None,
    ) -> DQMetricsObservation:
        """Build a *DQMetricsObservation* from the engine's run state and the given configs/metadata.

        Args:
            observed_metrics: Collected summary metrics, when already available (the observe / streaming path).
            input_config: Optional input configuration recorded for traceability.
            output_config: Optional output configuration recorded for traceability.
            quarantine_config: Optional quarantine configuration recorded for traceability.
            checks_location: Optional checks location recorded for traceability.
            rule_set_fingerprint: Optional SHA-256 fingerprint of the rule set used for this run.

        Returns:
            A *DQMetricsObservation* populated from the engine's run id, run time, result column names, and metadata.
        """
        # run_name comes from the engine's observer. It is None only on the metrics-only
        # save_results_in_table path, where the caller persists a previously produced Observation
        # through an engine that has no observer of its own — the raw Spark Observation carries only
        # metric values, not the originating observer's name, so the name is unrecoverable here.
        if self._engine.observer is not None:
            run_name = self._engine.observer.name
        else:
            run_name = None
            logger.info(
                "No observer configured on this engine; run_name will be null in the saved summary metrics. "
                "Pass the engine that produced the metrics (the one with the DQMetricsObserver) to record its name."
            )

        return DQMetricsObservation(
            run_id=self._engine.run_id,
            run_name=run_name,
            run_time_overwrite=self._engine.run_time_overwrite,
            observed_metrics=observed_metrics,
            error_column_name=self._engine.result_column_names[ColumnArguments.ERRORS],
            warning_column_name=self._engine.result_column_names[ColumnArguments.WARNINGS],
            input_location=input_config.location if input_config else None,
            output_location=output_config.location if output_config else None,
            quarantine_location=quarantine_config.location if quarantine_config else None,
            checks_location=checks_location,
            rule_set_fingerprint=rule_set_fingerprint,
            user_metadata=self._engine.engine_user_metadata,
        )

    @telemetry_logger("engine", "compute_summary_metrics")
    def compute_summary_metrics(
        self,
        checked_df: DataFrame,
        checks: list[dict] | None = None,
        custom_check_functions: dict[str, Callable] | None = None,
        input_config: InputConfig | None = None,
        output_config: OutputConfig | None = None,
        quarantine_config: OutputConfig | None = None,
        checks_location: str | None = None,
        run_config_name: str = "default",
    ) -> DataFrame:
        """Compute data quality summary metrics from a checked DataFrame by aggregation.

        Unlike the observer/listener path (which relies on Spark *observe()* and a caller-triggered
        action), this computes the same metrics as a plain aggregation over the result columns and
        returns a lazy DataFrame. This makes it usable inside Spark Declarative Pipelines (SDP /
        Lakeflow / DLT), where the pipeline runtime — not the caller — owns the write action: define a
        downstream materialized view over the checked table that returns the result of this method.

        Args:
            checked_df: DataFrame produced by *apply_checks* / *apply_checks_by_metadata* (must still
                contain the DQX result columns, i.e. before *get_valid* / *get_invalid* drop them).
            checks: Optional metadata checks that were applied (the same list of dicts passed to
                *apply_checks_by_metadata*). When provided, a per-check breakdown (*check_metrics*) is
                included covering every applied check, including checks with zero violations. The breakdown
                is derived from the applied checks (names, fingerprints, and filters) and cannot be
                reconstructed from data alone, so pass the same checks used when applying. When omitted
                (and no *checks_location* is given), only dataset-level metrics (row counts and any observer
                custom metrics) are produced.
            custom_check_functions: Optional custom check functions used to resolve metadata checks. Pass the
                *same* functions that were used when the checks were applied — if the applied checks referenced a
                custom function and it is not supplied here, deserialization fails or resolves a different check
                name, so the *check_metrics* breakdown and *rule_set_fingerprint* would not match the applied run.
            input_config: Optional input configuration recorded in the metrics for traceability.
            output_config: Optional output configuration recorded in the metrics for traceability.
            quarantine_config: Optional quarantine configuration recorded in the metrics for traceability.
            checks_location: Optional checks location. Recorded in the metrics for traceability, and — when
                *checks* is not passed — the checks are loaded from here so the per-check breakdown and
                *rule_set_fingerprint* are still produced.
            run_config_name: Name of the run configuration to use when loading checks from a table
                (only used when *checks* is None and *checks_location* points to a table).

        Note:
            A *DQMetricsObserver* must be configured on this engine (*DQEngine(..., observer=...)*); its
            *custom_metrics* (if any) are included alongside the built-in dataset-level metrics and the
            per-check breakdown (when *checks* is provided or loaded from *checks_location*).

        Returns:
            A lazy DataFrame matching *OBSERVATION_TABLE_SCHEMA* with one row per metric.

        Raises:
            InvalidParameterError: If no *DQMetricsObserver* is configured on the engine, or if *checked_df*
                does not contain the DQX result columns.
        """
        observer = self._engine.observer
        if observer is None:
            raise InvalidParameterError(
                "Summary metrics cannot be computed for an engine with no observer. "
                "Configure a DQMetricsObserver on the engine, e.g. DQEngine(workspace_client, observer=DQMetricsObserver(...))."
            )

        # selectExpr below references the DQX result columns (_errors / _warnings). Fail early with a
        # clear message if they are absent — e.g. the caller passed a DataFrame after get_valid /
        # get_invalid dropped them — rather than letting Spark raise a cryptic column-not-found error.
        error_column = self._engine.result_column_names[ColumnArguments.ERRORS]
        warning_column = self._engine.result_column_names[ColumnArguments.WARNINGS]
        missing_columns = [c for c in (error_column, warning_column) if c not in checked_df.columns]
        if missing_columns:
            raise InvalidParameterError(
                f"checked_df is missing the DQX result column(s) {missing_columns}. Pass the DataFrame returned "
                "by apply_checks / apply_checks_by_metadata (before get_valid / get_invalid drop the result columns)."
            )

        # Load checks from the location when they were not passed inline, so the per-check breakdown and
        # rule_set_fingerprint are still produced (mirrors apply_checks_by_metadata).
        if checks is None and checks_location:
            storage_handler, storage_config = self._checks_handler_factory.create_for_location(
                location=checks_location, run_config_name=run_config_name
            )
            checks = storage_handler.load(storage_config)

        rules = deserialize_checks(checks, custom_check_functions) if checks else []
        rule_set_fingerprint = compute_rule_set_fingerprint(rules) if rules else None
        case_sensitive = _read_case_sensitivity_for_array_paths(self.spark, rules)
        skipped_checks = {
            rule.rule_fingerprint
            for rule in rules
            if DQRuleManager(
                check=rule,
                df=checked_df,
                spark=self.spark,
                engine_user_metadata=self._engine.engine_user_metadata,
                run_time_overwrite=self._engine.run_time_overwrite,
                run_id=self._engine.run_id,
                eagerly_validate_checks=self._engine.eagerly_validate_checks,
                case_sensitive=case_sensitive,
            ).is_skipped
        }

        aggregated_df = checked_df.selectExpr(*observer.get_metrics(rules, checked_df, skipped_checks))
        observation = self._build_metrics_observation(
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            checks_location=checks_location,
            rule_set_fingerprint=rule_set_fingerprint,
        )
        return DQMetricsObserver.build_metrics_df_from_aggregation(aggregated_df, observation)

    @telemetry_logger("engine", "save_summary_metrics")
    def save_summary_metrics(
        self,
        observed_metrics: dict[str, Any],
        metrics_config: OutputConfig,
        input_config: InputConfig | None = None,
        output_config: OutputConfig | None = None,
        quarantine_config: OutputConfig | None = None,
        checks_location: str | None = None,
        rule_set_fingerprint: str | None = None,
    ) -> None:
        """
        Save data quality summary metrics to a table.

        This method extracts observed metrics from a Spark Observation and persists them to a configured
        output destination.

        Args:
            observed_metrics: Collected summary metrics from Spark Observation.
            metrics_config: Output configuration specifying where to save the metrics (table name, mode, options).
            input_config: Optional input configuration with source data location (included in metrics for traceability).
            output_config: Optional output configuration with valid records location (included in metrics for traceability).
            quarantine_config: Optional quarantine configuration with invalid records location (included in metrics for traceability).
            checks_location: Location of the checks files (e.g., absolute workspace or volume directory, or delta table).
            rule_set_fingerprint: Optional SHA-256 fingerprint of the rule set used for this run. Enables correlation with
                checks storage and filtering metrics by rule set version.

        Note:
            The observation must have been triggered by an action (e.g., count(), write()) on the observed
            DataFrame before calling this method, otherwise observation.get will be empty.
            This method is only supported by spark batch. Spark query listener must be used for streaming:
            For streaming use spark.streams.addListener(get_streaming_metrics_listener(..))
        """
        metrics_observation = self._build_metrics_observation(
            observed_metrics=observed_metrics,
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            checks_location=checks_location,
            rule_set_fingerprint=rule_set_fingerprint,
        )

        metrics_df = DQMetricsObserver.build_metrics_df(self.spark, metrics_observation)
        save_dataframe_as_table(metrics_df, metrics_config)

    @telemetry_logger("engine", "get_streaming_metrics_listener")
    def get_streaming_metrics_listener(
        self,
        metrics_config: OutputConfig | None = None,
        input_config: InputConfig | None = None,
        output_config: OutputConfig | None = None,
        quarantine_config: OutputConfig | None = None,
        checks_location: str | None = None,
        rule_set_fingerprint: str | None = None,
        target_query_id: str | None = None,
    ) -> StreamingMetricsListener:
        """
        Gets a `StreamingMetricsListener` object for writing metrics to an output table.

        Args:
            metrics_config: Optional configuration for writing summary metrics (table name, mode, options).
                When *None*, no metrics table is written; the listener still evaluates configured actions
                per micro-batch.
            input_config: Optional configuration for input data containing location.
            output_config: Optional configuration for output data containing location.
            quarantine_config: Optional configuration for quarantine data containing location.
            checks_location: Optional location of the checks files (e.g., absolute workspace or volume directory, or delta table).
            rule_set_fingerprint: Optional SHA-256 fingerprint of the rule set used for this run.
            target_query_id: Optional query ID of the specific streaming query to monitor. If provided, metrics will be collected only for this query.

        Returns:
            StreamingMetricsListener: Listener object for monitoring and writing streaming metrics.

        Usage:
            spark.streams.addListener(get_streaming_metrics_listener(..))
        """

        if not isinstance(self._engine, DQEngineCore):
            raise InvalidParameterError(
                f"Metrics cannot be collected for engine with type '{self._engine.__class__.__name__}'"
            )

        # The listener reads observed metrics from the query progress events, so an observer is
        # required whether it writes a metrics table or only evaluates actions.
        self._validate_metrics_observer(metrics_config)
        if self._engine.observer is None:
            raise InvalidParameterError("A metrics observer is required to create a streaming metrics listener")

        metrics_observation = self._build_metrics_observation(
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            checks_location=checks_location,
            rule_set_fingerprint=rule_set_fingerprint,
        )
        evaluator = self._get_action_evaluator()
        action_callback = self._build_streaming_action_callback(evaluator) if evaluator is not None else None
        return StreamingMetricsListener(
            metrics_config, metrics_observation, self.spark, target_query_id, action_callback
        )

    def _build_streaming_action_callback(
        self, evaluator: ActionEvaluator
    ) -> Callable[[DQMetricsObservation, datetime], None]:
        """Build the action callback passed to the streaming listener.

        Defined here, not on the listener, so *metrics_listener* never imports the actions
        subsystem: databricks-connect reconstructs the listener by unpickling it in a separate
        worker process, re-importing the listener's module and its top-level imports — and the
        actions chain (which imports *pyspark.sql*) fails to re-import there mid-init, raising an
        *ImportError* for *SparkSession*. The observer-only path passes no callback, so nothing from
        actions reaches the worker.

        The closure re-raises a *TerminalActionError* (e.g. *FailPipeline*) so the stream can stop,
        and logs-and-swallows any other error so a failed alert cannot kill the query.

        Args:
            evaluator: The *ActionEvaluator* to invoke with each micro-batch's *ActionContext*.

        Returns:
            A callback accepting the per-batch *DQMetricsObservation* and the resolved run time.
        """

        def callback(observation: DQMetricsObservation, run_time: datetime) -> None:
            context = ActionContext(
                metrics=observation.observed_metrics or {},
                run_id=observation.run_id,
                run_time=run_time,
                input_location=observation.input_location,
                output_location=observation.output_location,
                quarantine_location=observation.quarantine_location,
                checks_location=observation.checks_location,
                rule_set_fingerprint=observation.rule_set_fingerprint,
                user_metadata=observation.user_metadata,
            )
            try:
                evaluator.evaluate(context)
            except TerminalActionError:
                raise
            except Exception as exc:
                # Sanitize both the run id and the exception text: an evaluator error may embed
                # user-supplied values (column/rule names) containing control characters (CWE-117).
                safe_run_id = sanitize_for_log(observation.run_id)
                safe_exc = sanitize_for_log(str(exc))
                logger.warning(f"Action evaluation failed for streaming micro-batch (run_id={safe_run_id}): {safe_exc}")

        return callback

    @telemetry_logger("engine", "apply_checks_for_run_config")
    def _apply_checks_for_run_config(self, run_config: RunConfig) -> None:
        """
        Applies checks based on a given RunConfig.

        This method loads checks from the specified location, reads input data using the input config,
        and writes results using the output and/or quarantine configs.

        The storage handler is determined by the factory based on the RunConfig. If Lakebase
        connection parameters are present (lakebase_instance_name), checks will be loaded from
        a Lakebase table. Otherwise, the checks location will be inferred from the checks_location string.

        Args:
            run_config (RunConfig): Specifies the inputs, outputs, and checks file.

        Raises:
            InvalidConfigError: If *input_config* is not provided, or if *output_config*, *quarantine_config*,
                and *metrics_config* are all missing from the run configuration.
        """
        if not run_config.input_config:
            raise InvalidConfigError("Input configuration not provided")

        if not run_config.output_config and not run_config.quarantine_config and not run_config.metrics_config:
            raise InvalidConfigError(
                "At least one of 'output_config', 'quarantine_config' or 'metrics_config' must be provided "
                "in the run configuration"
            )

        logger.info(f"Applying checks from {run_config.checks_location} to {run_config.input_config.location}")

        storage_handler, storage_config = self._checks_handler_factory.create_for_run_config(run_config)
        # if checks are not found, return empty list
        # raise an error if checks location not found
        checks = storage_handler.load(storage_config)

        custom_check_functions = resolve_custom_check_functions_from_path(run_config.custom_check_functions)
        ref_dfs = get_reference_dataframes(self.spark, run_config.reference_tables)

        # Actions are configured per run config via *actions_location*, so a run config with actions is
        # applied through a dedicated engine carrying that run config's actions, observer, and (optional)
        # event store. This keeps the shared engine thread-safe under the parallel multi-run-config runner.
        engine = self._engine_for_run_config(run_config)
        engine.apply_checks_by_metadata_and_save_in_table(
            checks=checks,
            input_config=run_config.input_config,
            output_config=run_config.output_config,
            quarantine_config=run_config.quarantine_config,
            metrics_config=run_config.metrics_config,
            custom_check_functions=custom_check_functions,
            ref_dfs=ref_dfs,
            checks_location=storage_config.location,
        )

    def _engine_for_run_config(self, run_config: RunConfig) -> "DQEngine":
        """Return the engine used to apply checks for *run_config*.

        When *run_config.actions_location* is set, this loads that run config's action definitions and
        returns a dedicated *DQEngine* carrying those actions, a fresh observer, and an optional action
        event store (from *action_events_location*). Otherwise it returns *self* unchanged.

        A dedicated engine is used (rather than mutating *self._actions*) because the multi-run-config
        runner applies run configs on a thread pool sharing a single engine; per-run-config action state
        must not leak across threads.

        Args:
            run_config: The run configuration being applied.

        Returns:
            *self* when the run config has no actions, otherwise a new *DQEngine* scoped to it.
        """
        if not run_config.actions_location:
            return self
        actions = self._load_actions_for_run_config(run_config)
        return self._build_scoped_engine(run_config, actions)

    def _build_scoped_engine(self, run_config: RunConfig, actions: list[DQAction]) -> "DQEngine":
        """Build a per-run-config *DQEngine* carrying *actions*, a fresh observer, and an event store.

        Returns *self* when *actions* is empty (nothing to fire), so no redundant engine is created.

        Args:
            run_config: The run configuration being applied.
            actions: The action definitions loaded for this run config.

        Returns:
            A new *DQEngine* scoped to *run_config*, or *self* when *actions* is empty.
        """
        if not actions:
            return self
        base_observer = self._engine.observer
        observer = DQMetricsObserver(custom_metrics=base_observer.custom_metrics if base_observer else None)
        return DQEngine(
            workspace_client=self.ws,
            spark=self.spark,
            extra_params=self._extra_params,
            observer=observer,
            # DQEngine only reads the actions list; the widening from list[DQAction] is safe.
            actions=cast("list[DQAction | dict[str, object]]", actions),
            action_events_config=self._run_config_action_events_config(run_config),
        )

    def _load_actions_for_run_config(self, run_config: RunConfig) -> list[DQAction]:
        """Load action definitions declared by *run_config.actions_location*.

        A table (or Lakebase) location is loaded via *DQActionManager.load_actions*; any other location
        is treated as a workspace/volume/local file and loaded via *load_actions_from_local_file*.

        Args:
            run_config: The run configuration whose *actions_location* is loaded.

        Returns:
            The loaded *DQAction* instances, or an empty list when no location is configured.
        """
        location = run_config.actions_location
        if not location:
            return []
        storage_config = self._run_config_actions_storage_config(run_config)
        manager = DQActionManager(ws=self.ws, spark=self.spark)
        if storage_config is not None:
            return manager.load_actions(storage_config)
        return DQActionManager.load_actions_from_local_file(location)

    @staticmethod
    def _run_config_actions_storage_config(
        run_config: RunConfig,
    ) -> TableActionsStorageConfig | LakebaseActionsStorageConfig | None:
        """Resolve the definitions storage config for *run_config.actions_location*.

        Returns *None* when the location is empty or is a file path (loaded via the local-file reader
        rather than a table backend).

        Args:
            run_config: The run configuration whose *actions_location* is resolved.

        Returns:
            A *LakebaseActionsStorageConfig* when the location is a table and Lakebase connection
            params are set, a *TableActionsStorageConfig* for a plain table location, or *None* for a
            file/empty location (loaded via the local-file reader).
        """
        location = run_config.actions_location
        # A non-table location is a workspace/volume/local file loaded via load_actions_from_local_file;
        # the table backends (including Lakebase) only apply to table locations. Checking this before the
        # Lakebase branch prevents a file path from being wrapped in a table config when Lakebase is set.
        if not location or not is_table_location(location):
            return None
        if run_config.lakebase_instance_name:
            return LakebaseActionsStorageConfig(
                location=location,
                instance_name=run_config.lakebase_instance_name,
                client_id=run_config.lakebase_client_id,
                port=run_config.lakebase_port or "5432",
                run_config_name=run_config.name,
            )
        return TableActionsStorageConfig(location=location, run_config_name=run_config.name)

    @staticmethod
    def _run_config_action_events_config(
        run_config: RunConfig,
    ) -> ActionEventsConfig | LakebaseActionsStorageConfig | None:
        """Resolve the event-store config for *run_config.action_events_location*.

        Args:
            run_config: The run configuration whose *action_events_location* is resolved.

        Returns:
            A *LakebaseActionsStorageConfig* when Lakebase connection params are set, an
            *ActionEventsConfig* for a UC table, or *None* when no events location is configured.

        Raises:
            InvalidConfigError: If *action_events_location* is set to a non-table (file) location;
                action events are always written to a Unity Catalog or Lakebase table.
        """
        location = run_config.action_events_location
        if not location:
            return None
        # Both config types validate that the location is a table (not a file) at construction, so a
        # file location is rejected regardless of which backend branch is taken here.
        if run_config.lakebase_instance_name:
            return LakebaseActionsStorageConfig(
                location=location,
                instance_name=run_config.lakebase_instance_name,
                client_id=run_config.lakebase_client_id,
                port=run_config.lakebase_port or "5432",
                run_config_name=run_config.name,
            )
        return ActionEventsConfig(location=location, run_config_name=run_config.name)

    @staticmethod
    def _wait_for_one_time_trigger_streaming_queries(
        output_config: OutputConfig | None,
        output_query: StreamingQuery | None,
        quarantine_config: OutputConfig | None,
        quarantine_query: StreamingQuery | None,
    ) -> None:
        if output_query and output_config and is_one_time_trigger(output_config.trigger):
            output_query.awaitTermination()
        if quarantine_query and quarantine_config and is_one_time_trigger(quarantine_config.trigger):
            quarantine_query.awaitTermination()
