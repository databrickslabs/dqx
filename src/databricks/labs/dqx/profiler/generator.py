import logging
import datetime
import json
import re
from decimal import Decimal
from collections.abc import Callable
from typing import TYPE_CHECKING
from pyspark.sql import SparkSession

from databricks.sdk import WorkspaceClient
from databricks.labs.dqx.base import DQEngineBase
from databricks.labs.dqx.config import InputConfig, LLMModelConfig, UnityCatalogMetadataConfig
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.geo.check_funcs import (
    GEOMETRYCOLLECTION_TYPE,
    LINESTRING_TYPE,
    MULTILINESTRING_TYPE,
    MULTIPOINT_TYPE,
    MULTIPOLYGON_TYPE,
    POINT_TYPE,
    POLYGON_TYPE,
)
from databricks.labs.dqx.profiler.common import val_maybe_to_str, val_to_str
from databricks.labs.dqx.profiler import unity_catalog_metadata
from databricks.labs.dqx.profiler.profiler import DQProfile
from databricks.labs.dqx.secrets import SecretResolver
from databricks.labs.dqx.telemetry import telemetry_logger
from databricks.labs.dqx.errors import InvalidParameterError, MissingParameterError
from databricks.labs.dqx.sql_utils import quote_column_name, quote_identifier_if_needed
from databricks.labs.dqx.utils import unquote_column_name

# Conditional imports for LLM-assisted rules generation
try:
    from databricks.labs.dqx.llm.llm_engine import DQLLMEngine

    LLM_ENABLED = True
except ImportError:
    LLM_ENABLED = False

# Conditional imports for data contract support
try:
    from databricks.labs.dqx.datacontract.contract_rules_generator import DataContractRulesGenerator

    DATACONTRACT_ENABLED = True
except ImportError:
    DATACONTRACT_ENABLED = False

if TYPE_CHECKING:
    from datacontract.data_contract import DataContract

logger = logging.getLogger(__name__)

# Maps the ST_GeometryType value profiled for a homogeneous geometry column to the geospatial check
# that validates it. Unknown types produce no rule.
_GEOMETRY_TYPE_CHECK_FUNCTIONS = {
    POINT_TYPE: "is_point",
    LINESTRING_TYPE: "is_linestring",
    POLYGON_TYPE: "is_polygon",
    MULTIPOINT_TYPE: "is_multipoint",
    MULTILINESTRING_TYPE: "is_multilinestring",
    MULTIPOLYGON_TYPE: "is_multipolygon",
    GEOMETRYCOLLECTION_TYPE: "is_geometrycollection",
}


def _quote_profile_column(column: str) -> str:
    """Quote each field of a profiled path, keeping already quoted fields (including literal dots) intact."""
    return re.sub(
        r"(`(?:[^`]|``)*`)(?=\.|$)|[^.]+",
        lambda match: match.group(1) or quote_identifier_if_needed(match.group()),
        column,
    )


def _quote_rule_columns(rule: dict, quote: Callable[[str], str]) -> None:
    """Update column arguments only, leaving rule names, filters and literal values unchanged."""
    check = rule["check"]
    # has_no_outliers looks up the raw field name in the DataFrame schema on Spark Connect.
    if check["function"] == "has_no_outliers":
        return
    args = check.get("arguments", {})
    if isinstance(args.get("column"), str):
        args["column"] = quote(args["column"])
    for key in ("columns", "group_by", "ref_columns"):
        if isinstance(args.get(key), list):
            args[key] = [quote(col) if isinstance(col, str) else col for col in args[key]]


class DQGenerator(DQEngineBase):
    def __init__(
        self,
        workspace_client: WorkspaceClient,
        spark: SparkSession | None = None,
        llm_model_config: LLMModelConfig | None = None,
        custom_check_functions: dict[str, Callable] | None = None,
    ):
        """
        Initializes the DQGenerator with optional Spark session and LLM model configuration.

        Args:
            workspace_client: Databricks WorkspaceClient instance.
            spark: Optional SparkSession instance. Required to infer the schema of inputs given
                as a storage path; Unity Catalog tables are read through the workspace client. If
                needed and not provided, a new session will be created on first use.
            llm_model_config: Optional LLM model configuration for AI-assisted rule generation.
                An *api_key* or *api_base* given as a *DQSecret* reference is resolved here when the
                *llm* extra is installed.
            custom_check_functions: Optional dictionary of custom check functions.
        """
        super().__init__(workspace_client=workspace_client)
        self._spark = spark

        self.custom_check_functions = custom_check_functions

        # Secret references are resolved only when an LLM engine will use them.
        self.llm_engine = (
            DQLLMEngine(
                model_config=(llm_model_config or LLMModelConfig()).with_resolved_secrets(
                    SecretResolver(workspace_client).resolve
                ),
                custom_check_functions=custom_check_functions,
            )
            if LLM_ENABLED
            else None
        )

    @property
    def spark(self) -> SparkSession:
        """
        Gets a Spark session. Gets an available one or creates a new one if none was provided.

        Returns:
            Spark session instance.
        """
        if self._spark is None:
            self._spark = SparkSession.builder.getOrCreate()
        return self._spark

    @telemetry_logger("generator", "generate_dq_rules")
    def generate_dq_rules(self, profiles: list[DQProfile] | None = None, criticality: str = "error") -> list[dict]:
        """
        Generates a list of data quality rules based on the provided dq profiles.

        Args:
            profiles: A list of data quality profiles to generate rules for.
            criticality: The criticality of the rules as "warn" or "error" (default is "error").

        Returns:
            A list of dictionaries representing the data quality rules.
        """
        if profiles is None:
            profiles = []
        dq_rules = []
        for profile in profiles:
            rule_name = profile.name
            # Use the raw name for labels, but keep a quoted top-level name distinct from a struct path.
            column = unquote_column_name(profile.column) if "." in profile.column else profile.column
            params = profile.parameters or {}
            dataset_filter = profile.filter
            if rule_name not in self._checks_mapping:
                logger.info(f"No rule '{rule_name}' for column '{column}'. skipping...")
                continue
            expr = self._checks_mapping[rule_name](column, criticality, **params)

            if expr:
                quote = quote_column_name if column != profile.column else _quote_profile_column
                _quote_rule_columns(expr, quote)
                if dataset_filter is not None:
                    expr["filter"] = dataset_filter
                dq_rules.append(expr)

        status = DQEngine.validate_checks(dq_rules, self.custom_check_functions)
        assert not status.has_errors

        logger.info(f"✅ Quality rules generation completed. Generated {len(dq_rules)} rules.")
        return dq_rules

    @telemetry_logger("generator", "generate_dq_rules_ai_assisted")
    def generate_dq_rules_ai_assisted(
        self,
        user_input: str = "",
        summary_stats: dict | None = None,
        input_config: InputConfig | None = None,
        uc_metadata_config: UnityCatalogMetadataConfig | None = None,
    ) -> list[dict]:
        """
        Generates data quality rules using LLM based on natural language input and optional context.

        All context inputs are optional and combined in the prompt when supplied.

        Args:
            user_input: Optional Natural language description of data quality requirements.
            summary_stats: Optional summary statistics of the input data.
            input_config: Optional input config providing input data location as a path or fully qualified table name
                to infer schema. If not provided, LLM will be used to guess the table schema.
            uc_metadata_config: Optional *UnityCatalogMetadataConfig* customizing the Unity Catalog metadata
                enrichment (table / column comments, tags, column upstream lineage and external lineage). Whenever
                *input_config* points to a 3-level Unity Catalog table, its metadata is collected automatically and
                included in the prompt; when *uc_metadata_config* is not provided, the default
                *UnityCatalogMetadataConfig()* is used. Set individual fields to disable or bound specific
                enrichments. Other locations (storage paths, 2-level table names) contribute their schema only.

        Returns:
            A list of dictionaries representing the generated data quality rules. Rules that fail
            *DQEngine.validate_checks* (e.g. missing required arguments, unknown function names)
            are dropped and logged at *WARNING*; only valid rules are returned.

        Raises:
            MissingParameterError: If the LLM engine is not available, or if neither
                *user_input* nor *summary_stats* is provided (*input_config* /
                *uc_metadata_config* on their own are context, not intent — the LLM needs a
                business description or statistics to produce rules).
            InvalidParameterError: If *uc_metadata_config* is provided without *input_config* (there is no
                input table to collect the metadata for).

        Note:
            A Spark session is required when using this method with an *input_config*: it reads the schema of
            non Unity Catalog inputs (e.g. files or temporary views) and collects tags and lineage of Unity Catalog
            tables.
            **Troubleshooting prompt size.** On every call the engine logs a per-source
            prompt-size breakdown at INFO (one row per contribution: *user_input*,
            *available_functions*, *summary_stats*, the seed *source_table*, each
            *upstream_table* with its hop depth, and each *external_lineage* entry).
            If the resulting prompt is too large for the target model — exceeding token
            budgets or model input limits — consult that log entry to see which source
            dominates, then pass a tighter *uc_metadata_config*: tighten
            ``column_upstream_lineage.depth`` / ``.max_nodes`` / ``.lookback_days``,
            tighten ``external_lineage.max_relationships``, or set
            ``column_upstream_lineage`` or ``external_lineage`` to *None* to disable a
            whole walk.
        """
        if self.llm_engine is None:
            raise MissingParameterError(
                "LLM engine not available. Make sure LLM dependencies are installed: "
                "pip install 'databricks-labs-dqx[llm]'"
            )
        if not summary_stats and not user_input:
            raise MissingParameterError(
                "Either summary statistics or user input must be provided to generate rules using LLM."
            )
        if uc_metadata_config is not None and input_config is None:
            raise InvalidParameterError(
                "'input_config' must be provided when 'uc_metadata_config' is set, "
                "Unity Catalog metadata is collected for the input table."
            )

        logger.info(f"Generating DQ rules with LLM for input: '{user_input}'")
        schema_info = ""
        column_refs = {name: _quote_profile_column(name) for name in summary_stats or {}}
        if input_config is not None:
            uc_metadata = unity_catalog_metadata.collect_unity_catalog_metadata(
                input_config,
                ws=self.ws,
                spark=self.spark,
                config=self._resolve_uc_metadata_config(input_config, uc_metadata_config),
            )
            schema_info = unity_catalog_metadata.serialize_unity_catalog_metadata(uc_metadata)
            # Schema names are top-level fields, so even a dot is part of the identifier.
            column_refs.update({col["name"]: quote_identifier_if_needed(col["name"]) for col in uc_metadata["columns"]})

        prediction = self.llm_engine.detect_business_rules_with_llm(
            user_input=user_input,
            summary_stats=summary_stats,
            schema_info=schema_info,
        )

        # Validate the generated rules and drop any that fail — the LLM occasionally
        # emits rules missing required arguments (e.g. `column` for `regex_match`),
        # and returning them would raise `InvalidCheckError` at apply time.
        raw_rules = json.loads(prediction.quality_rules)
        dq_rules = self._filter_valid_rules(raw_rules)
        for rule in dq_rules:
            # Only exact matches are known identifiers. The model can also supply SQL expressions.
            _quote_rule_columns(rule, lambda name: column_refs.get(name, name))

        if dq_rules:
            logger.info(f"Generated {len(dq_rules)} rules with LLM: {dq_rules}")
            logger.info(f"LLM reasoning: {prediction.reasoning}")

        logger.info(
            f"✅ AI-Assisted quality rules generation completed. Generated {len(dq_rules)} valid rule(s) "
            f"out of {len(raw_rules)} LLM output(s)."
        )
        return dq_rules

    @staticmethod
    def _resolve_uc_metadata_config(
        input_config: InputConfig, uc_metadata_config: UnityCatalogMetadataConfig | None
    ) -> UnityCatalogMetadataConfig | None:
        """Return the enrichment config to apply to *input_config*.

        An explicit *uc_metadata_config* is always honoured. Otherwise Unity Catalog tables are enriched with
        the default config, and other locations (which cannot be enriched) get *None* so that no
        enrichment-skipped warning is logged for them.
        """
        if uc_metadata_config is not None:
            return uc_metadata_config
        if unity_catalog_metadata.is_unity_catalog_table(input_config.location):
            return UnityCatalogMetadataConfig()
        return None

    def _filter_valid_rules(self, rules: list[dict]) -> list[dict]:
        """Return only rules that pass ``DQEngine.validate_checks``.

        Rules rejected by the validator are logged at WARNING with the specific
        validation errors so invalid LLM output is visible but does not propagate
        to callers.
        """
        valid: list[dict] = []
        for rule in rules:
            status = DQEngine.validate_checks(checks=[rule], custom_check_functions=self.custom_check_functions)
            if status.has_errors:
                logger.warning(f"Dropping LLM-generated rule that failed validation: {rule}. Errors: {status.errors}")
                continue
            valid.append(rule)
        return valid

    @telemetry_logger("generator", "generate_rules_from_contract")
    def generate_rules_from_contract(
        self,
        contract: "DataContract | None" = None,
        contract_file: str | None = None,
        contract_format: str = "odcs",
        generate_predefined_rules: bool = True,
        process_text_rules: bool = True,
        generate_schema_validation: bool = True,
        strict_schema_validation: bool = True,
        default_criticality: str = "error",
        process_library_rules: bool = True,
        sla_checks_mode: str | None = "incremental",
    ) -> list[dict]:
        """
        Generate DQX quality rules from a data contract specification.

        Parses a data contract (ODCS v3.x; any apiVersion accepted by the library, e.g. v3.0.2, v3.1.0) and generates rules based on
        schema properties, explicit quality definitions, and text-based expectations.
        When the contract defines a schema and generate_schema_validation is True, one dataset-level
        has_valid_schema rule per schema is generated. strict_schema_validation is passed to the check.

        Args:
            contract: Pre-loaded DataContract object from datacontract-cli. Can be created with:
                - DataContract(data_contract_file=path) - from a file path
                - DataContract(data_contract_str=yaml_string) - from a YAML/JSON string
                - DataContract(data_contract=odcs_model) - from a parsed ODCS model
                Either `contract` or `contract_file` must be provided.
            contract_file: Path to contract YAML file (local, volume, or workspace).
            contract_format: Contract format specification (default is "odcs").
            generate_predefined_rules: Whether to generate rules from schema properties.
            process_text_rules: Whether to process text-based expectations using LLM. When False, text entries are skipped and one info line is logged.
            generate_schema_validation: Whether to generate dataset-level has_valid_schema rules (default True).
            strict_schema_validation: Passed as strict to has_valid_schema (default True = exact match; False = permissive).
            default_criticality: Default criticality for generated rules as "warn" or "error" (default is "error").
            process_library_rules: Whether to generate rules from ODCS library quality metric entries (default True). When False, library entries are skipped and one info line is logged.
            sla_checks_mode: How to check the contract's slaProperties (default "incremental"); only latency becomes a rule. "incremental" checks that each value of the SLA element is no older than the SLA (row-level is_data_fresh), for data checked as it arrives; "full_table" checks that the newest value is no older than the SLA (dataset-level is_aggr_not_less_than), for a whole table; None generates no SLA rules.

        Returns:
            A list of dictionaries representing the generated DQX quality rules.

        Raises:
            MissingParameterError: If datacontract-cli is not installed.
            ParameterError: If neither or both parameters are provided, or format not supported.

        Note:
            Exactly one of 'contract' or 'contract_file' must be provided.
        """
        if not DATACONTRACT_ENABLED:
            raise MissingParameterError(
                "Data contract support requires datacontract-cli. "
                "Install it with: pip install 'databricks-labs-dqx[datacontract]'"
            )

        # Create a contract generator with the same context
        contract_generator = DataContractRulesGenerator(
            workspace_client=self._workspace_client,
            llm_engine=self.llm_engine,
            custom_check_functions=self.custom_check_functions,
        )

        # Delegate to the contract generator
        dq_rules = contract_generator.generate_rules_from_contract(
            contract=contract,
            contract_file=contract_file,
            contract_format=contract_format,
            generate_predefined_rules=generate_predefined_rules,
            process_text_rules=process_text_rules,
            generate_schema_validation=generate_schema_validation,
            strict_schema_validation=strict_schema_validation,
            default_criticality=default_criticality,
            process_library_rules=process_library_rules,
            sla_checks_mode=sla_checks_mode,
        )
        logger.info(
            f"✅ Quality rules generation from a data contract specification completed. Generated {len(dq_rules)} rules."
        )
        return dq_rules

    @staticmethod
    def dq_generate_is_in(column: str, criticality: str = "error", **params: dict):
        """
        Generates a data quality rule to check if a column's value is in a specified list.

        Args:
                column: The name of the column to check.
                criticality: The criticality of the rule as "warn" or "error"  (default is "error").
                params: Additional parameters, including the list of values to check against.

        Returns:
                A dictionary representing the data quality rule.
        """
        # is_in_list resolves bare strings as column expressions, so string values must be quoted
        # to be compared as string literals. Non-string values (numbers, dates) are passed through
        # unchanged and resolved as literals. See _get_limit_exprs / get_limit_expr in check_funcs.
        allowed = [val_to_str(value) if isinstance(value, str) else value for value in params["in"]]
        return {
            "check": {"function": "is_in_list", "arguments": {"column": column, "allowed": allowed}},
            "name": f"{column}_other_value",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_min_max(column: str, criticality: str = "error", **params: dict):
        """
        Generates a data quality rule to check if a column's value is within a specified range.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error"  (default is "error").
            params: Additional parameters, including the minimum and maximum values.

        Returns:
            A dictionary representing the data quality rule, or None if no limits are provided.
        """
        min_limit = params.get("min")
        max_limit = params.get("max")

        if min_limit is None and max_limit is None:
            return None

        def _is_num(value):
            return isinstance(value, (int, float, Decimal))

        def _is_temporal(value):
            return isinstance(value, (datetime.date, datetime.datetime))

        def _same_family(value_a, value_b):
            # numeric with numeric OR temporal with temporal
            return any(
                [
                    _is_num(value_a) and _is_num(value_b),
                    _is_temporal(value_a) and _is_temporal(value_b),
                ]
            )

        # Both bounds
        if min_limit is not None and max_limit is not None and _same_family(min_limit, max_limit):
            return {
                "check": {
                    "function": "is_in_range",
                    "arguments": {
                        "column": column,
                        # pass through Python numeric types (int, float) without stringification
                        # except for temporal types (datetime/date) which are not Json serializable
                        "min_limit": val_maybe_to_str(min_limit, include_sql_quotes=False),
                        "max_limit": val_maybe_to_str(max_limit, include_sql_quotes=False),
                    },
                },
                "name": f"{column}_isnt_in_range",
                "criticality": criticality,
            }

        # Only max
        if max_limit is not None and (_is_num(max_limit) or _is_temporal(max_limit)):
            return {
                "check": {
                    "function": "is_not_greater_than",
                    "arguments": {"column": column, "limit": val_maybe_to_str(max_limit, include_sql_quotes=False)},
                },
                "name": f"{column}_not_greater_than",
                "criticality": criticality,
            }

        # Only min
        if min_limit is not None and (_is_num(min_limit) or _is_temporal(min_limit)):
            return {
                "check": {
                    "function": "is_not_less_than",
                    "arguments": {"column": column, "limit": val_maybe_to_str(min_limit, include_sql_quotes=False)},
                },
                "name": f"{column}_not_less_than",
                "criticality": criticality,
            }

        return None

    @staticmethod
    def dq_generate_is_not_null(column: str, criticality: str = "error", **params: dict):
        """
        Generates a data quality rule to check if a column's value is not null.

        Args:
                column: The name of the column to check.
                criticality: The criticality of the rule as "warn" or "error"  (default is "error").
                params: Additional parameters.

        Returns:
                A dictionary representing the data quality rule.
        """
        params = params or {}

        return {
            "check": {"function": "is_not_null", "arguments": {"column": column}},
            "name": f"{column}_is_null",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_is_not_null_or_empty(column: str, criticality: str = "error", **params: dict):
        """
        Generates a data quality rule to check if a column's value is not null or empty.

        Args:
                column: The name of the column to check.
                criticality: The criticality of the rule as "warn" or "error"  (default is "error").
                params: Additional parameters, including whether to trim strings.

        Returns:
                A dictionary representing the data quality rule.
        """

        return {
            "check": {
                "function": "is_not_null_and_not_empty",
                "arguments": {"column": column, "trim_strings": params.get("trim_strings", True)},
            },
            "name": f"{column}_is_null_or_empty",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_is_not_empty(column: str, criticality: str = "error", **params: dict):
        """
        Generates a data quality rule to check if a column's value is not empty (nulls are allowed).

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters, including whether to trim strings.

        Returns:
            A dictionary representing the data quality rule.
        """
        return {
            "check": {
                "function": "is_not_empty",
                "arguments": {"column": column, "trim_strings": params.get("trim_strings", True)},
            },
            "name": f"{column}_is_not_empty",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_is_unique(column: str, criticality: str = "error", **params: dict):
        """Generates a data quality rule to check if specified columns are unique.

        Uses is_unique with nulls_distinct=True for uniqueness validation.

        Args:
            column: Comma-separated list of column names that form the primary key. Uses all columns if not provided.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters including columns list, confidence, reasoning, etc.

        Returns:
            A dictionary representing the data quality rule.
        """
        columns = params.get("columns", column.split(","))

        # Clean up column names (remove whitespace)
        columns = [col.strip() for col in columns]

        confidence = params.get("confidence", "unknown")
        nulls_distinct = params.get("nulls_distinct", False)

        # Create base metadata
        user_metadata = {
            "pk_detection_confidence": confidence,
        }

        return {
            "check": {
                "function": "is_unique",
                "arguments": {"columns": columns, "nulls_distinct": nulls_distinct},
            },
            "name": f"primary_key_{'_'.join(columns)}_validation",
            "criticality": criticality,
            "user_metadata": user_metadata,
        }

    @staticmethod
    def dq_generate_has_no_outliers(column: str, criticality: str = "error", **params: dict):
        """Generates a data quality rule to check if a column's values contain no outliers.

        Uses the MAD (Median Absolute Deviation) method via the *has_no_outliers* check function.
        Values outside median ± 3.5 * MAD are flagged as outliers.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters (unused; left for compatibility with other functions).

        Returns:
            A dictionary representing the data quality rule.
        """
        params = params or {}  # consume the shared **params dispatch arg (see _checks_mapping call site)
        return {
            "check": {
                "function": "has_no_outliers",
                "arguments": {"column": column},
            },
            "name": f"{column}_has_no_outliers",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_geometry_type(column: str, criticality: str = "error", **params: object) -> dict | None:
        """
        Generates a data quality rule to check that a geometry column holds a single geometry type.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters, including the profiled ST_ geometry *type*.

        Returns:
            A dictionary representing the data quality rule, or None if the type is not recognized.
        """
        function_name = _GEOMETRY_TYPE_CHECK_FUNCTIONS.get(str(params.get("type")))
        if not function_name:
            return None
        return DQGenerator._get_geo_no_arg_check(function_name, column, criticality)

    @staticmethod
    def dq_generate_has_x_coordinate_between(column: str, criticality: str = "error", **params: object) -> dict:
        """
        Generates a data quality rule to check that geometry column's x coordinates (a.k.a. longitude)
        fall within a specific range.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters, including the *min_value* and *max_value* bounds.

        Returns:
            A dictionary representing the data quality rule.
        """
        return {
            "check": {
                "function": "has_x_coordinate_between",
                "arguments": {
                    "column": column,
                    "min_value": params["min_value"],
                    "max_value": params["max_value"],
                    "convert_column": False,
                },
            },
            "name": f"{column}_x_coordinate_not_in_range",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_has_y_coordinate_between(column: str, criticality: str = "error", **params: object) -> dict:
        """
        Generates a data quality rule to check that geometry column's y coordinates (a.k.a. latitude)
        fall within a specific range.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters, including the *min_value* and *max_value* bounds.

        Returns:
            A dictionary representing the data quality rule.
        """
        return {
            "check": {
                "function": "has_y_coordinate_between",
                "arguments": {
                    "column": column,
                    "min_value": params["min_value"],
                    "max_value": params["max_value"],
                    "convert_column": False,
                },
            },
            "name": f"{column}_y_coordinate_not_in_range",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_is_area_not_less_than(column: str, criticality: str = "error", **params: object) -> dict:
        """
        Generates a data quality rule to check that geometry column's areas are not less than
        a specified limit.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters, including the *value* limit, optional *srid* (geometry
                columns), and optional *geodesic* flag (geography columns).

        Returns:
            A dictionary representing the data quality rule.
        """
        return {
            "check": {
                "function": "is_area_not_less_than",
                "arguments": DQGenerator._get_geo_area_arguments(column, params),
            },
            "name": f"{column}_area_less_than_limit",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_is_area_not_greater_than(column: str, criticality: str = "error", **params: object) -> dict:
        """
        Generates a data quality rule to check that geometry column's areas are not greater than
        a specified limit.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters, including the *value* limit, optional *srid* (geometry
                columns), and optional *geodesic* flag (geography columns).

        Returns:
            A dictionary representing the data quality rule.
        """
        return {
            "check": {
                "function": "is_area_not_greater_than",
                "arguments": DQGenerator._get_geo_area_arguments(column, params),
            },
            "name": f"{column}_area_greater_than_limit",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_is_num_points_not_less_than(column: str, criticality: str = "error", **params: object) -> dict:
        """
        Generates a data quality rule to check that geometry column's coordinate counts are not
        less than a specified limit.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters, including the *value* limit.

        Returns:
            A dictionary representing the data quality rule.
        """
        return {
            "check": {
                "function": "is_num_points_not_less_than",
                "arguments": {"column": column, "value": params["value"], "convert_column": False},
            },
            "name": f"{column}_num_points_less_than_limit",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_is_num_points_not_greater_than(column: str, criticality: str = "error", **params: object) -> dict:
        """
        Generates a data quality rule to check that geometry column's coordinate counts are not
        greater than a specified limit.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters, including the *value* limit.

        Returns:
            A dictionary representing the data quality rule.
        """
        return {
            "check": {
                "function": "is_num_points_not_greater_than",
                "arguments": {"column": column, "value": params["value"], "convert_column": False},
            },
            "name": f"{column}_num_points_greater_than_limit",
            "criticality": criticality,
        }

    @staticmethod
    def dq_generate_is_non_empty_geometry(column: str, criticality: str = "error", **params: object) -> dict:
        """
        Generates a data quality rule to check that geometries are not empty.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters (unused; consumed for a uniform dispatch signature).

        Returns:
            A dictionary representing the data quality rule.
        """
        params = params or {}
        return DQGenerator._get_geo_no_arg_check("is_non_empty_geometry", column, criticality)

    @staticmethod
    def dq_generate_is_ogc_valid(column: str, criticality: str = "error", **params: object) -> dict:
        """
        Generates a data quality rule to check that geometries are valid in the OGC sense.

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters (unused; consumed for a uniform dispatch signature).

        Returns:
            A dictionary representing the data quality rule.
        """
        params = params or {}
        return DQGenerator._get_geo_no_arg_check("is_ogc_valid", column, criticality)

    @staticmethod
    def dq_generate_is_not_null_island(column: str, criticality: str = "error", **params: object) -> dict:
        """
        Generates a data quality rule to check that geometries are not null islands (POINT(0 0)).

        Args:
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").
            params: Additional parameters (unused; consumed for a uniform dispatch signature).

        Returns:
            A dictionary representing the data quality rule.
        """
        params = params or {}
        return DQGenerator._get_geo_no_arg_check("is_not_null_island", column, criticality)

    @staticmethod
    def _get_geo_no_arg_check(function_name: str, column: str, criticality: str) -> dict:
        """
        Builds a check dict for a geospatial check that takes only a column argument.

        The profiler only generates geospatial checks for native GEOMETRY/GEOGRAPHY columns, so
        *convert_column* is set to *False* to reference the column directly instead of parsing it with
        *try_to_geometry* (which accepts only STRING/BINARY and would fail on a native column).

        Args:
            function_name: The name of the geospatial check function.
            column: The name of the column to check.
            criticality: The criticality of the rule as "warn" or "error" (default is "error").

        Returns:
            A dictionary representing the data quality rule.
        """
        return {
            "check": {"function": function_name, "arguments": {"column": column, "convert_column": False}},
            "name": f"{column}_{function_name}",
            "criticality": criticality,
        }

    @staticmethod
    def _get_geo_area_arguments(column: str, params: dict) -> dict:
        """
        Builds the check function arguments for a profiled geometry/geography area rule.

        Args:
            column: Input column name
            params: Check function parameters

        Returns:
            A set of check function arguments for a profiled geometry/geography area rule.
        """
        arguments: dict = {"column": column, "value": params["value"], "convert_column": False}
        if params.get("srid") is not None:
            arguments["srid"] = params["srid"]
        if params.get("geodesic") is not None:
            arguments["geodesic"] = params["geodesic"]
        return arguments

    _checks_mapping = {
        "is_not_null": dq_generate_is_not_null,
        "is_in": dq_generate_is_in,
        "min_max": dq_generate_min_max,
        "is_not_null_or_empty": dq_generate_is_not_null_or_empty,
        "is_not_empty": dq_generate_is_not_empty,
        "is_unique": dq_generate_is_unique,
        "has_no_outliers": dq_generate_has_no_outliers,
        "geometry_type": dq_generate_geometry_type,
        "has_x_coordinate_between": dq_generate_has_x_coordinate_between,
        "has_y_coordinate_between": dq_generate_has_y_coordinate_between,
        "is_area_not_less_than": dq_generate_is_area_not_less_than,
        "is_area_not_greater_than": dq_generate_is_area_not_greater_than,
        "is_num_points_not_less_than": dq_generate_is_num_points_not_less_than,
        "is_num_points_not_greater_than": dq_generate_is_num_points_not_greater_than,
        "is_non_empty_geometry": dq_generate_is_non_empty_geometry,
        "is_ogc_valid": dq_generate_is_ogc_valid,
        "is_not_null_island": dq_generate_is_not_null_island,
    }
