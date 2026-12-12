import json
import logging
from collections.abc import Callable
from typing import Any

import dspy  # type: ignore
from databricks.labs.dqx.config import LLMModelConfig
from databricks.labs.dqx.llm.llm_core import LLMModelConfigurator, LLMRuleCompiler
from databricks.labs.dqx.llm.llm_utils import (
    get_required_check_functions_definitions,
    get_required_summary_stats,
)
from databricks.labs.dqx.llm.prompt_breakdown import PromptBreakdown

logger = logging.getLogger(__name__)


class DQLLMEngine:
    """
    High-level interface for LLM-based data quality rule generation.

    This class serves as a Facade pattern, providing a simple interface
    to the underlying complex LLM system.

    Note:
        For LLM-based primary key detection, which scans the data to verify uniqueness and
        requires a Spark session, use *DQLLMPrimaryKeyEngine* instead.
    """

    def __init__(
        self,
        model_config: LLMModelConfig,
        custom_check_functions: dict[str, Callable] | None = None,
        rule_compiler: LLMRuleCompiler | None = None,
    ):
        """
        Initializes the LLM engine.

        Args:
            model_config: Configuration for the LLM model.
            custom_check_functions: Optional custom check functions to include.
            rule_compiler: Optional rule compiler; built from *custom_check_functions* when not given.
        """
        self._available_check_functions = json.dumps(get_required_check_functions_definitions(custom_check_functions))

        self._model_config = model_config
        # Store configurator for creating per-request LM instances with current token
        # We do NOT call configure() - each request uses context() with the current token
        self._configurator = LLMModelConfigurator(model_config)
        self._llm_rule_compiler = rule_compiler or LLMRuleCompiler(custom_check_functions=custom_check_functions)

    @property
    def model_config(self) -> LLMModelConfig:
        """The model configuration this engine was created with."""
        return self._model_config

    def detect_business_rules_with_llm(
        self, user_input: str = "", schema_info: str = "", summary_stats: dict[str, Any] | None = None
    ) -> dspy.primitives.prediction.Prediction:
        """
        Detect DQX rules based on natural language request with optional schema or summary statistics.

        With *summary_stats*, the rules are generated from the statistics together with
        *user_input* and *schema_info* (when given). Without them, an empty *schema_info*
        (default) is first inferred from *user_input*.

        Args:
            user_input: Optional natural language description of data quality requirements.
            schema_info: Optional JSON string containing the table schema, with any Unity
                Catalog context. If empty (default) and no *summary_stats* are given, the
                schema is inferred from *user_input*.
            summary_stats: Optional dictionary containing summary statistics of the input data.

        Returns:
            A Prediction object containing:
                - quality_rules: The generated DQ rules
                - reasoning: Explanation of the rules
                - guessed_schema_json: The inferred schema (if schema was inferred)
                - assumptions_bullets: Assumptions made (if schema was inferred)
                - schema_info: The final schema used (if schema was inferred)
        """
        stats_json = (
            json.dumps(get_required_summary_stats(summary_stats=summary_stats)) if summary_stats is not None else None
        )
        prompt_breakdown = PromptBreakdown.from_prompt_parts(
            self._available_check_functions, user_input, schema_info, stats_json
        )
        logger.info(prompt_breakdown.render())
        with self._configurator.lm_context():
            if stats_json is not None:
                return self._llm_rule_compiler.model_using_data_stats(
                    business_description=user_input or None,
                    data_summary_stats=stats_json,
                    schema_info=schema_info,
                    available_functions=self._available_check_functions,
                )
            return self._llm_rule_compiler.model(
                schema_info=schema_info,
                business_description=user_input,
                available_functions=self._available_check_functions,
            )
