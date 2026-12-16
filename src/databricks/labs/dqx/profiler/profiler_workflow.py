import logging
from concurrent import futures
from dataclasses import replace

from databricks.labs.dqx.checks_resolver import resolve_custom_check_functions_from_path
from databricks.labs.dqx.config import DQSecret, RunConfig
from databricks.labs.dqx.contexts.workflow_context import WorkflowContext
from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.installer.workflow_task import Workflow, workflow_task
from databricks.labs.dqx.profiler.generator import DQGenerator
from databricks.labs.dqx.secrets import SecretResolver

logger = logging.getLogger(__name__)


class ProfilerWorkflow(Workflow):
    def __init__(self, spark_conf: dict[str, str] | None = None, override_clusters: dict[str, str] | None = None):
        super().__init__("profiler", spark_conf=spark_conf, override_clusters=override_clusters)

    @workflow_task
    def profile(self, ctx: WorkflowContext):
        """
        Profile input data and save the generated checks and profile summary stats.

        Logic: Profile based on the provided run config name and location patterns as follows:
        * If location patterns are provided, only tables matching the patterns will be profiled,
            and the provided run config name will be used as a template for all fields except location.
            Additionally, exclude patterns can be specified to skip profiling specific tables.
            Output and quarantine tables are excluded by default based on output_table_suffix and quarantine_table_suffix
            job parameters to avoid profiling them.
        * If no location patterns are provided, but a run config name is given, only that run config will be profiled.
        * If neither location patterns nor a run config name are provided, all run configs will be profiled.

        Args:
            ctx: Runtime context.

        Raises:
            InvalidConfigError: If no input data source is configured during installation.
        """
        if ctx.runnable_for_patterns:
            logger.info(f"Running profiler workflow for patterns: {ctx.patterns}")
            patterns, exclude_patterns = ctx.resolved_patterns
            run_config = ctx.run_config

            generator = ProfilerWorkflow._create_generator(ctx, run_config)
            ctx.profiler.run_for_patterns(
                generator=generator,
                run_config=run_config,
                patterns=patterns,
                exclude_patterns=exclude_patterns,
                product=ctx.installation.product(),
                install_folder=ctx.installation.install_folder(),
                max_parallelism=ctx.config.profiler_max_parallelism,
            )
        elif ctx.runnable_for_run_config:
            self._profile_for_run_config(ctx, ctx.run_config)
        else:
            logger.info("Running profiler workflow for all run configs")
            self._profile_for_run_configs(ctx, ctx.config.run_configs, ctx.config.profiler_max_parallelism)

    def _profile_for_run_configs(self, ctx: WorkflowContext, run_configs: list[RunConfig], max_parallelism: int):
        logger.info(f"Profiling {len(run_configs)} tables with parallelism {max_parallelism}")
        with futures.ThreadPoolExecutor(max_workers=max_parallelism) as executor:
            apply_checks_runs = [
                executor.submit(self._profile_for_run_config, ctx, ctx.prepare_run_config(run_config))
                for run_config in run_configs
            ]
            for future in futures.as_completed(apply_checks_runs):
                # Retrieve the result to propagate any exceptions
                future.result()

    @staticmethod
    def _profile_for_run_config(ctx, run_config):
        logger.info(f"Running profiler workflow for run config: {run_config.name}")

        generator = ProfilerWorkflow._create_generator(ctx, run_config)
        ctx.profiler.run(
            generator=generator,
            run_config=run_config,
            product=ctx.installation.product(),
            install_folder=ctx.installation.install_folder(),
        )

    @staticmethod
    def _create_generator(ctx, run_config):
        llm_model_config = ctx.config.llm_config.model if ctx.config.llm_config else None

        if llm_model_config:
            resolver = SecretResolver(ctx.workspace_client)
            # A copy, so the secret references in the loaded config are never replaced by their values.
            llm_model_config = replace(
                llm_model_config,
                api_key=ProfilerWorkflow._resolve_legacy_secret_reference(
                    "api_key", llm_model_config.api_key, resolver
                ),
                api_base=ProfilerWorkflow._resolve_legacy_secret_reference(
                    "api_base", llm_model_config.api_base, resolver
                ),
            )

        custom_check_functions = resolve_custom_check_functions_from_path(run_config.custom_check_functions)
        # DQGenerator resolves the remaining (DQSecret) references.
        return DQGenerator(ctx.workspace_client, ctx.spark, llm_model_config, custom_check_functions)

    @staticmethod
    def _resolve_legacy_secret_reference(
        field_name: str, value: str | DQSecret, resolver: SecretResolver
    ) -> str | DQSecret:
        """Resolve a legacy plain *scope/key* string from the configuration file as a secret reference.

        Earlier releases treated any *api_key* / *api_base* string containing a slash as a
        *scope/key* reference. That form is still accepted here so existing installations keep
        working, except for URLs, which are now used as given.

        Args:
            field_name: Name of the configuration field, for the deprecation warning and errors.
            value: The configured value.
            resolver: Resolver used to fetch the secret value.

        Returns:
            The secret value for a legacy *scope/key* string, otherwise *value* unchanged.

        Raises:
            InvalidParameterError: If a legacy reference cannot be parsed or resolved. The message
                names only the field, because the string may be a literal key that contains a slash.
        """
        if isinstance(value, str) and "/" in value and "://" not in value:
            logger.warning(
                f"llm_config.model.{field_name} is set to a 'scope/key' string. This form is deprecated: "
                f"set it to a secret reference with 'scope' and 'key' fields instead."
            )
            try:
                return resolver.resolve(DQSecret.from_reference(value))
            except InvalidParameterError:
                raise InvalidParameterError(
                    f"llm_config.model.{field_name} looks like a legacy 'scope/key' secret reference "
                    f"but could not be parsed or resolved."
                ) from None
        return value
