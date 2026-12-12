"""Unit tests for how the profiler workflow passes LLM credentials to the rules generator."""

import logging
from typing import cast
from unittest.mock import Mock, create_autospec

import pytest
from pyspark.sql import SparkSession
from databricks.sdk import WorkspaceClient
from databricks.labs.blueprint.installation import Installation

from databricks.labs.dqx.config import DQSecret, LLMConfig, LLMModelConfig, RunConfig, WorkspaceConfig
from databricks.labs.dqx.contexts.workflow_context import WorkflowContext
from databricks.labs.dqx.errors import InvalidParameterError
from databricks.labs.dqx.profiler.profiler_runner import ProfilerRunner
from databricks.labs.dqx.profiler.profiler_workflow import ProfilerWorkflow


def _workflow_context(api_key: str | DQSecret, api_base: str | DQSecret) -> WorkflowContext:
    """Create a context that runs the profiler for a single run config with the given LLM credentials."""
    run_config = RunConfig()
    ctx = create_autospec(WorkflowContext, instance=True)
    ctx.runnable_for_patterns = False
    ctx.runnable_for_run_config = True
    ctx.run_config = run_config
    ctx.config = WorkspaceConfig(
        run_configs=[run_config],
        llm_config=LLMConfig(model=LLMModelConfig(api_key=api_key, api_base=api_base)),
    )
    ctx.workspace_client = create_autospec(WorkspaceClient)
    ctx.workspace_client.dbutils.secrets.get.return_value = "plain-value"
    ctx.spark = create_autospec(SparkSession)
    ctx.profiler = create_autospec(ProfilerRunner, instance=True)
    ctx.installation = create_autospec(Installation, instance=True)
    return ctx


def _generator_model_config(ctx: WorkflowContext) -> LLMModelConfig:
    """Return the LLM model configuration of the generator the workflow passed to the profiler."""
    # *ctx* is an autospec mock typed as *WorkflowContext*, so its *run* is a mock with call records.
    generator = cast(Mock, ctx.profiler.run).call_args.kwargs["generator"]
    return generator.llm_engine.model_config


def test_profile_resolves_secret_references():
    ctx = _workflow_context(api_key=DQSecret("my_scope", "api_key"), api_base=DQSecret("my_scope", "api_base"))

    ProfilerWorkflow().profile(ctx)

    assert ctx.workspace_client.dbutils.secrets.get.call_count == 2
    ctx.workspace_client.dbutils.secrets.get.assert_any_call("my_scope", "api_key")
    ctx.workspace_client.dbutils.secrets.get.assert_any_call("my_scope", "api_base")
    ctx.profiler.run.assert_called_once()
    # The generator gets the values that the secrets API returned.
    model_config = _generator_model_config(ctx)
    assert model_config.api_key == "plain-value"
    assert model_config.api_base == "plain-value"
    # The references in the loaded config are not replaced by their values.
    assert ctx.config.llm_config.model.api_key == DQSecret("my_scope", "api_key")


def test_profile_reads_legacy_scope_key_string_as_secret_reference(caplog):
    ctx = _workflow_context(api_key="my_scope/api_key", api_base="")

    with caplog.at_level(logging.WARNING, logger="databricks.labs.dqx.profiler.profiler_workflow"):
        ProfilerWorkflow().profile(ctx)

    ctx.workspace_client.dbutils.secrets.get.assert_called_once_with("my_scope", "api_key")
    assert any("llm_config.model.api_key" in r.message and "deprecated" in r.message for r in caplog.records)
    assert _generator_model_config(ctx).api_key == "plain-value"
    assert ctx.config.llm_config.model.api_key == "my_scope/api_key"


def test_profile_uses_api_base_url_as_given():
    """A URL contains slashes but is not a secret reference."""
    ctx = _workflow_context(api_key="plain-api-key", api_base="https://example.com/serving-endpoints")

    ProfilerWorkflow().profile(ctx)

    ctx.workspace_client.dbutils.secrets.get.assert_not_called()
    ctx.workspace_client.secrets.get_secret.assert_not_called()
    ctx.profiler.run.assert_called_once()
    model_config = _generator_model_config(ctx)
    assert model_config.api_key == "plain-api-key"
    assert model_config.api_base == "https://example.com/serving-endpoints"


@pytest.mark.parametrize("reference", ["my_scope/", "/my_key"])
def test_profile_rejects_malformed_legacy_secret_reference(reference):
    ctx = _workflow_context(api_key=reference, api_base="")

    with pytest.raises(InvalidParameterError, match="llm_config.model.api_key looks like a legacy") as error:
        ProfilerWorkflow().profile(ctx)

    assert reference.strip("/") not in str(error.value)
    ctx.workspace_client.dbutils.secrets.get.assert_not_called()


def test_profile_keeps_unresolvable_legacy_value_out_of_the_error():
    """A literal key that contains a slash is read as a legacy reference; the error must not echo it."""
    literal_key = "AbCd/EfGh+IjKl=="
    ctx = _workflow_context(api_key=literal_key, api_base="")
    ctx.workspace_client.dbutils.secrets.get.side_effect = Exception("Secret does not exist")

    with pytest.raises(InvalidParameterError, match="llm_config.model.api_key looks like a legacy") as error:
        ProfilerWorkflow().profile(ctx)

    for part in (literal_key, "AbCd", "EfGh+IjKl=="):
        assert part not in str(error.value)
    # Raised 'from None', so the resolver's error (which names the parts) is not shown in tracebacks.
    assert error.value.__suppress_context__
    ctx.profiler.run.assert_not_called()
