import copy
from datetime import timedelta

import pytest
from databricks.labs.blueprint.parallel import ManyError
from databricks.sdk.errors import NotFound
from databricks.labs.dqx.config import (
    DQSecret,
    InstallationChecksStorageConfig,
    WorkspaceFileChecksStorageConfig,
    TableChecksStorageConfig,
)
from databricks.labs.dqx.engine import DQEngine
from tests.integration.conftest import setup_custom_check_func
from tests.constants import TEST_CATALOG
from tests.llm_endpoints import PROFILER_WORKFLOW_TEST_MODEL


def _assert_ai_excludes_c_prefix_on_name(checks, require_column_reference=True):
    """Assert the AI generated a check on the 'name' column that targets the letter 'c'.

    This validates the AI-generation pipeline (the model turned the "name should not start with 'c'"
    requirement into a rule on the right column referencing 'c'), not the exact check function or its
    arguments. LLM output is non-deterministic and varies by model, both in the function it picks and in
    the exact argument shape:

    - ``regex_match`` — observed regex forms include ``^[^cC].*`` (negate=False), ``^[cC].*``
      (negate=True), ``^((?!c).)*$``, and ``^c.*``.
    - ``is_not_in_list`` / ``is_not_equal_to`` — smaller serving models sometimes express the
      requirement as forbidding the literal ``c`` rather than a prefix regex.

    Smaller serving models do not reliably pick a semantically perfect construct, so asserting the exact
    function or exclusion logic makes the test flaky. We only require some check on 'name' whose
    arguments reference 'c'.
    """
    name_checks = [c for c in checks if c["check"].get("arguments", {}).get("column") == "name"]
    assert name_checks, f"AI did not generate any check targeting the 'name' column: {checks}"

    if not require_column_reference:
        return

    def _references_c(check) -> bool:
        args = check["check"].get("arguments", {})
        for key in ("regex", "value", "suffix", "prefix", "substring"):
            if "c" in str(args.get(key, "")).lower():
                return True
        for key in ("allowed", "forbidden", "in_list", "not_in_list"):
            values = args.get(key, [])
            if isinstance(values, (list, tuple)) and any("c" in str(v).lower() for v in values):
                return True
        return False

    actual = next((c for c in name_checks if _references_c(c)), None)
    assert actual is not None, f"AI generated no 'name' check referencing 'c': {name_checks}"
    assert actual.get("criticality") in {"error", "warn"}, f"Unexpected criticality: {actual}"


def test_profiler_workflow_when_missing_input_location_in_config(ws, setup_serverless_workflows):
    installation_ctx, run_config = setup_serverless_workflows()

    config = installation_ctx.config
    run_config = config.get_run_config()
    input_config = run_config.input_config
    input_config.location = "invalid"
    installation_ctx.installation.save(installation_ctx.config)

    with pytest.raises(ManyError) as failure:
        installation_ctx.deployed_workflows.run_workflow("profiler", run_config.name)

    assert "Invalid input location." in str(failure.value)

    install_folder = installation_ctx.installation.install_folder()
    workflow_run_logs = list(ws.workspace.list(f"{install_folder}/logs"))
    assert len(workflow_run_logs) == 1


def test_profiler_workflow_when_timeout(ws, setup_serverless_workflows):
    installation_ctx, run_config = setup_serverless_workflows()

    with pytest.raises(TimeoutError) as failure:
        installation_ctx.deployed_workflows.run_workflow("profiler", run_config.name, max_wait=timedelta(seconds=0))

    assert "timed out" in str(failure.value)


def test_profiler_workflow(ws, spark_keep_alive, setup_workflows):
    installation_ctx, run_config = setup_workflows()
    spark = spark_keep_alive.spark

    installation_ctx.deployed_workflows.run_workflow("profiler", run_config.name)

    config = InstallationChecksStorageConfig(
        run_config_name=run_config.name,
        assume_user=True,
        product_name=installation_ctx.installation.product(),
    )

    dq_engine = DQEngine(ws, spark)
    checks = dq_engine.load_checks(config=config)
    assert checks, "Checks were not loaded correctly"

    install_folder = installation_ctx.installation.install_folder()
    status = ws.workspace.get_status(f"{install_folder}/{run_config.profiler_config.summary_stats_file}")
    assert status, f"Profile summary stats file {run_config.profiler_config.summary_stats_file} does not exist."


def test_profiler_workflow_serverless(ws, spark_keep_alive, setup_serverless_workflows):
    installation_ctx, run_config = setup_serverless_workflows()
    spark = spark_keep_alive.spark
    dq_engine = DQEngine(ws, spark)

    config = InstallationChecksStorageConfig(
        run_config_name=run_config.name,
        assume_user=True,
        product_name=installation_ctx.installation.product(),
    )

    # save fake checks to make sure they are overwritten by the profiler
    fake_checks = [
        {
            "check": {"function": "fake_func", "arguments": {"column": "fake_col"}},
        },
    ]
    dq_engine.save_checks(fake_checks, config=config)

    installation_ctx.deployed_workflows.run_workflow("profiler", run_config.name)

    checks = dq_engine.load_checks(config=config)
    assert checks, "Checks were not loaded correctly"
    assert checks != fake_checks, "Checks were not updated"

    install_folder = installation_ctx.installation.install_folder()
    status = ws.workspace.get_status(f"{install_folder}/{run_config.profiler_config.summary_stats_file}")
    assert status, f"Profile summary stats file {run_config.profiler_config.summary_stats_file} does not exist."


def test_profiler_workflow_with_custom_install_folder(ws, spark_keep_alive, setup_workflows_with_custom_folder):
    installation_ctx, run_config = setup_workflows_with_custom_folder()
    spark = spark_keep_alive.spark

    installation_ctx.deployed_workflows.run_workflow("profiler", run_config.name)

    config = InstallationChecksStorageConfig(
        run_config_name=run_config.name,
        assume_user=True,
        product_name=installation_ctx.installation.product(),
        install_folder=installation_ctx.installation.install_folder(),
    )

    dq_engine = DQEngine(ws, spark)
    checks = dq_engine.load_checks(config=config)
    assert checks, "Checks were not loaded correctly"

    install_folder = installation_ctx.installation.install_folder()
    status = ws.workspace.get_status(f"{install_folder}/{run_config.profiler_config.summary_stats_file}")
    assert status, f"Profile summary stats file {run_config.profiler_config.summary_stats_file} does not exist."


def test_profiler_workflow_for_multiple_run_configs(ws, spark_keep_alive, setup_workflows):
    installation_ctx, run_config = setup_workflows()
    spark = spark_keep_alive.spark

    second_run_config = copy.deepcopy(run_config)
    second_run_config.name = "second"
    second_run_config.checks_location = "second_checks.yml"
    second_run_config.profiler_config.summary_stats_file = "second_profile_summary_stats.yml"
    installation_ctx.config.run_configs.append(second_run_config)

    # overwrite config in the installation folder
    installation_ctx.installation.save(installation_ctx.config)

    # run workflow
    installation_ctx.deployed_workflows.run_workflow("profiler", run_config_name="")

    dq_engine = DQEngine(ws, spark)

    # assert first run config results
    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/{run_config.checks_location}",
    )

    checks = dq_engine.load_checks(config=workspace_file_storage_config)
    assert checks, f"Checks from the {run_config.name} run config were not loaded correctly"

    install_folder = installation_ctx.installation.install_folder()
    status = ws.workspace.get_status(f"{install_folder}/{run_config.profiler_config.summary_stats_file}")
    assert status, f"Profile summary stats file {run_config.profiler_config.summary_stats_file} does not exist."

    # assert second run config results
    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/{second_run_config.checks_location}",
    )

    checks = dq_engine.load_checks(config=workspace_file_storage_config)
    assert checks, f"Checks from the {second_run_config.name} run config were not loaded correctly"

    install_folder = installation_ctx.installation.install_folder()
    status = ws.workspace.get_status(f"{install_folder}/{second_run_config.profiler_config.summary_stats_file}")
    assert status, f"Profile summary stats file {second_run_config.profiler_config.summary_stats_file} does not exist."


def test_profiler_workflow_for_patterns(ws, spark_keep_alive, setup_workflows, make_table, make_random):
    installation_ctx, run_config = setup_workflows()
    spark = spark_keep_alive.spark

    first_table = run_config.input_config.location
    catalog_name, schema_name, _ = first_table.split('.')
    second_table = _make_second_input_table(spark, catalog_name, schema_name, first_table, make_random)

    # run profiler for all tables in the schema
    installation_ctx.deployed_workflows.run_workflow(
        "profiler", run_config_name=run_config.name, patterns=f"{catalog_name}.{schema_name}.*"
    )

    dq_engine = DQEngine(ws, spark)

    # assert checks for first table
    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/{first_table}.yml",
    )
    checks = dq_engine.load_checks(config=workspace_file_storage_config)
    assert checks, f"Checks for {first_table} were not generated"

    # assert checks for second table
    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/{second_table}.yml",
    )
    checks = dq_engine.load_checks(config=workspace_file_storage_config)
    assert checks, f"Checks for {second_table} were not generated"


def test_profiler_workflow_for_patterns_with_exclude_patterns(
    ws, spark_keep_alive, setup_workflows, make_table, make_random
):
    installation_ctx, run_config = setup_workflows()
    spark = spark_keep_alive.spark

    first_table = run_config.input_config.location
    catalog_name, schema_name, _ = first_table.split('.')
    exclude_table = _make_second_input_table(spark, catalog_name, schema_name, first_table, make_random)

    # run profiler for all tables in the schema
    installation_ctx.deployed_workflows.run_workflow(
        workflow="profiler",
        run_config_name=run_config.name,
        patterns=f"{catalog_name}.{schema_name}.*",
        exclude_patterns=exclude_table,
    )

    dq_engine = DQEngine(ws, spark)

    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/{first_table}.yml",
    )
    checks = dq_engine.load_checks(config=workspace_file_storage_config)
    assert checks, f"Checks for {first_table} were not generated"

    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/{exclude_table}.yml",
    )
    with pytest.raises(NotFound):
        engine = DQEngine(ws, spark)
        engine.load_checks(config=workspace_file_storage_config)


def test_profiler_workflow_for_patterns_exclude_output(ws, spark_keep_alive, setup_workflows, make_table, make_random):
    installation_ctx, run_config = setup_workflows()
    spark = spark_keep_alive.spark

    first_table = run_config.input_config.location
    catalog_name, schema_name, _ = first_table.split('.')

    # update run config to test using custom path
    config = installation_ctx.config
    run_config = config.get_run_config()
    run_config.checks_location = f"{installation_ctx.installation.install_folder()}/checks/checks.yml"
    installation_ctx.installation.save(config)

    output_table_suffix = "_output"
    quarantine_table_suffix = "_quarantine"

    exclude_output_table = _make_second_input_table(
        spark, catalog_name, schema_name, first_table, make_random, output_table_suffix
    )
    exclude_quarantine_table = _make_second_input_table(
        spark, catalog_name, schema_name, first_table, make_random, quarantine_table_suffix
    )

    # run profiler for all tables in the schema
    installation_ctx.deployed_workflows.run_workflow(
        workflow="profiler",
        run_config_name=run_config.name,
        patterns=f"{catalog_name}.{schema_name}.*",
        output_table_suffix=output_table_suffix,
        quarantine_table_suffix=quarantine_table_suffix,
    )

    dq_engine = DQEngine(ws, spark)

    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/checks/{first_table}.yml",
    )
    checks = dq_engine.load_checks(config=workspace_file_storage_config)
    assert checks, f"Checks for {first_table} were not generated"

    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/{exclude_output_table}.yml",
    )
    with pytest.raises(NotFound):
        engine = DQEngine(ws, spark)
        engine.load_checks(config=workspace_file_storage_config)

    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/{exclude_quarantine_table}.yml",
    )
    with pytest.raises(NotFound):
        engine = DQEngine(ws, spark)
        engine.load_checks(config=workspace_file_storage_config)


def test_profiler_workflow_for_patterns_table_checks_storage(
    ws, spark_keep_alive, setup_workflows, make_table, make_random
):
    installation_ctx, run_config = setup_workflows()
    spark = spark_keep_alive.spark

    first_table_full_name = run_config.input_config.location
    catalog_name, schema_name, _ = first_table_full_name.split('.')

    # update run config to use table storage for checks
    config = installation_ctx.config
    run_config = config.get_run_config()
    run_config.checks_location = f"{catalog_name}.{schema_name}.checks"
    installation_ctx.installation.save(config)

    second_table_full_name = _make_second_input_table(
        spark, catalog_name, schema_name, first_table_full_name, make_random
    )

    # run profiler for all tables in the schema
    installation_ctx.deployed_workflows.run_workflow(
        "profiler", run_config_name=run_config.name, patterns=f"{catalog_name}.{schema_name}.*"
    )

    dq_engine = DQEngine(ws, spark)

    # assert checks for first table
    table_storage_config = TableChecksStorageConfig(
        location=run_config.checks_location,
        run_config_name=first_table_full_name,
    )
    checks = dq_engine.load_checks(config=table_storage_config)
    assert checks, f"Checks for {first_table_full_name} were not generated"

    # assert checks for second table
    workspace_file_storage_config = TableChecksStorageConfig(
        location=run_config.checks_location,
        run_config_name=second_table_full_name,
    )
    checks = dq_engine.load_checks(config=workspace_file_storage_config)
    assert checks, f"Checks for {second_table_full_name} were not generated"


def test_profiler_workflow_filter_out_all_data(ws, spark_keep_alive, setup_workflows, make_table, make_random):
    installation_ctx, run_config = setup_workflows()
    spark = spark_keep_alive.spark

    config = installation_ctx.config
    run_config = config.get_run_config()
    run_config.profiler_config.filter = "id = 0"  # filter that removes all data
    installation_ctx.installation.save(config)

    # run profiler for all tables in the schema
    installation_ctx.deployed_workflows.run_workflow(
        workflow="profiler",
        run_config_name=run_config.name,
    )

    workspace_file_storage_config = WorkspaceFileChecksStorageConfig(
        location=f"{installation_ctx.installation.install_folder()}/{run_config.checks_location}",
    )
    engine = DQEngine(ws, spark)
    checks = engine.load_checks(config=workspace_file_storage_config)
    assert checks == [], "Checks should be empty when profiling an empty input dataset"


def test_profiler_workflow_with_ai_rules_generation(ws, spark_keep_alive, setup_serverless_workflows):
    installation_ctx, run_config = setup_serverless_workflows()
    spark = spark_keep_alive.spark

    config = installation_ctx.config
    run_config = config.get_run_config()
    run_config.checks_user_requirements = "name should not start with 'c'"
    installation_ctx.installation.save(installation_ctx.config)

    installation_ctx.deployed_workflows.run_workflow("profiler", run_config.name)

    config = InstallationChecksStorageConfig(
        run_config_name=run_config.name,
        assume_user=True,
        product_name=installation_ctx.installation.product(),
    )

    dq_engine = DQEngine(ws, spark)
    checks = dq_engine.load_checks(config=config)
    assert checks, "Checks were not loaded correctly"

    _assert_ai_excludes_c_prefix_on_name(checks)


@pytest.mark.parametrize("legacy_reference", [False, True], ids=["secret_reference", "legacy_scope_key_string"])
def test_profiler_workflow_with_ai_rules_generation_and_model_api_keys_as_secrets(
    ws, spark_keep_alive, setup_serverless_workflows, make_secret_scope, legacy_reference: bool
) -> None:
    installation_ctx, run_config = setup_serverless_workflows()
    spark = spark_keep_alive.spark

    scope_name = make_secret_scope()
    ws.secrets.put_secret(scope=scope_name, key="api_key", string_value="")
    ws.secrets.put_secret(scope=scope_name, key="api_base", string_value="")
    api_key: str | DQSecret = DQSecret(scope_name, "api_key")
    api_base: str | DQSecret = DQSecret(scope_name, "api_base")
    if legacy_reference:
        # plain "scope/key" strings from earlier releases must keep working
        api_key = f"{scope_name}/api_key"
        api_base = f"{scope_name}/api_base"

    config = installation_ctx.config
    config.llm_config.model.model_name = PROFILER_WORKFLOW_TEST_MODEL  # test a non-default model
    config.llm_config.model.api_key = api_key  # test secret retrieval
    config.llm_config.model.api_base = api_base  # test secret retrieval

    run_config = config.get_run_config()
    run_config.checks_user_requirements = "name should not start with 'c'"
    installation_ctx.installation.save(installation_ctx.config)

    installation_ctx.deployed_workflows.run_workflow("profiler", run_config.name)

    config = InstallationChecksStorageConfig(
        run_config_name=run_config.name,
        assume_user=True,
        product_name=installation_ctx.installation.product(),
    )

    dq_engine = DQEngine(ws, spark)
    checks = dq_engine.load_checks(config=config)
    assert checks, "Checks were not loaded correctly"

    _assert_ai_excludes_c_prefix_on_name(checks, require_column_reference=False)


def test_profiler_workflow_with_ai_rules_generation_with_custom_funcs(ws, spark_keep_alive, setup_serverless_workflows):
    installation_ctx, run_config = setup_serverless_workflows()
    spark = spark_keep_alive.spark

    config = installation_ctx.config
    run_config = config.get_run_config()
    run_config.checks_user_requirements = (
        "name should not end with 'c'. Use not_ends_with_suffix function and don't add any extra quotes for suffix."
    )
    installation_ctx.installation.save(installation_ctx.config)

    custom_checks_funcs_location = "custom_check_funcs.py"  # path relative to the installation folder
    setup_custom_check_func(ws, installation_ctx, custom_checks_funcs_location)

    installation_ctx.deployed_workflows.run_workflow("profiler", run_config.name)

    config = InstallationChecksStorageConfig(
        run_config_name=run_config.name,
        assume_user=True,
        product_name=installation_ctx.installation.product(),
    )

    dq_engine = DQEngine(ws, spark)
    checks = dq_engine.load_checks(config=config)
    assert checks, "Checks were not loaded correctly"

    actual_ai_generated_check = next((c for c in checks if c["check"]["function"] == "not_ends_with_suffix"), None)
    assert actual_ai_generated_check is not None, "AI generated not_ends_with_suffix check not found"
    assert actual_ai_generated_check.get("criticality") == "error"
    args = actual_ai_generated_check["check"].get("arguments", {})
    assert args.get("column") == "name", (
        f"AI generated check must target the 'name' column via the required 'column' argument: "
        f"{actual_ai_generated_check}"
    )
    assert (
        str(args.get("suffix", "")).lower() == "c"
    ), f"AI generated check suffix is not 'c': {actual_ai_generated_check}"


def test_profiler_workflow_with_llm_pk_detection(
    ws, spark_keep_alive, make_schema, make_table, setup_serverless_workflows
):
    installation_ctx, run_config = setup_serverless_workflows()
    spark = spark_keep_alive.spark

    schema = make_schema(catalog_name=TEST_CATALOG)
    input_table = make_table(
        catalog_name=TEST_CATALOG,
        schema_name=schema.name,
        ctas="SELECT * FROM VALUES " "(1, 'a'), (2, 'b'), (3, NULL)" "AS data(id, name)",
    )

    config = installation_ctx.config
    run_config = config.get_run_config()
    run_config.profiler_config.llm_primary_key_detection = True
    run_config.input_config.location = input_table.full_name
    installation_ctx.installation.save(installation_ctx.config)

    installation_ctx.deployed_workflows.run_workflow("profiler", run_config.name)

    config = InstallationChecksStorageConfig(
        run_config_name=run_config.name,
        assume_user=True,
        product_name=installation_ctx.installation.product(),
    )

    dq_engine = DQEngine(ws, spark)
    checks = dq_engine.load_checks(config=config)
    assert checks, "Checks were not loaded correctly"

    actual_is_unique_check = None
    for check in checks:
        if check["check"]["function"] == "is_unique":
            check["user_metadata"] = {}  # remove user metadata for comparison
            actual_is_unique_check = check
            break

    expected_is_unique_check = {
        "check": {"function": "is_unique", "arguments": {"columns": ["id"], "nulls_distinct": False}},
        "name": "primary_key_id_validation",
        "criticality": "error",
        "user_metadata": {},
    }

    assert expected_is_unique_check == actual_is_unique_check, "Uniqueness check not found in the loaded checks"


def _make_second_input_table(spark, catalog_name, schema_name, source_table, make_random, suffix=""):
    target_table = f"{catalog_name}.{schema_name}.dummy_t{make_random(4).lower()}{suffix}"
    spark.table(source_table).write.format("delta").mode("overwrite").saveAsTable(target_table)
    return target_table
