import pytest
from databricks.labs.blueprint.installation import MockInstallation
from databricks.labs.dqx.config import (
    DQSecret,
    WorkspaceConfig,
    RunConfig,
    BaseChecksStorageConfig,
    InstallationChecksStorageConfig,
    FileChecksStorageConfig,
    LakebaseChecksStorageConfig,
    WorkspaceFileChecksStorageConfig,
    TableChecksStorageConfig,
    VolumeFileChecksStorageConfig,
    InputConfig,
    OutputConfig,
    ProfilerConfig,
    LLMModelConfig,
    LLMConfig,
    ExtraParams,
    TABLE_PATTERN,
    UC_TABLE_PATTERN,
)
from databricks.labs.dqx.errors import InvalidConfigError, InvalidParameterError

DEFAULT_RUN_CONFIG_NAME = "default"
DEFAULT_RUN_CONFIG = RunConfig(
    name=DEFAULT_RUN_CONFIG_NAME,
)

CONFIG = WorkspaceConfig(
    run_configs=[
        DEFAULT_RUN_CONFIG,
        RunConfig(
            name="another_run_config",
        ),
    ]
)


@pytest.mark.parametrize(
    "run_config_name, expected_result",
    [
        ("default", CONFIG.run_configs[0]),
        (None, CONFIG.run_configs[0]),
        ("another_run_config", CONFIG.run_configs[1]),
    ],
)
def test_get_run_config_valid_names(run_config_name, expected_result):
    assert CONFIG.get_run_config(run_config_name) == expected_result


def test_get_run_config_when_name_not_found():
    with pytest.raises(InvalidConfigError, match="No run configurations available"):
        CONFIG.get_run_config("not_found")


def test_get_run_config_when_no_run_configs():
    config = WorkspaceConfig(run_configs=[])
    with pytest.raises(InvalidConfigError, match="No run configurations available"):
        config.get_run_config(None)


@pytest.mark.parametrize(
    "config_class, location, expected_exception, expected_message",
    [
        (
            FileChecksStorageConfig,
            None,
            InvalidConfigError,
            "The file path \\('location' field\\) must not be empty or None",
        ),
        (
            FileChecksStorageConfig,
            "",
            InvalidConfigError,
            "The file path \\('location' field\\) must not be empty or None",
        ),
        (
            WorkspaceFileChecksStorageConfig,
            None,
            InvalidConfigError,
            "The workspace file path \\('location' field\\) must not be empty or None",
        ),
        (
            WorkspaceFileChecksStorageConfig,
            "",
            InvalidConfigError,
            "The workspace file path \\('location' field\\) must not be empty or None",
        ),
        (
            TableChecksStorageConfig,
            None,
            InvalidConfigError,
            "The table name \\('location' field\\) must not be empty or None",
        ),
        (
            TableChecksStorageConfig,
            "",
            InvalidConfigError,
            "The table name \\('location' field\\) must not be empty or None",
        ),
        (
            InstallationChecksStorageConfig,
            None,
            InvalidConfigError,
            "The workspace file path \\('location' field\\) must not be empty or None",
        ),
        (
            InstallationChecksStorageConfig,
            "",
            InvalidConfigError,
            "The workspace file path \\('location' field\\) must not be empty or None",
        ),
        (LakebaseChecksStorageConfig, "", InvalidParameterError, "Location must not be empty or None."),
        (
            VolumeFileChecksStorageConfig,
            "",
            InvalidParameterError,
            "The Unity Catalog volume file path \\('location' field\\) must not be empty or None.",
        ),
        (
            VolumeFileChecksStorageConfig,
            "invalid_volume_path/files",
            InvalidParameterError,
            "The volume path must start with '/Volumes/'.",
        ),
        (
            VolumeFileChecksStorageConfig,
            "/Volumes",
            InvalidParameterError,
            "The volume path must start with '/Volumes/'.",
        ),
        (
            VolumeFileChecksStorageConfig,
            "/Volumes/main",
            InvalidParameterError,
            "Invalid path: Path is missing a schema name",
        ),
        (
            VolumeFileChecksStorageConfig,
            "/Volumes/main/demo",
            InvalidParameterError,
            "Invalid path: Path is missing a volume name",
        ),
        (
            VolumeFileChecksStorageConfig,
            "/Volumes/main/demo/files/my_file.txt",
            InvalidParameterError,
            "Invalid path: Path must include a file name after the volume",
        ),
    ],
)
def test_post_init_validation(config_class, location, expected_exception, expected_message):
    with pytest.raises(expected_exception, match=expected_message):
        config_class(location=location)


# Test InputConfig
def test_input_config_defaults():
    config = InputConfig(location="table_name")
    assert config.location == "table_name"
    assert config.format == "delta"
    assert config.is_streaming is False
    assert config.schema is None
    assert not config.options


def test_input_config_with_options():
    config = InputConfig(
        location="s3://bucket/path",
        format="parquet",
        is_streaming=True,
        schema="my_schema",
        options={"header": "true", "delimiter": ","},
    )
    assert config.location == "s3://bucket/path"
    assert config.format == "parquet"
    assert config.is_streaming is True
    assert config.schema == "my_schema"
    assert config.options == {"header": "true", "delimiter": ","}


# Test OutputConfig
def test_output_config_defaults():
    config = OutputConfig(location="output_table")
    assert config.location == "output_table"
    assert config.format == "delta"
    assert config.mode == "append"
    assert not config.options
    assert not config.trigger
    assert not config.partition_by
    assert not config.cluster_by


def test_output_config_trigger_string_to_bool_conversion():
    config = OutputConfig(
        location="output_table",
        trigger={"once": "true", "availableNow": "True", "continuous": "false", "processingTime": "10 seconds"},
    )
    assert config.trigger["once"] is True
    assert config.trigger["availableNow"] is True
    assert config.trigger["continuous"] is False
    assert config.trigger["processingTime"] == "10 seconds"


def test_output_config_trigger_with_actual_booleans():
    config = OutputConfig(location="output_table", trigger={"once": True, "continuous": False})
    assert config.trigger["once"] is True
    assert config.trigger["continuous"] is False


def test_output_config_partition_by_and_cluster_by_are_mutually_exclusive():
    with pytest.raises(InvalidParameterError, match="Only one of partition_by or cluster_by is allowed"):
        OutputConfig(location="output_table", partition_by=["a"], cluster_by=["b"])


# Test ProfilerConfig
def test_profiler_config_defaults():
    config = ProfilerConfig()
    assert config.summary_stats_file == "profile_summary_stats.yml"
    assert config.sample_fraction == 0.3
    assert config.sample_seed is None
    assert config.sample_by_column is None
    assert config.sample_by_values_limit == 1000
    assert config.limit == 1000
    assert config.filter is None
    assert config.criticality == "error"


def test_profiler_config_custom_values():
    config = ProfilerConfig(
        summary_stats_file="custom_stats.yml",
        sample_fraction=0.5,
        sample_seed=42,
        sample_by_column="region",
        sample_by_values_limit=250,
        limit=5000,
        filter="col1 > 0",
        criticality="warn",
    )
    assert config.summary_stats_file == "custom_stats.yml"
    assert config.sample_fraction == 0.5
    assert config.sample_seed == 42
    assert config.sample_by_column == "region"
    assert config.sample_by_values_limit == 250
    assert config.limit == 5000
    assert config.filter == "col1 > 0"
    assert config.criticality == "warn"


def test_profiler_config_accepts_dict_sample_fraction():
    config = ProfilerConfig(
        sample_by_column="region",
        sample_fraction={"us": 1.0, "eu": 0.1},
    )
    assert config.sample_by_column == "region"
    assert config.sample_fraction == {"us": 1.0, "eu": 0.1}


# Test LLMModelConfig
def test_llm_model_config_defaults():
    config = LLMModelConfig()
    assert config.model_name == "databricks/databricks-claude-sonnet-5-5"
    assert config.api_key == ""
    assert config.api_base == ""


def test_llm_model_config_max_retries_default():
    assert LLMModelConfig().max_retries == 3


def test_llm_model_config_max_retries_accepts_zero():
    """0 disables retries entirely — useful for tests that want to surface failures fast."""
    assert LLMModelConfig(max_retries=0).max_retries == 0


def test_llm_model_config_rejects_negative_max_retries():
    with pytest.raises(InvalidParameterError, match="max_retries must be a non-negative integer"):
        LLMModelConfig(max_retries=-1)


def test_llm_model_config_rejects_non_integer_max_retries():
    with pytest.raises(InvalidParameterError, match="max_retries must be a non-negative integer"):
        LLMModelConfig(max_retries=2.5)  # type: ignore[arg-type]


def test_llm_model_config_rejects_bool_max_retries():
    """``True``/``False`` are ints in Python but a clear typo in this context — reject explicitly."""
    with pytest.raises(InvalidParameterError, match="max_retries must be a non-negative integer"):
        LLMModelConfig(max_retries=True)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", [0, -1, 2.5, True, None])
def test_llm_model_config_rejects_invalid_max_tokens(bad):
    # Must be a positive int — a clean InvalidParameterError instead of a raw TypeError at
    # ai_query SQL-build time, and no non-positive value reaching the endpoint.
    with pytest.raises(InvalidParameterError, match="max_tokens must be a positive integer"):
        LLMModelConfig(max_tokens=bad)  # type: ignore[arg-type]


@pytest.mark.parametrize("bad", [-0.1, -1, True, "0.5"])
def test_llm_model_config_rejects_invalid_temperature(bad):
    with pytest.raises(InvalidParameterError, match="temperature must be a non-negative number or None"):
        LLMModelConfig(temperature=bad)  # type: ignore[arg-type]


def test_llm_model_config_temperature_defaults_to_unset():
    # Unset means the request leaves temperature out: the default model (Claude Sonnet 5.5) rejects it.
    assert LLMModelConfig().temperature is None


def test_llm_model_config_accepts_zero_temperature():
    assert LLMModelConfig(temperature=0.0).temperature == 0.0


def test_llm_model_config_accepts_valid_budget_values():
    config = LLMModelConfig(max_tokens=256, temperature=0.5)
    assert config.max_tokens == 256
    assert config.temperature == 0.5


def test_llm_model_config_custom_values():
    config = LLMModelConfig(
        model_name="custom-model",
        api_key="secret_scope/secret_key",
        api_base="https://api.openai.com",
    )
    assert config.model_name == "custom-model"
    assert config.api_key == "secret_scope/secret_key"
    assert config.api_base == "https://api.openai.com"
    assert config.max_tokens == 1000
    assert config.temperature is None
    assert config.timeout == 30.0


def test_llm_model_config_budget_overrides():
    config = LLMModelConfig(max_tokens=500, temperature=0.7, timeout=15.0)
    assert config.model_name == "databricks/databricks-claude-sonnet-5-5"
    assert config.api_key == ""
    assert config.api_base == ""
    assert config.max_tokens == 500
    assert config.temperature == 0.7
    assert config.timeout == 15.0


def test_llm_model_config_api_base_stored_verbatim():
    # api_base is consumed by the LLM rule-generation / profiler path (URL, a DQSecret reference,
    # or a legacy secret_scope/secret_key string read by the profiler workflow); the anomaly
    # AI-explanation path uses model_name -> a Databricks Model Serving endpoint and ignores
    # api_base. It is stored as-is with no validation here.
    assert LLMModelConfig(api_base="my_scope/my_key").api_base == "my_scope/my_key"
    assert LLMModelConfig(api_base="https://api.openai.com").api_base == "https://api.openai.com"


def test_llm_model_config_accepts_secret_references():
    config = LLMModelConfig(api_key=DQSecret("my_scope", "api_key"), api_base=DQSecret("my_scope", "api_base"))
    assert config.api_key == DQSecret("my_scope", "api_key")
    assert config.api_base == DQSecret("my_scope", "api_base")


def test_llm_model_config_with_resolved_secrets_returns_resolved_copy():
    config = LLMModelConfig(
        model_name="custom-model", api_key=DQSecret("my_scope", "api_key"), api_base="https://api.openai.com"
    )

    resolved = config.with_resolved_secrets(lambda value: "plain-key" if isinstance(value, DQSecret) else value)

    assert resolved == LLMModelConfig(model_name="custom-model", api_key="plain-key", api_base="https://api.openai.com")
    # The reference in the original config is not replaced by its value.
    assert config.api_key == DQSecret("my_scope", "api_key")


def test_llm_model_config_repr_leaves_out_api_key_and_api_base():
    config = LLMModelConfig(model_name="custom-model", api_key="plain-key", api_base="https://private-host/serving")

    assert "plain-key" not in repr(config)
    assert "plain-key" not in f"{config}"
    assert "private-host" not in repr(config)
    assert "custom-model" in repr(config)


def test_workspace_config_round_trips_llm_secret_references():
    model = LLMModelConfig(api_key=DQSecret("my_scope", "api_key"), api_base="https://api.openai.com/v1")
    installation = MockInstallation()

    installation.save(WorkspaceConfig(run_configs=[RunConfig()], llm_config=LLMConfig(model=model)))

    assert installation.load(WorkspaceConfig).llm_config.model == model


def test_workspace_config_loads_llm_credentials_from_config_file():
    # A secret reference is an object with scope and key; a plain string is kept as a string.
    installation = MockInstallation(
        {
            "config.yml": {
                "version": 1,
                "run_configs": [{"name": "default"}],
                "llm_config": {
                    "model": {"api_key": {"scope": "my_scope", "key": "api_key"}, "api_base": "my_scope/api_base"}
                },
            }
        }
    )

    model = installation.load(WorkspaceConfig).llm_config.model

    assert model.api_key == DQSecret("my_scope", "api_key")
    assert model.api_base == "my_scope/api_base"


# Test LLMConfig
def test_llm_config_defaults():
    config = LLMConfig()
    assert isinstance(config.model, LLMModelConfig)
    assert config.model.model_name == "databricks/databricks-claude-sonnet-5-5"


def test_llm_config_with_custom_model():
    model = LLMModelConfig(model_name="custom-model")
    config = LLMConfig(model=model)
    assert config.model.model_name == "custom-model"


# Test ExtraParams
def test_extra_params_defaults():
    config = ExtraParams()
    assert not config.result_column_names
    assert not config.user_metadata
    assert config.run_time_overwrite is None
    assert config.run_id_overwrite is None
    assert config.suppress_skipped is False
    assert config.eagerly_validate_checks is True


def test_extra_params_custom_values():
    config = ExtraParams(
        result_column_names={"col1": "renamed_col1"},
        user_metadata={"key": "value"},
        run_time_overwrite="2025-01-01",
        run_id_overwrite="custom_run_id",
    )
    assert config.result_column_names == {"col1": "renamed_col1"}
    assert config.user_metadata == {"key": "value"}
    assert config.run_time_overwrite == "2025-01-01"
    assert config.run_id_overwrite == "custom_run_id"


def test_extra_params_suppress_skipped():
    config = ExtraParams(suppress_skipped=True)
    assert config.suppress_skipped is True


def test_extra_params_eagerly_validate_checks_disabled():
    config = ExtraParams(eagerly_validate_checks=False)
    assert config.eagerly_validate_checks is False


# Test WorkspaceConfig.as_dict()
def test_workspace_config_as_dict():
    config = WorkspaceConfig(
        run_configs=[DEFAULT_RUN_CONFIG],
        log_level="DEBUG",
        serverless_clusters=False,
    )
    result = config.as_dict()
    assert isinstance(result, dict)
    assert result["log_level"] == "DEBUG"
    assert result["serverless_clusters"] is False
    assert len(result["run_configs"]) == 1
    # Verify the method properly converts the config to a dictionary
    assert "profiler_max_parallelism" in result
    assert "quality_checker_max_parallelism" in result


# Test VolumeFileChecksStorageConfig valid paths
def test_volume_file_config_valid_yml_path():
    config = VolumeFileChecksStorageConfig(location="/Volumes/main/demo/files/checks.yml")
    assert config.location == "/Volumes/main/demo/files/checks.yml"


def test_volume_file_config_valid_yaml_path():
    config = VolumeFileChecksStorageConfig(location="/Volumes/catalog/schema/volume/subfolder/checks.yaml")
    assert config.location == "/Volumes/catalog/schema/volume/subfolder/checks.yaml"


def test_volume_file_config_valid_json_path():
    config = VolumeFileChecksStorageConfig(location="/Volumes/cat/sch/vol/checks.json")
    assert config.location == "/Volumes/cat/sch/vol/checks.json"


# Test TableChecksStorageConfig with defaults
def test_table_config_defaults():
    config = TableChecksStorageConfig(location="catalog.schema.table")
    assert config.location == "catalog.schema.table"
    assert config.run_config_name == "default"
    assert config.mode == "append"


def test_table_config_custom_values():
    config = TableChecksStorageConfig(location="my_table", run_config_name="custom_run", mode="append")
    assert config.location == "my_table"
    assert config.run_config_name == "custom_run"
    assert config.mode == "append"


# Test FileChecksStorageConfig valid path
def test_file_config_valid_path():
    config = FileChecksStorageConfig(location="/path/to/checks.yml")
    assert config.location == "/path/to/checks.yml"


# Test WorkspaceFileChecksStorageConfig valid path
def test_workspace_file_config_valid_path():
    config = WorkspaceFileChecksStorageConfig(location="/Workspace/Users/user@example.com/checks.yml")
    assert config.location == "/Workspace/Users/user@example.com/checks.yml"


# Test InstallationChecksStorageConfig defaults
def test_installation_config_defaults():
    config = InstallationChecksStorageConfig(location="installation")
    assert config.location == "installation"
    assert config.run_config_name == "default"
    assert config.product_name == "dqx"
    assert config.assume_user is True
    assert config.install_folder is None
    assert config.overwrite_location is False


def test_installation_config_custom_values():
    config = InstallationChecksStorageConfig(
        location="custom_location",
        run_config_name="custom_run",
        product_name="custom_product",
        assume_user=False,
        install_folder="/custom/folder",
        overwrite_location=True,
    )
    assert config.location == "custom_location"
    assert config.run_config_name == "custom_run"
    assert config.product_name == "custom_product"
    assert config.assume_user is False
    assert config.install_folder == "/custom/folder"
    assert config.overwrite_location is True


# Test RunConfig
def test_run_config_defaults():
    config = RunConfig()
    assert config.name == "default"
    assert config.input_config is None
    assert config.output_config is None
    assert config.quarantine_config is None
    assert config.metrics_config is None
    assert isinstance(config.profiler_config, ProfilerConfig)
    assert config.checks_user_requirements is None
    assert config.checks_location == "checks.yml"
    assert config.warehouse_id is None
    assert not config.reference_tables
    assert not config.custom_check_functions
    assert config.lakebase_instance_name is None
    assert config.lakebase_client_id is None
    assert config.lakebase_port is None


def test_run_config_with_input_output():
    input_cfg = InputConfig(location="input_table")
    output_cfg = OutputConfig(location="output_table")
    config = RunConfig(name="test_run", input_config=input_cfg, output_config=output_cfg)
    assert config.name == "test_run"
    assert config.input_config == input_cfg
    assert config.output_config == output_cfg


# Test TableChecksStorageConfig with rule_set_fingerprint
def test_table_checks_storage_config_default_fingerprint_is_none():
    config = TableChecksStorageConfig(location="catalog.schema.table")
    assert config.location == "catalog.schema.table"
    assert config.run_config_name == "default"
    assert config.mode == "append"
    assert config.rule_set_fingerprint is None


def test_table_checks_storage_config_with_fingerprint():
    rule_set_fingerprint = "abc123def456789"
    config = TableChecksStorageConfig(location="catalog.schema.table", rule_set_fingerprint=rule_set_fingerprint)
    assert config.location == "catalog.schema.table"
    assert config.run_config_name == "default"
    assert config.rule_set_fingerprint == rule_set_fingerprint


def test_table_checks_storage_config_with_custom_run_config_and_fingerprint():
    rule_set_fingerprint = "abc123def456789"
    config = TableChecksStorageConfig(
        location="catalog.schema.table", run_config_name="prod", rule_set_fingerprint=rule_set_fingerprint
    )
    assert config.location == "catalog.schema.table"
    assert config.run_config_name == "prod"
    assert config.rule_set_fingerprint == rule_set_fingerprint


# Test LakebaseChecksStorageConfig with rule_set_fingerprint
def test_lakebase_checks_storage_config_default_fingerprint_is_none():
    config = LakebaseChecksStorageConfig(location="db.schema.table", instance_name="my_instance")
    assert config.location == "db.schema.table"
    assert config.instance_name == "my_instance"
    assert config.run_config_name == "default"
    assert config.rule_set_fingerprint is None


def test_lakebase_checks_storage_config_with_fingerprint():
    rule_set_fingerprint = "abc123def456789"
    config = LakebaseChecksStorageConfig(
        location="db.schema.table", instance_name="my_instance", rule_set_fingerprint=rule_set_fingerprint
    )
    assert config.location == "db.schema.table"
    assert config.instance_name == "my_instance"
    assert config.rule_set_fingerprint == rule_set_fingerprint


def test_lakebase_checks_storage_config_with_custom_run_config_and_fingerprint():
    rule_set_fingerprint = "abc123def456789"
    config = LakebaseChecksStorageConfig(
        location="db.schema.table",
        instance_name="my_instance",
        run_config_name="prod",
        rule_set_fingerprint=rule_set_fingerprint,
    )
    assert config.location == "db.schema.table"
    assert config.instance_name == "my_instance"
    assert config.run_config_name == "prod"
    assert config.rule_set_fingerprint == rule_set_fingerprint


@pytest.mark.parametrize(
    "config,changes,changed_field,expected_value,preserved_field,preserved_value",
    [
        (
            FileChecksStorageConfig(location="/p/checks.yml"),
            {"location": "/p/other.yml"},
            "location",
            "/p/other.yml",
            None,
            None,
        ),
        (
            WorkspaceFileChecksStorageConfig(location="/Workspace/checks.yml"),
            {"location": "/Workspace/other.yml"},
            "location",
            "/Workspace/other.yml",
            None,
            None,
        ),
        (
            TableChecksStorageConfig(location="cat.sch.tbl", mode="append", run_config_name="rc"),
            {"mode": "overwrite"},
            "mode",
            "overwrite",
            "run_config_name",
            "rc",
        ),
        (
            VolumeFileChecksStorageConfig(location="/Volumes/c/s/v/checks.yml"),
            {"location": "/Volumes/c/s/v/other.yml"},
            "location",
            "/Volumes/c/s/v/other.yml",
            None,
            None,
        ),
        (
            InstallationChecksStorageConfig(run_config_name="rc", product_name="dqx"),
            {"run_config_name": "rc2"},
            "run_config_name",
            "rc2",
            "product_name",
            "dqx",
        ),
    ],
)
def test_base_storage_config_replace_returns_new_same_type_with_overrides(
    config, changes, changed_field, expected_value, preserved_field, preserved_value
):
    """`replace()` works for every storage-config subclass (incl. the diamond-inheritance
    `InstallationChecksStorageConfig`): it returns a new instance of the same concrete type with the
    override applied, other fields preserved, and the original (frozen) instance untouched."""
    original_changed_value = getattr(config, changed_field)

    replaced = config.replace(**changes)

    assert replaced is not config
    assert type(replaced) is type(config)
    assert getattr(replaced, changed_field) == expected_value
    assert getattr(config, changed_field) == original_changed_value  # original untouched
    if preserved_field is not None:
        assert getattr(replaced, preserved_field) == preserved_value


# ---------------------------------------------------------------------------
# ValidationError → InvalidConfigError wrapping (Task 4)
# ---------------------------------------------------------------------------


def test_base_checks_storage_config_wrong_type_raises_invalid_config_error() -> None:
    """Constructing a BaseChecksStorageConfig subclass with a wrong-typed field must raise
    InvalidConfigError, not the raw pydantic_core.ValidationError.  DQX callers should not
    need to import pydantic to handle construction errors from config models.
    """

    class _StrictConfig(BaseChecksStorageConfig):
        location: str = "test"
        count: int  # int field — "not_a_number" cannot be coerced

    with pytest.raises(InvalidConfigError):
        _StrictConfig(location="test", count="not_a_number")  # type: ignore[arg-type]


def test_storage_config_rejects_unknown_kwarg():
    """Unknown/misspelled kwargs must be rejected, not silently dropped (extra='forbid').

    Regression: the Pydantic migration defaulted to extra='ignore', so a typo was accepted
    and dropped where the pre-migration dataclass raised TypeError.
    """
    with pytest.raises(InvalidConfigError):
        FileChecksStorageConfig(location="/x/checks.yml", typo_field="oops")  # type: ignore[call-arg]


# (location, matches_table_pattern, matches_uc_table_pattern) — one row per case so the two
# patterns are pinned against the same inputs and their difference (the optional vs required
# catalog part) stays visible.
_TABLE_IDENTIFIER_CASES = [
    # Three-level names: both patterns match.
    ("catalog.schema.table", True, True),
    ("cat_1.sch_2.tbl_3", True, True),
    ("`my-catalog`.schema.table", True, True),  # backtick-quoted catalog with special chars
    ("catalog.`my-schema`.`my-table`", True, True),
    ("`my-catalog`.`my-schema`.`my-table`", True, True),
    ("`weird.name`.schema.table", True, True),  # dot inside a backtick-quoted identifier
    ("1abc.2def.3ghi", True, True),  # leading digits allowed in unquoted identifiers
    # Two-level names: TABLE_PATTERN matches (catalog optional), UC_TABLE_PATTERN rejects (catalog required).
    ("schema.table", True, False),
    ("`my-schema`.table", True, False),
    ("default.users", True, False),
    # Non-table locations: neither matches.
    ("users", False, False),  # bare name / temporary view
    ("temp_from_dataframe_1_abcdef", False, False),
    ("catalog.schema.table.extra", False, False),  # four-level name
    ("`bad`catalog.schema.table", False, False),  # backticks not spanning the whole segment
    ("/Volumes/main/default/data", False, False),  # storage path
    ("s3://bucket/path", False, False),  # storage path
    ("", False, False),
]


@pytest.mark.parametrize("location, matches_table, _matches_uc", _TABLE_IDENTIFIER_CASES)
def test_table_pattern(location: str, matches_table: bool, _matches_uc: bool):
    assert bool(TABLE_PATTERN.match(location)) == matches_table


@pytest.mark.parametrize("location, _matches_table, matches_uc", _TABLE_IDENTIFIER_CASES)
def test_uc_table_pattern(location: str, _matches_table: bool, matches_uc: bool):
    assert bool(UC_TABLE_PATTERN.match(location)) == matches_uc


def test_uc_table_pattern_is_stricter_than_table_pattern():
    """UC_TABLE_PATTERN requires the catalog part, so it only ever accepts a subset of TABLE_PATTERN."""
    for location, matches_table, matches_uc in _TABLE_IDENTIFIER_CASES:
        if matches_uc:
            assert matches_table, f"{location!r} matches UC_TABLE_PATTERN but not TABLE_PATTERN"
