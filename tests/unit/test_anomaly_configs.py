"""Unit tests for anomaly detection configuration classes."""

import logging
from collections.abc import Callable

from pydantic import TypeAdapter
import pytest
from databricks.labs.blueprint.installation import JsonValue, MockInstallation

from databricks.labs.dqx.config import (
    AnomalyConfig,
    AnomalyParams,
    FeatureEngineeringConfig,
    InputConfig,
    IsolationForestConfig,
    RunConfig,
    WorkspaceConfig,
)
from databricks.labs.dqx.errors import InvalidConfigError

# ============================================================================
# IsolationForestConfig Tests
# ============================================================================


def test_isolation_forest_config_defaults():
    """Test IsolationForestConfig with default values."""
    cfg = IsolationForestConfig()
    # 0.02 rather than None since `expected_anomaly_rate` was removed: that parameter existed only to
    # fill this field when unset, and defaulted to 0.02, so the effective default is unchanged.
    assert cfg.contamination == 0.02
    assert cfg.num_trees == 200
    assert cfg.random_seed == 42


def test_isolation_forest_config_custom_contamination():
    """Test IsolationForestConfig with custom contamination values."""
    # Valid contamination values
    cfg1 = IsolationForestConfig(contamination=0.05)
    assert cfg1.contamination == 0.05

    cfg2 = IsolationForestConfig(contamination=0.5)
    assert cfg2.contamination == 0.5

    # Edge cases
    cfg3 = IsolationForestConfig(contamination=0.01)
    assert cfg3.contamination == 0.01

    cfg4 = IsolationForestConfig(contamination=0.99)
    assert cfg4.contamination == 0.99


def test_isolation_forest_config_custom_num_trees():
    """Test IsolationForestConfig with custom number of trees."""
    cfg1 = IsolationForestConfig(num_trees=100)
    assert cfg1.num_trees == 100

    cfg2 = IsolationForestConfig(num_trees=500)
    assert cfg2.num_trees == 500

    # Minimum valid value
    cfg3 = IsolationForestConfig(num_trees=1)
    assert cfg3.num_trees == 1


def test_isolation_forest_config_custom_random_seed():
    """Test IsolationForestConfig with custom random seed."""
    cfg1 = IsolationForestConfig(random_seed=123)
    assert cfg1.random_seed == 123

    cfg2 = IsolationForestConfig(random_seed=0)
    assert cfg2.random_seed == 0

    cfg3 = IsolationForestConfig(random_seed=999999)
    assert cfg3.random_seed == 999999


def test_isolation_forest_config_all_custom():
    """Test IsolationForestConfig with all custom values."""
    cfg = IsolationForestConfig(
        contamination=0.15,
        num_trees=300,
        random_seed=999,
    )
    assert cfg.contamination == 0.15
    assert cfg.num_trees == 300
    assert cfg.random_seed == 999


# ============================================================================
# AnomalyParams Tests
# ============================================================================


def test_anomaly_params_defaults():
    """Test AnomalyParams with default values."""
    params = AnomalyParams()
    assert params.sample_fraction == 0.3
    assert params.max_rows == 1_000_000
    assert params.train_ratio == 0.8
    assert isinstance(params.algorithm_config, IsolationForestConfig)


def test_anomaly_params_custom_sample_fraction():
    """Test AnomalyParams with custom sample fraction values."""
    # Valid sample fractions
    params1 = AnomalyParams(sample_fraction=0.1)
    assert params1.sample_fraction == 0.1

    params2 = AnomalyParams(sample_fraction=0.5)
    assert params2.sample_fraction == 0.5

    params3 = AnomalyParams(sample_fraction=1.0)
    assert params3.sample_fraction == 1.0

    # Edge case: very small fraction
    params4 = AnomalyParams(sample_fraction=0.01)
    assert params4.sample_fraction == 0.01


def test_anomaly_params_custom_max_rows():
    """Test AnomalyParams with custom max_rows values."""
    params1 = AnomalyParams(max_rows=500_000)
    assert params1.max_rows == 500_000

    params2 = AnomalyParams(max_rows=2_000_000)
    assert params2.max_rows == 2_000_000

    # Small value
    params3 = AnomalyParams(max_rows=1000)
    assert params3.max_rows == 1000


def test_anomaly_params_custom_train_ratio():
    """Test AnomalyParams with custom train_ratio values."""
    params1 = AnomalyParams(train_ratio=0.7)
    assert params1.train_ratio == 0.7

    params2 = AnomalyParams(train_ratio=0.9)
    assert params2.train_ratio == 0.9

    # Edge cases
    params3 = AnomalyParams(train_ratio=0.5)
    assert params3.train_ratio == 0.5

    params4 = AnomalyParams(train_ratio=0.99)
    assert params4.train_ratio == 0.99


def test_anomaly_params_custom_ensemble_size():
    """Test AnomalyParams with custom ensemble_size values."""
    params1 = AnomalyParams(ensemble_size=1)
    assert params1.ensemble_size == 1

    params2 = AnomalyParams(ensemble_size=5)
    assert params2.ensemble_size == 5

    params3 = AnomalyParams(ensemble_size=10)
    assert params3.ensemble_size == 10


def test_anomaly_params_with_custom_algorithm_config():
    """Test AnomalyParams with custom IsolationForestConfig."""
    custom_algo_config = IsolationForestConfig(
        contamination=0.15,
        num_trees=300,
        random_seed=123,
    )

    params = AnomalyParams(
        sample_fraction=0.5,
        algorithm_config=custom_algo_config,
    )

    assert params.sample_fraction == 0.5
    assert params.algorithm_config.contamination == 0.15
    assert params.algorithm_config.num_trees == 300
    assert params.algorithm_config.random_seed == 123


def test_anomaly_params_all_custom():
    """Test AnomalyParams with all custom values."""
    params = AnomalyParams(
        sample_fraction=0.4,
        max_rows=500_000,
        train_ratio=0.75,
        ensemble_size=7,
        algorithm_config=IsolationForestConfig(contamination=0.08, num_trees=250),
    )

    assert params.sample_fraction == 0.4
    assert params.max_rows == 500_000
    assert params.train_ratio == 0.75
    assert params.ensemble_size == 7
    assert params.algorithm_config.contamination == 0.08
    assert params.algorithm_config.num_trees == 250


# ============================================================================
# AnomalyConfig Tests
# ============================================================================


def test_anomaly_config_defaults():
    """Test AnomalyConfig defaults."""
    cfg = AnomalyConfig()
    assert cfg.columns is None
    assert cfg.baseline_by is None
    assert cfg.model_name is None
    assert cfg.registry_table is None
    assert cfg.profile is None
    assert cfg.baseline_over_time is None


def test_anomaly_config_carries_the_profile():
    """The detector choice has to survive a round trip through run-config YAML.

    Without it the choice is reachable only from the Python API, so a scheduled retrain silently falls
    back to the distribution default and produces a different model from the one the user trained by hand.
    """
    cfg = AnomalyConfig(columns=["a"], profile="correlation")
    assert cfg.profile == "correlation"


def test_anomaly_config_omitting_profile_keeps_the_distribution_default():
    """A run config written before *profile* existed must still load, and train as it always did.

    ``None`` rather than the literal ``"distribution"`` so the default lives in one place, next to the
    detector resolution, rather than being duplicated into every persisted config.
    """
    cfg = AnomalyConfig(columns=["a"])
    assert cfg.profile is None


@pytest.mark.parametrize("legacy_value", [["region"], "region", 1, True, {"region": "north"}])
def test_anomaly_config_keeps_legacy_segment_by_and_refuses_to_train_it(
    legacy_value: JsonValue, caplog: pytest.LogCaptureFixture
) -> None:
    """Construction warns rather than failing; only training a run config that still sets it is refused."""
    constructor: Callable[..., AnomalyConfig] = AnomalyConfig
    with caplog.at_level(logging.WARNING, logger="databricks.labs.dqx.config"):
        config = constructor(segment_by=legacy_value)
    assert "segment_by is no longer supported" in caplog.text
    with pytest.raises(InvalidConfigError, match="segment_by.*baseline_by"):
        config.ensure_no_legacy_segment_by()


def test_anomaly_config_treats_empty_legacy_segment_by_as_unset() -> None:
    """An empty list grouped nothing, so it means the same as leaving the setting out."""
    constructor: Callable[..., AnomalyConfig] = AnomalyConfig
    config = constructor(segment_by=[])
    assert config.segment_by is None
    config.ensure_no_legacy_segment_by()


def test_anomaly_config_with_columns_and_baseline():
    """Test AnomalyConfig with custom columns and a baseline grouping."""
    cfg = AnomalyConfig(
        columns=["a", "b"],
        baseline_by=["region"],
        model_name="demo_model",
        registry_table="main.default.dqx_anomaly_models",
    )
    assert cfg.columns == ["a", "b"]
    assert cfg.baseline_by == ["region"]
    assert cfg.model_name == "demo_model"
    assert cfg.registry_table == "main.default.dqx_anomaly_models"


def test_anomaly_config_with_single_column():
    """Test AnomalyConfig with a single column."""
    cfg = AnomalyConfig(columns=["single_col"])
    assert cfg.columns == ["single_col"]
    assert len(cfg.columns) == 1


def test_anomaly_config_with_many_columns():
    """Test AnomalyConfig with many columns."""
    columns = [f"col_{i}" for i in range(10)]
    cfg = AnomalyConfig(columns=columns)
    assert cfg.columns == columns
    assert len(cfg.columns) == 10


def test_anomaly_config_empty_columns():
    """Test AnomalyConfig with empty column list."""
    cfg = AnomalyConfig(columns=[])
    assert cfg.columns == []
    assert len(cfg.columns) == 0


# ============================================================================
# FeatureEngineeringConfig Tests
# ============================================================================


def test_feature_engineering_config_defaults():
    """Test FeatureEngineeringConfig with default values."""
    cfg = FeatureEngineeringConfig()

    assert cfg.categorical_cardinality_threshold == 20
    assert cfg.max_input_columns == 25
    assert cfg.max_engineered_features == 50


def test_feature_engineering_config_custom_thresholds():
    """Test FeatureEngineeringConfig with custom threshold values."""
    cfg = FeatureEngineeringConfig(
        categorical_cardinality_threshold=10,
        max_input_columns=15,
        max_engineered_features=100,
    )

    assert cfg.categorical_cardinality_threshold == 10
    assert cfg.max_input_columns == 15
    assert cfg.max_engineered_features == 100


def test_feature_engineering_config_edge_case_thresholds():
    """Test FeatureEngineeringConfig with edge case values."""
    # Very low thresholds
    cfg1 = FeatureEngineeringConfig(
        categorical_cardinality_threshold=2,
        max_input_columns=1,
        max_engineered_features=5,
    )
    assert cfg1.categorical_cardinality_threshold == 2
    assert cfg1.max_input_columns == 1
    assert cfg1.max_engineered_features == 5

    # Very high thresholds
    cfg2 = FeatureEngineeringConfig(
        categorical_cardinality_threshold=1000,
        max_input_columns=100,
        max_engineered_features=500,
    )
    assert cfg2.categorical_cardinality_threshold == 1000
    assert cfg2.max_input_columns == 100
    assert cfg2.max_engineered_features == 500


# ============================================================================
# Config Combination Tests
# ============================================================================


def test_feature_engineering_config_with_algo_config():
    """Test feature engineering config remains independent of algorithm config."""
    algo_config = IsolationForestConfig(
        contamination=0.12,
        num_trees=250,
        random_seed=777,
    )
    params = AnomalyParams(
        sample_fraction=0.4,
        max_rows=750_000,
        train_ratio=0.85,
        ensemble_size=5,
        algorithm_config=algo_config,
    )
    feature_config = FeatureEngineeringConfig(
        categorical_cardinality_threshold=15,
        max_input_columns=12,
        max_engineered_features=80,
    )

    assert params.algorithm_config.contamination == 0.12
    assert params.algorithm_config.num_trees == 250
    assert feature_config.categorical_cardinality_threshold == 15
    assert feature_config.max_input_columns == 12


def test_anomaly_config_survives_a_real_yaml_round_trip():
    """Save and load through an installation, not just construct the dataclass.

    The two tests above assert that `AnomalyConfig` *holds* a profile, which is not the same claim as
    "a run config can express it". The workflow reads its configuration back out of the installation, so
    a field that the serializer dropped would leave a scheduled retrain silently training the default
    while the YAML on disk said otherwise. `MockInstallation` exercises that path with no workspace.
    """
    installation = MockInstallation()
    installation.save(
        WorkspaceConfig(
            run_configs=[
                RunConfig(
                    name="fleet",
                    input_config=InputConfig(location="catalog.schema.telemetry"),
                    anomaly_config=AnomalyConfig(
                        columns=["spindle_load", "motor_current"],
                        model_name="catalog.schema.fleet_monitor",
                        registry_table="catalog.schema.dqx_anomaly_models",
                        baseline_by=["machine_id"],
                        profile="correlation",
                        baseline_over_time="reading_ts",
                    ),
                )
            ]
        )
    )

    loaded = installation.load(WorkspaceConfig).get_run_config("fleet").anomaly_config

    assert loaded is not None
    assert loaded.columns == ["spindle_load", "motor_current"]
    assert loaded.baseline_by == ["machine_id"]
    assert loaded.profile == "correlation"
    assert loaded.baseline_over_time == "reading_ts"


def test_an_installation_written_before_these_fields_existed_still_loads():
    """The backwards-compatibility guarantee, against a payload rather than against a constructor.

    An installed run config predates every field this release added. Loading it must produce a config that
    trains exactly what it trained before, which means all three arrive as None rather than raising on an
    absent key.
    """
    installation = MockInstallation(
        {
            "config.yml": {
                "__version__": 1,
                "run_configs": [
                    {
                        "name": "orders",
                        "input_config": {"location": "catalog.schema.orders"},
                        "anomaly_config": {
                            "columns": ["amount", "quantity"],
                            "model_name": "catalog.schema.orders_monitor",
                            "registry_table": "catalog.schema.dqx_anomaly_models",
                        },
                    }
                ],
            }
        }
    )

    loaded = installation.load(WorkspaceConfig).get_run_config("orders").anomaly_config

    assert loaded is not None
    assert loaded.columns == ["amount", "quantity"]
    assert loaded.baseline_by is None
    assert loaded.profile is None
    assert loaded.baseline_over_time is None


def test_an_installation_with_null_legacy_segment_by_still_loads() -> None:
    installation = MockInstallation(
        {
            "config.yml": {
                "__version__": 1,
                "run_configs": [
                    {
                        "name": "orders",
                        "anomaly_config": {"columns": ["amount"], "segment_by": None},
                    }
                ],
            }
        }
    )

    loaded = installation.load(WorkspaceConfig).get_run_config("orders").anomaly_config
    assert loaded is not None
    assert loaded.columns == ["amount"]


@pytest.mark.parametrize("legacy_value", [["region"], "region", 1, True, {"region": "north"}])
def test_an_installation_with_legacy_segment_by_still_loads_every_run_config(legacy_value: JsonValue) -> None:
    """Every job task loads the whole config, so one legacy anomaly run config must not stop the others."""
    installation = MockInstallation(
        {
            "config.yml": {
                "__version__": 1,
                "run_configs": [
                    {"name": "daily_checks", "input_config": {"location": "catalog.schema.daily"}},
                    {"name": "orders", "anomaly_config": {"columns": ["amount"], "segment_by": legacy_value}},
                ],
            }
        }
    )

    config = installation.load(WorkspaceConfig)

    assert config.get_run_config("daily_checks").anomaly_config is None
    orders = config.get_run_config("orders").anomaly_config
    assert orders is not None
    with pytest.raises(InvalidConfigError, match="segment_by.*baseline_by"):
        orders.ensure_no_legacy_segment_by()


def test_an_installation_with_empty_legacy_segment_by_trains_normally() -> None:
    installation = MockInstallation(
        {
            "config.yml": {
                "__version__": 1,
                "run_configs": [{"name": "orders", "anomaly_config": {"columns": ["amount"], "segment_by": []}}],
            }
        }
    )

    orders = installation.load(WorkspaceConfig).get_run_config("orders").anomaly_config
    assert orders is not None
    assert orders.segment_by is None
    orders.ensure_no_legacy_segment_by()


def test_an_installation_with_legacy_and_pooled_grouping_refuses_to_train() -> None:
    installation = MockInstallation(
        {
            "config.yml": {
                "__version__": 1,
                "run_configs": [
                    {
                        "name": "orders",
                        "anomaly_config": {
                            "columns": ["amount"],
                            "baseline_by": ["region"],
                            "segment_by": ["region"],
                        },
                    }
                ],
            }
        }
    )

    orders = installation.load(WorkspaceConfig).get_run_config("orders").anomaly_config
    assert orders is not None
    with pytest.raises(InvalidConfigError, match="separate model per segment.*one pooled model"):
        orders.ensure_no_legacy_segment_by()


def test_saving_an_installation_keeps_legacy_segment_by() -> None:
    """A re-saved config (install, upgrade, Studio) must not silently turn a segmented run into a pooled one."""
    installation = MockInstallation(
        {
            "config.yml": {
                "__version__": 1,
                "run_configs": [
                    {"name": "orders", "anomaly_config": {"columns": ["amount"], "segment_by": ["region"]}}
                ],
            }
        }
    )
    config = installation.load(WorkspaceConfig)

    assert config.as_dict()["run_configs"][0]["anomaly_config"]["segment_by"] == ["region"]
    installation.save(config)
    reloaded = installation.load(WorkspaceConfig).get_run_config("orders").anomaly_config
    assert reloaded is not None
    with pytest.raises(InvalidConfigError, match="segment_by.*baseline_by"):
        reloaded.ensure_no_legacy_segment_by()


def test_workspace_config_round_trip_omits_legacy_segment_by() -> None:
    config = WorkspaceConfig(
        run_configs=[
            RunConfig(
                input_config=InputConfig(location="catalog.schema.orders", options={"segment_by": "preserve"}),
                anomaly_config=AnomalyConfig(columns=["amount"]),
            )
        ]
    )
    serialized = config.as_dict()
    assert "segment_by" not in serialized["run_configs"][0]["anomaly_config"]
    assert serialized["run_configs"][0]["input_config"]["options"]["segment_by"] == "preserve"

    installation = MockInstallation()
    installation.save(config)
    saved = installation.load(WorkspaceConfig).get_run_config().anomaly_config
    assert saved is not None
    assert saved.columns == ["amount"]


def test_workspace_config_type_adapter_accepts_null_legacy_marker_and_omits_it_on_dump() -> None:
    adapter = TypeAdapter(WorkspaceConfig)
    loaded = adapter.validate_python({"run_configs": [{"anomaly_config": {"columns": ["amount"], "segment_by": None}}]})

    assert loaded.run_configs[0].anomaly_config == AnomalyConfig(columns=["amount"])
    dumped = adapter.dump_python(
        WorkspaceConfig(run_configs=[RunConfig(anomaly_config=AnomalyConfig())]), exclude_none=True
    )
    assert "segment_by" not in dumped["run_configs"][0]["anomaly_config"]


def test_workspace_config_type_adapter_keeps_legacy_marker_and_refuses_to_train_it() -> None:
    adapter = TypeAdapter(WorkspaceConfig)

    loaded = adapter.validate_python({"run_configs": [{"anomaly_config": {"segment_by": ["region"]}}]})

    anomaly_config = loaded.run_configs[0].anomaly_config
    assert anomaly_config is not None
    with pytest.raises(InvalidConfigError, match="separate model per segment.*one pooled model"):
        anomaly_config.ensure_no_legacy_segment_by()
    dumped = adapter.dump_python(loaded, exclude_none=True)
    assert dumped["run_configs"][0]["anomaly_config"]["segment_by"] == ["region"]


def test_workspace_config_type_adapter_describes_legacy_marker_as_optional_list_in_json_schema() -> None:
    schema = TypeAdapter(WorkspaceConfig).json_schema(mode="validation")
    segment_by = schema["$defs"]["AnomalyConfig"]["properties"]["segment_by"]
    assert segment_by["anyOf"] == [{"items": {"type": "string"}, "type": "array"}, {"type": "null"}]
