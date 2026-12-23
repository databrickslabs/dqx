import re
from datetime import datetime, timezone
from unittest.mock import create_autospec, Mock, PropertyMock

import pytest
import pyspark.sql.functions as F
from pyspark.errors import AnalysisException, PySparkException
from pyspark.sql import Column, SparkSession
from pyspark.sql.types import ArrayType, StringType, StructField, StructType

from databricks.sdk import WorkspaceClient
from databricks.sdk.errors import DatabricksError

from databricks.labs.dqx import engine as engine_module
from databricks.labs.dqx import telemetry as telemetry_module
from databricks.labs.dqx.__version__ import __version__
from databricks.labs.dqx.config import ExtraParams
from databricks.labs.dqx.checks_storage import (
    BaseChecksStorageHandlerFactory,
    ChecksStorageHandler,
    BaseChecksStorageConfig,
)
from databricks.labs.dqx.config import InputConfig, OutputConfig
from databricks.labs.dqx.base import DQEngineBase, DQEngineCoreBase
from databricks.labs.dqx.engine import DQEngine, DQEngineCore
from databricks.labs.dqx.engine import InvalidCheckError, InvalidParameterError
from databricks.labs.dqx.metrics_observer import DQMetricsObserver
from databricks.labs.dqx.reporting_columns import ColumnArguments
from databricks.labs.dqx.schema import dq_result_schema
from databricks.labs.dqx.rule import DQDatasetRule, CHECK_FUNC_REGISTRY_ORIGINAL_COLUMNS_PRESELECTION
from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.check_funcs import make_condition
from databricks.labs.dqx.rule import CHECK_FUNC_REGISTRY, DQRowRule, register_rule, requires_dbr_version, row_preserving
from databricks.labs.dqx.geo import check_funcs as geo_check_funcs


def test_engine_creation():
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    assert DQEngine(spark=spark_mock, workspace_client=ws)
    assert DQEngineCore(spark=spark_mock, workspace_client=ws)


def test_engine_core_creation_with_extra_params_overwrite():
    run_time = datetime(2025, 1, 1, 0, 0, 0, 0, tzinfo=timezone.utc)
    run_id = "2f9120cf-e9f2-446a-8278-12d508b00639"
    extra_params = ExtraParams(run_time_overwrite=run_time.isoformat(), run_id_overwrite=run_id)
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)

    engine_core = DQEngineCore(spark=spark_mock, workspace_client=ws, extra_params=extra_params)

    assert engine_core.run_time_overwrite == run_time
    assert engine_core.run_id == run_id


def test_engine_core_creation_with_extra_params_overwrite_and_observer():
    run_id = "2f9120cf-e9f2-446a-8278-12d508b00639"
    extra_params = ExtraParams(run_id_overwrite=run_id)
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    observer = DQMetricsObserver()

    engine_core = DQEngineCore(spark=spark_mock, workspace_client=ws, extra_params=extra_params, observer=observer)

    assert engine_core.run_id == run_id


def test_engine_core_creation_with_observer():
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    observer = DQMetricsObserver()

    engine_core = DQEngineCore(spark=spark_mock, workspace_client=ws, observer=observer)

    assert engine_core.run_id == observer.id


def test_engine_core_suppress_skipped_default():
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)

    engine_core = DQEngineCore(spark=spark_mock, workspace_client=ws)

    assert engine_core.suppress_skipped is False


def test_engine_core_suppress_skipped_enabled():
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    extra_params = ExtraParams(suppress_skipped=True)

    engine_core = DQEngineCore(spark=spark_mock, workspace_client=ws, extra_params=extra_params)

    assert engine_core.suppress_skipped is True


def test_engine_core_eagerly_validate_checks_default():
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)

    engine_core = DQEngineCore(spark=spark_mock, workspace_client=ws)

    assert engine_core.eagerly_validate_checks is True


def test_engine_core_eagerly_validate_checks_disabled():
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    extra_params = ExtraParams(eagerly_validate_checks=False)

    engine_core = DQEngineCore(spark=spark_mock, workspace_client=ws, extra_params=extra_params)

    assert engine_core.eagerly_validate_checks is False


def test_engine_creation_no_workspace_connection(mock_workspace_client, mock_spark):
    mock_workspace_client.clusters.select_spark_version.side_effect = DatabricksError()

    with pytest.raises(DatabricksError):
        DQEngine(spark=mock_spark, workspace_client=mock_workspace_client)
    with pytest.raises(DatabricksError):
        DQEngineCore(spark=mock_spark, workspace_client=mock_workspace_client)


def test_get_streaming_metrics_listener_invalid_engine(mock_workspace_client, mock_spark):
    # Inject a non-DQEngineCore engine (autospec of the base class) to exercise the engine-type guard.
    non_core_engine = create_autospec(DQEngineBase)
    engine = DQEngine(mock_workspace_client, mock_spark, engine=non_core_engine)
    with pytest.raises(InvalidParameterError, match="Metrics cannot be collected for engine with type"):
        engine.get_streaming_metrics_listener(metrics_config=OutputConfig(location="dummy"))


def test_get_streaming_metrics_listener_no_observer(mock_workspace_client, mock_spark):
    engine = DQEngine(mock_workspace_client, mock_spark)
    with pytest.raises(InvalidParameterError, match="Metrics cannot be collected for engine with no observer"):
        engine.get_streaming_metrics_listener(metrics_config=OutputConfig(location="dummy"))


def test_verify_workspace_client_with_null_product_info(mock_spark):
    ws = create_autospec(WorkspaceClient)
    mock_config = Mock()
    setattr(mock_config, "_product_info", None)
    ws.config = mock_config

    DQEngine(spark=mock_spark, workspace_client=ws)

    assert getattr(mock_config, "_product_info") == ('dqx', __version__)


def test_verify_workspace_client_with_non_dqx_product_info(mock_spark):
    ws = create_autospec(WorkspaceClient)
    mock_config = Mock()
    setattr(mock_config, "_product_info", ('other-product', '1.0.0'))
    ws.config = mock_config

    DQEngine(spark=mock_spark, workspace_client=ws)

    assert getattr(mock_config, "_product_info") == ('dqx', __version__)


def _dummy_dataset_check(column: str):
    def apply(df):
        return df

    return F.lit(True).alias(f"{column}_dummy"), apply


def test_validate_result_column_collisions_errors_warns():
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    engine = DQEngineCore(spark=spark_mock, workspace_client=ws)
    df = Mock()
    df.columns = ["_errors", "a"]

    with pytest.raises(InvalidParameterError, match="reserved DQX result columns"):
        engine.apply_checks(df, [])


def test_validate_result_column_collisions_info_for_dataset_rule():
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    engine = DQEngineCore(spark=spark_mock, workspace_client=ws)
    df = Mock()
    df.columns = ["_dq_info", "a"]
    checks = [DQDatasetRule(check_func=_dummy_dataset_check, column="a")]

    with pytest.raises(InvalidParameterError, match="reserved DQX result columns"):
        engine.apply_checks(df, checks)


def test_apply_checks_and_save_in_table_raises_when_no_checks_and_no_location(mock_workspace_client, mock_spark):
    engine = DQEngine(mock_workspace_client, mock_spark)
    with pytest.raises(InvalidParameterError, match="Either 'checks_location' or 'checks' must be provided"):
        engine.apply_checks_and_save_in_table(
            input_config=InputConfig(location="catalog.schema.input"),
            output_config=OutputConfig(location="catalog.schema.output"),
        )


def test_apply_checks_by_metadata_and_save_in_table_raises_when_no_checks_and_no_location(
    mock_workspace_client, mock_spark
):
    engine = DQEngine(mock_workspace_client, mock_spark)
    with pytest.raises(InvalidParameterError, match="Either 'checks_location' or 'checks' must be provided"):
        engine.apply_checks_by_metadata_and_save_in_table(
            input_config=InputConfig(location="catalog.schema.input"),
            output_config=OutputConfig(location="catalog.schema.output"),
        )


def test_apply_checks_and_save_in_table_loads_checks_from_location(mock_workspace_client, mock_spark):
    mock_handler = create_autospec(ChecksStorageHandler)
    mock_handler.load.return_value = [
        {"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}}
    ]
    mock_config = create_autospec(BaseChecksStorageConfig)
    mock_factory = create_autospec(BaseChecksStorageHandlerFactory)
    mock_factory.create_for_location.return_value = (mock_handler, mock_config)

    engine = DQEngine(mock_workspace_client, mock_spark, checks_handler_factory=mock_factory)
    # We expect it to fail when trying to read input data (spark is mocked),
    # but the check-loading path should have been exercised successfully
    with pytest.raises(Exception):
        engine.apply_checks_and_save_in_table(
            input_config=InputConfig(location="catalog.schema.input"),
            output_config=OutputConfig(location="catalog.schema.output"),
            checks_location="catalog.schema.dq_checks",
            run_config_name="my_config",
        )

    mock_factory.create_for_location.assert_called_once_with(
        location="catalog.schema.dq_checks", run_config_name="my_config"
    )
    mock_handler.load.assert_called_once_with(mock_config)


def test_apply_checks_by_metadata_and_save_in_table_loads_checks_from_location(mock_workspace_client, mock_spark):
    mock_handler = create_autospec(ChecksStorageHandler)
    mock_handler.load.return_value = [
        {"criticality": "error", "check": {"function": "is_not_null", "arguments": {"column": "id"}}}
    ]
    mock_config = create_autospec(BaseChecksStorageConfig)
    mock_factory = create_autospec(BaseChecksStorageHandlerFactory)
    mock_factory.create_for_location.return_value = (mock_handler, mock_config)

    engine = DQEngine(mock_workspace_client, mock_spark, checks_handler_factory=mock_factory)
    with pytest.raises(Exception):
        engine.apply_checks_by_metadata_and_save_in_table(
            input_config=InputConfig(location="catalog.schema.input"),
            output_config=OutputConfig(location="catalog.schema.output"),
            checks_location="catalog.schema.dq_checks",
            run_config_name="my_config",
        )

    mock_factory.create_for_location.assert_called_once_with(
        location="catalog.schema.dq_checks", run_config_name="my_config"
    )
    mock_handler.load.assert_called_once_with(mock_config)


def test_apply_checks_and_save_in_table_empty_checks_does_not_load_from_location(mock_workspace_client, mock_spark):
    mock_factory = create_autospec(BaseChecksStorageHandlerFactory)
    engine = DQEngine(mock_workspace_client, mock_spark, checks_handler_factory=mock_factory)

    # checks=[] with checks_location should NOT trigger loading from storage
    with pytest.raises(Exception):
        engine.apply_checks_and_save_in_table(
            input_config=InputConfig(location="catalog.schema.input"),
            output_config=OutputConfig(location="catalog.schema.output"),
            checks=[],
            checks_location="catalog.schema.dq_checks",
        )

    mock_factory.create_for_location.assert_not_called()


@pytest.mark.parametrize(
    ("save_method_name", "apply_method_name"),
    [
        ("apply_checks_and_save_in_table", "apply_checks"),
        ("apply_checks_by_metadata_and_save_in_table", "apply_checks_by_metadata"),
    ],
)
def test_apply_checks_and_save_in_table_allows_metrics_only(
    mock_workspace_client, mock_spark, monkeypatch, save_method_name, apply_method_name
):
    engine = DQEngine(mock_workspace_client, mock_spark, observer=DQMetricsObserver())
    checked_df = Mock()
    observation = Mock()
    observation.get = {"input_row_count": 2}
    apply_checks = Mock(return_value=(checked_df, observation))
    save_summary_metrics = Mock()
    read_input_data = Mock(return_value=Mock())

    monkeypatch.setattr(engine, apply_method_name, apply_checks)
    monkeypatch.setattr(engine, "save_summary_metrics", save_summary_metrics)
    monkeypatch.setattr(engine_module, "read_input_data", read_input_data)

    save_method = getattr(engine, save_method_name)
    save_method(
        input_config=InputConfig(location="catalog.schema.input"),
        checks=[],
        metrics_config=OutputConfig(location="catalog.schema.metrics"),
    )

    checked_df.count.assert_called_once_with()
    save_summary_metrics.assert_called_once()
    _, save_metrics_kwargs = save_summary_metrics.call_args
    assert save_metrics_kwargs["observed_metrics"] == {"input_row_count": 2}
    assert save_metrics_kwargs["metrics_config"] == OutputConfig(location="catalog.schema.metrics")


def test_persist_if_supported_uses_default_storage_level():
    checked_df = create_autospec(engine_module.DataFrame)
    checked_df.isStreaming = False
    spark = create_autospec(SparkSession)
    spark.conf = Mock()
    spark.conf.get.return_value = None

    assert engine_module.persist_if_supported(checked_df, spark) is True

    checked_df.persist.assert_called_once_with()


def test_persist_if_supported_falls_back_when_persist_is_unsupported():
    checked_df = create_autospec(engine_module.DataFrame)
    checked_df.isStreaming = False
    checked_df.persist.side_effect = PySparkException("persist is unsupported")
    spark = create_autospec(SparkSession)
    spark.conf = Mock()
    spark.conf.get.return_value = None

    assert engine_module.persist_if_supported(checked_df, spark) is False


def test_persist_if_supported_falls_back_for_non_spark_exception():
    checked_df = create_autospec(engine_module.DataFrame)
    checked_df.isStreaming = False
    checked_df.persist.side_effect = RuntimeError("persist is unsupported")
    spark = create_autospec(SparkSession)
    spark.conf = Mock()
    spark.conf.get.return_value = None

    assert engine_module.persist_if_supported(checked_df, spark) is False


def test_apply_checks_and_split_does_not_persist_checked_dataframe(mock_workspace_client, monkeypatch):
    """The split DataFrames are lazy, so the engine could not know when to unpersist a cached result."""
    spark = create_autospec(SparkSession)
    spark.conf = Mock()
    spark.conf.get.return_value = None
    input_df = create_autospec(engine_module.DataFrame)
    checked_df = create_autospec(engine_module.DataFrame)
    checked_df.isStreaming = False
    engine = DQEngineCore(mock_workspace_client, spark)
    monkeypatch.setattr(engine, "apply_checks", Mock(return_value=checked_df))

    engine.apply_checks_and_split(input_df, [])

    checked_df.persist.assert_not_called()


def _save_engine(mock_workspace_client, mock_spark, monkeypatch, save_dataframe: Mock) -> tuple[DQEngine, Mock]:
    """Build a DQEngine whose checks return a mock checked DataFrame and whose writes go to *save_dataframe*."""
    mock_spark.conf.get.return_value = None
    checked_df = create_autospec(engine_module.DataFrame)
    checked_df.isStreaming = False
    engine = DQEngine(mock_workspace_client, mock_spark)
    unobserved = engine_module.UnobservedChecks(df=checked_df, checks=None, skipped_checks=None)
    monkeypatch.setattr(engine._engine, "apply_checks_unobserved", Mock(return_value=unobserved))
    monkeypatch.setattr(engine_module, "log_dataframe_telemetry", Mock())
    input_df = create_autospec(engine_module.DataFrame)
    monkeypatch.setattr(engine_module, "read_input_data", Mock(return_value=input_df))
    monkeypatch.setattr(engine_module, "save_dataframe_as_table", save_dataframe)
    return engine, checked_df


_SPLIT_SAVE_CONFIGS = {
    "input_config": InputConfig(location="catalog.schema.input"),
    "output_config": OutputConfig(location="catalog.schema.output"),
    "quarantine_config": OutputConfig(location="catalog.schema.quarantine"),
    "checks": [],
}


@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
def test_apply_checks_and_save_in_table_unpersists_after_both_batch_writes(
    mock_workspace_client, mock_spark, monkeypatch, save_method_name
):
    save_dataframe = Mock(return_value=None)
    engine, checked_df = _save_engine(mock_workspace_client, mock_spark, monkeypatch, save_dataframe)

    getattr(engine, save_method_name)(**_SPLIT_SAVE_CONFIGS)

    checked_df.persist.assert_called_once_with()
    assert save_dataframe.call_count == 2
    checked_df.unpersist.assert_called_once_with()


@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
def test_apply_checks_and_save_in_table_skips_caching_when_use_cached_result_is_false(
    mock_workspace_client, mock_spark, monkeypatch, save_method_name
):
    save_dataframe = Mock(return_value=None)
    engine, checked_df = _save_engine(mock_workspace_client, mock_spark, monkeypatch, save_dataframe)

    getattr(engine, save_method_name)(**_SPLIT_SAVE_CONFIGS, use_cached_result=False)

    checked_df.persist.assert_not_called()
    checked_df.unpersist.assert_not_called()
    assert save_dataframe.call_count == 2


def _metrics_observer(observed_metrics: dict[str, int] | None = None) -> Mock:
    """Builds a metrics observer whose observation already holds *observed_metrics*.

    A Spark Observation is only populated by an action on a real DataFrame, so the observer is a mock.
    """
    observer = create_autospec(DQMetricsObserver, instance=True)
    observer.name = "dqx"
    observer.id = "run-1"
    observer.get_metrics.return_value = ["count(1) AS input_row_count"]
    observer.observation = Mock(
        name="observation", get={"input_row_count": 4} if observed_metrics is None else observed_metrics
    )
    return observer


class _CheckedDataCore(DQEngineCore):
    """Core engine that uses *checked_df* as the checked data, and inherits how checks are applied and observed."""

    def __init__(
        self,
        workspace_client: WorkspaceClient,
        spark: SparkSession,
        checked_df: Mock,
        observer: DQMetricsObserver | None = None,
    ):
        super().__init__(workspace_client, spark, observer=observer)
        self._checked_df = checked_df

    def apply_checks_unobserved(self, df, checks, ref_dfs=None):
        return engine_module.UnobservedChecks(df=self._checked_df, checks=checks, skipped_checks=None)


def _metrics_rows(mock_spark: Mock) -> list[dict]:
    """Returns the summary metrics rows created through *mock_spark*, keyed by column name."""
    rows = []
    for call in mock_spark.createDataFrame.call_args_list:
        names = [field.strip().split(" ")[0] for field in call.kwargs["schema"].split(",")]
        rows += [dict(zip(names, row)) for row in call.args[0]]
    return rows


def _observed_save_engine(mock_workspace_client, mock_spark, checked_df: Mock, observer: Mock) -> DQEngine:
    """Builds an engine whose checks return *checked_df* and whose metrics are observed by *observer*."""
    return DQEngine(
        mock_workspace_client,
        mock_spark,
        engine=_CheckedDataCore(mock_workspace_client, mock_spark, checked_df, observer),
        observer=observer,
    )


@pytest.mark.parametrize("use_cached_result", [True, False])
@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
def test_apply_checks_and_save_in_table_observes_metrics_on_top_of_the_cache(
    mock_workspace_client, mock_spark, make_dataframe_mock, written_locations, save_method_name, use_cached_result
):
    """The checked data is cached before its metrics are observed, and the observation is attached on top of the
    cache. Each write therefore executes the observation, and both writes read the observed data.
    """
    mock_spark.conf.get.return_value = None
    checked_df = make_dataframe_mock()
    engine = _observed_save_engine(mock_workspace_client, mock_spark, checked_df, _metrics_observer())

    getattr(engine, save_method_name)(
        **_SPLIT_SAVE_CONFIGS,
        metrics_config=OutputConfig(location="catalog.schema.metrics"),
        use_cached_result=use_cached_result,
    )

    steps = [name for name, _, _ in checked_df.mock_calls if name in {"persist", "observe"}]
    assert steps == (["persist", "observe"] if use_cached_result else ["observe"])
    # Both writes read the observed data, not the checked data below the observation.
    assert written_locations(checked_df.observe.return_value) == ["catalog.schema.output", "catalog.schema.quarantine"]
    assert [row["metric_name"] for row in _metrics_rows(mock_spark)] == ["input_row_count"]


class _ApplyChecksOverrideCore(DQEngineCore):
    """Core engine that overrides *apply_checks* to return *result*."""

    def __init__(self, workspace_client, spark, observer, result):
        super().__init__(workspace_client, spark, observer=observer)
        self._result = result

    def apply_checks(self, df, checks, ref_dfs=None):
        return self._result


class _ApplyChecksByMetadataOverrideCore(DQEngineCore):
    """Core engine that overrides only *apply_checks_by_metadata* to return *result*."""

    def __init__(self, workspace_client, spark, observer, result):
        super().__init__(workspace_client, spark, observer=observer)
        self._result = result

    def apply_checks_by_metadata(self, df, checks, custom_check_functions=None, ref_dfs=None):
        return self._result


class _BaseOnlyCore(DQEngineCoreBase):
    """Core engine that implements only *DQEngineCoreBase*, with the attributes *DQEngine* reads from its core."""

    def __init__(self, workspace_client, spark, observer, result):
        super().__init__(workspace_client)
        self.spark = spark
        self.observer = observer
        self.run_id = "run-1"
        self.run_time_overwrite = None
        self.engine_user_metadata = None
        self.result_column_names = {ColumnArguments.ERRORS: "_errors", ColumnArguments.WARNINGS: "_warnings"}
        self._result = result

    def apply_checks(self, df, checks, ref_dfs=None):
        return self._result

    def apply_checks_by_metadata(self, df, checks, custom_check_functions=None, ref_dfs=None):
        return self._result

    def apply_checks_and_split(self, df, checks, ref_dfs=None):
        raise NotImplementedError

    def apply_checks_by_metadata_and_split(self, df, checks, custom_check_functions=None, ref_dfs=None):
        raise NotImplementedError

    @staticmethod
    def validate_checks(
        checks, custom_check_functions=None, validate_custom_check_functions=True, semantic_validation_mode=None
    ):
        raise NotImplementedError

    def get_invalid(self, df):
        return df.where("_errors IS NOT NULL OR _warnings IS NOT NULL")

    def get_valid(self, df):
        return df.where("_errors IS NULL")

    @staticmethod
    def load_checks_from_local_file(filepath, variables=None):
        raise NotImplementedError

    @staticmethod
    def save_checks_in_local_file(checks, filepath):
        raise NotImplementedError


_CUSTOM_CORE_SAVES = [
    (_ApplyChecksOverrideCore, "apply_checks_and_save_in_table"),
    (_ApplyChecksOverrideCore, "apply_checks_by_metadata_and_save_in_table"),
    (_ApplyChecksByMetadataOverrideCore, "apply_checks_by_metadata_and_save_in_table"),
    (_BaseOnlyCore, "apply_checks_and_save_in_table"),
    (_BaseOnlyCore, "apply_checks_by_metadata_and_save_in_table"),
]


@pytest.mark.parametrize("core_class, save_method_name", _CUSTOM_CORE_SAVES)
def test_apply_checks_and_save_in_table_saves_observed_result_of_custom_core(
    mock_workspace_client, mock_spark, make_dataframe_mock, written_locations, caplog, core_class, save_method_name
):
    """The DataFrame and the Observation returned by a custom core are used as they are. The DataFrame is not cached,
    because the metrics observed below the cache would not be reported.
    """
    mock_spark.conf.get.return_value = None
    mock_spark.read.options.return_value.table.return_value = make_dataframe_mock()
    observer = _metrics_observer()
    custom_df = make_dataframe_mock()
    custom_observation = Mock(get={"custom_metric": 7})
    core = core_class(mock_workspace_client, mock_spark, observer, (custom_df, custom_observation))
    engine = DQEngine(mock_workspace_client, mock_spark, engine=core, observer=observer)

    with caplog.at_level("INFO", logger=engine_module.logger.name):
        getattr(engine, save_method_name)(
            **_SPLIT_SAVE_CONFIGS, metrics_config=OutputConfig(location="catalog.schema.metrics")
        )

    assert written_locations(custom_df) == ["catalog.schema.output", "catalog.schema.quarantine"]
    # Only the metrics are written from another DataFrame, so the input was not checked by the default core as well.
    assert written_locations(mock_spark) == ["catalog.schema.metrics"]
    metrics = [(row["metric_name"], row["metric_value"]) for row in _metrics_rows(mock_spark)]
    assert metrics == [("custom_metric", 7)]
    custom_df.persist.assert_not_called()
    custom_df.observe.assert_not_called()
    assert "The checked data is not cached" in caplog.text


@pytest.mark.parametrize("core_class, save_method_name", _CUSTOM_CORE_SAVES)
def test_apply_checks_and_save_in_table_saves_observed_result_of_custom_core_without_observer(
    mock_workspace_client, mock_spark, make_dataframe_mock, written_locations, core_class, save_method_name
):
    """A custom core may return its own Observation although the engine has no observer."""
    mock_spark.conf.get.return_value = None
    mock_spark.read.options.return_value.table.return_value = make_dataframe_mock()
    custom_df = make_dataframe_mock()
    core = core_class(mock_workspace_client, mock_spark, None, (custom_df, Mock(get={"custom_metric": 7})))
    engine = DQEngine(mock_workspace_client, mock_spark, engine=core)

    getattr(engine, save_method_name)(**_SPLIT_SAVE_CONFIGS)

    assert written_locations(custom_df) == ["catalog.schema.output", "catalog.schema.quarantine"]
    custom_df.persist.assert_not_called()


@pytest.mark.parametrize("use_cached_result", [True, False])
@pytest.mark.parametrize("with_observer", [True, False])
@pytest.mark.parametrize("core_class, save_method_name", _CUSTOM_CORE_SAVES)
def test_apply_checks_and_save_in_table_caches_unobserved_result_of_custom_core(
    mock_workspace_client,
    mock_spark,
    make_dataframe_mock,
    written_locations,
    core_class,
    save_method_name,
    with_observer,
    use_cached_result,
):
    """A plain DataFrame returned by a custom core is cached as usual, and no metrics are observed on it."""
    mock_spark.conf.get.return_value = None
    mock_spark.read.options.return_value.table.return_value = make_dataframe_mock()
    observer = _metrics_observer() if with_observer else None
    custom_df = make_dataframe_mock()
    core = core_class(mock_workspace_client, mock_spark, observer, custom_df)
    engine = DQEngine(mock_workspace_client, mock_spark, engine=core, observer=observer)

    getattr(engine, save_method_name)(**_SPLIT_SAVE_CONFIGS, use_cached_result=use_cached_result)

    assert written_locations(custom_df) == ["catalog.schema.output", "catalog.schema.quarantine"]
    assert custom_df.persist.call_count == int(use_cached_result)
    assert custom_df.unpersist.call_count == int(use_cached_result)
    custom_df.observe.assert_not_called()


_MISSING_OBSERVATION_WARNING = "No summary metrics are saved, because the custom core engine returned no Observation."


def _logged_warnings(caplog) -> list[str]:
    return [record.message for record in caplog.records if record.levelname == "WARNING"]


@pytest.mark.parametrize(
    "core_class, save_method_name, is_streaming",
    [(*save, False) for save in _CUSTOM_CORE_SAVES]
    # Streaming metrics are not supported for a core that implements only DQEngineCoreBase.
    + [(*save, True) for save in _CUSTOM_CORE_SAVES if save[0] is not _BaseOnlyCore],
)
def test_apply_checks_and_save_in_table_warns_when_custom_core_returns_no_observation(
    mock_workspace_client,
    mock_spark,
    make_dataframe_mock,
    written_locations,
    caplog,
    core_class,
    save_method_name,
    is_streaming,
):
    """The data is saved, and a single warning tells that the requested metrics are not."""
    mock_spark.conf.get.return_value = None
    observer = _metrics_observer()
    custom_df = make_dataframe_mock(is_streaming=is_streaming)
    core = core_class(mock_workspace_client, mock_spark, observer, custom_df)
    engine = DQEngine(mock_workspace_client, mock_spark, engine=core, observer=observer)

    with caplog.at_level("WARNING", logger=engine_module.logger.name):
        getattr(engine, save_method_name)(
            **_SPLIT_SAVE_CONFIGS, metrics_config=OutputConfig(location="catalog.schema.metrics")
        )

    assert _logged_warnings(caplog) == [_MISSING_OBSERVATION_WARNING]
    assert written_locations(custom_df) == ["catalog.schema.output", "catalog.schema.quarantine"]
    assert _metrics_rows(mock_spark) == []


@pytest.mark.parametrize(
    "with_observation, metrics_config",
    [(False, None), (True, OutputConfig(location="catalog.schema.metrics"))],
)
@pytest.mark.parametrize("core_class, save_method_name", _CUSTOM_CORE_SAVES)
def test_apply_checks_and_save_in_table_does_not_warn_when_custom_core_misses_no_metrics(
    mock_workspace_client,
    mock_spark,
    make_dataframe_mock,
    caplog,
    core_class,
    save_method_name,
    with_observation,
    metrics_config,
):
    """Without *metrics_config* no metrics are requested, and with an Observation they are saved."""
    mock_spark.conf.get.return_value = None
    observer = _metrics_observer()
    custom_df = make_dataframe_mock()
    result = (custom_df, observer.observation) if with_observation else custom_df
    core = core_class(mock_workspace_client, mock_spark, observer, result)
    engine = DQEngine(mock_workspace_client, mock_spark, engine=core, observer=observer)

    with caplog.at_level("WARNING", logger=engine_module.logger.name):
        getattr(engine, save_method_name)(**_SPLIT_SAVE_CONFIGS, metrics_config=metrics_config)

    assert not _logged_warnings(caplog)


@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
def test_apply_checks_and_save_in_table_does_not_blame_a_custom_core_when_the_stock_core_observes_nothing(
    mock_workspace_client, mock_spark, make_dataframe_mock, caplog, save_method_name
):
    """The stock core has no Observation when the observer defines no metrics, but no custom core is involved."""
    mock_spark.conf.get.return_value = None
    mock_spark.read.options.return_value.table.return_value = make_dataframe_mock()
    observer = _metrics_observer()
    observer.get_metrics.return_value = []
    engine = DQEngine(mock_workspace_client, mock_spark, observer=observer)

    with caplog.at_level("WARNING", logger=engine_module.logger.name):
        getattr(engine, save_method_name)(
            **_SPLIT_SAVE_CONFIGS, metrics_config=OutputConfig(location="catalog.schema.metrics")
        )

    assert not _logged_warnings(caplog)


class _DelegatingCore(DQEngineCore):
    """Core engine that overrides *apply_checks* and delegates to *DQEngineCore*."""

    def apply_checks(self, df, checks, ref_dfs=None):
        return super().apply_checks(df.where("id > 0"), checks, ref_dfs)


@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
def test_apply_checks_and_save_in_table_logs_only_the_pipeline_warning_for_custom_core_in_pipeline(
    mock_workspace_client, mock_spark, make_dataframe_mock, caplog, save_method_name
):
    """In a Spark Declarative Pipeline *DQEngineCore* returns no Observation, and logs why."""
    mock_spark.conf.get.side_effect = lambda key, default=None: "pipeline-id" if key == "pipelines.id" else default
    mock_spark.read.options.return_value.table.return_value = make_dataframe_mock()
    observer = _metrics_observer()
    core = _DelegatingCore(mock_workspace_client, mock_spark, observer=observer)
    engine = DQEngine(mock_workspace_client, mock_spark, engine=core, observer=observer)

    with caplog.at_level("WARNING", logger=engine_module.logger.name):
        getattr(engine, save_method_name)(
            **_SPLIT_SAVE_CONFIGS, metrics_config=OutputConfig(location="catalog.schema.metrics")
        )

    (warning,) = _logged_warnings(caplog)
    assert warning.startswith("Spark Declarative Pipeline detected")


class _NonOverridingCore(DQEngineCore):
    """Core engine that inherits everything from *DQEngineCore*."""


def _metadata_override_core(workspace_client, spark, observer) -> DQEngineCore:
    return _ApplyChecksByMetadataOverrideCore(workspace_client, spark, observer, result=None)


@pytest.mark.parametrize(
    "make_core, save_method_name",
    [
        (DQEngineCore, "apply_checks_and_save_in_table"),
        (DQEngineCore, "apply_checks_by_metadata_and_save_in_table"),
        (_NonOverridingCore, "apply_checks_and_save_in_table"),
        (_NonOverridingCore, "apply_checks_by_metadata_and_save_in_table"),
        # The override is not used by this save, so it must not turn the caching off.
        (_metadata_override_core, "apply_checks_and_save_in_table"),
    ],
)
def test_apply_checks_and_save_in_table_caches_before_observing_unless_core_overrides_the_checks(
    mock_workspace_client, mock_spark, make_dataframe_mock, written_locations, make_core, save_method_name
):
    mock_spark.conf.get.return_value = None
    input_df = make_dataframe_mock()
    mock_spark.read.options.return_value.table.return_value = input_df
    observer = _metrics_observer()
    core = make_core(mock_workspace_client, mock_spark, observer=observer)
    engine = DQEngine(mock_workspace_client, mock_spark, engine=core, observer=observer)

    getattr(engine, save_method_name)(
        **_SPLIT_SAVE_CONFIGS, metrics_config=OutputConfig(location="catalog.schema.metrics")
    )

    checked_df = input_df.select.return_value
    steps = [name for name, _, _ in checked_df.mock_calls if name in {"persist", "observe", "unpersist"}]
    assert steps == ["persist", "observe", "unpersist"]
    assert written_locations(checked_df.observe.return_value) == ["catalog.schema.output", "catalog.schema.quarantine"]
    assert [row["metric_name"] for row in _metrics_rows(mock_spark)] == ["input_row_count"]


@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
@pytest.mark.parametrize(
    "observed_metrics, expect_warning",
    [({}, True), ({"input_row_count": 4}, False)],
)
def test_apply_checks_and_save_in_table_warns_when_observed_metrics_are_empty(
    mock_workspace_client,
    mock_spark,
    make_dataframe_mock,
    written_locations,
    caplog,
    save_method_name,
    observed_metrics,
    expect_warning,
):
    """Empty observed metrics are logged as a warning, and the run does not fail."""
    mock_spark.conf.get.return_value = None
    engine = _observed_save_engine(
        mock_workspace_client, mock_spark, make_dataframe_mock(), _metrics_observer(observed_metrics)
    )

    with caplog.at_level("WARNING", logger=engine_module.logger.name):
        getattr(engine, save_method_name)(
            **_SPLIT_SAVE_CONFIGS, metrics_config=OutputConfig(location="catalog.schema.metrics")
        )

    warnings = [record.message for record in caplog.records if record.levelname == "WARNING"]
    assert any("No summary metrics were observed" in message for message in warnings) is expect_warning
    assert written_locations(mock_spark) == ["catalog.schema.metrics"]


@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
def test_apply_checks_and_save_in_table_in_dlt_writes_without_observing_metrics(
    mock_workspace_client, mock_spark, make_dataframe_mock, written_locations, save_method_name
):
    """In a Spark Declarative Pipeline the observer is not attached: the writes run and no metrics are saved."""
    mock_spark.conf.get.side_effect = lambda key, default=None: "pipeline-id" if key == "pipelines.id" else default
    checked_df = make_dataframe_mock()
    engine = _observed_save_engine(mock_workspace_client, mock_spark, checked_df, _metrics_observer())

    getattr(engine, save_method_name)(
        **_SPLIT_SAVE_CONFIGS, metrics_config=OutputConfig(location="catalog.schema.metrics")
    )

    checked_df.observe.assert_not_called()
    assert written_locations(checked_df) == ["catalog.schema.output", "catalog.schema.quarantine"]
    assert written_locations(mock_spark) == []


def test_apply_checks_and_save_in_table_unpersists_when_second_write_fails(
    mock_workspace_client, mock_spark, monkeypatch
):
    save_dataframe = Mock(side_effect=[None, RuntimeError("quarantine write failed")])
    engine, checked_df = _save_engine(mock_workspace_client, mock_spark, monkeypatch, save_dataframe)

    with pytest.raises(RuntimeError, match="quarantine write failed"):
        engine.apply_checks_and_save_in_table(**_SPLIT_SAVE_CONFIGS)

    checked_df.unpersist.assert_called_once_with()


@pytest.mark.parametrize(
    "save_method_name, split_event, apply_event",
    [
        ("apply_checks_and_save_in_table", "apply_checks_and_split", "apply_checks"),
        (
            "apply_checks_by_metadata_and_save_in_table",
            "apply_checks_by_metadata_and_split",
            "apply_checks_by_metadata",
        ),
    ],
)
@pytest.mark.parametrize("with_quarantine", [True, False])
def test_apply_checks_and_save_in_table_logs_the_same_usage_events_as_main(
    mock_workspace_client, mock_spark, monkeypatch, save_method_name, split_event, apply_event, with_quarantine
):
    """With a quarantine table, the data is split, so the split method's event is logged, as on main.

    The DataFrame telemetry is logged exactly once either way.
    """
    engine, _ = _save_engine(mock_workspace_client, mock_spark, monkeypatch, Mock(return_value=None))
    log_telemetry = Mock()
    monkeypatch.setattr(telemetry_module, "log_telemetry", log_telemetry)
    log_dataframe_telemetry = Mock()
    monkeypatch.setattr(engine_module, "log_dataframe_telemetry", log_dataframe_telemetry)
    configs = dict(_SPLIT_SAVE_CONFIGS)
    if not with_quarantine:
        del configs["quarantine_config"]

    getattr(engine, save_method_name)(**configs)

    engine_events = [call.args[2] for call in log_telemetry.call_args_list if call.args[1] == "engine"]
    assert engine_events == [save_method_name, split_event if with_quarantine else apply_event]
    log_dataframe_telemetry.assert_called_once()


@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
def test_apply_checks_and_save_in_table_metrics_only_requires_observer(
    mock_workspace_client, mock_spark, save_method_name
):
    engine = DQEngine(mock_workspace_client, mock_spark)
    save_method = getattr(engine, save_method_name)

    with pytest.raises(InvalidParameterError, match="Metrics cannot be collected for engine with no observer"):
        save_method(
            input_config=InputConfig(location="catalog.schema.input"),
            checks=[],
            metrics_config=OutputConfig(location="catalog.schema.metrics"),
        )


@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
def test_apply_checks_and_save_in_table_metrics_with_output_requires_observer(
    mock_workspace_client, mock_spark, save_method_name
):
    """metrics_config requested alongside output_config but with no observer must fail fast rather than
    silently skipping the metrics table."""
    engine = DQEngine(mock_workspace_client, mock_spark)  # no observer
    save_method = getattr(engine, save_method_name)

    with pytest.raises(InvalidParameterError, match="Metrics cannot be collected for engine with no observer"):
        save_method(
            input_config=InputConfig(location="catalog.schema.input"),
            output_config=OutputConfig(location="catalog.schema.output"),
            checks=[],
            metrics_config=OutputConfig(location="catalog.schema.metrics"),
        )


@pytest.mark.parametrize(
    "save_method_name",
    ["apply_checks_and_save_in_table", "apply_checks_by_metadata_and_save_in_table"],
)
def test_apply_checks_and_save_in_table_metrics_only_streaming_unsupported(
    mock_workspace_client, mock_spark, save_method_name
):
    engine = DQEngine(mock_workspace_client, mock_spark, observer=DQMetricsObserver())
    save_method = getattr(engine, save_method_name)

    with pytest.raises(InvalidParameterError, match="Metrics-only writes are not supported for streaming input"):
        save_method(
            input_config=InputConfig(location="catalog.schema.input", is_streaming=True),
            checks=[],
            metrics_config=OutputConfig(location="catalog.schema.metrics"),
        )


def test_apply_checks_and_save_in_table_raises_when_no_destination_configs(mock_workspace_client, mock_spark):
    engine = DQEngine(mock_workspace_client, mock_spark)
    with pytest.raises(
        InvalidParameterError,
        match="At least one of 'output_config', 'quarantine_config' or 'metrics_config' must be provided",
    ):
        engine.apply_checks_and_save_in_table(
            input_config=InputConfig(location="catalog.schema.input"),
            checks=[],
        )


def test_apply_checks_by_metadata_and_save_in_table_raises_when_no_destination_configs(
    mock_workspace_client, mock_spark
):
    engine = DQEngine(mock_workspace_client, mock_spark)
    with pytest.raises(
        InvalidParameterError,
        match="At least one of 'output_config', 'quarantine_config' or 'metrics_config' must be provided",
    ):
        engine.apply_checks_by_metadata_and_save_in_table(
            input_config=InputConfig(location="catalog.schema.input"),
            checks=[],
        )


# ---------------------------------------------------------------------------
# Regression: _preselect_original_columns uses DQRule.replace() correctly
# ---------------------------------------------------------------------------


def _preselect_dataset_check():
    """Minimal dataset check accepted by _preselect_original_columns tests."""
    return F.lit(True), lambda df, col_name: df.withColumn(col_name, F.lit(True))


def test_preselect_original_columns_no_op_when_func_not_registered():
    """_preselect_original_columns returns the same rule object when the check function
    is not in CHECK_FUNC_REGISTRY_ORIGINAL_COLUMNS_PRESELECTION."""
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    engine = DQEngineCore(spark=spark_mock, workspace_client=ws)

    rule = DQDatasetRule(check_func=_preselect_dataset_check)
    assert _preselect_dataset_check.__name__ not in CHECK_FUNC_REGISTRY_ORIGINAL_COLUMNS_PRESELECTION

    df = Mock()
    df.columns = ["id", "name", "_errors", "_warnings"]
    result = engine._preselect_original_columns(df, rule)

    assert result is rule  # no change — same object returned


def test_preselect_original_columns_injects_df_columns(monkeypatch):
    """_preselect_original_columns must inject df columns (minus result columns) into
    check_func_kwargs["columns"] via DQRule.replace() when the check function is registered
    for original-columns preselection and no columns are already provided."""
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    engine = DQEngineCore(spark=spark_mock, workspace_client=ws)

    monkeypatch.setattr(
        engine_module,
        "CHECK_FUNC_REGISTRY_ORIGINAL_COLUMNS_PRESELECTION",
        {_preselect_dataset_check.__name__},
    )

    rule = DQDatasetRule(check_func=_preselect_dataset_check)

    df = Mock()
    df.columns = ["id", "name", "_errors", "_warnings"]

    result = engine._preselect_original_columns(df, rule)

    assert result is not rule  # new object produced by replace()
    assert result.check_func_kwargs["columns"] == ["id", "name"]


def test_preselect_original_columns_no_op_when_columns_already_in_kwargs(monkeypatch):
    """_preselect_original_columns must not overwrite columns already in check_func_kwargs."""
    spark_mock = create_autospec(SparkSession)
    ws = create_autospec(WorkspaceClient)
    engine = DQEngineCore(spark=spark_mock, workspace_client=ws)

    monkeypatch.setattr(
        engine_module,
        "CHECK_FUNC_REGISTRY_ORIGINAL_COLUMNS_PRESELECTION",
        {_preselect_dataset_check.__name__},
    )

    rule = DQDatasetRule(check_func=_preselect_dataset_check, check_func_kwargs={"columns": ["id"]})

    df = Mock()
    df.columns = ["id", "name", "_errors", "_warnings"]

    result = engine._preselect_original_columns(df, rule)

    assert result is rule  # early-return — columns already provided


# --- Streaming support validation tests ---


def test_apply_checks_rejects_streaming_unsupported_dataset_checks(make_streaming_df):
    ws = create_autospec(WorkspaceClient)
    spark = create_autospec(SparkSession)
    engine = DQEngineCore(workspace_client=ws, spark=spark)
    checks = [
        DQDatasetRule(criticality="error", check_func=check_funcs.is_unique, columns=["a"], name="a_unique"),
        DQDatasetRule(
            criticality="warn",
            check_func=check_funcs.is_aggr_not_greater_than,
            column="a",
            check_func_kwargs={"limit": 10},
            name="a_count_max",
        ),
        DQRowRule(criticality="error", check_func=check_funcs.is_not_null, column="a", name="a_not_null"),
    ]

    with pytest.raises(InvalidCheckError, match="not supported on streaming DataFrames") as exc_info:
        engine.apply_checks(make_streaming_df(["a"]), checks)

    message = str(exc_info.value)
    assert "a_count_max (is_aggr_not_greater_than), a_unique (is_unique)" in message
    assert "a_not_null" not in message
    assert "foreachBatch" in message


def test_apply_checks_and_split_rejects_streaming_unsupported_dataset_checks(make_streaming_df):
    ws = create_autospec(WorkspaceClient)
    spark = create_autospec(SparkSession)
    engine = DQEngineCore(workspace_client=ws, spark=spark)
    checks = [DQDatasetRule(criticality="error", check_func=check_funcs.is_unique, columns=["a"], name="a_unique")]

    with pytest.raises(InvalidCheckError, match=r"not supported on streaming DataFrames.*a_unique \(is_unique\)"):
        engine.apply_checks_and_split(make_streaming_df(["a"]), checks)


def test_sql_query_rejects_query_that_reads_streaming_input(make_streaming_df):
    spark = create_autospec(SparkSession)
    spark.sql.return_value.isStreaming = True
    _, apply = check_funcs.sql_query("SELECT count(*) > 1 AS condition FROM {{ input_view }}")

    with pytest.raises(InvalidCheckError, match="sql_query reads the streaming input DataFrame"):
        apply(make_streaming_df(["a"]), spark, {})


def test_sql_query_allows_static_query_on_streaming_input(make_streaming_df):
    spark = create_autospec(SparkSession)
    spark.sql.return_value.isStreaming = False
    ref_df = create_autospec(engine_module.DataFrame)
    input_df = make_streaming_df(["a"])
    _, apply = check_funcs.sql_query("SELECT count(*) > 1 AS condition FROM {{ ref_ids }}")

    result = apply(input_df, spark, {"ref_ids": ref_df})

    # The check runs instead of raising: the condition is joined onto the streaming input.
    assert result is input_df.crossJoin.return_value


# --- DBR version validation error path tests ---


@requires_dbr_version("15.0")
@register_rule("row")
def _check_requires_dbr_15(column: str) -> Column:
    return make_condition(F.col(column).isNull(), f"'{column}' is null", f"{column}_is_null")


@requires_dbr_version("17.1")
@register_rule("row")
def _check_requires_dbr_17_1(column: str) -> Column:
    return make_condition(F.col(column).isNull(), f"'{column}' is null", f"{column}_is_null")


@requires_dbr_version("999.0")
@register_rule("row")
def _check_requires_dbr_max(column: str) -> Column:
    return make_condition(F.col(column).isNull(), f"'{column}' is null", f"{column}_is_null")


def _engine_with_sql_side_effect(side_effect):
    ws = create_autospec(WorkspaceClient)
    spark = create_autospec(SparkSession)
    spark.sql.side_effect = side_effect
    return DQEngineCore(workspace_client=ws, spark=spark)


def _engine_returning_dbr_version(version_str, pipelines_id=None):
    ws = create_autospec(WorkspaceClient)
    spark = create_autospec(SparkSession)
    spark.conf = Mock()
    spark.conf.get.side_effect = lambda key, *a: pipelines_id if key == "pipelines.id" else None
    # None => not a pipeline; a value => inside a pipeline
    row = Mock()
    row.__getitem__ = Mock(return_value=version_str)
    spark.sql.return_value.collect.return_value = [row]
    return DQEngineCore(workspace_client=ws, spark=spark)


def test_apply_checks_raises_invalid_check_error_when_spark_sql_fails():
    engine = _engine_with_sql_side_effect(AnalysisException("current_version() not found"))
    df = Mock()
    df.columns = ["a"]
    with pytest.raises(InvalidCheckError, match="can only run on Databricks Runtime"):
        engine.apply_checks(df, [DQRowRule(check_func=_check_requires_dbr_15, column="a")])


def test_apply_checks_raises_invalid_check_error_when_dbr_version_unparseable():
    engine = _engine_returning_dbr_version("custom-build")
    df = Mock()
    df.columns = ["a"]
    with pytest.raises(InvalidCheckError, match="Cannot parse Databricks Runtime version"):
        engine.apply_checks(df, [DQRowRule(check_func=_check_requires_dbr_15, column="a")])


@pytest.mark.parametrize("dbr_version", ["17.0", "16.4", "9.1"])
def test_apply_checks_raises_when_minor_version_below_required(dbr_version):
    # Required 17.1; a lower (major, minor) - including 17.0, the same major - must fail. Guards against a
    # regression to major-only comparison, which would wrongly let 17.0 through.
    engine = _engine_returning_dbr_version(dbr_version)
    df = Mock()
    df.columns = ["a"]
    with pytest.raises(InvalidCheckError, match=r"require Databricks Runtime >= 17\.1"):
        engine.apply_checks(df, [DQRowRule(check_func=_check_requires_dbr_17_1, column="a")])


@pytest.mark.parametrize(
    "dbr_version, required_check",
    [
        # A suffixed runtime string such as "15.4 LTS" must parse to (15, 4) rather than hard-fail.
        ("15.4 LTS", _check_requires_dbr_17_1),
        # Serverless reports e.g. "18.2.x-photon-scala2.13"; it must parse to (18, 2), not hard-fail.
        ("18.2.x-photon-scala2.13", _check_requires_dbr_max),
        # Bare-major serverless form below the required major: "16.x" must fail a 17.1 requirement.
        ("16.x-photon-scala2.13", _check_requires_dbr_17_1),
    ],
)
def test_apply_checks_parses_dbr_version_with_suffix(dbr_version, required_check):
    # Asserting the version is compared (and echoed back) against a higher requirement proves the leading
    # major.minor was parsed and the suffix ignored, rather than the parse hard-failing.
    engine = _engine_returning_dbr_version(dbr_version)
    df = Mock()
    df.columns = ["a"]
    with pytest.raises(
        InvalidCheckError,
        match=rf"require Databricks Runtime >= .*but the current version is {re.escape(dbr_version)}",
    ):
        engine.apply_checks(df, [DQRowRule(check_func=required_check, column="a")])


@pytest.mark.parametrize(
    "dbr_version, required_check",
    [
        # Lakeflow Spark Declarative Pipelines prefix the version with "dlt:"; it must parse to (18, 3).
        ("dlt:18.3.8-delta-pipelines-photon-dlt-release-dp-20261015-rc0", _check_requires_dbr_max),
        # A pipeline runtime below the required version must still fail the comparison, not the parse.
        ("dlt:16.4.2-delta-pipelines-photon-dlt-release", _check_requires_dbr_17_1),
        ("dlt:17.0.5-delta-pipelines-photon", _check_requires_dbr_17_1),
        # Unprefixed versions keep parsing inside a pipeline.
        ("16.4", _check_requires_dbr_17_1),
    ],
)
def test_apply_checks_parses_dlt_prefixed_dbr_version_in_pipeline(dbr_version, required_check):
    engine = _engine_returning_dbr_version(dbr_version, pipelines_id="pipeline-123")
    df = Mock()
    df.columns = ["a"]
    with pytest.raises(
        InvalidCheckError,
        match=rf"require Databricks Runtime >= .*but the current version is {re.escape(dbr_version)}",
    ):
        engine.apply_checks(df, [DQRowRule(check_func=required_check, column="a")])


@pytest.mark.parametrize(
    "dbr_version",
    ["dlt:18.3.8-delta-pipelines-photon-dlt-release-dp-20261015-rc0", "dlt:17.1.0-delta-pipelines-photon"],
)
def test_validate_dbr_version_accepts_dlt_prefixed_version_meeting_requirement_in_pipeline(dbr_version):
    # A "dlt:" prefixed runtime that meets the requirement must pass validation inside a pipeline.
    engine = _engine_returning_dbr_version(dbr_version, pipelines_id="pipeline-123")
    engine._validate_dbr_version_requirements([DQRowRule(check_func=_check_requires_dbr_17_1, column="a")])


_VECTOR_MATCH = {"method": "vector_cosine", "min_similarity": 0.9}


class _InputSchemaRead(Exception):
    """Raised by *_df_failing_after_dbr_validation* when *apply_checks* reads the input schema."""


def _df_failing_after_dbr_validation() -> Mock:
    # apply_checks reads the input schema right after the DBR version validation, so this error shows that
    # the validation passed.
    df = Mock()
    df.columns = ["a"]
    df.isStreaming = False
    type(df).dtypes = PropertyMock(side_effect=_InputSchemaRead)
    return df


@pytest.mark.parametrize(
    "rule",
    [
        DQRowRule(
            check_func=check_funcs.is_similar_to,
            column="a",
            check_func_kwargs={"value": [0.1, 0.2], "fuzzy_matching_options": _VECTOR_MATCH},
        ),
        DQRowRule(check_func=check_funcs.is_similar_to, column="a", check_func_args=[[0.1, 0.2], _VECTOR_MATCH]),
        DQDatasetRule(
            check_func=check_funcs.has_fuzzy_match,
            columns=["a"],
            check_func_kwargs={"ref_columns": ["a"], "ref_df_name": "ref", "fuzzy_matching_options": _VECTOR_MATCH},
        ),
        DQDatasetRule(
            check_func=check_funcs.compare_datasets,
            columns=["a"],
            check_func_kwargs={"ref_columns": ["a"], "ref_df_name": "ref", "fuzzy_matching_options": _VECTOR_MATCH},
        ),
    ],
)
@pytest.mark.parametrize("dbr_version", ["18.0", "17.3", "15.4 LTS"])
def test_apply_checks_requires_dbr_18_1_for_vector_fuzzy_matching(rule, dbr_version):
    engine = _engine_returning_dbr_version(dbr_version)
    df = Mock()
    df.columns = ["a"]
    with pytest.raises(InvalidCheckError, match=r"require Databricks Runtime >= 18\.1"):
        engine.apply_checks(df, [rule])


@pytest.mark.parametrize("dbr_version", ["18.1", "18.2.x-photon-scala2.13", "18.x-photon-scala2.13", "19.0"])
def test_validate_dbr_version_accepts_vector_fuzzy_matching_on_dbr_18_1_and_above(dbr_version):
    engine = _engine_returning_dbr_version(dbr_version)
    rule = DQRowRule(
        check_func=check_funcs.is_similar_to,
        column="a",
        check_func_kwargs={"value": [0.1, 0.2], "fuzzy_matching_options": _VECTOR_MATCH},
    )
    with pytest.raises(_InputSchemaRead):
        engine.apply_checks(_df_failing_after_dbr_validation(), [rule])


@pytest.mark.parametrize(
    "rule",
    [
        DQRowRule(
            check_func=check_funcs.is_similar_to,
            column="a",
            check_func_kwargs={"value": "'x'", "fuzzy_matching_options": {"max_distance": 1}},
        ),
        DQDatasetRule(
            check_func=check_funcs.has_fuzzy_match,
            columns=["a"],
            check_func_kwargs={
                "ref_columns": ["a"],
                "ref_df_name": "ref",
                "fuzzy_matching_options": {"max_distance": 1},
            },
        ),
        DQDatasetRule(
            check_func=check_funcs.foreign_key,
            columns=["a"],
            check_func_kwargs={"ref_columns": ["a"], "ref_df_name": "ref"},
        ),
    ],
)
def test_validate_dbr_version_skips_non_vector_fuzzy_matching(rule):
    engine = _engine_with_sql_side_effect(AnalysisException("current_version() not found"))
    with pytest.raises(_InputSchemaRead):
        engine.apply_checks(_df_failing_after_dbr_validation(), [rule])


@pytest.mark.parametrize(
    "dbr_version, pipelines_id",
    [("dlt:18.3.8-delta-pipelines-photon", None), ("other:18.3", None), ("other:18.3", "pipeline-123")],
)
def test_apply_checks_does_not_strip_unexpected_runtime_prefix(dbr_version, pipelines_id):
    # The "dlt:" prefix is only stripped inside a pipeline; any other prefix stays unparseable.
    engine = _engine_returning_dbr_version(dbr_version, pipelines_id=pipelines_id)
    df = Mock()
    df.columns = ["a"]
    with pytest.raises(InvalidCheckError, match="Cannot parse Databricks Runtime version"):
        engine.apply_checks(df, [DQRowRule(check_func=_check_requires_dbr_15, column="a")])


def _observer_core_with_pipeline_conf(pipelines_id: str | None) -> DQEngineCore:
    """Build a DQEngineCore with an observer and a spark whose 'pipelines.id' conf is (un)set."""
    spark_mock = create_autospec(SparkSession)
    spark_mock.conf = Mock()
    spark_mock.conf.get.return_value = pipelines_id  # None => not a pipeline; a value => inside a pipeline
    ws = create_autospec(WorkspaceClient)
    observer = DQMetricsObserver(name="test_observer")
    return DQEngineCore(spark=spark_mock, workspace_client=ws, observer=observer)


def test_apply_checks_skips_observe_in_declarative_pipeline():
    """Inside a Spark Declarative Pipeline, apply_checks returns a bare DataFrame and does not wire observe()."""
    core = _observer_core_with_pipeline_conf("pipeline-123")

    checked_df = Mock()
    checked_df.observe.return_value = Mock()
    df = Mock()
    df.columns = ["id", "name"]
    df.select.return_value = checked_df  # _append_empty_checks builds the checked df via df.select(...)

    result = core.apply_checks(df, [])

    # observe() is inaccessible in a pipeline, so it is skipped: bare DataFrame, no observation, no observe() call.
    assert not isinstance(result, tuple)
    checked_df.observe.assert_not_called()


def test_apply_checks_wires_observe_outside_declarative_pipeline():
    """Outside a Spark Declarative Pipeline, apply_checks wires observe() and returns a (DataFrame, Observation)."""
    core = _observer_core_with_pipeline_conf(None)

    checked_df = Mock()
    checked_df.isStreaming = False
    checked_df.observe.return_value = Mock()
    df = Mock()
    df.columns = ["id", "name"]
    df.select.return_value = checked_df

    result = core.apply_checks(df, [])

    assert isinstance(result, tuple)
    checked_df.observe.assert_called_once()


def test_compute_summary_metrics_raises_without_observer(mock_workspace_client, mock_spark):
    """compute_summary_metrics requires an observer on the engine and raises when none is configured."""
    engine = DQEngine(mock_workspace_client, mock_spark)
    with pytest.raises(InvalidParameterError, match="no observer"):
        engine.compute_summary_metrics(Mock(), checks=[])


def test_compute_summary_metrics_raises_when_result_columns_missing(mock_workspace_client, mock_spark):
    """compute_summary_metrics fails early with a clear error if checked_df lacks the DQX result columns
    (e.g. the caller passed a DataFrame after get_valid / get_invalid dropped _errors / _warnings)."""
    engine = DQEngine(mock_workspace_client, mock_spark, observer=DQMetricsObserver())
    checked_df = Mock()
    checked_df.columns = ["id", "name"]  # no _errors / _warnings columns
    with pytest.raises(InvalidParameterError, match="missing the DQX result column"):
        engine.compute_summary_metrics(checked_df)


@register_rule("dataset")
def _custom_dataset_check(column: str):
    """A custom dataset-level check, which may change the rows of its input."""

    def apply(df):
        return df

    return F.col(column).isNull(), apply


@row_preserving
@register_rule("dataset")
def _row_preserving_custom_dataset_check(column: str):
    """A custom dataset-level check marked as keeping the rows of its input."""

    def apply(df):
        return df.select("*")

    return F.col(column).isNull(), apply


@register_rule("dataset")
def _rows_changing_custom_dataset_check(column: str):
    """An unmarked custom dataset-level check whose result is a new DataFrame."""

    def apply(df):
        return df.select("*")

    return F.col(column).isNull(), apply


_INPUT_DFS_SEEN: list = []


@register_rule("dataset")
def _input_df_recording_check(column: str):
    """A custom dataset-level check that records the input DataFrame it is given."""

    def apply(df, input_df):
        _INPUT_DFS_SEEN.append(input_df)
        return df

    return F.col(column).isNull(), apply


@pytest.mark.parametrize(
    "check, keeps_rows",
    [
        (DQRowRule(criticality="error", check_func=check_funcs.is_not_null, column="a"), True),
        (DQDatasetRule(criticality="error", check_func=check_funcs.is_unique, columns=["a"]), True),
        (
            DQDatasetRule(
                criticality="error",
                check_func=check_funcs.is_aggr_not_greater_than,
                column="a",
                check_func_kwargs={"limit": 1},
            ),
            True,
        ),
        (
            DQDatasetRule(
                criticality="error",
                check_func=check_funcs.compare_datasets,
                columns=["a"],
                check_func_kwargs={"ref_columns": ["a"], "ref_df_name": "ref"},
            ),
            True,
        ),
        (
            DQDatasetRule(
                criticality="error",
                check_func=check_funcs.compare_datasets,
                columns=["a"],
                check_func_kwargs={"ref_columns": ["a"], "ref_df_name": "ref", "check_missing_records": True},
            ),
            False,
        ),
        (
            DQDatasetRule(criticality="error", check_func=geo_check_funcs.are_polygons_mutually_disjoint, column="a"),
            True,
        ),
        (DQDatasetRule(criticality="error", check_func=_custom_dataset_check, column="a"), False),
        (DQDatasetRule(criticality="error", check_func=_row_preserving_custom_dataset_check, column="a"), True),
    ],
)
def test_keeps_input_rows_only_for_row_checks_and_row_preserving_dataset_checks(check, keeps_rows):
    assert engine_module._keeps_input_rows(check) is keeps_rows


@pytest.mark.parametrize(
    "module_name",
    [
        "databricks.labs.dqx.check_funcs",
        "databricks.labs.dqx.geo.check_funcs",
        "databricks.labs.dqx.anomaly.check_funcs",  # needs the optional anomaly dependencies
    ],
)
def test_built_in_dataset_checks_are_row_preserving_unless_known_to_change_rows(module_name: str) -> None:
    """A new built-in dataset check must be marked with @row_preserving, or listed here if it can change rows."""
    module = pytest.importorskip(module_name)
    changes_rows: set[str] = set()  # compare_datasets is row-preserving unless check_missing_records is set
    unmarked = {
        name
        for name, func in vars(module).items()
        if callable(func)
        and getattr(func, "__module__", None) == module.__name__
        and CHECK_FUNC_REGISTRY.get(name) == "dataset"
        and not getattr(func, "dqx_row_preserving", False)
    }
    assert unmarked <= changes_rows


@pytest.mark.parametrize(
    "first_check_func, reads_original_input",
    [(_row_preserving_custom_dataset_check, True), (_rows_changing_custom_dataset_check, False)],
)
def test_dataset_check_reads_original_input_only_after_row_preserving_checks(
    mock_workspace_client, first_check_func, reads_original_input
):
    spark = create_autospec(SparkSession)
    spark.conf = Mock()
    spark.conf.get.return_value = None
    df = create_autospec(engine_module.DataFrame)
    df.columns = ["a"]
    engine = DQEngineCore(mock_workspace_client, spark)
    _INPUT_DFS_SEEN.clear()

    engine.apply_checks(
        df,
        [
            DQDatasetRule(criticality="error", check_func=first_check_func, column="a"),
            DQDatasetRule(criticality="error", check_func=_input_df_recording_check, column="a"),
        ],
    )

    # the first check's result is df.select("*"), so the second check reads it unless the first keeps the rows
    assert _INPUT_DFS_SEEN == [df if reads_original_input else df.select.return_value]


def test_dataset_check_manager_is_built_once(mock_workspace_client, monkeypatch):
    spark = create_autospec(SparkSession)
    spark.conf = Mock()
    spark.conf.get.return_value = None
    df = create_autospec(engine_module.DataFrame)
    df.columns = ["a"]
    df.isStreaming = False
    manager_cls = Mock(wraps=engine_module.DQRuleManager)
    monkeypatch.setattr(engine_module, "DQRuleManager", manager_cls)

    DQEngineCore(mock_workspace_client, spark).apply_checks(
        df, [DQDatasetRule(criticality="error", check_func=check_funcs.is_unique, columns=["a"])]
    )

    assert manager_cls.call_count == 1


def test_skipped_dataset_check_is_logged_once(mock_workspace_client, caplog):
    spark = create_autospec(SparkSession)
    spark.conf = Mock()
    spark.conf.get.return_value = None
    df = create_autospec(engine_module.DataFrame)
    df.columns = ["a"]
    df.select.side_effect = AnalysisException("column not found")  # no check column resolves

    DQEngineCore(mock_workspace_client, spark).apply_checks(
        df, [DQDatasetRule(name="custom", criticality="error", check_func=_custom_dataset_check, column="b")]
    )

    skip_messages = [record.message for record in caplog.records if "Skipping check" in record.message]
    assert len(skip_messages) == 1
    assert "Skipping check 'custom': Check evaluation skipped due to invalid check columns: ['b']" in skip_messages[0]


def _spark_with_case_sensitivity(case_sensitive: str) -> tuple[SparkSession, Mock]:
    conf = Mock()
    conf.get.side_effect = lambda key, default=None: case_sensitive if key == "spark.sql.caseSensitive" else None
    spark = create_autospec(SparkSession)
    spark.conf = conf
    return spark, conf


def _case_sensitivity_reads(conf: Mock) -> int:
    return len([call for call in conf.get.call_args_list if call.args[0] == "spark.sql.caseSensitive"])


def _tags_df() -> engine_module.DataFrame:
    df = create_autospec(engine_module.DataFrame)
    df.columns = ["tags"]
    df.dtypes = [("tags", "array<string>")]
    df.schema = StructType([StructField("tags", ArrayType(StringType()))])
    return df


def test_apply_checks_reads_case_sensitivity_once_for_all_array_path_rules(mock_workspace_client, caplog):
    spark, conf = _spark_with_case_sensitivity("true")
    checks = [
        DQRowRule(name=f"tags_check_{index}", criticality="error", check_func=check_funcs.is_not_null, column="TAGS[*]")
        for index in range(2)
    ]

    with caplog.at_level("WARNING", logger="databricks.labs.dqx.manager"):
        DQEngineCore(mock_workspace_client, spark).apply_checks(_tags_df(), checks)

    # the session resolves names case-sensitively, so the mixed-case path doesn't match the schema
    assert caplog.text.count("Check evaluation skipped due to invalid check columns: ['TAGS[*]']") == 2
    assert _case_sensitivity_reads(conf) == 1


def test_apply_checks_does_not_read_case_sensitivity_without_array_paths(mock_workspace_client):
    spark, conf = _spark_with_case_sensitivity("true")

    DQEngineCore(mock_workspace_client, spark).apply_checks(
        _tags_df(), [DQRowRule(criticality="error", check_func=check_funcs.is_not_null, column="tags")]
    )

    assert _case_sensitivity_reads(conf) == 0


def test_compute_summary_metrics_reads_case_sensitivity_once_for_all_array_path_rules(mock_workspace_client):
    spark, conf = _spark_with_case_sensitivity("false")
    checked_df = _tags_df()
    checked_df.columns = ["tags", "_errors", "_warnings"]
    checked_df.schema = StructType(
        [
            *checked_df.schema.fields,
            StructField("_errors", dq_result_schema),
            StructField("_warnings", dq_result_schema),
        ]
    )
    checks = [
        {
            "name": f"tags_check_{index}",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "tags[*]"}},
        }
        for index in range(2)
    ]

    DQEngine(mock_workspace_client, spark, observer=DQMetricsObserver()).compute_summary_metrics(
        checked_df, checks=checks
    )

    assert _case_sensitivity_reads(conf) == 1
