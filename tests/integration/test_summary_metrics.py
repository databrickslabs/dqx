import json
import logging
import time
from dataclasses import replace
from datetime import datetime

import pytest
import pyspark.sql.functions as F
from pyspark.sql.types import StructType, StructField, IntegerType, StringType
from pyspark.testing.utils import assertDataFrameEqual

from databricks.sdk.errors import NotFound
from databricks.labs.dqx.config import (
    InputConfig,
    OutputConfig,
    ExtraParams,
    RunConfig,
    TableChecksStorageConfig,
)
from databricks.labs.dqx.check_funcs import is_not_null
from databricks.labs.dqx.checks_serializer import deserialize_checks
from databricks.labs.dqx.rule_fingerprint import compute_rule_set_fingerprint_by_metadata
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.metrics_observer import DQMetricsObserver, OBSERVATION_TABLE_SCHEMA
from databricks.labs.dqx.reporting_columns import ColumnArguments
from databricks.labs.dqx.rule import DQRowRule

from tests.constants import TEST_CATALOG
from tests.integration.conftest import EXTRA_PARAMS, RUN_TIME

# Test constants
TEST_SCHEMA = StructType(
    [
        StructField("id", IntegerType(), True),
        StructField("name", StringType(), True),
        StructField("age", IntegerType(), True),
        StructField("salary", IntegerType(), True),
    ]
)
TEST_CHECKS = [
    {
        "name": "id_is_not_null",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
    },
    {
        "name": "name_is_not_null_and_not_empty",
        "criticality": "warn",
        "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "name"}},
    },
]
TEST_CHECKS_RULE_SET_FINGERPRINT = compute_rule_set_fingerprint_by_metadata(TEST_CHECKS)
TEST_OBSERVER_NAME = "test_observer"
# Expected check_metrics JSON value for TEST_CHECKS with standard 4-row test data
# (row 3 has id=None → error, row 4 has name=None → warning)
TEST_CHECKS_RULE_FINGERPRINTS = [rule.rule_fingerprint for rule in deserialize_checks(TEST_CHECKS)]
TEST_CHECK_METRICS = [
    {
        "check_name": "id_is_not_null",
        "rule_fingerprint": TEST_CHECKS_RULE_FINGERPRINTS[0],
        "error_count": 1,
        "warning_count": 0,
        "checked_count": 4,
        "violation_count": 1,
        "violation_rate": 25.0,
    },
    {
        "check_name": "name_is_not_null_and_not_empty",
        "rule_fingerprint": TEST_CHECKS_RULE_FINGERPRINTS[1],
        "error_count": 0,
        "warning_count": 1,
        "checked_count": 4,
        "violation_count": 1,
        "violation_rate": 25.0,
    },
]
TEST_CHECK_METRICS_VALUE = json.dumps(TEST_CHECK_METRICS, separators=(",", ":"))


ENRICHED_CHECKS = [
    {
        "name": "id_is_not_null",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        "user_metadata": {"owner": "data-eng", "team": "ingest"},
    },
    {
        "name": "name_check",
        "criticality": "warn",
        "filter": "age > 26",
        "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "name"}},
    },
    {
        "name": "name_check",
        "criticality": "error",
        "filter": "age < 28",
        "check": {"function": "is_not_null", "arguments": {"column": "name"}},
    },
    {
        "name": "salary_sum_within_limit",
        "criticality": "error",
        "filter": "age > 26",
        "check": {
            "function": "is_aggr_not_greater_than",
            "arguments": {"column": "salary", "aggr_type": "sum", "limit": 100000},
        },
    },
]
ENRICHED_CHECKS_RULE_FINGERPRINTS = [rule.rule_fingerprint for rule in deserialize_checks(ENRICHED_CHECKS)]
ENRICHED_CHECK_METRICS = [
    {
        "check_name": "id_is_not_null",
        "rule_fingerprint": ENRICHED_CHECKS_RULE_FINGERPRINTS[0],
        "error_count": 1,
        "warning_count": 0,
        "checked_count": 4,
        "violation_count": 1,
        "violation_rate": 25.0,
        "user_metadata": {"owner": "data-eng", "team": "ingest"},
    },
    {
        "check_name": "name_check",
        "rule_fingerprint": ENRICHED_CHECKS_RULE_FINGERPRINTS[1],
        "error_count": 0,
        "warning_count": 1,
        "checked_count": 3,
        "violation_count": 1,
        "violation_rate": 33.33,
    },
    {
        "check_name": "name_check",
        "rule_fingerprint": ENRICHED_CHECKS_RULE_FINGERPRINTS[2],
        "error_count": 0,
        "warning_count": 0,
        "checked_count": 1,
        "violation_count": 0,
        "violation_rate": 0.0,
    },
    {
        "check_name": "salary_sum_within_limit",
        "rule_fingerprint": ENRICHED_CHECKS_RULE_FINGERPRINTS[3],
        "error_count": 3,
        "warning_count": 0,
        "checked_count": 3,
        "violation_count": 3,
        "violation_rate": 100.0,
    },
]


def test_observer_custom_column_names(ws, spark):
    """Test that observers have the correct column names when DQEngine is created with custom column names."""
    errors_column = "dq_errors"
    warnings_column = "dq_warnings"
    engine_params = ExtraParams(
        result_column_names={
            ColumnArguments.ERRORS.value: errors_column,
            ColumnArguments.WARNINGS.value: warnings_column,
        },
    )
    observer = DQMetricsObserver(name="test_observer")
    _ = DQEngine(workspace_client=ws, spark=spark, extra_params=engine_params, observer=observer)

    metrics = observer.get_metrics()
    assert f"count(case when {errors_column} is not null then 1 end) as error_row_count" in metrics
    assert f"count(case when {warnings_column} is not null then 1 end) as warning_row_count" in metrics
    assert (
        f"count(case when {errors_column} is null and {warnings_column} is null then 1 end) as valid_row_count"
        in metrics
    )


@pytest.mark.parametrize("apply_checks_method", [DQEngine.apply_checks, DQEngine.apply_checks_by_metadata])
def test_observer_metrics_before_action(ws, spark, apply_checks_method):
    """Test that summary metrics are empty before running a Spark action."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],  # This will trigger an error
            [4, None, 28, 55000],  # This will trigger a warning
        ],
        TEST_SCHEMA,
    )

    if apply_checks_method == DQEngine.apply_checks:
        checks = deserialize_checks(TEST_CHECKS)
        checked_df, observation = dq_engine.apply_checks(test_df, checks)
    elif apply_checks_method == DQEngine.apply_checks_by_metadata:
        checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    # Read metrics BEFORE any action — must be empty.
    assert observation.get == {}
    # Trigger the action so Spark Connect can complete the observation's lifecycle and
    # release server-side state. Leaving the attached DataFrame GC'd without executing
    # it has been observed to destabilize the shared session for subsequent tests.
    checked_df.count()
    assert observation.get == {
        "input_row_count": 4,
        "error_row_count": 1,
        "warning_row_count": 1,
        "valid_row_count": 2,
        "check_metrics": TEST_CHECK_METRICS_VALUE,
    }


@pytest.mark.parametrize("apply_checks_method", [DQEngine.apply_checks, DQEngine.apply_checks_by_metadata])
def test_observer_metrics(ws, spark, apply_checks_method):
    """Test that summary metrics can be accessed after running a Spark action like df.count()."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    if apply_checks_method == DQEngine.apply_checks:
        checks = deserialize_checks(TEST_CHECKS)
        checked_df, observation = dq_engine.apply_checks(test_df, checks)
    elif apply_checks_method == DQEngine.apply_checks_by_metadata:
        checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    checked_df.count()  # Trigger an action to get the metrics
    actual_metrics = observation.get
    assert actual_metrics == {
        "input_row_count": 4,
        "error_row_count": 1,
        "warning_row_count": 1,
        "valid_row_count": 2,
        "check_metrics": TEST_CHECK_METRICS_VALUE,
    }


@pytest.mark.parametrize("apply_checks_method", [DQEngine.apply_checks, DQEngine.apply_checks_by_metadata])
def test_observer_metrics_empty_checks(ws, spark, apply_checks_method):
    """Test that summary metrics can be accessed after running a Spark action like df.count()."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    if apply_checks_method == DQEngine.apply_checks:
        checked_df, observation = dq_engine.apply_checks(test_df, [])
    elif apply_checks_method == DQEngine.apply_checks_by_metadata:
        checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, [])
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    checked_df.count()  # Trigger an action to get the metrics
    expected_metrics = {
        "input_row_count": 4,
        "error_row_count": 0,
        "warning_row_count": 0,
        "valid_row_count": 4,
    }
    actual_metrics = observation.get
    assert actual_metrics == expected_metrics


@pytest.mark.parametrize("apply_checks_method", [DQEngine.apply_checks, DQEngine.apply_checks_by_metadata])
def test_observer_custom_metrics(ws, spark, apply_checks_method):
    """Test that summary metrics can be accessed after running a Spark action like df.count()."""
    custom_metrics = [
        "avg(case when _errors is not null then age else null end) as avg_error_age",
        "sum(case when _warnings is not null then salary else null end) as total_warning_salary",
    ]
    observer = DQMetricsObserver(name="test_observer", custom_metrics=custom_metrics)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    if apply_checks_method == DQEngine.apply_checks:
        checks = deserialize_checks(TEST_CHECKS)
        checked_df, observation = dq_engine.apply_checks(test_df, checks)
    elif apply_checks_method == DQEngine.apply_checks_by_metadata:
        checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    checked_df.count()  # Trigger an action to get the metrics
    actual_metrics = observation.get
    assert actual_metrics == {
        "input_row_count": 4,
        "error_row_count": 1,
        "warning_row_count": 1,
        "valid_row_count": 2,
        "check_metrics": TEST_CHECK_METRICS_VALUE,
        "avg_error_age": 35.0,
        "total_warning_salary": 55000,
    }


def test_save_summary_metrics(ws, spark, make_schema, make_random):
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.metrics_{make_random(6).lower()}"

    observer_name = "test_observer"
    observer = DQMetricsObserver(name=observer_name)

    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)
    checked_df.count()  # Trigger an action to get the metrics

    input_config = InputConfig(location="input_table")
    output_config = OutputConfig(location="output_table")
    quarantine_config = OutputConfig(location="quarantine_table")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")
    checks_location = "checks_location"

    dq_engine.save_summary_metrics(
        observed_metrics=observation.get,
        metrics_config=metrics_config,
        input_config=input_config,
        output_config=output_config,
        quarantine_config=quarantine_config,
        checks_location=checks_location,
    )
    actual_metrics_df = spark.table(metrics_config.location).orderBy("metric_name")

    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )

    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)


def test_save_summary_metrics_custom_metrics_and_params(ws, spark_keep_alive, make_schema, make_random):
    spark = spark_keep_alive.spark
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    metrics_table_name = f"{catalog_name}.{schema_name}.metrics_{make_random(6).lower()}"

    observer_name = "test_observer"
    observer = DQMetricsObserver(
        name=observer_name,
        custom_metrics=[
            "avg(case when dq_errors is not null then age else null end) as avg_error_age",
            "sum(case when dq_warnings is not null then salary else null end) as total_warning_salary",
        ],
    )

    user_metadata = {"key1": "value1", "key2": "value2"}

    extra_params_custom = ExtraParams(
        run_time_overwrite=EXTRA_PARAMS.run_time_overwrite,
        result_column_names={"errors": "dq_errors", "warnings": "dq_warnings"},
        user_metadata=user_metadata,
        run_id_overwrite=EXTRA_PARAMS.run_id_overwrite,
    )

    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=extra_params_custom)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)
    checked_df.count()  # Trigger an action to get the metrics

    input_config = InputConfig(location="input_table")
    output_config = OutputConfig(location="output_table")
    quarantine_config = OutputConfig(location="quarantine_table")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")
    checks_location = "checks_location"

    dq_engine.save_summary_metrics(
        observed_metrics=observation.get,
        metrics_config=metrics_config,
        input_config=input_config,
        output_config=output_config,
        quarantine_config=quarantine_config,
        checks_location=checks_location,
    )

    expected_metrics = [
        {
            "run_id": extra_params_custom.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(extra_params_custom.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": extra_params_custom.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(extra_params_custom.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": extra_params_custom.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(extra_params_custom.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": extra_params_custom.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(extra_params_custom.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": extra_params_custom.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "avg_error_age",
            "metric_value": "35.0",
            "run_time": datetime.fromisoformat(extra_params_custom.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": extra_params_custom.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "total_warning_salary",
            "metric_value": "55000",
            "run_time": datetime.fromisoformat(extra_params_custom.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": extra_params_custom.run_id_overwrite,
            "run_name": observer_name,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(extra_params_custom.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
    ]

    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )
    actual_metrics_df = spark.table(metrics_config.location).orderBy("metric_name")
    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)


def test_save_summary_metrics_with_streaming_and_custom_params(ws, spark, make_schema, make_volume, make_random):
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    volume_name = make_volume(catalog_name=TEST_CATALOG, schema_name=schema_name).name

    input_config = InputConfig(
        location=f"{TEST_CATALOG}.{schema_name}.input_{make_random(6).lower()}", is_streaming=True
    )
    output_config = OutputConfig(
        location=f"{TEST_CATALOG}.{schema_name}.output_{make_random(6).lower()}",
        options={"checkPointLocation": f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/{make_random(6).lower()}"},
        trigger={"availableNow": True},
    )
    quarantine_config = OutputConfig(
        location=f"{TEST_CATALOG}.{schema_name}.quarantine_{make_random(6).lower()}",
        options={"checkPointLocation": f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/{make_random(6).lower()}"},
        trigger={"availableNow": True},
    )
    metrics_config = OutputConfig(
        location=f"{TEST_CATALOG}.{schema_name}.metrics_{make_random(6).lower()}", mode="overwrite"
    )

    user_metadata = {"key1": "value1", "key2": "value2"}
    dq_engine = DQEngine(
        workspace_client=ws,
        spark=spark,
        observer=DQMetricsObserver(
            name=TEST_OBSERVER_NAME,
            custom_metrics=[
                "avg(case when dq_errors is not null then age else null end) as avg_error_age",
                "sum(case when dq_warnings is not null then salary else null end) as total_warning_salary",
            ],
        ),
        extra_params=ExtraParams(
            run_time_overwrite=EXTRA_PARAMS.run_time_overwrite,
            result_column_names={"errors": "dq_errors", "warnings": "dq_warnings"},
            user_metadata=user_metadata,
            run_id_overwrite=EXTRA_PARAMS.run_id_overwrite,
        ),
    )

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )
    test_df.write.mode("overwrite").saveAsTable(input_config.location)

    input_df = spark.readStream.table(input_config.location)
    valid_df, quarantine_df, _ = dq_engine.apply_checks_by_metadata_and_split(input_df, TEST_CHECKS)

    output_query = (
        valid_df.writeStream.format(output_config.format)
        .outputMode(output_config.mode)
        .options(**output_config.options)
        .trigger(**output_config.trigger)
        .toTable(output_config.location)
    )
    quarantine_query = (
        quarantine_df.writeStream.format(quarantine_config.format)
        .outputMode(quarantine_config.mode)
        .options(**quarantine_config.options)
        .trigger(**quarantine_config.trigger)
        .toTable(quarantine_config.location)
    )

    checks_location = "fake_location"
    listener = dq_engine.get_streaming_metrics_listener(
        input_config=input_config,
        output_config=output_config,
        quarantine_config=quarantine_config,
        metrics_config=metrics_config,
        target_query_id=quarantine_query.id,
        checks_location=checks_location,
    )
    spark.streams.addListener(listener)

    output_query.awaitTermination()
    quarantine_query.awaitTermination()
    time.sleep(30)

    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": TEST_OBSERVER_NAME,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": TEST_OBSERVER_NAME,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": TEST_OBSERVER_NAME,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": TEST_OBSERVER_NAME,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": TEST_OBSERVER_NAME,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "avg_error_age",
            "metric_value": "35.0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": TEST_OBSERVER_NAME,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "total_warning_salary",
            "metric_value": "55000",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": TEST_OBSERVER_NAME,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": None,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
    ]

    expected_metrics_df = (
        spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).drop("run_time").orderBy("metric_name")
    )
    actual_metrics_df = spark.table(metrics_config.location).drop("run_time").orderBy("metric_name")
    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_observer_metrics_output_with_empty_checks(
    skip_if_classic_compute, apply_checks_method, spark, ws, make_schema, make_random
):
    # NOTE: This test is skipped during the 'integration' workflow. Data quality summary metrics are not supported on classic compute in Dedicated access mode for DBR versions < 17.
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    input_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    output_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"

    custom_metrics = [
        "avg(case when _errors is not null then age else null end) as avg_error_age",
        "sum(case when _warnings is not null then salary else null end) as total_warning_salary",
    ]
    observer = DQMetricsObserver(name="test_observer", custom_metrics=custom_metrics)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    test_df.write.saveAsTable(input_table_name)
    input_config = InputConfig(location=input_table_name)
    output_config = OutputConfig(location=output_table_name, mode="overwrite")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        dq_engine.apply_checks_and_save_in_table(
            checks=[], input_config=input_config, output_config=output_config, metrics_config=metrics_config
        )
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_save_in_table:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=[], input_config=input_config, output_config=output_config, metrics_config=metrics_config
        )
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "error_row_count",
            "metric_value": "0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "warning_row_count",
            "metric_value": "0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "valid_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "avg_error_age",
            "metric_value": None,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "total_warning_salary",
            "metric_value": None,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )
    actual_metrics_df = spark.table(metrics_table_name).orderBy("metric_name")

    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert (
        spark.table(output_config.location).count() == 4
    ), f"Output table {output_config.location} has {spark.table(output_config.location).count()} rows"


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_observer_metrics_output_with_quarantine_with_empty_checks(
    skip_if_classic_compute, apply_checks_method, spark, ws, make_schema, make_random
):
    # NOTE: This test is skipped during the 'integration' workflow. Data quality summary metrics are not supported on classic compute in Dedicated access mode for DBR versions < 17.
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    input_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    output_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    quarantine_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"

    custom_metrics = [
        "avg(case when _errors is not null then age else null end) as avg_error_age",
        "sum(case when _warnings is not null then salary else null end) as total_warning_salary",
    ]
    observer = DQMetricsObserver(name="test_observer", custom_metrics=custom_metrics)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    test_df.write.saveAsTable(input_table_name)
    input_config = InputConfig(location=input_table_name)
    output_config = OutputConfig(location=output_table_name, mode="overwrite")
    quarantine_config = OutputConfig(location=quarantine_table_name, mode="overwrite")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        dq_engine.apply_checks_and_save_in_table(
            checks=[],
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
        )
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_save_in_table:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=[],
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
        )
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "error_row_count",
            "metric_value": "0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "warning_row_count",
            "metric_value": "0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "valid_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "avg_error_age",
            "metric_value": None,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "total_warning_salary",
            "metric_value": None,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )
    actual_metrics_df = spark.table(metrics_table_name).orderBy("metric_name")

    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert spark.table(output_config.location).count() == 4
    assert spark.table(quarantine_config.location).count() == 0


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_observer_metrics_output(skip_if_classic_compute, apply_checks_method, spark, ws, make_schema, make_random):
    # NOTE: This test is skipped during the 'integration' workflow. Data quality summary metrics are not supported on classic compute in Dedicated access mode for DBR versions < 17.
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    input_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    output_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"

    custom_metrics = [
        "avg(case when _errors is not null then age else null end) as avg_error_age",
        "sum(case when _warnings is not null then salary else null end) as total_warning_salary",
    ]
    observer = DQMetricsObserver(name="test_observer", custom_metrics=custom_metrics)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    test_df.write.saveAsTable(input_table_name)
    input_config = InputConfig(location=input_table_name)
    output_config = OutputConfig(location=output_table_name, mode="overwrite")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")
    checks_location = "fake.yml"

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        checks = deserialize_checks(TEST_CHECKS)
        dq_engine.apply_checks_and_save_in_table(
            checks=checks,
            input_config=input_config,
            output_config=output_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_save_in_table:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=TEST_CHECKS,
            input_config=input_config,
            output_config=output_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "avg_error_age",
            "metric_value": "35.0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "total_warning_salary",
            "metric_value": "55000",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )
    actual_metrics_df = spark.table(metrics_table_name).orderBy("metric_name")

    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert (
        spark.table(output_config.location).count() == 4
    ), f"Output table {output_config.location} has {spark.table(output_config.location).count()} rows"


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_observer_metrics_output_with_quarantine(
    skip_if_classic_compute, apply_checks_method, spark, ws, make_schema, make_random
):
    # NOTE: This test is skipped during the 'integration' workflow. Data quality summary metrics are not supported on classic compute in Dedicated access mode for DBR versions < 17.
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    input_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    output_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    quarantine_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    custom_metrics = [
        "avg(case when _errors is not null then age else null end) as avg_error_age",
        "sum(case when _warnings is not null then salary else null end) as total_warning_salary",
    ]
    observer = DQMetricsObserver(name="test_observer", custom_metrics=custom_metrics)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    test_df.write.saveAsTable(input_table_name)
    input_config = InputConfig(location=input_table_name)
    output_config = OutputConfig(location=output_table_name, mode="overwrite")
    quarantine_config = OutputConfig(location=quarantine_table_name, mode="overwrite")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")
    checks_location = "fake.yml"

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        checks = deserialize_checks(TEST_CHECKS)
        dq_engine.apply_checks_and_save_in_table(
            checks=checks,
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_save_in_table:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=TEST_CHECKS,
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "avg_error_age",
            "metric_value": "35.0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "total_warning_salary",
            "metric_value": "55000",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )
    actual_metrics_df = spark.table(metrics_table_name).orderBy("metric_name")
    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert (
        spark.table(output_config.location).count() == 3
    ), f"Output table {output_config.location} has {spark.table(output_config.location).count()} rows"
    assert (
        spark.table(quarantine_config.location).count() == 2
    ), f"Quarantine table {quarantine_config.location} has {spark.table(quarantine_config.location).count()} rows"


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_observer_metrics_output_with_quarantine_only(
    skip_if_classic_compute, apply_checks_method, spark, ws, make_schema, make_random
):
    # NOTE: This test is skipped during the 'integration' workflow. Data quality summary metrics are not supported on classic compute in Dedicated access mode for DBR versions < 17.
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    input_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    quarantine_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    custom_metrics = [
        "avg(case when _errors is not null then age else null end) as avg_error_age",
        "sum(case when _warnings is not null then salary else null end) as total_warning_salary",
    ]
    observer = DQMetricsObserver(name="test_observer", custom_metrics=custom_metrics)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    test_df.write.saveAsTable(input_table_name)
    input_config = InputConfig(location=input_table_name)
    quarantine_config = OutputConfig(location=quarantine_table_name, mode="overwrite")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")
    checks_location = "fake.yml"

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        checks = deserialize_checks(TEST_CHECKS)
        dq_engine.apply_checks_and_save_in_table(
            checks=checks,
            input_config=input_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_save_in_table:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=TEST_CHECKS,
            input_config=input_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": None,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": None,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": None,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": None,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": None,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "avg_error_age",
            "metric_value": "35.0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": None,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "total_warning_salary",
            "metric_value": "55000",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_observer",
            "input_location": input_table_name,
            "output_location": None,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )
    actual_metrics_df = spark.table(metrics_table_name).orderBy("metric_name")
    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert (
        spark.table(quarantine_config.location).count() == 2
    ), f"Quarantine table {quarantine_config.location} has {spark.table(quarantine_config.location).count()} rows"


def test_observer_metrics_workflow_with_quarantine_only(skip_if_classic_compute, spark, ws, make_schema, make_random):
    # NOTE: This test is skipped during the 'integration' workflow. Data quality summary metrics are not supported on classic compute in Dedicated access mode for DBR versions < 17.
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    input_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    quarantine_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    checks_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )
    test_df.write.saveAsTable(input_table_name)

    dq_engine.save_checks(TEST_CHECKS, config=TableChecksStorageConfig(location=checks_table_name))

    run_config = RunConfig(
        input_config=InputConfig(location=input_table_name),
        quarantine_config=OutputConfig(location=quarantine_table_name, mode="overwrite"),
        metrics_config=OutputConfig(location=metrics_table_name, mode="overwrite"),
        checks_location=checks_table_name,
    )
    dq_engine.apply_checks_and_save_in_tables(run_configs=[run_config])

    metric_names = {row["metric_name"] for row in spark.table(metrics_table_name).collect()}
    assert metric_names == {
        "input_row_count",
        "error_row_count",
        "warning_row_count",
        "valid_row_count",
        "check_metrics",
    }

    output_locations = {row["output_location"] for row in spark.table(metrics_table_name).collect()}
    assert output_locations == {None}

    quarantine_locations = {row["quarantine_location"] for row in spark.table(metrics_table_name).collect()}
    assert quarantine_locations == {quarantine_table_name}

    assert (
        spark.table(quarantine_table_name).count() == 2
    ), f"Quarantine table {quarantine_table_name} has {spark.table(quarantine_table_name).count()} rows"


def test_observer_metrics_workflow_metrics_only(skip_if_classic_compute, spark, ws, make_schema, make_random):
    # NOTE: This test is skipped during the 'integration' workflow. Data quality summary metrics are not supported on classic compute in Dedicated access mode for DBR versions < 17.
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    input_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    checks_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )
    test_df.write.saveAsTable(input_table_name)

    dq_engine.save_checks(TEST_CHECKS, config=TableChecksStorageConfig(location=checks_table_name))

    run_config = RunConfig(
        input_config=InputConfig(location=input_table_name),
        metrics_config=OutputConfig(location=metrics_table_name, mode="overwrite"),
        checks_location=checks_table_name,
    )
    dq_engine.apply_checks_and_save_in_tables(run_configs=[run_config])

    metrics_rows = spark.table(metrics_table_name).collect()
    metric_names = {row["metric_name"] for row in metrics_rows}
    assert metric_names == {
        "input_row_count",
        "error_row_count",
        "warning_row_count",
        "valid_row_count",
        "check_metrics",
    }

    output_locations = {row["output_location"] for row in metrics_rows}
    assert output_locations == {None}

    quarantine_locations = {row["quarantine_location"] for row in metrics_rows}
    assert quarantine_locations == {None}


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_split, DQEngine.apply_checks_by_metadata_and_split],
)
def test_save_results_in_table_batch_with_metrics(
    skip_if_classic_compute, apply_checks_method, spark, ws, make_schema, make_random
):
    # NOTE: This test is skipped during the 'integration' workflow. Data quality summary metrics are not supported on classic compute in Dedicated access mode for DBR versions < 17.
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    output_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    quarantine_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_save_batch_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],  # This will trigger an error
            [4, None, 28, 55000],  # This will trigger a warning
        ],
        TEST_SCHEMA,
    )

    if apply_checks_method == DQEngine.apply_checks_and_split:
        checks = deserialize_checks(TEST_CHECKS)
        output_df, quarantine_df, observation = dq_engine.apply_checks_and_split(test_df, checks)
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_split:
        output_df, quarantine_df, observation = dq_engine.apply_checks_by_metadata_and_split(test_df, TEST_CHECKS)
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    output_config = OutputConfig(location=output_table_name)
    quarantine_config = OutputConfig(location=quarantine_table_name, mode="overwrite")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")

    dq_engine.save_results_in_table(
        output_df=output_df,
        quarantine_df=quarantine_df,
        observation=observation,
        output_config=output_config,
        quarantine_config=quarantine_config,
        metrics_config=metrics_config,
        rule_set_fingerprint=TEST_CHECKS_RULE_SET_FINGERPRINT,
    )

    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )
    actual_metrics_df = spark.table(metrics_table_name).orderBy("metric_name")
    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert (
        spark.table(output_config.location).count() == 3
    ), f"Output table {output_config.location} has {spark.table(output_config.location).count()} rows"
    assert (
        spark.table(quarantine_config.location).count() == 2
    ), f"Quarantine table {quarantine_config.location} has {spark.table(quarantine_config.location).count()} rows"


def test_save_results_in_table_batch_metrics_only(skip_if_classic_compute, spark, ws, make_schema, make_random):
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_save_batch_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)
    checked_df.count()

    dq_engine.save_results_in_table(
        observation=observation,
        metrics_config=OutputConfig(location=metrics_table_name, mode="overwrite"),
        rule_set_fingerprint=TEST_CHECKS_RULE_SET_FINGERPRINT,
    )

    metrics_rows = spark.table(metrics_table_name).collect()
    metric_names = {row["metric_name"] for row in metrics_rows}
    assert metric_names == {
        "input_row_count",
        "error_row_count",
        "warning_row_count",
        "valid_row_count",
        "check_metrics",
    }

    output_locations = {row["output_location"] for row in metrics_rows}
    assert output_locations == {None}

    quarantine_locations = {row["quarantine_location"] for row in metrics_rows}
    assert quarantine_locations == {None}


@pytest.mark.usefixtures("skip_if_classic_compute")
def test_save_results_in_table_batch_metrics_only_without_observer(spark, ws, make_schema, make_random, caplog):
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_save_batch_observer")
    observed_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    checked_df, observation = observed_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)
    checked_df.count()

    save_engine = DQEngine(workspace_client=ws, spark=spark, extra_params=EXTRA_PARAMS)
    with caplog.at_level(logging.INFO, logger="databricks.labs.dqx.engine"):
        save_engine.save_results_in_table(
            observation=observation,
            metrics_config=OutputConfig(location=metrics_table_name, mode="overwrite"),
            rule_set_fingerprint=TEST_CHECKS_RULE_SET_FINGERPRINT,
        )

    metrics_rows = spark.table(metrics_table_name).collect()
    metric_names = {row["metric_name"] for row in metrics_rows}
    assert metric_names == {
        "input_row_count",
        "error_row_count",
        "warning_row_count",
        "valid_row_count",
        "check_metrics",
    }
    rule_set_fingerprints = {row["rule_set_fingerprint"] for row in metrics_rows}
    assert rule_set_fingerprints == {TEST_CHECKS_RULE_SET_FINGERPRINT}
    # The saving engine has no observer, so run_name is null (not a fabricated default observer name)
    # and an info log makes the null run_name visible to the user.
    assert {row["run_name"] for row in metrics_rows} == {None}
    assert "No observer configured on this engine; run_name will be null" in caplog.text


def test_save_results_in_table_batch_with_rule_set_fingerprint(
    skip_if_classic_compute, spark, ws, make_schema, make_random
):
    """Verify that rule_set_fingerprint passed to save_results_in_table is written to the metrics table."""
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    output_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    quarantine_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_save_batch_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    output_df, quarantine_df, observation = dq_engine.apply_checks_by_metadata_and_split(test_df, TEST_CHECKS)

    output_config = OutputConfig(location=output_table_name)
    quarantine_config = OutputConfig(location=quarantine_table_name, mode="overwrite")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")

    rule_set_fingerprint = "abc123def456789012345678901234567890123456789012345678901234abcd"

    dq_engine.save_results_in_table(
        output_df=output_df,
        quarantine_df=quarantine_df,
        observation=observation,
        output_config=output_config,
        quarantine_config=quarantine_config,
        metrics_config=metrics_config,
        rule_set_fingerprint=rule_set_fingerprint,
    )

    actual_metrics_df = spark.table(metrics_table_name)
    actual_fingerprints = actual_metrics_df.select("rule_set_fingerprint").distinct().collect()
    assert len(actual_fingerprints) == 1
    assert actual_fingerprints[0]["rule_set_fingerprint"] == rule_set_fingerprint


def test_save_summary_metrics_with_rule_set_fingerprint(ws, spark, make_schema, make_random):
    """Verify that rule_set_fingerprint passed to save_summary_metrics is written to the metrics table."""
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.metrics_{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [[1, "Alice", 30, 50000], [2, "Bob", 25, 45000]],
        TEST_SCHEMA,
    )
    checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)
    checked_df.count()

    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")
    rule_set_fingerprint = "fingerprint_sha256_64chars_xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"

    dq_engine.save_summary_metrics(
        observed_metrics=observation.get,
        metrics_config=metrics_config,
        rule_set_fingerprint=rule_set_fingerprint,
    )

    actual_metrics_df = spark.table(metrics_table_name)
    actual_fingerprints = actual_metrics_df.select("rule_set_fingerprint").distinct().collect()
    assert len(actual_fingerprints) == 1
    assert actual_fingerprints[0]["rule_set_fingerprint"] == rule_set_fingerprint


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_apply_checks_and_save_in_table_writes_rule_set_fingerprint(
    skip_if_classic_compute, apply_checks_method, spark, ws, make_schema, make_random
):
    """Verify that apply_checks_and_save_in_table / apply_checks_by_metadata_and_save_in_table write non-null rule_set_fingerprint."""
    catalog_name = TEST_CATALOG
    schema_name = make_schema(catalog_name=catalog_name).name
    input_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    output_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{catalog_name}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )
    test_df.write.saveAsTable(input_table_name)

    input_config = InputConfig(location=input_table_name)
    output_config = OutputConfig(location=output_table_name, mode="overwrite")
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")

    expected_fingerprint = compute_rule_set_fingerprint_by_metadata(TEST_CHECKS)

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        checks = deserialize_checks(TEST_CHECKS)
        dq_engine.apply_checks_and_save_in_table(
            checks=checks,
            input_config=input_config,
            output_config=output_config,
            metrics_config=metrics_config,
        )
    else:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=TEST_CHECKS,
            input_config=input_config,
            output_config=output_config,
            metrics_config=metrics_config,
        )

    actual_metrics_df = spark.table(metrics_table_name)
    actual_fingerprints = actual_metrics_df.select("rule_set_fingerprint").distinct().collect()
    assert len(actual_fingerprints) == 1
    assert actual_fingerprints[0]["rule_set_fingerprint"] is not None
    assert actual_fingerprints[0]["rule_set_fingerprint"] == expected_fingerprint


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_apply_checks_and_save_in_table_metrics_only(
    skip_if_classic_compute, apply_checks_method, spark, ws, make_schema, make_random
):
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    input_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    output_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    quarantine_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )
    test_df.write.saveAsTable(input_table_name)

    input_config = InputConfig(location=input_table_name)
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        checks = deserialize_checks(TEST_CHECKS)
        dq_engine.apply_checks_and_save_in_table(
            checks=checks,
            input_config=input_config,
            metrics_config=metrics_config,
        )
    else:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=TEST_CHECKS,
            input_config=input_config,
            metrics_config=metrics_config,
        )

    metrics_rows = spark.table(metrics_table_name).collect()
    metric_names = {row["metric_name"] for row in metrics_rows}
    assert metric_names == {
        "input_row_count",
        "error_row_count",
        "warning_row_count",
        "valid_row_count",
        "check_metrics",
    }

    input_locations = {row["input_location"] for row in metrics_rows}
    assert input_locations == {input_table_name}

    output_locations = {row["output_location"] for row in metrics_rows}
    assert output_locations == {None}

    quarantine_locations = {row["quarantine_location"] for row in metrics_rows}
    assert quarantine_locations == {None}

    with pytest.raises(NotFound):
        ws.tables.get(full_name=output_table_name)

    with pytest.raises(NotFound):
        ws.tables.get(full_name=quarantine_table_name)


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_split, DQEngine.apply_checks_by_metadata_and_split],
)
def test_save_results_in_table_streaming_with_metrics(
    skip_if_classic_compute, apply_checks_method, spark, ws, make_schema, make_volume, make_random
):
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    volume_name = make_volume(catalog_name=TEST_CATALOG, schema_name=schema_name).name

    input_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name="test_save_batch_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    input_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],  # This will trigger an error
            [4, None, 28, 55000],  # This will trigger a warning
        ],
        TEST_SCHEMA,
    )
    input_df.write.format("delta").saveAsTable(input_table_name)
    test_df = spark.readStream.table(input_table_name)

    if apply_checks_method == DQEngine.apply_checks_and_split:
        checks = deserialize_checks(TEST_CHECKS)
        output_df, quarantine_df, _ = dq_engine.apply_checks_and_split(test_df, checks)
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_split:
        output_df, quarantine_df, _ = dq_engine.apply_checks_by_metadata_and_split(test_df, TEST_CHECKS)
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    output_config = OutputConfig(
        location=f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}",
        options={"checkPointLocation": f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/{make_random(6).lower()}"},
        trigger={"availableNow": True},
    )
    quarantine_config = OutputConfig(
        location=f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}",
        options={
            "checkPointLocation": f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/quarantine_{make_random(6).lower()}"
        },
        trigger={"availableNow": True},
    )
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")

    dq_engine.save_results_in_table(
        output_df=output_df,
        quarantine_df=quarantine_df,
        output_config=output_config,
        quarantine_config=quarantine_config,
        metrics_config=metrics_config,
        rule_set_fingerprint=TEST_CHECKS_RULE_SET_FINGERPRINT,
    )

    time.sleep(30)
    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_save_batch_observer",
            "input_location": None,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": None,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = (
        spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).drop("run_time").orderBy("metric_name")
    )
    actual_metrics_df = spark.table(metrics_table_name).drop("run_time").orderBy("metric_name")
    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert (
        spark.table(output_config.location).count() == 3
    ), f"Output table {output_config.location} has {spark.table(output_config.location).count()} rows"
    assert (
        spark.table(quarantine_config.location).count() == 2
    ), f"Quarantine table {quarantine_config.location} has {spark.table(quarantine_config.location).count()} rows"


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_streaming_observer_metrics_output(apply_checks_method, spark, ws, make_schema, make_volume, make_random):
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    volume_name = make_volume(catalog_name=TEST_CATALOG, schema_name=schema_name).name

    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    checkpoint_location = f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/{make_random(6).lower()}"

    dq_engine = DQEngine(
        workspace_client=ws,
        spark=spark,
        observer=DQMetricsObserver(
            name="test_streaming_observer",
            custom_metrics=[
                "avg(case when _errors is not null then age else null end) as avg_error_age",
                "sum(case when _warnings is not null then salary else null end) as total_warning_salary",
            ],
        ),
        extra_params=EXTRA_PARAMS,
    )

    input_config = InputConfig(location=f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}", is_streaming=True)
    output_config = OutputConfig(
        location=f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}",
        options={"checkPointLocation": checkpoint_location},
        trigger={"availableNow": True},
    )
    metrics_config = OutputConfig(location=metrics_table_name)
    checks_location = "fake.yml"

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    test_df.write.mode("overwrite").saveAsTable(input_config.location)

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        checks = deserialize_checks(TEST_CHECKS)
        dq_engine.apply_checks_and_save_in_table(
            checks=checks,
            input_config=input_config,
            output_config=output_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_save_in_table:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=TEST_CHECKS,
            input_config=input_config,
            output_config=output_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    time.sleep(30)

    actual_metrics_df = spark.table(metrics_table_name).orderBy("metric_name")
    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "avg_error_age",
            "metric_value": "35.0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "total_warning_salary",
            "metric_value": "55000",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": None,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )

    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert (
        spark.table(output_config.location).count() == 4
    ), f"Output table {output_config.location} has {spark.table(output_config.location).count()} rows"


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_streaming_observer_metrics_output_and_quarantine(
    apply_checks_method, spark, ws, make_schema, make_volume, make_random
):
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    volume_name = make_volume(catalog_name=TEST_CATALOG, schema_name=schema_name).name

    input_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    output_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    quarantine_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(
        name="test_streaming_observer_with_quarantine",
        custom_metrics=[
            "avg(case when _errors is not null then age else null end) as avg_error_age",
            "sum(case when _warnings is not null then salary else null end) as total_warning_salary",
        ],
    )
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    test_df.write.saveAsTable(input_table_name)
    input_config = InputConfig(location=input_table_name, is_streaming=True)
    output_config = OutputConfig(
        location=output_table_name,
        options={"checkPointLocation": f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/{make_random(6).lower()}"},
        trigger={"availableNow": True},
    )
    quarantine_config = OutputConfig(
        location=quarantine_table_name,
        options={"checkPointLocation": f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/{make_random(6).lower()}"},
        trigger={"availableNow": True},
    )
    metrics_config = OutputConfig(location=metrics_table_name)
    checks_location = "fake.yml"

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        checks = deserialize_checks(TEST_CHECKS)
        dq_engine.apply_checks_and_save_in_table(
            checks=checks,
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_save_in_table:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=TEST_CHECKS,
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
            checks_location=checks_location,
        )
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    time.sleep(30)
    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer_with_quarantine",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer_with_quarantine",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "error_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer_with_quarantine",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "warning_row_count",
            "metric_value": "1",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer_with_quarantine",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "valid_row_count",
            "metric_value": "2",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer_with_quarantine",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "avg_error_age",
            "metric_value": "35.0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer_with_quarantine",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "total_warning_salary",
            "metric_value": "55000",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer_with_quarantine",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": "check_metrics",
            "metric_value": TEST_CHECK_METRICS_VALUE,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = (
        spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).drop("run_time").orderBy("metric_name")
    )
    actual_metrics_df = spark.table(metrics_table_name).drop("run_time").orderBy("metric_name")
    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert (
        spark.table(output_config.location).count() == 3
    ), f"Output table {output_config.location} has {spark.table(output_config.location).count()} rows"
    assert (
        spark.table(quarantine_config.location).count() == 2
    ), f"Quarantine table {quarantine_config.location} has {spark.table(quarantine_config.location).count()} rows"


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_streaming_observer_metrics_output_with_empty_checks(
    apply_checks_method, spark, ws, make_schema, make_volume, make_random
):
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    volume_name = make_volume(catalog_name=TEST_CATALOG, schema_name=schema_name).name

    input_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    output_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    dq_engine = DQEngine(
        workspace_client=ws,
        spark=spark,
        observer=DQMetricsObserver(
            name="test_streaming_observer",
            custom_metrics=[
                "avg(case when _errors is not null then age else null end) as avg_error_age",
                "sum(case when _warnings is not null then salary else null end) as total_warning_salary",
            ],
        ),
        extra_params=EXTRA_PARAMS,
    )

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    test_df.write.saveAsTable(input_table_name)
    input_config = InputConfig(location=input_table_name, is_streaming=True)
    output_config = OutputConfig(
        location=output_table_name,
        options={"checkPointLocation": f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/{make_random(6).lower()}"},
        trigger={"availableNow": True},
    )
    metrics_config = OutputConfig(location=metrics_table_name)

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        dq_engine.apply_checks_and_save_in_table(
            checks=[], input_config=input_config, output_config=output_config, metrics_config=metrics_config
        )
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_save_in_table:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=[], input_config=input_config, output_config=output_config, metrics_config=metrics_config
        )
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    time.sleep(30)
    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "error_row_count",
            "metric_value": "0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "warning_row_count",
            "metric_value": "0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "valid_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "avg_error_age",
            "metric_value": None,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": None,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "total_warning_salary",
            "metric_value": None,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        },
    ]

    expected_metrics_df = (
        spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).drop("run_time").orderBy("metric_name")
    )
    actual_metrics_df = spark.table(metrics_table_name).drop("run_time").orderBy("metric_name")
    assertDataFrameEqual(expected_metrics_df, actual_metrics_df)
    assert (
        spark.table(output_config.location).count() == 4
    ), f"Output table {output_config.location} has {spark.table(output_config.location).count()} rows"


@pytest.mark.parametrize(
    "apply_checks_method",
    [DQEngine.apply_checks_and_save_in_table, DQEngine.apply_checks_by_metadata_and_save_in_table],
)
def test_streaming_observer_metrics_output_and_quarantine_with_empty_checks(
    apply_checks_method, spark_keep_alive, ws, make_schema, make_volume, make_random
):
    spark = spark_keep_alive.spark
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    volume_name = make_volume(catalog_name=TEST_CATALOG, schema_name=schema_name).name

    input_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    output_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    quarantine_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"
    metrics_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(
        name="test_streaming_observer",
        custom_metrics=[
            "avg(case when dq_errors is not null then age else null end) as avg_error_age",
            "sum(case when dq_warnings is not null then salary else null end) as total_warning_salary",
        ],
    )
    user_metadata = {"key1": "value1", "key2": "value2"}
    extra_params_custom = ExtraParams(
        run_time_overwrite=EXTRA_PARAMS.run_time_overwrite,
        result_column_names={"errors": "dq_errors", "warnings": "dq_warnings"},
        user_metadata=user_metadata,
        run_id_overwrite=EXTRA_PARAMS.run_id_overwrite,
    )
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=extra_params_custom)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    test_df.write.saveAsTable(input_table_name)
    input_config = InputConfig(location=input_table_name, is_streaming=True)
    output_config = OutputConfig(
        location=output_table_name,
        options={"checkPointLocation": f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/{make_random(6).lower()}"},
        trigger={"availableNow": True},
    )
    quarantine_config = OutputConfig(
        location=quarantine_table_name,
        options={"checkPointLocation": f"/Volumes/{TEST_CATALOG}/{schema_name}/{volume_name}/{make_random(6).lower()}"},
        trigger={"availableNow": True},
    )
    metrics_config = OutputConfig(location=metrics_table_name, mode="overwrite")

    if apply_checks_method == DQEngine.apply_checks_and_save_in_table:
        dq_engine.apply_checks_and_save_in_table(
            checks=[],
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
        )
    elif apply_checks_method == DQEngine.apply_checks_by_metadata_and_save_in_table:
        dq_engine.apply_checks_by_metadata_and_save_in_table(
            checks=[],
            input_config=input_config,
            output_config=output_config,
            quarantine_config=quarantine_config,
            metrics_config=metrics_config,
        )
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    time.sleep(30)
    expected_metrics = [
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "input_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "error_row_count",
            "metric_value": "0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "warning_row_count",
            "metric_value": "0",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "valid_row_count",
            "metric_value": "4",
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "avg_error_age",
            "metric_value": None,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
        {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": "test_streaming_observer",
            "input_location": input_table_name,
            "output_location": output_table_name,
            "quarantine_location": quarantine_table_name,
            "checks_location": None,
            "rule_set_fingerprint": None,
            "metric_name": "total_warning_salary",
            "metric_value": None,
            "run_time": datetime.fromisoformat(EXTRA_PARAMS.run_time_overwrite),
            "error_column_name": "dq_errors",
            "warning_column_name": "dq_warnings",
            "user_metadata": user_metadata,
        },
    ]

    assertDataFrameEqual(
        spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA)
        .drop("run_time")
        .orderBy("metric_name"),
        spark.table(metrics_table_name).drop("run_time").orderBy("metric_name"),
    )
    assert (
        spark.table(output_config.location).count() == 4
    ), f"Output table {output_config.location} has {spark.table(output_config.location).count()} rows"
    assert (
        spark.table(quarantine_config.location).count() == 0
    ), f"Quarantine table {quarantine_config.location} has {spark.table(quarantine_config.location).count()} rows"


@pytest.mark.parametrize("apply_checks_method", [DQEngine.apply_checks, DQEngine.apply_checks_by_metadata])
def test_observer_check_metrics(ws, spark, apply_checks_method):
    """Test that per-check metrics are included as a compact JSON check_metrics value."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    if apply_checks_method == DQEngine.apply_checks:
        checks = deserialize_checks(TEST_CHECKS)
        checked_df, observation = dq_engine.apply_checks(test_df, checks)
    elif apply_checks_method == DQEngine.apply_checks_by_metadata:
        checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    checked_df.count()  # Trigger an action to get the metrics
    actual_metrics = observation.get

    # Default metrics
    assert actual_metrics["input_row_count"] == 4
    assert actual_metrics["error_row_count"] == 1
    assert actual_metrics["warning_row_count"] == 1
    assert actual_metrics["valid_row_count"] == 2

    # Per-check metrics as compact JSON
    check_metrics = json.loads(actual_metrics["check_metrics"])
    assert check_metrics == TEST_CHECK_METRICS


@pytest.mark.parametrize(
    "check_name",
    [
        "plain_name",
        "it's_valid",
        'he said "hi"',
        r"back\slash",
        "mixed \"q\" and \\ and 's",
    ],
)
def test_observer_check_metrics_name_round_trip(ws, spark, check_name):
    """Test that check names survive the SQL literal round-trip into check_metrics.

    ``check_metrics`` is assembled as a SQL string expression, so the check name is embedded
    JSON-encoded in a single-quoted literal. Spark's parser honours backslash escapes there, which
    broke two name shapes:

      * a single quote was dropped (``it's_valid`` reported as ``its_valid``) because ANSI ''
        doubling is not honoured in this mode;
      * a double quote produced malformed JSON, because the backslash json.dumps adds was consumed
        by the parser, so json.loads on the metric raised.
    """
    checks = [
        {
            "name": check_name,
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        }
    ]

    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame([[1, "Alice", 30, 50000], [None, "Charlie", 35, 60000]], TEST_SCHEMA)
    checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, checks)
    checked_df.count()  # Trigger an action to get the metrics

    # json.loads must not raise, and the name must come back byte-for-byte.
    check_metrics = json.loads(observation.get["check_metrics"])
    assert check_metrics == [
        {
            "check_name": check_name,
            "rule_fingerprint": deserialize_checks(checks)[0].rule_fingerprint,
            "error_count": 1,
            "warning_count": 0,
            "checked_count": 2,
            "violation_count": 1,
            "violation_rate": 50.0,
        }
    ]


@pytest.mark.parametrize("apply_checks_method", [DQEngine.apply_checks, DQEngine.apply_checks_by_metadata])
def test_observer_check_metrics_with_auto_derived_names(ws, spark, apply_checks_method):
    """Test that check_metrics uses the correct auto-derived name when check.name is not provided."""
    checks_without_names = [
        {
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        },
        {
            "criticality": "warn",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "name"}},
        },
    ]

    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    if apply_checks_method == DQEngine.apply_checks:
        checks = deserialize_checks(checks_without_names)
        checked_df, observation = dq_engine.apply_checks(test_df, checks)
    elif apply_checks_method == DQEngine.apply_checks_by_metadata:
        checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, checks_without_names)
    else:
        raise ValueError("Invalid 'apply_checks_method' used for testing observable metrics.")

    checked_df.count()
    actual_metrics = observation.get

    assert actual_metrics["input_row_count"] == 4

    # Auto-derived names come from the check condition alias (e.g. is_not_null("id") -> "id_is_null")
    check_metrics = json.loads(actual_metrics["check_metrics"])
    auto_derived_names = [m["check_name"] for m in check_metrics]
    assert len(auto_derived_names) == 2
    # Verify that names were auto-derived (not empty) and match the check condition aliases
    assert auto_derived_names == ["id_is_null", "name_is_null_or_empty"]


def test_observer_check_metrics_change_between_runs(ws, spark):
    """Test that check_metrics reflect the correct checks when the rule set changes between runs."""
    test_df = spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )

    # First run: both checks
    observer1 = DQMetricsObserver(name="test_observer")
    dq_engine1 = DQEngine(workspace_client=ws, spark=spark, observer=observer1, extra_params=EXTRA_PARAMS)
    checked_df1, observation1 = dq_engine1.apply_checks_by_metadata(test_df, TEST_CHECKS)
    checked_df1.count()
    _assert_check_metrics(observation1.get, ["id_is_not_null", "name_is_not_null_and_not_empty"])

    # Second run: reduced checks — a fresh observer/engine picks up the new rule set
    observer2 = DQMetricsObserver(name="test_observer")
    dq_engine2 = DQEngine(workspace_client=ws, spark=spark, observer=observer2, extra_params=EXTRA_PARAMS)
    checked_df2, observation2 = dq_engine2.apply_checks_by_metadata(test_df, [TEST_CHECKS[0]])
    checked_df2.count()
    _assert_check_metrics(observation2.get, ["id_is_not_null"])


def test_observer_check_metrics_with_filters_metadata_and_duplicate_names(ws, spark):
    """Test that check_metrics carries fingerprints, rule-level metadata, and filter-scoped checked counts."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    checked_df, observation = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), ENRICHED_CHECKS)
    checked_df.count()

    assert json.loads(observation.get["check_metrics"]) == ENRICHED_CHECK_METRICS


def test_compute_summary_metrics_check_metrics_with_filters_metadata_and_duplicate_names(ws, spark):
    """Test that compute_summary_metrics produces the same enriched check_metrics as the observer."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    checked_df, _ = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), ENRICHED_CHECKS)
    metrics_df = dq_engine.compute_summary_metrics(checked_df, checks=ENRICHED_CHECKS)

    [row] = metrics_df.where("metric_name = 'check_metrics'").collect()
    assert json.loads(row["metric_value"]) == ENRICHED_CHECK_METRICS


@pytest.mark.parametrize("metrics_source", ["observer", "compute_summary_metrics"])
def test_check_metrics_report_zero_checked_count_for_skipped_checks(ws, spark, metrics_source):
    """Test that checks skipped for an unresolvable filter, row_filter, or invalid columns report a checked count of 0."""
    checks = [
        {
            "name": "unresolvable_filter",
            "criticality": "error",
            "filter": "missing_column > 1",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        },
        {
            "name": "invalid_column",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "missing_column"}},
        },
        {
            "name": "unresolvable_row_filter",
            "criticality": "error",
            "check": {"function": "is_unique", "arguments": {"columns": ["id"], "row_filter": "missing_column > 1"}},
        },
        {
            "name": "id_is_not_null",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        },
    ]

    check_metrics = _get_check_metrics(ws, spark, _standard_test_df(spark), checks, metrics_source)

    assert [m["checked_count"] for m in check_metrics] == [0, 0, 0, 4]


def test_check_metrics_user_metadata_matches_row_level_results(ws, spark):
    """Test that check_metrics renders rule-level user_metadata exactly like the row-level result map."""
    user_metadata = {
        "it's \"quoted\"": "back\\slash\nnew\tline\x01",
        "flag": True,
        "ratio": 0.95,
        "count": 2,
        "missing": None,
    }
    checks = [
        DQRowRule(
            name="id_is_not_null", criticality="error", check_func=is_not_null, column="id", user_metadata=user_metadata
        )
    ]
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    checked_df, observation = dq_engine.apply_checks(_standard_test_df(spark), checks)
    [row] = (
        checked_df.where("id is null")
        .select(F.col("_errors").getItem(0).getField("user_metadata").alias("m"))
        .collect()
    )

    [check_metrics] = json.loads(observation.get["check_metrics"])
    assert check_metrics["user_metadata"] == row["m"]
    assert check_metrics["user_metadata"]["flag"] == "true"


@pytest.mark.parametrize("metrics_source", ["observer", "compute_summary_metrics"])
def test_check_metrics_user_metadata_excludes_engine_level_metadata(ws, spark, metrics_source):
    """Test that check_metrics carries only rule-level user_metadata, while engine-level user_metadata is merged
    into the row-level results and reported on the summary metrics row instead."""
    engine_metadata = {"env": "prod", "owner": "engine"}
    rule_metadata = {"owner": "rule"}
    checks = [
        {
            "name": "id_is_not_null",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
            "user_metadata": rule_metadata,
        }
    ]
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(
        workspace_client=ws,
        spark=spark,
        observer=observer,
        extra_params=replace(EXTRA_PARAMS, user_metadata=engine_metadata),
    )

    checked_df, observation = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), checks)
    [row] = (
        checked_df.where("id is null")
        .select(F.col("_errors").getItem(0).getField("user_metadata").alias("m"))
        .collect()
    )
    if metrics_source == "observer":
        check_metrics_value = observation.get["check_metrics"]
    else:
        metrics_df = dq_engine.compute_summary_metrics(checked_df, checks=checks)
        [metrics_row] = metrics_df.where("metric_name = 'check_metrics'").collect()
        assert metrics_row["user_metadata"] == engine_metadata
        check_metrics_value = metrics_row["metric_value"]

    [check_metrics] = json.loads(check_metrics_value)
    assert row["m"] == {"env": "prod", "owner": "rule"}  # the rule's value wins over the engine's
    assert check_metrics["user_metadata"] == rule_metadata


@pytest.mark.parametrize("metrics_source", ["observer", "compute_summary_metrics"])
def test_check_metrics_dataset_check_counts_rows_not_groups(ws, spark, metrics_source):
    """Test that a filtered, grouped dataset-level check counts the filtered rows rather than the groups."""
    test_df = spark.createDataFrame(
        [[1, "a", 30], [2, "a", 30], [3, "b", 30], [4, "b", 30], [5, "c", 10]],
        "id int, grp string, age int",
    )
    checks = [
        {
            "name": "grp_count_within_limit",
            "criticality": "error",
            "filter": "age > 20",
            "check": {
                "function": "is_aggr_not_greater_than",
                "arguments": {"column": "id", "aggr_type": "count", "group_by": ["grp"], "limit": 1},
            },
        }
    ]

    [check_metrics] = _get_check_metrics(ws, spark, test_df, checks, metrics_source)

    assert check_metrics["checked_count"] == 4
    assert check_metrics["error_count"] == 4


@pytest.mark.parametrize("metrics_source", ["observer", "compute_summary_metrics"])
def test_check_metrics_grade_severity_thresholds(ws, spark, metrics_source):
    """Test that check_metrics grades each check's violation rate against its severity thresholds."""
    checks = [
        {
            # 1 of 4 rows violates (25%): the error threshold is met and wins over the warn threshold.
            "name": "id_graded_error",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
            "severity_warn_if": ">= 10",
            "severity_error_if": ">= 25",
        },
        {
            # 1 of 4 rows violates (25%): only the warn threshold is met, although the check reports warnings.
            "name": "name_graded_warn",
            "criticality": "warn",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "name"}},
            "severity_warn_if": ">= 25",
            "severity_error_if": "> 25",
        },
        {
            # 1 of 4 rows violates (25%): no threshold is met.
            "name": "id_graded_pass",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
            "severity_warn_if": "> 50",
        },
        {
            # 1 of 3 filtered rows violates (33.333...%): the unrounded rate is compared with the threshold.
            "name": "name_filtered",
            "criticality": "warn",
            "filter": "age > 26",
            "check": {"function": "is_not_null_and_not_empty", "arguments": {"column": "name"}},
            "severity_error_if": "> 33.33",
        },
        {
            # Skipped for an unresolvable filter: no rows are checked, so the rate and severity are null.
            "name": "skipped_check",
            "criticality": "error",
            "filter": "missing_column > 1",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
            "severity_warn_if": ">= 0",
        },
        {
            # No thresholds: violation fields are reported, severity is not.
            "name": "no_thresholds",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "salary"}},
        },
    ]

    check_metrics = {
        m["check_name"]: m for m in _get_check_metrics(ws, spark, _standard_test_df(spark), checks, metrics_source)
    }

    assert {name: m.get("severity") for name, m in check_metrics.items()} == {
        "id_graded_error": "error",
        "name_graded_warn": "warn",
        "id_graded_pass": "pass",
        "name_filtered": "error",
        "skipped_check": None,
        "no_thresholds": None,
    }
    assert "severity" in check_metrics["skipped_check"]
    assert "severity" not in check_metrics["no_thresholds"]
    assert {name: (m["violation_count"], m["violation_rate"]) for name, m in check_metrics.items()} == {
        "id_graded_error": (1, 25.0),
        "name_graded_warn": (1, 25.0),
        "id_graded_pass": (1, 25.0),
        "name_filtered": (1, 33.33),
        "skipped_check": (check_metrics["skipped_check"]["error_count"], None),
        "no_thresholds": (0, 0.0),
    }


@pytest.mark.parametrize("metrics_source", ["observer", "compute_summary_metrics"])
@pytest.mark.parametrize("no_rows_checked", ["empty_dataset", "filter_matches_no_rows"])
def test_check_metrics_report_null_rate_and_severity_when_no_rows_are_checked(
    ws, spark, metrics_source, no_rows_checked
):
    """Test that a check applied to no rows reports a checked count of 0 and a null violation rate and severity.

    Unlike a skipped check, whose rate is the literal null, these go through the zero-divisor handling at run time.
    """
    check = {
        "name": "id_is_not_null",
        "criticality": "error",
        "check": {"function": "is_not_null", "arguments": {"column": "id"}},
        # Any number meets one of these, so only a null rate leaves the severity null.
        "severity_warn_if": ">= 0",
        "severity_error_if": "> 0",
    }
    if no_rows_checked == "empty_dataset":
        test_df = spark.createDataFrame([], TEST_SCHEMA)
    else:
        test_df = _standard_test_df(spark)
        check["filter"] = "age > 100"

    [metrics] = _get_check_metrics(ws, spark, test_df, [check], metrics_source)

    assert (metrics["checked_count"], metrics["violation_count"]) == (0, 0)
    assert metrics["violation_rate"] is None
    assert "severity" in metrics
    assert metrics["severity"] is None


def test_check_metrics_with_severity_thresholds_are_valid_json_in_metrics_table(ws, spark):
    """Test that check_metrics with severity fields parses with from_json, including null rates for skipped checks."""
    checks = [
        {
            "name": "id_is_not_null",
            "criticality": "error",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
            "severity_warn_if": "> 0",
        },
        {
            "name": "skipped_check",
            "criticality": "error",
            "filter": "missing_column > 1",
            "check": {"function": "is_not_null", "arguments": {"column": "id"}},
            "severity_warn_if": "> 0",
        },
    ]
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)
    checked_df, _ = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), checks)
    metrics_df = dq_engine.compute_summary_metrics(checked_df, checks=checks)

    rows = (
        metrics_df.where("metric_name = 'check_metrics'")
        .select(
            F.explode(
                F.from_json(
                    "metric_value",
                    "array<struct<check_name:string,violation_count:bigint,violation_rate:double,severity:string>>",
                )
            ).alias("check")
        )
        .select("check.*")
        .collect()
    )

    assert {row["check_name"]: (row["violation_rate"], row["severity"]) for row in rows} == {
        "id_is_not_null": (25.0, "warn"),
        "skipped_check": (None, None),
    }


def test_check_metrics_parse_with_narrow_from_json_schema(ws, spark):
    """Test that the pre-existing narrow from_json schema still parses the enriched check_metrics."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)
    checked_df, observation = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), ENRICHED_CHECKS)
    checked_df.count()

    narrow_schema = "array<struct<check_name:string,error_count:bigint,warning_count:bigint>>"
    rows = (
        spark.createDataFrame([[observation.get["check_metrics"]]], "metric_value string")
        .select(F.explode(F.from_json("metric_value", narrow_schema)).alias("cm"))
        .select("cm.*")
        .collect()
    )

    assert [row.asDict() for row in rows] == [
        {key: m[key] for key in ("check_name", "error_count", "warning_count")} for m in ENRICHED_CHECK_METRICS
    ]


def test_compute_summary_metrics_on_results_without_rule_fingerprint(ws, spark):
    """Test that compute_summary_metrics matches checks by name on results written before rule_fingerprint existed."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)
    checked_df, _ = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), TEST_CHECKS)
    legacy_df = checked_df.select(
        "id",
        "name",
        "age",
        "salary",
        *[
            F.transform(column, lambda x: x.dropFields("rule_fingerprint", "rule_set_fingerprint")).alias(column)
            for column in ("_errors", "_warnings")
        ],
    )

    metrics_df = dq_engine.compute_summary_metrics(legacy_df, checks=TEST_CHECKS)

    [row] = metrics_df.where("metric_name = 'check_metrics'").collect()
    assert json.loads(row["metric_value"]) == TEST_CHECK_METRICS


def test_save_results_in_table_with_observer_no_observation(ws, spark, make_schema, make_random):
    catalog_name = TEST_CATALOG
    schema = make_schema(catalog_name=catalog_name)
    quarantine_table = f"{catalog_name}.{schema.name}.t{make_random(8).lower()}"
    quarantine_config = OutputConfig(location=quarantine_table, mode="overwrite")

    quarantine_df = spark.createDataFrame([[3, 4]], "a: int, b: int")

    engine = DQEngine(ws, spark, observer=DQMetricsObserver())
    engine.save_results_in_table(
        quarantine_df=quarantine_df,
        quarantine_config=quarantine_config,
    )

    loaded = spark.table(quarantine_table)
    assertDataFrameEqual(quarantine_df, loaded)


def _assert_check_metrics(actual_metrics: dict, expected_check_names: list[str]) -> None:
    """Assert that check_metrics contains exactly the expected check names."""
    check_metrics = json.loads(actual_metrics["check_metrics"])
    actual_names = [m["check_name"] for m in check_metrics]
    assert actual_names == expected_check_names


def _standard_test_df(spark):
    """Standard 4-row test frame: row 3 (id=None) errors, row 4 (name=None) warns under TEST_CHECKS."""
    return spark.createDataFrame(
        [
            [1, "Alice", 30, 50000],
            [2, "Bob", 25, 45000],
            [None, "Charlie", 35, 60000],
            [4, None, 28, 55000],
        ],
        TEST_SCHEMA,
    )


def test_compute_summary_metrics(ws, spark):
    """compute_summary_metrics produces the full metrics set by aggregation, without observe() or an action."""
    observer = DQMetricsObserver(name=TEST_OBSERVER_NAME)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    checked_df, _ = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), TEST_CHECKS)

    input_config = InputConfig(location="input_table")
    output_config = OutputConfig(location="output_table")
    quarantine_config = OutputConfig(location="quarantine_table")
    checks_location = "checks_location"

    metrics_df = dq_engine.compute_summary_metrics(
        checked_df,
        checks=TEST_CHECKS,
        input_config=input_config,
        output_config=output_config,
        quarantine_config=quarantine_config,
        checks_location=checks_location,
    ).orderBy("metric_name")

    def _row(metric_name: str, metric_value: str) -> dict:
        return {
            "run_id": EXTRA_PARAMS.run_id_overwrite,
            "run_name": TEST_OBSERVER_NAME,
            "input_location": input_config.location,
            "output_location": output_config.location,
            "quarantine_location": quarantine_config.location,
            "checks_location": checks_location,
            "rule_set_fingerprint": TEST_CHECKS_RULE_SET_FINGERPRINT,
            "metric_name": metric_name,
            "metric_value": metric_value,
            "run_time": RUN_TIME,
            "error_column_name": "_errors",
            "warning_column_name": "_warnings",
            "user_metadata": None,
        }

    expected_metrics = [
        _row("check_metrics", TEST_CHECK_METRICS_VALUE),
        _row("error_row_count", "1"),
        _row("input_row_count", "4"),
        _row("valid_row_count", "2"),
        _row("warning_row_count", "1"),
    ]
    expected_metrics_df = spark.createDataFrame(expected_metrics, schema=OBSERVATION_TABLE_SCHEMA).orderBy(
        "metric_name"
    )

    assertDataFrameEqual(expected_metrics_df, metrics_df)


@pytest.mark.parametrize("apply_checks_method", [DQEngine.apply_checks, DQEngine.apply_checks_by_metadata])
def test_compute_summary_metrics_matches_observer(ws, spark, apply_checks_method):
    """Aggregation-based metrics match the observe()-based metrics for the same data and checks (parity)."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    test_df = _standard_test_df(spark)

    if apply_checks_method == DQEngine.apply_checks:
        checked_df, observation = dq_engine.apply_checks(test_df, deserialize_checks(TEST_CHECKS))
    else:
        checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, TEST_CHECKS)

    checked_df.count()  # trigger the action so the observe()-based metrics populate
    observed_metrics = observation.get

    # compute_summary_metrics takes metadata checks; TEST_CHECKS yields the same names/breakdown.
    metrics_df = dq_engine.compute_summary_metrics(checked_df, checks=TEST_CHECKS)
    computed_metrics = {row["metric_name"]: row["metric_value"] for row in metrics_df.collect()}

    # observe() returns native types (ints); compute_summary_metrics returns the long-format string values.
    expected_metrics = {name: str(value) for name, value in observed_metrics.items()}
    assert computed_metrics == expected_metrics


def test_compute_summary_metrics_without_checks(ws, spark):
    """Without checks only the dataset-level metrics are produced; the per-check breakdown is omitted."""
    observer = DQMetricsObserver(name=TEST_OBSERVER_NAME)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    checked_df, _ = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), TEST_CHECKS)

    metrics_df = dq_engine.compute_summary_metrics(checked_df)
    metrics = {row["metric_name"]: row["metric_value"] for row in metrics_df.collect()}

    assert metrics == {
        "input_row_count": "4",
        "error_row_count": "1",
        "warning_row_count": "1",
        "valid_row_count": "2",
    }


def test_compute_summary_metrics_loads_checks_from_location(ws, spark, make_schema, make_random):
    """When checks are not passed inline, they are loaded from checks_location so the per-check breakdown
    and rule_set_fingerprint are still produced (rather than left empty)."""
    schema_name = make_schema(catalog_name=TEST_CATALOG).name
    checks_table_name = f"{TEST_CATALOG}.{schema_name}.t{make_random(6).lower()}"

    observer = DQMetricsObserver(name=TEST_OBSERVER_NAME)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)
    dq_engine.save_checks(TEST_CHECKS, config=TableChecksStorageConfig(location=checks_table_name))

    checked_df, _ = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), TEST_CHECKS)

    # Pass only checks_location (no inline checks): the method loads the checks from the table.
    metrics_df = dq_engine.compute_summary_metrics(checked_df, checks_location=checks_table_name)
    rows = metrics_df.collect()
    metric_names = {row["metric_name"] for row in rows}

    # The per-check breakdown is present (proving checks were loaded, not skipped)...
    assert "check_metrics" in metric_names
    # ...and the fingerprint matches the one computed from the same checks applied inline.
    assert {row["rule_set_fingerprint"] for row in rows} == {TEST_CHECKS_RULE_SET_FINGERPRINT}
    assert {row["checks_location"] for row in rows} == {checks_table_name}


def test_compute_summary_metrics_with_dotted_custom_metric_name(ws, spark):
    """A custom metric aliased with a dotted name must be emitted as-is, not misread as nested-field access."""
    observer = DQMetricsObserver(name="test_observer", custom_metrics=["count(1) as `a.b`"])
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)

    checked_df, _ = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), TEST_CHECKS)

    metrics_df = dq_engine.compute_summary_metrics(checked_df, checks=TEST_CHECKS)
    metrics = {row["metric_name"]: row["metric_value"] for row in metrics_df.collect()}

    # The dotted alias flows through as the metric name with its aggregated value (count over 4 rows).
    assert metrics["a.b"] == "4"


def test_compute_summary_metrics_current_timestamp_and_user_metadata(ws, spark):
    """Without run_time_overwrite the run_time falls back to current_timestamp(); user_metadata is emitted as a map."""
    user_metadata = {"team": "data-quality", "env": "test"}
    observer = DQMetricsObserver(name=TEST_OBSERVER_NAME)
    # No run_time_overwrite, so build_metrics_df_from_aggregation stamps run_time with current_timestamp().
    extra_params = ExtraParams(user_metadata=user_metadata)
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=extra_params)

    checked_df, _ = dq_engine.apply_checks_by_metadata(_standard_test_df(spark), TEST_CHECKS)

    rows = dq_engine.compute_summary_metrics(checked_df, checks=TEST_CHECKS).collect()

    assert rows  # metrics were produced
    # run_time falls back to current_timestamp() (non-null) when no run_time_overwrite is configured.
    assert all(row["run_time"] is not None for row in rows)
    # user_metadata is emitted as a map on every metric row.
    assert all(row["user_metadata"] == user_metadata for row in rows)


def _get_check_metrics(ws, spark, test_df, checks: list[dict], metrics_source: str) -> list[dict]:
    """Applies metadata checks and returns the parsed check_metrics from the observer or compute_summary_metrics."""
    observer = DQMetricsObserver(name="test_observer")
    dq_engine = DQEngine(workspace_client=ws, spark=spark, observer=observer, extra_params=EXTRA_PARAMS)
    checked_df, observation = dq_engine.apply_checks_by_metadata(test_df, checks)
    if metrics_source == "observer":
        checked_df.count()
        return json.loads(observation.get["check_metrics"])
    [row] = (
        dq_engine.compute_summary_metrics(checked_df, checks=checks).where("metric_name = 'check_metrics'").collect()
    )
    return json.loads(row["metric_value"])
