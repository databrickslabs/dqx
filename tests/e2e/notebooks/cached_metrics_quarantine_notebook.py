# Databricks notebook source

dbutils.widgets.text("test_library_ref", "", "Test Library Ref")
%pip install 'databricks-labs-dqx @ {dbutils.widgets.get("test_library_ref")}'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------

dbutils.widgets.text("test_catalog", "", "Test Catalog")
dbutils.widgets.text("test_schema", "", "Test Schema")

test_catalog = dbutils.widgets.get("test_catalog")
test_schema = dbutils.widgets.get("test_schema")

# COMMAND ----------

# COMMAND ----------

import uuid

from databricks.sdk import WorkspaceClient

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.config import InputConfig, OutputConfig
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.metrics_observer import DQMetricsObserver
from databricks.labs.dqx.rule import DQRowRule

# COMMAND ----------

def assert_dataframes_are_cached():
    # The regression only shows when the checked data is cached, so fail clearly if this environment cannot cache
    probe = spark.range(10)
    try:
        probe.persist()
    except Exception as error:
        raise AssertionError(
            "This serverless environment does not support caching DataFrames (persist() failed), so the quarantine "
            "save below would not exercise the cached path. Run this test on serverless environment version 5 or later."
        ) from error
    try:
        level = probe.storageLevel
        assert level.useMemory or level.useDisk, (
            "persist() did not cache the DataFrame on this environment (storageLevel is NONE), so the quarantine save "
            "below would not exercise the cached path. Run this test on serverless environment version 5 or later."
        )
    finally:
        probe.unpersist()


def test_quarantine_with_cached_result_writes_summary_metrics():
    assert_dataframes_are_cached()
    suffix = uuid.uuid4().hex[:8]
    input_table = f"{test_catalog}.{test_schema}.dqx_fix_cached_input_{suffix}"
    output_table = f"{test_catalog}.{test_schema}.dqx_fix_cached_output_{suffix}"
    quarantine_table = f"{test_catalog}.{test_schema}.dqx_fix_cached_quarantine_{suffix}"
    metrics_table = f"{test_catalog}.{test_schema}.dqx_fix_cached_metrics_{suffix}"
    try:
        input_df = spark.createDataFrame([(1, "a"), (2, "b"), (None, "c"), (4, None)], "id int, name string")
        input_df.write.saveAsTable(input_table)
        checks = [
            DQRowRule(check_func=check_funcs.is_not_null, column="id", criticality="error"),
            DQRowRule(check_func=check_funcs.is_not_null, column="name", criticality="warn"),
        ]
        engine = DQEngine(WorkspaceClient(), spark, observer=DQMetricsObserver(name="test_cached_metrics"))
        # use_cached_result defaults to True: the checked data is cached while the valid and invalid rows are written
        engine.apply_checks_and_save_in_table(
            input_config=InputConfig(location=input_table),
            output_config=OutputConfig(location=output_table, mode="overwrite"),
            quarantine_config=OutputConfig(location=quarantine_table, mode="overwrite"),
            metrics_config=OutputConfig(location=metrics_table, mode="overwrite"),
            checks=checks,
            use_cached_result=True,
        )

        # The row with a null 'id' has an error and the row with a null 'name' has a warning; the quarantine holds
        # the rows with errors or warnings, and the output holds the rows without errors
        assert spark.table(output_table).count() == 3
        assert spark.table(quarantine_table).count() == 2

        metrics_df = spark.table(metrics_table)
        # metric_value is a string column in OBSERVATION_TABLE_SCHEMA, so the values are compared as strings
        assert metrics_df.schema["metric_value"].dataType.simpleString() == "string"
        metrics = {row["metric_name"]: row["metric_value"] for row in metrics_df.collect()}
        assert metrics.get("input_row_count") == "4", f"Unexpected metrics written: {metrics}"
        assert "check_metrics" in metrics, f"check_metrics not written: {metrics}"
    finally:
        for table in (input_table, output_table, quarantine_table, metrics_table):
            spark.sql(f"DROP TABLE IF EXISTS {table}")

# COMMAND ----------

test_quarantine_with_cached_result_writes_summary_metrics()
