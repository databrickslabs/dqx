# Databricks notebook source

dbutils.widgets.text("test_library_ref", "", "Test Library Ref")
%pip install 'databricks-labs-dqx @ {dbutils.widgets.get("test_library_ref")}'

# COMMAND ----------

dbutils.library.restartPython()

# COMMAND ----------
# DBTITLE 1,test_apply_checks_foreachbatch

from unittest.mock import MagicMock
from pyspark.sql import DataFrame
from pyspark.sql.functions import lit
from pyspark.testing.utils import assertDataFrameEqual

from databricks.labs.dqx import check_funcs
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.rule import DQRowRule
from databricks.labs.dqx.schema import dq_result_schema
from databricks.sdk import WorkspaceClient

def test_apply_checks_foreachbatch():
    input_df = spark.readStream.format("rate-micro-batch").option("rowsPerBatch", 100).load()
    checks = [
        DQRowRule(  # 'rate-micro-batch' source has a non-null 'value' column of type 'long'
            name="value_is_null_or_empty",
            criticality="warn",
            check_func=check_funcs.is_not_null_and_not_empty,
            column="value",
        ),
    ]

    def batch_handler_function(batch_df: DataFrame, _: int) -> None:
        mock_ws = MagicMock(spec=WorkspaceClient)
        engine = DQEngine(mock_ws)
        expected = batch_df.select(
            "*",
            lit(None).cast(dq_result_schema.simpleString()).alias("_errors"),
            lit(None).cast(dq_result_schema.simpleString()).alias("_warnings"),
        )
        actual = engine.apply_checks(batch_df, checks)
        assertDataFrameEqual(actual, expected)

    input_df.writeStream.trigger(availableNow=True).foreachBatch(batch_handler_function).start().awaitTermination()

test_apply_checks_foreachbatch()

# COMMAND ----------
# DBTITLE 1,test_apply_checks_foreachbatch_with_dataset_check

from pyspark.sql.functions import col
from databricks.labs.dqx.rule import DQDatasetRule

def test_apply_checks_foreachbatch_with_dataset_check():
    # is_unique can't run on a streaming DataFrame, but it runs on each micro-batch inside foreachBatch.
    # Every key appears twice in a micro-batch of 100 consecutive values, so every row violates is_unique.
    input_df = (
        spark.readStream.format("rate-micro-batch")
        .option("rowsPerBatch", 100)
        .load()
        .withColumn("key", col("value") % 50)
    )
    checks = [
        DQDatasetRule(name="key_is_unique", criticality="error", check_func=check_funcs.is_unique, columns=["key"]),
    ]

    def batch_handler_function(batch_df: DataFrame, _: int) -> None:
        engine = DQEngine(MagicMock(spec=WorkspaceClient))
        actual = engine.apply_checks(batch_df, checks)
        assert actual.count() == batch_df.count()
        assert actual.where(col("_errors").isNull()).count() == 0

    input_df.writeStream.trigger(availableNow=True).foreachBatch(batch_handler_function).start().awaitTermination()

test_apply_checks_foreachbatch_with_dataset_check()
