"""Integration tests for row anomaly detection with custom column naming.

Note: This test file is separate because it tests the _dq_info column renaming behavior,
which is specific to anomaly detection. In the future, if _dq_info is used by other modules
(e.g., profiling, validation), these tests can be moved to a more general location like
tests/integration/test_apply_checks.py where other column renaming tests live.
"""

from pyspark.sql import SparkSession

from databricks.labs.dqx.engine import DQEngine, ExtraParams
from databricks.labs.dqx.reporting_columns import ColumnArguments
from tests.integration_anomaly.conftest import create_anomaly_check_rule


def test_anomaly_check_with_custom_info_column_name(
    ws, spark: SparkSession, anomaly_engine, anomaly_registry_prefix, make_random
):
    """Test that _dq_info column can be renamed via result_column_names.

    This test verifies that the engine.py line:
        if "_dq_info" in result_df.columns and info_col_name != "_dq_info":
            result_df = result_df.withColumnRenamed("_dq_info", info_col_name)

    Works correctly for row anomaly detection checks.
    """
    # Train a simple anomaly model
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_custom_info_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    train_df = spark.createDataFrame([(i, 100.0 + i * 0.1) for i in range(100)], "transaction_id int, amount double")

    anomaly_engine.train(
        df=train_df,
        columns=["amount"],
        model_name=model_name,
        registry_table=registry_table,
    )

    # Apply anomaly check with CUSTOM column name for _dq_info
    dq_engine = DQEngine(
        ws,
        extra_params=ExtraParams(
            result_column_names={
                ColumnArguments.INFO.value: "custom_anomaly_info",  # Rename _dq_info → custom_anomaly_info
                ColumnArguments.ERRORS.value: "_error",
                ColumnArguments.WARNINGS.value: "_warning",
            },
        ),
    )

    test_df = spark.createDataFrame([(1, 100.0)], "transaction_id int, amount double")

    checks = [
        create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            threshold=60.0,
        )
    ]

    result_df = dq_engine.apply_checks(test_df, checks)

    # Verify _dq_info was renamed to custom_anomaly_info
    assert "custom_anomaly_info" in result_df.columns
    assert "_dq_info" not in result_df.columns

    # Verify it contains anomaly metadata with expected structure (array of structs, one per check)
    row = result_df.collect()[0]
    assert row["custom_anomaly_info"] is not None
    assert len(row["custom_anomaly_info"]) >= 1
    assert row["custom_anomaly_info"][0]["anomaly"] is not None
    assert row["custom_anomaly_info"][0]["anomaly"]["score"] is not None


def test_anomaly_check_keeps_unused_column_names_containing_dots(
    ws, spark: SparkSession, anomaly_engine, anomaly_registry_prefix, make_random
):
    """Columns the model doesn't use come back unchanged even when their names contain dots (#1752)."""
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_dotted_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    train_df = spark.createDataFrame([(i, 100.0 + i * 0.1) for i in range(100)], "transaction_id int, amount double")
    anomaly_engine.train(df=train_df, columns=["amount"], model_name=model_name, registry_table=registry_table)

    test_df = spark.createDataFrame(
        [(1, 100.0, "x", 10), (2, 100.5, "y", 20)],
        "transaction_id int, amount double, `X.Y Z.` string, `a.b` int",
    )
    checks = [create_anomaly_check_rule(model_name=model_name, registry_table=registry_table, threshold=60.0)]

    result_df = DQEngine(ws).apply_checks(test_df, checks)

    rows = result_df.select("transaction_id", "`X.Y Z.`", "`a.b`").orderBy("transaction_id").collect()
    assert [tuple(row) for row in rows] == [(1, "x", 10), (2, "y", 20)]


def test_segmented_anomaly_check_keeps_unused_column_names_containing_dots(
    ws, spark: SparkSession, anomaly_engine, anomaly_registry_prefix, make_random
):
    """Segmented scoring also returns unused dotted columns unchanged (#1752)."""
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_dotted_seg_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    train_rows = [(region, base + i * 0.5) for region, base in (("US", 100.0), ("EU", 200.0)) for i in range(200)]
    train_df = spark.createDataFrame(train_rows, "region string, amount double")
    anomaly_engine.train(
        df=train_df, columns=["amount"], segment_by=["region"], model_name=model_name, registry_table=registry_table
    )

    test_df = spark.createDataFrame(
        [("US", 101.0, "x", 10), ("EU", 201.0, "y", 20)],
        "region string, amount double, `X.Y Z.` string, `a.b` int",
    )
    checks = [create_anomaly_check_rule(model_name=model_name, registry_table=registry_table, threshold=60.0)]

    result_df = DQEngine(ws).apply_checks(test_df, checks)

    rows = result_df.select("region", "`X.Y Z.`", "`a.b`").orderBy("region").collect()
    assert [tuple(row) for row in rows] == [("EU", "y", 20), ("US", "x", 10)]


def test_anomaly_check_with_default_info_column_name(
    ws, spark: SparkSession, anomaly_engine, anomaly_registry_prefix, make_random
):
    """Test that _dq_info column is preserved with default name when not renamed.

    This verifies the condition:
        if "_dq_info" in result_df.columns and info_col_name != "_dq_info":

    When info_col_name == "_dq_info" (default), no renaming should occur.
    """
    # Train a simple anomaly model
    unique_id = make_random(8).lower()
    model_name = f"{anomaly_registry_prefix}.test_default_info_{make_random(4).lower()}"
    registry_table = f"{anomaly_registry_prefix}.{unique_id}_registry"

    train_df = spark.createDataFrame([(i, 100.0 + i * 0.1) for i in range(100)], "transaction_id int, amount double")

    anomaly_engine.train(
        df=train_df,
        columns=["amount"],
        model_name=model_name,
        registry_table=registry_table,
    )

    # Apply anomaly check WITHOUT custom column names (use defaults)
    dq_engine = DQEngine(ws)

    test_df = spark.createDataFrame([(1, 100.0)], "transaction_id int, amount double")

    checks = [
        create_anomaly_check_rule(
            model_name=model_name,
            registry_table=registry_table,
            threshold=60.0,
        )
    ]

    result_df = dq_engine.apply_checks(test_df, checks)

    # Verify _dq_info column exists with default name
    assert "_dq_info" in result_df.columns

    # Verify it contains anomaly metadata
    row = result_df.collect()[0]
    assert row["_dq_info"] is not None
    assert row["_dq_info"][0]["anomaly"] is not None
    assert row["_dq_info"][0]["anomaly"]["score"] is not None
