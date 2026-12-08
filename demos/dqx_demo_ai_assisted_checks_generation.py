# Databricks notebook source
# MAGIC %md
# MAGIC # DQX - AI Assisted Checks Generation Demo
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC # Install DQX with LLM extras
# MAGIC
# MAGIC To use DQX AI Assisted features, DQX has to be installed with `llm` extras: 
# MAGIC
# MAGIC `%pip install databricks-labs-dqx[llm]`

# COMMAND ----------

dbutils.widgets.text("test_library_ref", "", "Test Library Ref")

if dbutils.widgets.get("test_library_ref") != "":
    %pip install 'databricks-labs-dqx[llm] @ {dbutils.widgets.get("test_library_ref")}'
else:
    %pip install databricks-labs-dqx[llm]

%restart_python

# COMMAND ----------

model_name = "databricks/databricks-claude-sonnet-4-5"
default_user_input = "customername should not start with s and account balance should be positive"
default_table_name = "samples.tpch.customer"

dbutils.widgets.text("model_name", model_name, "Model Name")
dbutils.widgets.text("user_requirement", default_user_input, "User Requirement")
dbutils.widgets.text("table_name", default_table_name, "Table Name")

model_name = dbutils.widgets.get("model_name")
user_requirement = dbutils.widgets.get("user_requirement")
table_name = dbutils.widgets.get("table_name")

# COMMAND ----------

import os, yaml
from databricks.labs.dqx.profiler.generator import DQGenerator
from databricks.labs.dqx.profiler.profiler import DQProfiler
from databricks.labs.dqx.config import LLMModelConfig, InputConfig
from databricks.labs.dqx.engine import DQEngine
from databricks.sdk import WorkspaceClient

# COMMAND ----------

# Instantiate DQX engine
ws = WorkspaceClient()
dq_engine = DQEngine(ws, spark)


# COMMAND ----------

# MAGIC %md
# MAGIC ## Generating DQX Rules with AI Assistance
# MAGIC
# MAGIC DQX supports AI-assisted rule generation based on user requirements. The following configurations are available:
# MAGIC
# MAGIC - **Model Serving Endpoint**:  
# MAGIC   By default, DQX uses the `databricks/databricks-claude-sonnet-4-5` model serving endpoint to generate rules. However, users can specify a different model endpoint if they prefer to use another one.
# MAGIC
# MAGIC - **Table Name**:  
# MAGIC   Users can optionally provide the fully qualified name of a table. DQX will use the table's schema to generate rules. If no table name is provided, the schema will be inferred based on the user's input.
# MAGIC

# COMMAND ----------

# Creating model config with optional model name (default Databricks Foundational model endpoint is used if not provided)
llm_model_config = LLMModelConfig(model_name=model_name)
generator = DQGenerator(ws, llm_model_config=llm_model_config)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Generate DQ rules using AI-Assisted approach using user requirement
# MAGIC
# MAGIC Schema of the data will be guessed.

# COMMAND ----------

checks = generator.generate_dq_rules_ai_assisted(user_input=user_requirement)
print("======== Generated checks =========")
print(checks)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Generate DQ rules using AI-Assisted approach using user requirement and user specified table name
# MAGIC
# MAGIC Schema will be fetched from the table specified by the user.
# MAGIC

# COMMAND ----------

checks = generator.generate_dq_rules_ai_assisted(user_input=user_requirement, input_config=InputConfig(location=table_name))
print("======== Generated checks =========")
print(checks)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Generate DQ rules using AI-Assisted approach using summary stats generated from profiler
# MAGIC

# COMMAND ----------

# Profile Samples Data
profiler = DQProfiler(ws)
summary_stats, profiles = profiler.profile_table(InputConfig(location=table_name))

# COMMAND ----------

display(summary_stats)

# COMMAND ----------

# No user requirement provided
checks = generator.generate_dq_rules_ai_assisted(summary_stats=summary_stats)

# COMMAND ----------

# User requirement provided
checks = generator.generate_dq_rules_ai_assisted(user_input="Market segment should always be in Upper Case" , summary_stats=summary_stats)

# COMMAND ----------

# MAGIC %md
# MAGIC ## Generating DQX Rules with Unity Catalog metadata
# MAGIC
# MAGIC When `input_config` points to a Unity Catalog table, the generator automatically enriches the LLM prompt
# MAGIC with the table's Unity Catalog metadata: table / column comments, tags, bounded column upstream lineage,
# MAGIC and external upstream lineage (non-Databricks sources such as SAP).
# MAGIC
# MAGIC The following cells build a small bronze → silver → gold invoice pipeline, attach Unity Catalog comments,
# MAGIC tags and an external (SAP) lineage relationship, and then generate rules for the gold table.

# COMMAND ----------

dbutils.widgets.text("demo_catalog", "main", "Catalog Name")
dbutils.widgets.text("demo_schema", "default", "Schema Name")

demo_catalog_name = dbutils.widgets.get("demo_catalog")
demo_schema_name = dbutils.widgets.get("demo_schema")

qualified = f"{demo_catalog_name}.{demo_schema_name}"
bronze_table = f"{qualified}.dqx_demo_invoices_bronze"
silver_table = f"{qualified}.dqx_demo_invoices_silver"
fact_invoice_table = f"{qualified}.dqx_demo_fact_invoice"

# COMMAND ----------

# MAGIC %md
# MAGIC ### Prepare bronze, silver and gold tables

# COMMAND ----------

spark.sql(
    f"""
    CREATE OR REPLACE TABLE {bronze_table} USING DELTA AS
    SELECT
      CASE WHEN id % 97 = 0 THEN NULL ELSE format_string('INV-%08d', id) END AS invoice_id,
      current_timestamp() - make_interval(0, 0, 0, CAST(id % 30 AS INT)) AS invoice_timestamp,
      CASE WHEN id % 50 = 0 THEN NULL ELSE format_string('C%04d', id % 250) END AS client_id,
      element_at(array(' alice corp ', 'Beta LLC', 'gamma inc'), CAST(id % 3 + 1 AS INT)) AS client_name,
      format_string('S%03d', id % 40) AS service_id,
      CAST(id % 5050 - 50 AS INT) AS amount,
      element_at(array('USD', 'EUR', 'GBP', 'CHF', 'JPY', 'ZZZ'), CAST(id % 6 + 1 AS INT)) AS currency_code
    FROM range(10000)
    """
)
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {silver_table} USING DELTA AS
    SELECT DISTINCT invoice_id, invoice_timestamp, client_id, INITCAP(TRIM(client_name)) AS client_name,
           service_id, amount, currency_code
    FROM {bronze_table}
    WHERE invoice_id IS NOT NULL
    """
)
spark.sql(
    f"""
    CREATE OR REPLACE TABLE {fact_invoice_table} USING DELTA AS
    SELECT invoice_id, invoice_timestamp, client_id, service_id, amount, currency_code
    FROM {silver_table}
    """
)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Attach Unity Catalog comments and tags
# MAGIC Keep comments brief — the goal is to add semantics the LLM would otherwise have to guess.
# MAGIC Tag DDL requires the appropriate Unity Catalog privileges; the demo continues without tags if it fails.

# COMMAND ----------

spark.sql(f"COMMENT ON TABLE {bronze_table} IS 'Raw SAP SD invoice events, pre-dedup'")
spark.sql(f"COMMENT ON TABLE {silver_table} IS 'Deduplicated invoices with normalised names'")
spark.sql(f"COMMENT ON TABLE {fact_invoice_table} IS 'One row per confirmed invoice line'")

for tbl in (bronze_table, silver_table, fact_invoice_table):
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN invoice_id COMMENT 'Invoice primary key'")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN invoice_timestamp COMMENT 'Invoice issuance time, UTC'")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN client_id COMMENT 'Client identifier (SAP KUNAG)'")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN amount COMMENT 'Positive integer amount in minor units'")
    spark.sql(f"ALTER TABLE {tbl} ALTER COLUMN currency_code COMMENT 'ISO-4217 three-letter currency'")

try:
    spark.sql(f"ALTER TABLE {fact_invoice_table} SET TAGS ('domain' = 'finance')")
    spark.sql(f"ALTER TABLE {fact_invoice_table} ALTER COLUMN client_id SET TAGS ('pii' = 'true')")
    spark.sql(f"ALTER TABLE {fact_invoice_table} ALTER COLUMN amount SET TAGS ('financial' = 'true')")
except Exception as exc:
    print(f"Skipping tag DDL (requires UC privileges): {exc}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Register the external SAP source
# MAGIC
# MAGIC Create an `ExternalMetadata` object representing the upstream SAP SD invoice table (VBRK) and an
# MAGIC external lineage relationship from it into the bronze table. External lineage is not recorded in
# MAGIC `system.access.*_lineage` and is read through the
# MAGIC [Unity Catalog External Lineage API](https://docs.databricks.com/aws/en/data-governance/unity-catalog/external-lineage).
# MAGIC
# MAGIC The generator lists external lineage for the gold table and for every upstream table found by the
# MAGIC column lineage walk, so this SAP → bronze relationship reaches the prompt once gold → silver → bronze
# MAGIC lineage is recorded.

# COMMAND ----------

from databricks.sdk.service.catalog import (
    ColumnRelationship,
    CreateRequestExternalLineage,
    DeleteRequestExternalLineage,
    ExternalLineageExternalMetadata,
    ExternalLineageObject,
    ExternalLineageTableInfo,
    ExternalMetadata,
    SystemType,
)

external_metadata_name = f"dqx_demo_sap_sd_invoices_{demo_schema_name}"
external_lineage_source = ExternalLineageObject(
    external_metadata=ExternalLineageExternalMetadata(name=external_metadata_name)
)
external_lineage_target = ExternalLineageObject(table=ExternalLineageTableInfo(name=bronze_table))
external_metadata_created = False
external_relationship_created = False

try:
    ws.external_metadata.create_external_metadata(
        ExternalMetadata(
            name=external_metadata_name,
            system_type=SystemType.SAP,
            entity_type="TABLE",
            description="SAP SD invoice headers (table VBRK)",
        )
    )
    external_metadata_created = True
    ws.external_lineage.create_external_lineage_relationship(
        CreateRequestExternalLineage(
            source=external_lineage_source,
            target=external_lineage_target,
            columns=[
                ColumnRelationship(source="VBELN", target="invoice_id"),
                ColumnRelationship(source="KUNAG", target="client_id"),
                ColumnRelationship(source="NETWR", target="amount"),
                ColumnRelationship(source="WAERK", target="currency_code"),
            ],
        )
    )
    external_relationship_created = True
    print("External lineage SAP → bronze created.")
except Exception as exc:
    print(f"Skipping external lineage setup (API unavailable or missing permission): {exc}")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Generate DQ rules using Unity Catalog metadata
# MAGIC
# MAGIC Passing the table as `input_config` is enough: its schema and Unity Catalog metadata are collected
# MAGIC automatically, with every enrichment enabled by default.
# MAGIC
# MAGIC **Note:** Unity Catalog records lineage in `system.access.column_lineage` asynchronously, so lineage for
# MAGIC freshly created tables may take some time to show up. Until it does, the upstream tables — and the SAP
# MAGIC external lineage attached to bronze — are not included in the prompt; comments and tags of the gold table
# MAGIC are available immediately. Check the `LLM prompt size breakdown` log entry to see which sources were
# MAGIC included, and re-run the cell later to see the effect of lineage.

# COMMAND ----------

checks = generator.generate_dq_rules_ai_assisted(
    user_input="generate quality checks for an invoice fact table",
    input_config=InputConfig(location=fact_invoice_table),
)
print("======== Generated checks =========")
print(yaml.safe_dump(checks, sort_keys=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Optional: customize the Unity Catalog metadata enrichment
# MAGIC
# MAGIC The `uc_metadata_config` argument is optional. Pass a `UnityCatalogMetadataConfig` only to tune or disable
# MAGIC individual enrichments, for example to keep the prompt small for large lineage graphs. Set
# MAGIC `column_upstream_lineage` or `external_lineage` to `None` to disable a lineage walk entirely.

# COMMAND ----------

from databricks.labs.dqx.config import ColumnUpstreamLineageConfig, UnityCatalogMetadataConfig

checks = generator.generate_dq_rules_ai_assisted(
    user_input="generate quality checks for an invoice fact table",
    input_config=InputConfig(location=fact_invoice_table),
    uc_metadata_config=UnityCatalogMetadataConfig(
        include_tags=False,
        column_upstream_lineage=ColumnUpstreamLineageConfig(depth=1, max_nodes=10),
        external_lineage=None,
    ),
)
print("======== Generated checks =========")
print(yaml.safe_dump(checks, sort_keys=False))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Apply the generated rules

# COMMAND ----------

display(dq_engine.apply_checks_by_metadata(spark.table(fact_invoice_table), checks))

# COMMAND ----------

# MAGIC %md
# MAGIC ### Cleanup

# COMMAND ----------

if external_relationship_created:
    try:
        ws.external_lineage.delete_external_lineage_relationship(
            DeleteRequestExternalLineage(source=external_lineage_source, target=external_lineage_target)
        )
    except Exception as exc:
        print(f"Could not delete external lineage relationship: {exc}")

if external_metadata_created:
    try:
        ws.external_metadata.delete_external_metadata(name=external_metadata_name)
    except Exception as exc:
        print(f"Could not delete external metadata: {exc}")

for tbl in (bronze_table, silver_table, fact_invoice_table):
    spark.sql(f"DROP TABLE IF EXISTS {tbl}")
