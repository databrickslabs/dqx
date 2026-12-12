# Databricks notebook source
# MAGIC %md
# MAGIC # 📊 Row Anomaly Detection Demo
# MAGIC
# MAGIC ## Learn Row Anomaly Detection in 15 Minutes
# MAGIC
# MAGIC **Quickstart (5–10 minutes):**
# MAGIC - Train an anomaly model on sample data using DQX Row Anomaly Detection Engine
# MAGIC - Apply checks and see flagged anomalies
# MAGIC - View severity percentiles and top contributors
# MAGIC
# MAGIC **Dataset**: Simple sales transactions (universally relatable, no domain expertise required)
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## What is Row Anomaly Detection?
# MAGIC
# MAGIC - Standard rule-based checks catch *known* issues (nulls, ranges, formats).
# MAGIC - Row anomaly detection finds *unknown* patterns in rows across multiple columns.
# MAGIC - Use both together for better coverage.
# MAGIC
# MAGIC **Why row anomaly detection**
# MAGIC - Learns "normal" from data
# MAGIC - Learns a multi-column comparison; use a severity threshold to choose which rows to flag
# MAGIC - Complements rule-based checks rather than replacing them
# MAGIC
# MAGIC **Known vs Unknown Issues**
# MAGIC - **Known unknowns**: rule‑based checks (nulls, ranges, formats).
# MAGIC - **Unknown unknowns**: multi‑column or subtle patterns you didn’t anticipate.
# MAGIC
# MAGIC **Data Quality Monitoring (DQM) vs DQX Row Anomaly detection**
# MAGIC - **[Data Quality Monitoring (DQM)](https://docs.databricks.com/aws/en/data-quality-monitoring/anomaly-detection)**: uses table‑level signals such as row counts and commit patterns.
# MAGIC - **DQX Anomaly**: look for row‑level patterns within the data (per‑record anomalies with explanations).
# MAGIC - Use table-level monitoring and row-level checks together to investigate different classes of data quality issues.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## Prerequisites: Install DQX with Anomaly Support
# MAGIC
# MAGIC ```python
# MAGIC %pip install 'databricks-labs-dqx[anomaly]'
# MAGIC dbutils.library.restartPython()
# MAGIC ```
# MAGIC
# MAGIC **What's included in `[anomaly]` extras:**
# MAGIC - `scikit-learn` - Machine learning algorithms used for row anomaly detection
# MAGIC - `mlflow` - Model tracking and registry
# MAGIC - `shap` - Feature contributions for explainability
# MAGIC - `cloudpickle` - Model serialization
# MAGIC
# MAGIC **Note**: If you are using ML Runtime or Serverless compute, most dependencies are already pre-installed.
# MAGIC
# MAGIC **Permissions**: the demo writes tables and registers models in the catalog and schema you choose below (default `main.default`), so you need `USE CATALOG`, `USE SCHEMA`, `CREATE TABLE` and `CREATE MODEL` there, for example on a schema you own.
# MAGIC

# COMMAND ----------
# DBTITLE 1,Prerequisites: Install DQX with Anomaly Support

dbutils.widgets.text("test_library_ref", "", "Test Library Ref")

if dbutils.widgets.get("test_library_ref") != "":
    %pip install 'databricks-labs-dqx[anomaly] @ {dbutils.widgets.get("test_library_ref")}' --quiet
else:
    %pip install databricks-labs-dqx[anomaly] --quiet

%restart_python

# COMMAND ----------
# DBTITLE 1,Prerequisites: Configure test catalog and schema

default_catalog = "main"
default_schema = "default"

# Configure widgets for catalog and schema
dbutils.widgets.text("demo_catalog", default_catalog, "Catalog Name")
dbutils.widgets.text("demo_schema", default_schema, "Schema Name")

# COMMAND ----------
# DBTITLE 1,Keep the output readable

# MLflow prints these straight to stderr rather than through its logger, so raising its log level does
# not reach them. Each is a documented switch. Turned off here so this walkthrough's output shows what
# DQX did rather than six model URLs per training run; leave them on in your own work if the links help.
import os

os.environ["MLFLOW_PRINT_MODEL_URLS_ON_CREATION"] = "false"   # "View Logged Model at: ..."
os.environ["MLFLOW_SUPPRESS_PRINTING_URL_TO_STDOUT"] = "true"  # "View run ... at: ..."
os.environ["_MLFLOW_ENABLE_UC_TRACE_UPSELL"] = "false"         # the Unity Catalog trace-migration notice

# COMMAND ----------

# MAGIC %md
# MAGIC ## Section 1: Setup & Data Generation
# MAGIC

# COMMAND ----------
# DBTITLE 1,Setup engines

import pyspark.sql.functions as F
from pyspark.sql.types import *
from datetime import datetime, timedelta
import random
import numpy as np

from databricks.labs.dqx.anomaly.anomaly_engine import AnomalyEngine
from databricks.labs.dqx.anomaly.check_funcs import has_no_row_anomalies
from databricks.labs.dqx.engine import DQEngine
from databricks.labs.dqx.rule import DQDatasetRule, DQRowRule
from databricks.labs.dqx.check_funcs import is_not_null, is_in_range
from databricks.sdk import WorkspaceClient

# Initialize DQX engines
ws = WorkspaceClient()
anomaly_engine = AnomalyEngine(ws)
dq_engine = DQEngine(ws)

# Set seeds for reproducibility for demo purposes
random.seed(42)
np.random.seed(42)

print("✅ Setup complete!")

# COMMAND ----------
# DBTITLE 1,Data Generation

# Generate historical (training) data
def generate_historical_sales_data(
    num_rows: int = 1000,
):
    """
    Generate historical sales data (no synthetic anomalies).
    """
    data = []
    categories = ["Electronics", "Clothing", "Food", "Books", "Home"]
    regions = ["North", "South", "East", "West"]
    
    # Regional pricing patterns (normal baseline)
    region_patterns = {
        "North": {"base_amount": 200, "quantity": 5},
        "South": {"base_amount": 150, "quantity": 4},
        "East": {"base_amount": 180, "quantity": 4},
        "West": {"base_amount": 220, "quantity": 6},
    }
    
    start_date = datetime(2024, 1, 1, 9, 0)  # Jan 1, 2024, 9am
    
    for i in range(num_rows):
        transaction_id = f"TXN{i:06d}"
        category = random.choice(categories)
        region = random.choice(regions)
        pattern = region_patterns[region]
        
        # Generate timestamp (mostly business hours weekdays)
        days_offset = random.randint(0, 90)  # 3 months of data
        hours_offset = random.randint(0, 9)  # 9am-6pm = 9 hours
        date = start_date + timedelta(days=days_offset, hours=hours_offset)
        
        # Skip weekends for normal transactions
        if date.weekday() >= 5:  # Saturday=5, Sunday=6
            date = date - timedelta(days=date.weekday() - 4)  # Move to Friday
        
        # Normal transaction (tighter variance for more consistent patterns)
        amount = round(pattern["base_amount"] * random.uniform(0.85, 1.15), 2)
        quantity = max(1, int(np.random.normal(pattern["quantity"], 1)))
        
        # Ensure valid ranges (skip for injected nulls/negatives)
        if amount is not None:
            amount = max(10, min(10000, amount))
        if quantity is not None:
            quantity = max(1, min(150, quantity))  # Allow bulk orders up to 150
        
        data.append((transaction_id, date, amount, quantity, category, region))
    
    return data

# Generate historical data
print("🔄 Generating historical (training) data...\n")
train_rows = 5000
historical_data = generate_historical_sales_data(num_rows=train_rows)

schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("date", TimestampType(), False),
    StructField("amount", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("category", StringType(), False),
    StructField("region", StringType(), False),
])

df_train = spark.createDataFrame(historical_data, schema)

print("📊 Sample of sales transactions:")
display(df_train.orderBy("date", "transaction_id"))

total_train = df_train.count()
print(f"\n✅ Generated {total_train} historical transactions (for training)")

# COMMAND ----------
# DBTITLE 1,Save Test Data

# Get catalog and schema from widgets
catalog = dbutils.widgets.get("demo_catalog")
schema_name = dbutils.widgets.get("demo_schema")

print(f"📂 Using catalog: {catalog}")
print(f"📂 Using schema: {schema_name}\n")

train_table = f"{catalog}.{schema_name}.sales_transactions_train"
df_train.write.mode("overwrite").saveAsTable(train_table)

print(f"✅ Training data saved to: {train_table}")

# COMMAND ----------

# Set up registry table for tracking trained models (always use fully qualified table name)
registry_table = f"{catalog}.{schema_name}.anomaly_model_registry_101"
print(f"📋 Model registry table: {registry_table}")

# Clean up any existing registry from previous runs
spark.sql(f"DROP TABLE IF EXISTS {registry_table}")
print(f"✅ Registry ready for new models")


# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## Section 2: Train the Anomaly Model
# MAGIC
# MAGIC We’ll run:
# MAGIC - Simple rule checks (nulls, ranges)
# MAGIC - Row anomaly detection for unusual multi‑column patterns
# MAGIC
# MAGIC In DQX you can run all types of rules in the same run.

# COMMAND ----------
# DBTITLE 1,Train the Anomaly Model

# Train row anomaly detection model with zero configuration
print("🎯 Training row anomaly detection model...")
print("   DQX will automatically discover patterns in your data\n")

model_name_auto = f"{catalog}.{schema_name}.sales_auto"  # stored in Unity Catalog and must be fully qualified name
model_uri_auto = anomaly_engine.train(
    df=spark.table(train_table),
    model_name=model_name_auto,
    registry_table=registry_table  # must be fully qualified table name: catalog.schema.table_name
)

print(f"✅ Model trained successfully!")
print(f"   Model URI: {model_uri_auto}")

# View what DQX created for you
print(f"\n📋 Trained Models:\n")

display(
    spark.table(registry_table)
    .filter(F.col("identity.model_name").contains(model_name_auto))
    .select(
        "identity.model_name",
        "training.columns",
        "grouping.baseline_by",
        "training.training_rows",
        "training.training_time",
        "identity.status"
    )
    .orderBy("identity.model_name")
)

print("\n💡 DQX auto-discovered patterns and registered a model for scoring.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### About that warning
# MAGIC
# MAGIC Auto-discovery picked `date` as a feature, and DQX warned about it. That warning is worth reading
# MAGIC rather than scrolling past: a timestamp in `columns` becomes seven cyclical calendar features, which
# MAGIC is what you want when *when* something happened carries meaning, and is noise otherwise. The warning
# MAGIC names both escapes — `exclude_columns=['date']` to drop it, or `baseline_over_time='date'` to use it
# MAGIC as a time axis instead.
# MAGIC
# MAGIC It is left in here so the quickstart shows what auto-discovery actually does with your schema. On
# MAGIC this dataset it costs little, because the injected anomalies are large. See
# MAGIC [Comparing against time](https://databrickslabs.github.io/dqx/docs/guide/row_anomaly_detection/tuning#comparing-against-time)
# MAGIC for how to choose, and the `dqx_row_anomaly_distribution_transactions` demo for a dataset where it
# MAGIC changes the answer.
# MAGIC
# MAGIC ### Optional: View Models in the UI
# MAGIC
# MAGIC Your models are stored in Unity Catalog and registered within MLflow.
# MAGIC If you want to inspect them, open **Catalog Explorer** or **Experiments**.
# MAGIC

# COMMAND ----------

# MAGIC %md
# MAGIC ### Section 3: Generate an independent scoring batch containing some anomalies
# MAGIC

# COMMAND ----------
# DBTITLE 1,Generate an independent scoring batch containing anomalies

def inject_anomalies_and_dq_issues(
    base_rows: list[tuple],
    anomaly_rate: float = 0.02,
    dq_null_amount_rate: float = 0.01,
    dq_null_quantity_rate: float = 0.005,
    dq_negative_amount_rate: float = 0.005,
):
    """
    Take clean (normal) rows and inject anomalies + simple DQ issues.
    """
    rows = []
    for idx, row in enumerate(base_rows):
        transaction_id, date, amount, quantity, category, region = row
        transaction_id = f"NEW{idx:06d}"
        is_synthetic_anomaly = False
        negative_amount_injected = False

        dq_roll = random.random()
        if dq_roll < dq_null_amount_rate:
            amount = None
        elif dq_roll < dq_null_amount_rate + dq_null_quantity_rate:
            quantity = None
        elif dq_roll < dq_null_amount_rate + dq_null_quantity_rate + dq_negative_amount_rate:
            amount = -abs(amount)
            negative_amount_injected = True
        elif random.random() < anomaly_rate:
            is_synthetic_anomaly = True
            anomaly_type = random.choices(
                ["extreme_scale", "mismatch_pair", "timing_spike"],
                weights=[3, 3, 2],
            )[0]

            if anomaly_type == "extreme_scale":
                amount = round(amount * random.uniform(15, 25), 2)
                quantity = int(quantity * random.uniform(15, 25))
            elif anomaly_type == "mismatch_pair":
                # Large amount with tiny quantity (or vice versa)
                if random.random() < 0.5:
                    amount = round(amount * random.uniform(12, 20), 2)
                    quantity = max(1, int(quantity * random.uniform(0.05, 0.2)))
                else:
                    amount = round(amount * random.uniform(0.05, 0.2), 2)
                    quantity = int(quantity * random.uniform(12, 20))
            else:
                # Off-hours + large spike
                amount = round(amount * random.uniform(10, 18), 2)
                quantity = int(quantity * random.uniform(10, 18))
                date = date.replace(hour=random.choice([2, 3, 4, 22, 23]))

        if amount is not None and not negative_amount_injected:
            amount = max(10, min(10000, amount))
        if quantity is not None:
            quantity = max(1, min(150, quantity))

        rows.append((transaction_id, date, amount, quantity, category, region, is_synthetic_anomaly))
    return rows

print("🔄 Generating an independent scoring batch with injected anomalies...\n")

new_rows = 1000
anomaly_rate = 0.02
dq_null_amount_rate = 0.01
dq_null_quantity_rate = 0.005
dq_negative_amount_rate = 0.005
dq_issue_rate = dq_null_amount_rate + dq_null_quantity_rate + dq_negative_amount_rate

# Independent synthetic scoring rows from the same historical window; this is not a future holdout.
new_data_base = generate_historical_sales_data(num_rows=new_rows)
new_data = inject_anomalies_and_dq_issues(
    base_rows=new_data_base,
    anomaly_rate=anomaly_rate,
    dq_null_amount_rate=dq_null_amount_rate,
    dq_null_quantity_rate=dq_null_quantity_rate,
    dq_negative_amount_rate=dq_negative_amount_rate,
)

new_schema = StructType([
    StructField("transaction_id", StringType(), False),
    StructField("date", TimestampType(), False),
    StructField("amount", DoubleType(), True),
    StructField("quantity", IntegerType(), True),
    StructField("category", StringType(), False),
    StructField("region", StringType(), False),
    StructField("is_synthetic_anomaly", BooleanType(), False),
])

df_new = spark.createDataFrame(new_data, new_schema)

print("📊 Sample of the independent scoring batch:")
display(df_new.orderBy("date", "transaction_id"))

total_new = df_new.count()
print(f"\n✅ Generated {total_new} independent scoring transactions")
print(f"   Injected anomalies: ~{int(total_new * anomaly_rate)} ({anomaly_rate*100:.0f}%)")
print(f"   Injected rule issues: ~{int(total_new * dq_issue_rate)} ({dq_issue_rate*100:.1f}%)")

new_table = f"{catalog}.{schema_name}.sales_transactions_new"
df_new.write.mode("overwrite").saveAsTable(new_table)
print(f"✅ Independent scoring batch saved to: {new_table}")

# Score from the saved table, as you would in production: Spark scores a table in parallel, while a
# small in-memory DataFrame like the one generated above is scored several times more slowly.
df_new = spark.table(new_table)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Section 4: Apply checks including row anomaly detection
# MAGIC
# MAGIC Now apply row anomaly detection + rule-based checks to the **independent scoring batch**.

# COMMAND ----------
# DBTITLE 1,Apply quality checks

print("🔍 Applying quality checks to the independent scoring batch...\n")

# Define all quality checks, use default criticality="error"
checks_combined = [
    # Rule-based checks for known issues and thresholds
    DQRowRule(check_func=is_not_null, check_func_kwargs={"column": "transaction_id"}),
    DQRowRule(check_func=is_not_null, check_func_kwargs={"column": "amount"}),
    DQRowRule(check_func=is_in_range, check_func_kwargs={"column": "amount", "min_limit": 0, "max_limit": 100000}),
    DQRowRule(check_func=is_not_null, check_func_kwargs={"column": "quantity"}),
    DQRowRule(check_func=is_in_range, check_func_kwargs={"column": "quantity", "min_limit": 1, "max_limit": 1000}),
    
    # Row anomaly detection for unusual patterns
    DQDatasetRule(
        check_func=has_no_row_anomalies,
        check_func_kwargs={
            "model_name": model_name_auto,
            "registry_table": registry_table
        }
    )
]

# Scoring runs the model, its feature contributions and the AI explanations, so do it once and save the
# result. Every count and display below then reads the saved table instead of scoring again.
scored_table = f"{catalog}.{schema_name}.sales_transactions_scored"
dq_engine.apply_checks(df_new, checks_combined).write.mode("overwrite").saveAsTable(scored_table)
df_scored = spark.table(scored_table)

df_valid = dq_engine.get_valid(df_scored)
df_quarantine = dq_engine.get_invalid(df_scored)

display(df_quarantine)

print("\n💡 Summary:")
print("   • We trained on historical data and applied checks to an independent scoring batch from the same window.")
print("   • Default threshold 95 flags rows above the 95th percentile of training severity.")
print("   • The share flagged in another batch can differ; tune the cutoff based on alert tolerance.")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## Section 5a: (Optional) Review Results to understand why some records are anomalous
# MAGIC
# MAGIC You’ll see flagged anomalies, severity percentiles, and top contributors.
# MAGIC
# MAGIC This section is optional. Skip if you only want the quickstart.
# MAGIC
# MAGIC In the quarantine dataset we can find the regular `_error` and `_warnings` reporting columns, and `_dq_info` column (array of structs). The first check's info is at `_dq_info[0]`; `_dq_info[0].anomaly` includes:
# MAGIC - `severity_percentile` (0–100): percentile of anomaly severity
# MAGIC - `score`: raw model score (diagnostic only)
# MAGIC - `contributions`: feature-level explanations

# COMMAND ----------
# DBTITLE 1,Review Results

anomaly = F.col("_dq_info").getItem(0).getField("anomaly")
is_anomaly = F.coalesce(anomaly.getField("is_anomaly"), F.lit(False))
# df_scored holds every source row, including rule-only failures and duplicate IDs; df_anomaly_only keeps
# just the rows the model flagged.
assert df_new.exceptAll(df_scored.select(*df_new.columns)).count() == 0
assert df_scored.select(*df_new.columns).exceptAll(df_new).count() == 0
df_anomaly_only = df_scored.filter(is_anomaly)
score_col = F.col("_dq_info").getItem(0).getField("anomaly").getField("score")
severity_col = F.col("_dq_info").getItem(0).getField("anomaly").getField("severity_percentile")
percentile_band = (
    F.when(severity_col >= 98, F.lit("p98+ (top 2%)"))
    .when(severity_col >= 95, F.lit("p95-98 (top 5%)"))
    .when(severity_col >= 90, F.lit("p90-95 (top 10%)"))
    .otherwise(F.lit("<p90 (bottom 90%)"))
)
total_scored = df_scored.count()
anomalies_count = df_anomaly_only.count()
rule_only_failures = df_quarantine.filter(~is_anomaly).count()
unscored_count = df_scored.filter(score_col.isNull()).count()
assert unscored_count == 0

print(f"✅ Quality checks complete!")
print(f"\n📊 Results:")
print(f"   Total new transactions: {total_new}")
print(f"   Anomalies found: {anomalies_count} ({(anomalies_count / total_new) * 100:.1f}%)")
print(f"   Rule-only quarantine rows: {rule_only_failures}")
print(f"   Rows without a score (for example, unseen groups): {unscored_count}")
print("ℹ️  Each record receives a severity percentile.")
print("   The percentile threshold decides whether a record is flagged as anomalous.")
print("   Even records that are not flagged still get severity for analysis.")
print("   Higher percentile = more severe relative to training data.")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Read model metrics separately from data quality failures
# MAGIC
# MAGIC The `is_synthetic_anomaly` label marks only the planted **model** anomalies. Rows with a null
# MAGIC amount, null quantity, or negative amount are deliberate DQ faults, so they keep that label set to
# MAGIC `false`. The explicit rule-only quarantine count above reports DQ-fault rows that are not also model
# MAGIC flagged. The confusion matrix is relative to planted model anomalies: its `FP` count includes
# MAGIC injected null/negative fault rows that the model also flags, so it is not proof that every model flag
# MAGIC is wrong.

# COMMAND ----------

# Sanity check: did we catch the injected anomalies? These are row counts, so duplicate transaction IDs
# remain in the evaluation rather than being silently deduplicated.
synthetic_total = df_scored.filter(F.col("is_synthetic_anomaly") == True).count()
synthetic_caught = df_scored.filter(
    (F.col("is_synthetic_anomaly") == True)
    & is_anomaly
).count()
true_positive = df_scored.filter((F.col("is_synthetic_anomaly") == True) & is_anomaly).count()
false_positive = df_scored.filter((F.col("is_synthetic_anomaly") == False) & is_anomaly).count()
false_negative = df_scored.filter((F.col("is_synthetic_anomaly") == True) & ~is_anomaly).count()
true_negative = df_scored.filter((F.col("is_synthetic_anomaly") == False) & ~is_anomaly).count()
if synthetic_total > 0:
    recall = synthetic_caught / synthetic_total * 100
    print(f"\n✅ Synthetic anomalies injected: {synthetic_total}")
    print(f"   Synthetic anomalies caught: {synthetic_caught} ({recall:.1f}% recall)")
print(
    f"   Row confusion counts: TP={true_positive}, FP={false_positive}, "
    f"FN={false_negative}, TN={true_negative}"
)
print(f"\n🔝 Top 10 anomalies:\n")

display(df_anomaly_only.orderBy(severity_col.desc(), F.col("transaction_id").asc()).select(
    "transaction_id", "date", "amount", "quantity", "category", "region",
    F.round(severity_col, 1).alias("severity_percentile"),
    F.round(score_col, 3).alias("anomaly_score"),
    percentile_band.alias("severity_band"),
).limit(10))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Section 5b: AI explanations
# MAGIC
# MAGIC AI explanations are **on by default** — the checks in Section 4 already produced
# MAGIC `_dq_info[0].anomaly.ai_explanation` (a plain-language `narrative`, `business_impact`,
# MAGIC `action`, and the deterministic `top_features` pattern). The LLM call runs **inside Spark**
# MAGIC via the SQL `ai_query` function against a Databricks Model Serving endpoint — no extra
# MAGIC dependency, and rows are grouped to bound explanation work with `max_groups`. The exact number
# MAGIC of endpoint requests depends on Spark execution and retries. This requires **Databricks serverless compute or Databricks Runtime 15.4 LTS
# MAGIC or above** (where `ai_query` is available). If `ai_query` is unavailable or no endpoint is
# MAGIC reachable, explanations are skipped with a warning and scoring still completes.
# MAGIC
# MAGIC This cell reads the explanations from the results saved in Section 4. The comments show how to
# MAGIC override the endpoint or turn explanations off; none of these options are required.

# COMMAND ----------
# DBTITLE 1,AI explanations (on by default)

# All optional; add any of these to check_func_kwargs of has_no_row_anomalies:
#   "enable_ai_explanation": False,                                           # turn explanations off
#   "ai_explanation_llm_model_config": {"model_name": "databricks-claude-sonnet-4-5"},  # override endpoint
#   "redact_columns": ["region"],                                             # keep sensitive names out of the prompt
#   "max_groups": 500,                                                        # bound eligible explanation groups per run

explanation = anomaly.getField("ai_explanation")
print("🤖 Top anomalies with AI explanations:\n")
display(
    df_anomaly_only
    .orderBy(anomaly.getField("severity_percentile").desc(), F.col("transaction_id").asc())
    .select(
        "transaction_id",
        "amount",
        "quantity",
        F.round(anomaly.getField("severity_percentile"), 1).alias("severity_percentile"),
        explanation.getField("top_features").alias("top_features"),
        F.substring(explanation.getField("narrative"), 1, 240).alias("why_flagged"),
        explanation.getField("business_impact").alias("business_impact"),
        explanation.getField("action").alias("suggested_action"),
    )
    .limit(10)
)

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC ## Section 6: (Optional) Threshold Tradeoffs
# MAGIC
# MAGIC This section is optional. Skip if you only want the quickstart.

# COMMAND ----------
# DBTITLE 1,Threshold Tradeoffs

print("📌 Summary:")
print("   • Default threshold = 95 (above the 95th percentile of training severity; not a fixed batch share).")
print("   • Raise it to reduce alerts; lower it to catch more.")
print("   • The right setting depends on your data distribution and risk tolerance.")

# (Optional) Quick normal vs anomaly sanity check
print("🔍 Sanity check (severity < 95 vs ≥ 95):\n")
normal_count = df_scored.filter(severity_col < 95).count()
anomaly_count = df_scored.filter(severity_col >= 95).count()
print(f"   Normal: {normal_count} ({normal_count/total_scored*100:.1f}%)")
print(f"   Anomaly: {anomaly_count} ({anomaly_count/total_scored*100:.1f}%)")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ### Tuning the Threshold
# MAGIC
# MAGIC Threshold is a percentile cutoff:
# MAGIC - Lower (e.g., 90) = more alerts
# MAGIC - Higher (e.g., 98) = fewer alerts
# MAGIC
# MAGIC We already scored all records, so you can change thresholds without re‑scoring.
# MAGIC

# COMMAND ----------
# DBTITLE 1,Tuning the Threshold

# Try different thresholds
print("🎚️  Testing Different Thresholds:\n")
print("Threshold | Anomalies | % of Data | Interpretation")
print("-" * 70)

thresholds = [90, 95, 98]
total_count = total_scored

for threshold in thresholds:
    anomaly_count = df_scored.filter(severity_col >= threshold).count()
    percentage = (anomaly_count / total_count) * 100

    if threshold < 95:
        interpretation = "Sensitive (more alerts)"
    elif threshold == 95:
        interpretation = "Balanced (default)"
    else:
        interpretation = "Strict (fewer alerts)"

    print(f"   {threshold:>3d}   |   {anomaly_count:4d}    |  {percentage:5.1f}%  | {interpretation}")

print("\n💡 Start at 95, then explore thresholds on your data to balance noise vs. missed anomalies.")
print("   Read the threshold as an alert budget rather than a confidence score: 95 means 'above the 95th")
print("   percentile of training severity'. This batch may flag more or fewer rows, so use the sweep to")
print("   choose an alert workload. A row at severity 97 is in the top 3% most unusual; it is not 97% likely to be bad.")

# COMMAND ----------
# DBTITLE 1,Tuning the Threshold

# Borderline slice (optional)
borderline = df_scored.filter((severity_col >= 90) & (severity_col < 95)).orderBy(
    severity_col.desc(), F.col("transaction_id").asc()
)
print(f"\nBorderline (90-<95) examples: {borderline.count()}")
display(borderline.select(
    "transaction_id", "amount", "quantity",
    F.round(severity_col, 1).alias("severity_percentile"),
    F.round(score_col, 3).alias("score"),
).limit(5))

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## Section 7: (Optional) Manual Column Selection
# MAGIC
# MAGIC Skip this if you only want the quickstart.
# MAGIC
# MAGIC We will train a model with specific columns. While applying the row anomaly detection check, only the columns the model was trained on will be used.
# MAGIC
# MAGIC This is important in production when you need strict feature control. When columns are omitted, DQX discovers up to ten suitable feature columns and may select grouping columns.

# COMMAND ----------
# DBTITLE 1,Training with Manual Column Selection

print("🎯 Training model with manual column selection...\n")
model_name_manual = f"{catalog}.{schema_name}.sales_manual"  # stored in Unity Catalog and must be fully qualified name
model_uri_manual = anomaly_engine.train(
    df=spark.table(train_table),
    columns=["amount", "quantity"],  # Explicitly specify numeric columns only
    model_name=model_name_manual,
    registry_table=registry_table
)

print(f"✅ Manual model trained!")
print(f"   Model URI: {model_uri_manual}")
print(f"\n💡 Manual selection is useful in production when you want strict feature control.")

# COMMAND ----------
# DBTITLE 1,Manual Column Selection

# Score with manual model
print("🔍 Scoring with manual model...\n")

checks_manual = [
    DQDatasetRule(
        check_func=has_no_row_anomalies,
        check_func_kwargs={
            "model_name": model_name_manual,
            "threshold": 95.0,
            "registry_table": registry_table
            # we don't specify which column to apply the anomaly check on; the same columns that were selected for the training are used
        }
    )
]

# As in Section 4, score once and save the result.
scored_manual_table = f"{catalog}.{schema_name}.sales_transactions_scored_manual"
dq_engine.apply_checks(df_new, checks_manual).write.mode("overwrite").saveAsTable(scored_manual_table)
df_scored_manual = spark.table(scored_manual_table)
df_quarantine_manual = dq_engine.get_invalid(df_scored_manual)

print(f"⚠️  Manual model found {df_quarantine_manual.count()} anomalies")
print(f"   (Auto model found {df_anomaly_only.count()} anomalies)")
print(f"\n🔝 Top 5 anomalies from manual model:\n")


_dq_info_severity = F.col("_dq_info").getItem(0).getField("anomaly").getField("severity_percentile")
_dq_info_score = F.col("_dq_info").getItem(0).getField("anomaly").getField("score")
display(df_quarantine_manual.orderBy(_dq_info_severity.desc(), F.col("transaction_id").asc()).select(
    "transaction_id", "amount", "quantity", "date",
    F.round(_dq_info_severity, 1).alias("severity_percentile"),
    F.round(_dq_info_score, 3).alias("score")
).limit(5))

print("\n💡 Different features → different anomalies. That’s expected.")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## Section 8: (Optional) Feature Contributions
# MAGIC
# MAGIC Skip this if you only want the quickstart.
# MAGIC
# MAGIC ### Advanced Options (Reference)
# MAGIC
# MAGIC **Scoring options (`has_no_row_anomalies`):**
# MAGIC - `threshold` (float, finite value in [0, 100)): percentile cutoff (default 95)
# MAGIC - `enable_contributions` (bool): feature contributions in `_dq_info[0].anomaly`
# MAGIC - `enable_confidence_std` (bool): confidence estimate (std dev across ensemble)
# MAGIC - `drift_threshold` (float): drift detection sensitivity
# MAGIC - `row_filter` (str): SQL filter applied before scoring
# MAGIC
# MAGIC **Training options (`AnomalyEngine.train` / `AnomalyParams`):**
# MAGIC - `columns` (list[str]): explicit feature list (disables auto‑discovery)
# MAGIC - `baseline_by` (list[str]): columns naming the group each metric is judged against
# MAGIC - `baseline_over_time` (str): a timestamp column used as the *axis* each metric is measured along,
# MAGIC   rather than as calendar features
# MAGIC - `sample_fraction`, `max_rows`: training sample controls
# MAGIC - `ensemble_size`: number of models in the ensemble
# MAGIC - `profile` (str): which detector decides a row is unusual, `"distribution"` (default) or `"correlation"`
# MAGIC
# MAGIC These are optional — the demo uses defaults for simplicity.
# MAGIC

# COMMAND ----------
# DBTITLE 1,Advanced Options (Reference)

# Feature contributions are on by default ("enable_contributions": True), so the manual model's results
# saved in Section 7 already include them.
print("🎯 Top Anomalies with Explanations:\n")

# Filter by _errors column (standard DQX pattern) to get flagged anomalies
anomalies_explained = df_scored_manual.filter(
    F.size(F.col("_errors")) > 0
).orderBy(
    F.col("_dq_info").getItem(0).getField("anomaly").getField("severity_percentile").desc(),
    F.col("transaction_id").asc(),
).limit(5)

_dq_severity = F.col("_dq_info").getItem(0).getField("anomaly").getField("severity_percentile")
_dq_score = F.col("_dq_info").getItem(0).getField("anomaly").getField("score")
_dq_contrib = F.col("_dq_info").getItem(0).getField("anomaly").getField("contributions")
display(anomalies_explained.select(
    "transaction_id",
    "amount",
    "quantity",
    F.date_format("date", "yyyy-MM-dd HH:mm").alias("date"),
    F.round(_dq_severity, 1).alias("severity_percentile"),
    F.round(_dq_score, 3).alias("score"),
    _dq_contrib.alias("contributions").alias("why_anomalous")
))

print("\n💡 Contributions show which features most influenced the anomaly.")
print("   Focus on features with the highest % contribution.")

# COMMAND ----------
# DBTITLE 1,Advanced Options (Reference)

# Show one detailed example
print("🔎 Detailed Example - Top Anomaly:\n")

# Extract the columns for easier access
anomalies_flattened = anomalies_explained.select(
    "transaction_id",
    "amount",
    "quantity",
    "date",
    F.col("_dq_info").getItem(0).getField("anomaly").getField("severity_percentile").alias("severity_percentile"),
    F.col("_dq_info").getItem(0).getField("anomaly").getField("score").alias("score"),
    F.col("_dq_info").getItem(0).getField("anomaly").getField("contributions").alias("contributions"),
)

top_anomaly = anomalies_flattened.orderBy(
    F.col("severity_percentile").desc(), F.col("transaction_id").asc()
).first()

if top_anomaly is None:
    print("No anomaly with contributions is available for the optional detailed example.")
else:
    print(f"Transaction ID: {top_anomaly['transaction_id']}")
    severity = top_anomaly['severity_percentile']
    score = top_anomaly['score']
    amount = top_anomaly['amount']
    print(f"Severity Percentile: {severity:.1f}" if severity is not None else "Severity Percentile: null")
    print(f"Anomaly Score (raw): {score:.3f}" if score is not None else "Anomaly Score (raw): null")
    print(f"\nTransaction Details:")
    print(f"   Amount: ${amount:.2f}" if amount is not None else "   Amount: null")
    print(f"   Quantity: {top_anomaly['quantity']}")
    print(f"   Date: {top_anomaly['date']}")
    print(f"\nFeature Contributions:")

    contributions = top_anomaly['contributions']
    visible_contrib = (
        [(feature, value) for feature, value in contributions.items() if value is not None and value > 0]
        if contributions
        else []
    )
    if visible_contrib:
        # Sort by contribution value, then feature name for deterministic ties.
        sorted_contrib = sorted(visible_contrib, key=lambda item: (-item[1], item[0]))
        for feature, value in sorted_contrib[:3]:  # Top 3
            print(f"   {feature}: {value:.1f}% contribution")

        print(f"\n🎯 Investigation Tip:")
        top_feature = sorted_contrib[0][0]
        if "amount" in top_feature:
            print(f"   → Check for pricing errors or incorrect price feeds")
        elif "quantity" in top_feature:
            print(f"   → Investigate bulk order or inventory issue")
        elif "date" in top_feature or "hour" in top_feature:
            print(f"   → Review transaction timing - off-hours activity?")
    else:
        print("   (No detailed contributions available)")

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ## Summary & Next Steps
# MAGIC
# MAGIC **Key takeaways:**
# MAGIC - You can apply row anomaly detection and rule-based checks together.
# MAGIC - Start with threshold 95 (default), tune as needed.
# MAGIC - Use contributions to triage anomalies faster.
# MAGIC
# MAGIC **Apply to your data:**
# MAGIC ```python
# MAGIC # Replace with your table
# MAGIC model = anomaly_engine.train(
# MAGIC     df=spark.table("your_catalog.your_schema.your_table"),
# MAGIC     model_name="your_catalog.your_schema.your_model_name",
# MAGIC     registry_table="your_catalog.your_schema.dqx_anomaly_models",
# MAGIC )
# MAGIC
# MAGIC checks = [
# MAGIC     DQDatasetRule(
# MAGIC         check_func=has_no_row_anomalies,
# MAGIC         check_func_kwargs={
# MAGIC             "model_name": "your_catalog.your_schema.your_model_name",
# MAGIC             "registry_table": "your_catalog.your_schema.dqx_anomaly_models",
# MAGIC         },
# MAGIC     )
# MAGIC ]
# MAGIC df_scored = dq_engine.apply_checks(your_df, checks)
# MAGIC ```
# MAGIC
# MAGIC **Optional next steps:**
# MAGIC - Add grouping (`baseline_by`), a time baseline (`baseline_over_time`), drift detection, and scheduled scoring.
# MAGIC - Automate retraining and alerting.

# COMMAND ----------

# MAGIC %md
# MAGIC ---
# MAGIC
# MAGIC ### 📚 Resources
# MAGIC
# MAGIC - [DQX Row Anomaly Detection Documentation](https://databrickslabs.github.io/dqx/guide/row_anomaly_detection)
# MAGIC - [API Reference](https://databrickslabs.github.io/dqx/reference/quality_checks#has_no_row_anomalies)
# MAGIC - [Data Quality Monitoring (DQM)](https://docs.databricks.com/aws/en/data-quality-monitoring/anomaly-detection/#-table-quality-details)
# MAGIC
# MAGIC ### 🎉 You're Ready!
# MAGIC
# MAGIC You now understand:
# MAGIC - ✅ What row anomaly detection is and when to use it
# MAGIC - ✅ How to implement it with minimal configuration
# MAGIC - ✅ How to interpret and tune results
# MAGIC - ✅ How to integrate it into production
# MAGIC
# MAGIC **Start detecting anomalies in your data today!** 🚀
# MAGIC
