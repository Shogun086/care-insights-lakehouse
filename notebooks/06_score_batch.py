# Databricks notebook source
# MAGIC %md
# MAGIC # 6. Batch scoring
# MAGIC Scores only the discharges this model version has not scored yet. Running it twice changes nothing.

# COMMAND ----------

# MAGIC %pip install -q databricks-feature-engineering==0.21.0 scikit-learn
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

import time

import mlflow
from databricks.feature_engineering import FeatureEngineeringClient
from mlflow import MlflowClient
from pyspark.sql import functions as F

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.risk_scores (
    encounter_id STRING, patient_id STRING, discharge_ts TIMESTAMP, risk DOUBLE,
    model_version INT, scored_at TIMESTAMP)""")

mlflow.set_registry_uri("databricks-uc")
try:
    version = int(MlflowClient().get_model_version_by_alias(MODEL_NAME, "champion").version)
except mlflow.exceptions.MlflowException:
    dbutils.notebook.exit("No champion model yet. Run the care_train_model job, then run this job again.")

# COMMAND ----------

done = spark.table(f"{SILVER}.risk_scores").where(F.col("model_version") == version).select("encounter_id")
encounters = spark.table(f"{SILVER}.encounters").select("encounter_id", "patient_id", "discharge_ts")
todo = encounters.join(done, "encounter_id", "left_anti")
n = todo.count()
if n == 0:
    dbutils.notebook.exit(f"Nothing new to score for version {version}")

started = time.time()
scored = (FeatureEngineeringClient()
          .score_batch(model_uri=f"models:/{MODEL_NAME}/{version}", df=todo, result_type="double")
          .select("encounter_id", "patient_id", "discharge_ts", F.col("prediction").alias("risk"),
                  F.lit(version).cast("int").alias("model_version"), F.current_timestamp().alias("scored_at")))
scored.createOrReplaceTempView("new_scores")
spark.sql(f"""MERGE INTO {SILVER}.risk_scores t USING new_scores s
    ON t.encounter_id = s.encounter_id AND t.model_version = s.model_version
    WHEN NOT MATCHED THEN INSERT *""")

# COMMAND ----------

result = (spark.table(f"{SILVER}.risk_scores").where(F.col("model_version") == version)
          .agg(F.count("*").alias("rows"), F.countDistinct("encounter_id").alias("unique_rows"),
               F.sum(F.col("risk").isNull().cast("int")).alias("null_scores")).first())
expected = encounters.count()
if not (result["rows"] == result["unique_rows"] == expected) or result["null_scores"]:
    raise RuntimeError(f"Reconciliation failed: expected {expected}, got {result}")
print(f"Scored {n} discharges with version {version} in {time.time() - started:.0f}s. Reconciled.")
