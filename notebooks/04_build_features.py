# Databricks notebook source
# MAGIC %md
# MAGIC # 4. Feature tables
# MAGIC Two governed time series feature tables. Each row says what was known about a patient, and since when.

# COMMAND ----------

# MAGIC %pip install -q databricks-feature-engineering==0.21.0
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

from databricks.feature_engineering import FeatureEngineeringClient

from care.transforms import lab_features, visit_features

fe = FeatureEngineeringClient()
tables = {
    "visit_features": (visit_features(spark.table(f"{SILVER}.encounters")),
                       "Visits in the last 90 days and length of stay, as of each discharge"),
    "lab_features": (lab_features(spark.table(f"{SILVER}.labs")),
                     "Creatinine, dated by when the result became available"),
}
for name, (df, description) in tables.items():
    full_name = f"{SILVER}.{name}"
    if spark.catalog.tableExists(full_name):
        fe.write_table(name=full_name, df=df, mode="merge")
    else:
        fe.create_table(name=full_name, primary_keys=["patient_id", "feature_ts"],
                        timeseries_column="feature_ts", df=df, description=description)
    print(full_name, spark.table(full_name).count())
