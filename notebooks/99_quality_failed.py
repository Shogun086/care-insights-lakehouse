# Databricks notebook source
# Reached only when the quality gate is false. Failing here makes the run visibly red.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

display(spark.sql(f"SELECT reason, count(*) AS n FROM {SILVER}.encounters_quarantine GROUP BY reason"))
raise RuntimeError("Too many quarantined rows. Scoring was stopped. See the reasons above.")
