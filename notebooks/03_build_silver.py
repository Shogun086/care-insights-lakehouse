# Databricks notebook source
# MAGIC %md
# MAGIC # 3. Silver and data quality
# MAGIC Good rows are merged. Broken rows go to a quarantine table with a reason, never silently dropped.
# MAGIC The result is passed to the job's quality gate as a task value.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

from pyspark.sql import functions as F

from care.transforms import split_valid_encounters

raw = spark.table(f"{BRONZE}.encounters")
clean, quarantined = split_valid_encounters(raw)
clean = clean.select("encounter_id", "patient_id", "admit_ts", "discharge_ts")

spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.encounters (
    encounter_id STRING NOT NULL, patient_id STRING NOT NULL, admit_ts TIMESTAMP, discharge_ts TIMESTAMP)
    CLUSTER BY (patient_id)""")
clean.createOrReplaceTempView("new_encounters")
spark.sql(f"""MERGE INTO {SILVER}.encounters t USING new_encounters s
    ON t.encounter_id = s.encounter_id
    WHEN NOT MATCHED THEN INSERT *""")
quarantined.write.mode("overwrite").option("overwriteSchema", "true").saveAsTable(f"{SILVER}.encounters_quarantine")

(spark.table(f"{BRONZE}.labs").dropDuplicates(["lab_id"])
 .withColumn("taken_ts", F.to_timestamp("taken_ts"))
 .withColumn("available_ts", F.to_timestamp("available_ts"))
 .drop("_source_file", "_ingested_at")
 .write.mode("overwrite").saveAsTable(f"{SILVER}.labs"))

# Patients arrive as a full snapshot, so keep the newest file only.
# insertInto keeps the table, and with it any column mask added in step 7.
spark.sql(f"""CREATE TABLE IF NOT EXISTS {SILVER}.patients
    (patient_id STRING, full_name STRING, mrn STRING, birth_year INT, region STRING)""")
newest = spark.table(f"{BRONZE}.patients").agg(F.max("_source_file")).first()[0]
(spark.table(f"{BRONZE}.patients").where(F.col("_source_file") == newest)
 .select("patient_id", "full_name", "mrn", "birth_year", "region")
 .write.mode("overwrite").insertInto(f"{SILVER}.patients"))

# COMMAND ----------

# Reconciliation: every bronze row must be accounted for.
total, bad = raw.count(), quarantined.count()
distinct_good = clean.count()
in_silver = spark.table(f"{SILVER}.encounters").count()
if distinct_good != in_silver:
    raise RuntimeError(f"Reconciliation failed: {distinct_good} clean rows but {in_silver} in silver")

pct = 100 * bad / max(total, 1)
ok = pct <= float(param("max_quarantine_pct", "5"))
print(f"bronze={total} silver={in_silver} quarantined={bad} ({pct:.2f}%) "
      f"duplicates={total - bad - distinct_good} gate={'pass' if ok else 'FAIL'}")
dbutils.jobs.taskValues.set("quality_ok", "true" if ok else "false")
