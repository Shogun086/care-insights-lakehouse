# Databricks notebook source
# MAGIC %md
# MAGIC # 2. Bronze
# MAGIC Auto Loader remembers which files it has read, so a rerun or retry never loads a file twice.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

from pyspark.sql import functions as F

SCHEMAS = {
    "patients": "patient_id STRING, full_name STRING, mrn STRING, birth_year INT, region STRING",
    "encounters": "encounter_id STRING, patient_id STRING, admit_ts STRING, discharge_ts STRING",
    "labs": "lab_id STRING, patient_id STRING, taken_ts STRING, available_ts STRING, creatinine DOUBLE",
    "documents": "section_id STRING, programme STRING, title STRING, body STRING",
}
for table, schema in SCHEMAS.items():
    query = (spark.readStream.format("cloudFiles")
             .option("cloudFiles.format", "json")
             .schema(schema)
             .load(f"{LANDING}/{table}")
             .withColumn("_source_file", F.col("_metadata.file_path"))
             .withColumn("_ingested_at", F.current_timestamp())
             .writeStream
             .option("checkpointLocation", f"{LANDING}/_checkpoints/{table}")
             .trigger(availableNow=True)
             .toTable(f"{BRONZE}.{table}"))
    query.awaitTermination()
    print(table, spark.table(f"{BRONZE}.{table}").count())
