# Databricks notebook source
# MAGIC %md
# MAGIC # 8. Embeddings and a search index that stays in sync
# MAGIC Changes in the documents flow to a chunk table, then to the index.
# MAGIC The last cell proves that the two match, including edits and deletions.

# COMMAND ----------

# MAGIC %pip install -q databricks-ai-search==0.85
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

import time
from datetime import timedelta

from databricks.ai_search.client import AISearchClient
from pyspark.sql import functions as F

from care.rag import chunk_document

ENDPOINT = param("search_endpoint", "care_search")
EMBEDDING = param("embedding_endpoint", "databricks-gte-large-en")
CHUNKS, INDEX = f"{GOLD}.care_chunks", f"{GOLD}.care_chunks_index"

docs = spark.table(f"{BRONZE}.documents")
newest = docs.agg(F.max("_source_file")).first()[0]
rows = [c for d in docs.where(F.col("_source_file") == newest).collect() for c in chunk_document(d.asDict())]

spark.sql(f"""CREATE TABLE IF NOT EXISTS {CHUNKS} (
    chunk_id STRING NOT NULL, section_id STRING, programme STRING, chunk_text STRING, content_hash STRING)
    TBLPROPERTIES (delta.enableChangeDataFeed = true)""")
(spark.createDataFrame(rows, "chunk_id STRING, section_id STRING, programme STRING, chunk_text STRING, content_hash STRING")
 .createOrReplaceTempView("new_chunks"))
display(spark.sql(f"""MERGE INTO {CHUNKS} t USING new_chunks s ON t.chunk_id = s.chunk_id
    WHEN MATCHED AND t.content_hash <> s.content_hash THEN UPDATE SET *
    WHEN NOT MATCHED THEN INSERT *
    WHEN NOT MATCHED BY SOURCE THEN DELETE"""))

# COMMAND ----------

client = AISearchClient(disable_notice=True)
if not client.endpoint_exists(ENDPOINT):
    client.create_endpoint_and_wait(ENDPOINT, endpoint_type="STANDARD", timeout=timedelta(minutes=45))

if client.index_exists(ENDPOINT, INDEX):
    index = client.get_index(ENDPOINT, INDEX)
    index.sync()
else:
    index = client.create_delta_sync_index(
        endpoint_name=ENDPOINT, index_name=INDEX, source_table_name=CHUNKS, primary_key="chunk_id",
        pipeline_type="TRIGGERED", embedding_source_column="chunk_text",
        embedding_model_endpoint_name=EMBEDDING)
index.wait_until_ready(verbose=True, timeout=timedelta(minutes=45), wait_for_updates=True)

# COMMAND ----------


def index_contents():
    """Every row in the index. Works because this index is far smaller than num_results."""
    hits = index.similarity_search(query_text="programme", columns=["chunk_id", "content_hash"], num_results=200)
    return {r[0]: r[1] for r in hits.get("result", {}).get("data_array") or []}


table = {r["chunk_id"]: r["content_hash"] for r in spark.table(CHUNKS).collect()}
if len(table) >= 200:
    raise RuntimeError("Too many chunks for this check. Compare counts and a sample instead.")
for attempt in range(20):
    found = index_contents()
    if found == table:
        break
    time.sleep(30)
else:
    missing, extra = table.keys() - found.keys(), found.keys() - table.keys()
    stale = {k for k in table.keys() & found.keys() if table[k] != found[k]}
    raise RuntimeError(f"Index out of sync. missing={missing} extra={extra} stale={stale}")
print(f"Index matches the table: {len(table)} chunks")
