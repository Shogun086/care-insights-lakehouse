# Databricks notebook source
# MAGIC %md
# MAGIC # 1. Source files
# MAGIC Writes synthetic JSON files to the landing volume, as a hospital system would deliver them.
# MAGIC Run the job with `batch = 1` first. Use `batch = 2` later to imitate the next week's delivery.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

import json

from care.synthetic import make_batch, make_documents

batch = int(param("batch", "1"))
tables = {**make_batch(batch), "documents": make_documents(batch)}
for table, rows in tables.items():
    folder = f"{LANDING}/{table}"
    os.makedirs(folder, exist_ok=True)
    path = f"{folder}/batch_{batch}.json"
    if os.path.exists(path):
        print(f"{path} already delivered, leaving it alone")
        continue
    with open(path, "w") as f:
        f.write("\n".join(json.dumps(r) for r in rows))
    print(f"{path}: {len(rows)} rows")
