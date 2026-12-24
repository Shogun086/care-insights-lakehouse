# Exercise answers

Try it yourself first.

1. `latest_patient_rows` sorts ascending, so it returns the oldest row.
2. `total_cost` pulls every row to the driver and crashes on nulls.
3. `add_region` loses encounters with no region, and duplicates them when a patient is listed twice.
4. `patients_named` builds SQL from input, which allows injection.
5. `API_TOKEN` is a secret in source code. Use a secret scope, and rotate any real token that was committed.

```python
from pyspark.sql import Window
from pyspark.sql import functions as F


def latest_patient_rows(df):
    w = Window.partitionBy("patient_id").orderBy(F.col("updated_at").desc())
    return df.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")


def total_cost(df):
    return df.agg(F.coalesce(F.sum("cost"), F.lit(0.0))).first()[0]


def add_region(encounters, regions):
    return encounters.join(regions.dropDuplicates(["patient_id"]), "patient_id", "left")


def patients_named(spark, name):
    return spark.table("patients").where(F.col("full_name") == F.lit(name))
```

One more to think about: if two rows share the same `updated_at`, which one wins? Add a tiebreaker column so that the result is the same every time.
