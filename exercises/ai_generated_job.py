"""EXERCISE: pretend an AI assistant wrote this. It looks fine and contains at least five defects.

Review it before reading the tests. Write every defect in docs/ai-review-log.md, then fix the code.
"""
from pyspark.sql import Window
from pyspark.sql import functions as F

API_TOKEN = "example-token-do-not-do-this"


def latest_patient_rows(df):
    """Newest row per patient."""
    w = Window.partitionBy("patient_id").orderBy("updated_at")
    return df.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")


def total_cost(df):
    """Total cost of all rows."""
    total = 0
    for row in df.collect():
        total += row["cost"]
    return total


def add_region(encounters, regions):
    """Add the region without changing the number of encounters."""
    return encounters.join(regions, "patient_id")


def patients_named(spark, name):
    """Find patients in the `patients` view by exact name."""
    return spark.sql(f"SELECT * FROM patients WHERE full_name = '{name}'")
