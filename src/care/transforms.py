"""Spark logic kept apart from notebooks so that it can be unit tested."""
from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


def split_valid_encounters(bronze: DataFrame):
    """Return (clean, quarantined). Duplicates are removed, broken rows are kept with a reason."""
    typed = (bronze
             .withColumn("admit_ts", F.to_timestamp("admit_ts"))
             .withColumn("discharge_ts", F.to_timestamp("discharge_ts")))
    reason = (F.when(F.col("encounter_id").isNull(), "missing encounter_id")
              .when(F.col("patient_id").isNull(), "missing patient_id")
              .when(F.col("admit_ts").isNull() | F.col("discharge_ts").isNull(), "bad timestamp")
              .when(F.col("discharge_ts") < F.col("admit_ts"), "discharge before admission"))
    checked = typed.withColumn("reason", reason)
    clean = checked.where("reason IS NULL").drop("reason").dropDuplicates(["encounter_id"])
    return clean, checked.where("reason IS NOT NULL")


def visit_features(encounters: DataFrame) -> DataFrame:
    """One row per discharge, using only visits up to and including that discharge."""
    seconds = F.col("discharge_ts").cast("timestamp").cast("long")
    last_90_days = (Window.partitionBy("patient_id").orderBy(seconds)
                    .rangeBetween(-90 * 86400, 0))
    los = (seconds - F.col("admit_ts").cast("timestamp").cast("long")) / 86400.0
    return (encounters
            .withColumn("visits_90d", F.count("*").over(last_90_days).cast("double"))
            .withColumn("los_days", los.cast("double"))
            .select("patient_id", F.col("discharge_ts").alias("feature_ts"), "visits_90d", "los_days")
            .dropDuplicates(["patient_id", "feature_ts"]))


def lab_features(labs: DataFrame) -> DataFrame:
    """Keyed on when the result was AVAILABLE, not when the sample was taken."""
    return (labs.select("patient_id", F.to_timestamp("available_ts").alias("feature_ts"),
                        F.col("creatinine").cast("double").alias("creatinine"))
            .groupBy("patient_id", "feature_ts").agg(F.max("creatinine").alias("creatinine")))


def readmission_labels(encounters: DataFrame, days: int = 30) -> DataFrame:
    """Label each discharge. Recent ones are dropped, because their outcome is not known yet."""
    w = Window.partitionBy("patient_id").orderBy("discharge_ts")
    last_seen = encounters.agg(F.max("discharge_ts").alias("data_end"))
    return (encounters.withColumn("next_admit", F.lead("admit_ts").over(w))
            .crossJoin(last_seen)
            .where(F.col("discharge_ts") <= F.col("data_end") - F.expr(f"INTERVAL {days} DAYS"))
            .withColumn("readmitted", F.coalesce(
                F.col("next_admit") <= F.col("discharge_ts") + F.expr(f"INTERVAL {days} DAYS"),
                F.lit(False)).cast("int"))
            .select("encounter_id", "patient_id", "discharge_ts", "readmitted"))


def point_in_time_join(labels: DataFrame, features: DataFrame, cols, ts="discharge_ts") -> DataFrame:
    """What Feature Store does for you, written by hand: latest feature at or before the event."""
    f = features.select("patient_id", "feature_ts", *cols)
    joined = labels.join(f, (labels.patient_id == f.patient_id) & (f.feature_ts <= labels[ts]), "left") \
                   .drop(f.patient_id)
    w = Window.partitionBy("encounter_id").orderBy(F.col("feature_ts").desc_nulls_last())
    return joined.withColumn("_rn", F.row_number().over(w)).where("_rn = 1").drop("_rn", "feature_ts")


def latest_value_join(labels: DataFrame, features: DataFrame, cols) -> DataFrame:
    """The WRONG way: newest value overall, even from after the event. Kept to show leakage."""
    w = Window.partitionBy("patient_id").orderBy(F.col("feature_ts").desc())
    newest = (features.withColumn("_rn", F.row_number().over(w)).where("_rn = 1")
              .select("patient_id", *cols))
    return labels.join(newest, "patient_id", "left")
