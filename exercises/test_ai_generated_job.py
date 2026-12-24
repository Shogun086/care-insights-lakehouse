"""These fail until you fix ai_generated_job.py. Do not change the tests."""
import inspect

import ai_generated_job as job


def test_latest_row_is_really_the_latest(spark):
    df = spark.createDataFrame([("P1", 1, "old"), ("P1", 2, "new")], "patient_id STRING, updated_at INT, v STRING")
    assert job.latest_patient_rows(df).first().v == "new"


def test_total_cost_handles_nulls_without_collecting(spark):
    df = spark.createDataFrame([(1.0,), (None,), (2.0,)], "cost DOUBLE")
    assert job.total_cost(df) == 3.0
    assert "collect(" not in inspect.getsource(job.total_cost)


def test_add_region_keeps_every_encounter_once(spark):
    enc = spark.createDataFrame([("E1", "P1"), ("E2", "P9")], "encounter_id STRING, patient_id STRING")
    reg = spark.createDataFrame([("P1", "north"), ("P1", "north")], "patient_id STRING, region STRING")
    assert sorted(r.encounter_id for r in job.add_region(enc, reg).collect()) == ["E1", "E2"]


def test_name_search_is_safe_from_injection(spark):
    spark.createDataFrame([("P1", "A"), ("P2", "B")], "patient_id STRING, full_name STRING") \
         .createOrReplaceTempView("patients")
    assert job.patients_named(spark, "x' OR '1'='1").count() == 0


def test_no_secret_in_the_code():
    assert not hasattr(job, "API_TOKEN")
