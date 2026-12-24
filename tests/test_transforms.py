from datetime import datetime as dt

from care import transforms as T

ENC = "encounter_id STRING, patient_id STRING, admit_ts TIMESTAMP, discharge_ts TIMESTAMP"


def test_bad_rows_are_quarantined_and_duplicates_removed(spark):
    rows = [("E1", "P1", "2026-01-01 00:00:00", "2026-01-03 00:00:00"),
            ("E1", "P1", "2026-01-01 00:00:00", "2026-01-03 00:00:00"),
            ("E2", None, "2026-01-01 00:00:00", "2026-01-03 00:00:00"),
            ("E3", "P1", "2026-01-05 00:00:00", "2026-01-03 00:00:00")]
    df = spark.createDataFrame(rows, "encounter_id STRING, patient_id STRING, admit_ts STRING, discharge_ts STRING")
    clean, bad = T.split_valid_encounters(df)
    assert [r.encounter_id for r in clean.collect()] == ["E1"]
    assert {r.reason for r in bad.collect()} == {"missing patient_id", "discharge before admission"}


def test_visit_count_uses_only_the_past_90_days(spark):
    df = spark.createDataFrame([
        ("E1", "P1", dt(2026, 1, 1), dt(2026, 1, 2)),
        ("E2", "P1", dt(2026, 2, 1), dt(2026, 2, 3)),
        ("E3", "P1", dt(2026, 9, 1), dt(2026, 9, 2))], ENC)
    got = {r.feature_ts: r.visits_90d for r in T.visit_features(df).collect()}
    assert got == {dt(2026, 1, 2): 1, dt(2026, 2, 3): 2, dt(2026, 9, 2): 1}


def test_labels_skip_recent_discharges(spark):
    df = spark.createDataFrame([
        ("E1", "P1", dt(2026, 1, 1), dt(2026, 1, 2)),
        ("E2", "P1", dt(2026, 1, 20), dt(2026, 1, 21)),
        ("E3", "P2", dt(2026, 3, 1), dt(2026, 3, 2))], ENC)
    got = {r.encounter_id: r.readmitted for r in T.readmission_labels(df).collect()}
    assert got == {"E1": 1, "E2": 0}         # E3 is too recent to know


def test_point_in_time_join_ignores_the_future(spark):
    labels = spark.createDataFrame([("E1", "P1", dt(2026, 1, 10), 1)],
                                   "encounter_id STRING, patient_id STRING, discharge_ts TIMESTAMP, readmitted INT")
    feats = spark.createDataFrame([("P1", dt(2026, 1, 5), 1.0), ("P1", dt(2026, 1, 15), 9.0)],
                                  "patient_id STRING, feature_ts TIMESTAMP, creatinine DOUBLE")
    assert T.point_in_time_join(labels, feats, ["creatinine"]).first().creatinine == 1.0
    assert T.latest_value_join(labels, feats, ["creatinine"]).first().creatinine == 9.0


def test_lab_features_use_the_available_time(spark):
    df = spark.createDataFrame([("P1", "2026-01-01 00:00:00", "2026-01-04 00:00:00", 1.5)],
                               "patient_id STRING, taken_ts STRING, available_ts STRING, creatinine DOUBLE")
    assert T.lab_features(df).first().feature_ts == dt(2026, 1, 4)
