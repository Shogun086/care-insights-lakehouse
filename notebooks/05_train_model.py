# Databricks notebook source
# MAGIC %md
# MAGIC # 5. Training set and model
# MAGIC Builds the training set with point-in-time lookups, then shows what leakage would have done to the score.
# MAGIC A new model only becomes `champion` if it beats the current one on the same test rows.

# COMMAND ----------

# MAGIC %pip install -q databricks-feature-engineering==0.21.0 scikit-learn
# MAGIC %restart_python

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

import mlflow
from databricks.feature_engineering import FeatureEngineeringClient, FeatureLookup
from mlflow import MlflowClient
from mlflow.types import ColSpec, DataType, Schema
from pyspark.sql import functions as F
from sklearn.ensemble import HistGradientBoostingClassifier
from sklearn.metrics import roc_auc_score

from care.transforms import latest_value_join, readmission_labels

mlflow.set_registry_uri("databricks-uc")
user = spark.sql("SELECT current_user()").first()[0]
mlflow.set_experiment(f"/Users/{user}/care_insights_training")

fe = FeatureEngineeringClient()
FEATURES = ["visits_90d", "los_days", "creatinine"]
labels = readmission_labels(spark.table(f"{SILVER}.encounters"))

lookups = [
    FeatureLookup(table_name=f"{SILVER}.visit_features", lookup_key="patient_id",
                  timestamp_lookup_key="discharge_ts", feature_names=["visits_90d", "los_days"]),
    FeatureLookup(table_name=f"{SILVER}.lab_features", lookup_key="patient_id",
                  timestamp_lookup_key="discharge_ts", feature_names=["creatinine"]),
]

# COMMAND ----------

# Split by time, not at random: train on the past, test on the most recent fifth.
cutoff = labels.selectExpr("percentile_approx(unix_timestamp(discharge_ts), 0.8) AS c").first()["c"]
is_train = F.unix_timestamp("discharge_ts") <= cutoff
train_labels, test_labels = labels.where(is_train), labels.where(~is_train)


def load(label_rows):
    ts = fe.create_training_set(df=label_rows, feature_lookups=lookups, label="readmitted",
                                exclude_columns=["encounter_id", "patient_id", "discharge_ts"])
    return ts, ts.load_df().toPandas()


training_set, train = load(train_labels)
_, test = load(test_labels)


class RiskModel(mlflow.pyfunc.PythonModel):
    """Returns the probability of readmission instead of a yes/no answer."""

    def __init__(self, model, columns):
        self.model, self.columns = model, columns

    def predict(self, context, model_input, params=None):
        return self.model.predict_proba(model_input[self.columns].astype("float64"))[:, 1]


def fit(frame):
    return HistGradientBoostingClassifier(max_depth=3, random_state=0).fit(
        frame[FEATURES].astype("float64"), frame["readmitted"])


def auc(model, frame):
    return roc_auc_score(frame["readmitted"], model.predict_proba(frame[FEATURES].astype("float64"))[:, 1])


# The leaky version, for comparison only. It is never registered.
def leaky(rows):
    out = latest_value_join(rows, spark.table(f"{SILVER}.lab_features"), ["creatinine"])
    return latest_value_join(out, spark.table(f"{SILVER}.visit_features"), ["visits_90d", "los_days"]).toPandas()


leaky_auc = auc(fit(leaky(train_labels)), leaky(test_labels))

# COMMAND ----------

client = MlflowClient()
with mlflow.start_run(run_name="readmission") as run:
    model = fit(train)
    new_auc = auc(model, test)
    mlflow.log_params({"train_rows": len(train), "test_rows": len(test), "features": ",".join(FEATURES)})
    mlflow.log_metrics({"test_auc": new_auc, "leaky_auc_for_comparison": leaky_auc})
    fe.log_model(model=RiskModel(model, FEATURES), artifact_path="model", flavor=mlflow.pyfunc,
                 training_set=training_set, registered_model_name=MODEL_NAME,
                 output_schema=Schema([ColSpec(DataType.double)]),
                 extra_pip_requirements=["scikit-learn"])

version = max(int(v.version) for v in client.search_model_versions(f"name='{MODEL_NAME}'"))
print(f"point-in-time AUC = {new_auc:.3f}   leaky AUC = {leaky_auc:.3f}   version = {version}")

# COMMAND ----------

try:
    champion = client.get_model_version_by_alias(MODEL_NAME, "champion").version
except mlflow.exceptions.MlflowException:
    champion = None

if champion is None:
    promote = True
else:
    scored = fe.score_batch(model_uri=f"models:/{MODEL_NAME}/{champion}", df=test_labels).toPandas()
    champion_auc = roc_auc_score(scored["readmitted"], scored["prediction"])
    promote = new_auc > champion_auc
    print(f"champion v{champion} AUC on the same rows = {champion_auc:.3f}")

if promote:
    client.set_registered_model_alias(MODEL_NAME, "champion", version)
print("promoted" if promote else "kept the current champion")
