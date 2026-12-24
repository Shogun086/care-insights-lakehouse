# Databricks notebook source
# MAGIC %md
# MAGIC # 7. Unity Catalog governance
# MAGIC * **Grants** (in `resources/unity_catalog.yml`): readers can use gold only.
# MAGIC * **Column mask**: names and record numbers are hidden unless you are in the `phi_readers` group.
# MAGIC * **Row-level security**: the gold view shows only the regions listed for you in `region_access`.
# MAGIC * **Tags and comments**: make sensitive columns easy to find.

# COMMAND ----------

# MAGIC %run ./_setup

# COMMAND ----------

spark.sql(f"""CREATE OR REPLACE FUNCTION {SILVER}.mask_phi(value STRING) RETURNS STRING
    RETURN CASE WHEN is_account_group_member('phi_readers') THEN value ELSE '*****' END""")
for column in ("full_name", "mrn"):
    spark.sql(f"ALTER TABLE {SILVER}.patients ALTER COLUMN {column} SET MASK {SILVER}.mask_phi")
    spark.sql(f"ALTER TABLE {SILVER}.patients ALTER COLUMN {column} SET TAGS ('sensitivity' = 'phi')")
spark.sql(f"COMMENT ON TABLE {SILVER}.patients IS 'Patient snapshot. Names and record numbers are masked.'")

# COMMAND ----------

# You start with two of the four regions, so that you can see the filter working.
spark.sql(f"CREATE TABLE IF NOT EXISTS {SILVER}.region_access (user_email STRING, region STRING)")
if spark.table(f"{SILVER}.region_access").count() == 0:
    spark.sql(f"""INSERT INTO {SILVER}.region_access
        SELECT current_user(), region FROM VALUES ('north'), ('south') AS r(region)""")

spark.sql(f"""CREATE OR REPLACE VIEW {GOLD}.patient_risk
    COMMENT 'Newest score per discharge, limited to the regions the reader may see' AS
    SELECT s.encounter_id, p.mrn, p.region, s.discharge_ts, s.risk, s.model_version
    FROM {SILVER}.risk_scores s JOIN {SILVER}.patients p USING (patient_id)
    WHERE EXISTS (SELECT 1 FROM {SILVER}.region_access a
                  WHERE a.user_email = current_user() AND a.region = p.region)
    QUALIFY row_number() OVER (PARTITION BY s.encounter_id ORDER BY s.model_version DESC) = 1""")

spark.sql(f"""CREATE OR REPLACE TABLE {GOLD}.region_summary
    COMMENT 'Discharges and average risk per region, with no patient-level data' AS
    SELECT p.region, s.model_version, count(*) AS discharges, round(avg(s.risk), 3) AS average_risk
    FROM {SILVER}.risk_scores s JOIN {SILVER}.patients p USING (patient_id)
    GROUP BY ALL""")

# COMMAND ----------

display(spark.sql(f"SHOW GRANTS ON SCHEMA {GOLD}"))
display(spark.sql(f"SELECT region, count(*) AS visible_rows FROM {GOLD}.patient_risk GROUP BY region"))
display(spark.table(f"{SILVER}.patients").limit(5))
