# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Setup: Unity Catalog on the data lake
# MAGIC
# MAGIC One-off. Creates the `sme` catalog (bronze / silver / gold / ops), the `landing` volume that
# MAGIC Data Factory downloads into, and the run log table. Safe to re-run.
# MAGIC
# MAGIC Needs the `sme_lake_credential` storage credential first

# COMMAND ----------

dbutils.widgets.text("storage_account", "", "Storage account name")
dbutils.widgets.text("adf_application_id", "", "ADF managed identity application ID (optional)")

storage_account = dbutils.widgets.get("storage_account").strip()
adf_application_id = dbutils.widgets.get("adf_application_id").strip()
assert storage_account, "Fill in the storage_account widget."

lake_root = f"abfss://lake@{storage_account}.dfs.core.windows.net"

# COMMAND ----------

spark.sql(f"""
    CREATE EXTERNAL LOCATION IF NOT EXISTS sme_lake
    URL '{lake_root}/'
    WITH (STORAGE CREDENTIAL sme_lake_credential)
""")

# managed tables end up under /unity in the lake
spark.sql(f"CREATE CATALOG IF NOT EXISTS sme MANAGED LOCATION '{lake_root}/unity'")
for schema in ["bronze", "silver", "gold", "ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS sme.{schema}")

spark.sql(f"CREATE EXTERNAL VOLUME IF NOT EXISTS sme.bronze.landing LOCATION '{lake_root}/landing'")

from sme.run_log import RUN_LOG_COLUMNS
spark.sql(f"CREATE TABLE IF NOT EXISTS sme.ops.pipeline_runs ({RUN_LOG_COLUMNS})")

# COMMAND ----------

from sme.config import ACCOUNTS_FOLDER, API_FOLDER, COMPANY_DATA_FOLDER, GAZETTE_FOLDER, LANDING

for folder in [f"{LANDING}/accounts_zips", ACCOUNTS_FOLDER, COMPANY_DATA_FOLDER, GAZETTE_FOLDER, API_FOLDER]:
    dbutils.fs.mkdirs(folder)

# Data Factory runs the notebooks as its own identity, so it needs access to the catalog
if adf_application_id:
    spark.sql(f"GRANT ALL PRIVILEGES ON CATALOG sme TO `{adf_application_id}`")

display(spark.sql("SHOW SCHEMAS IN sme"))