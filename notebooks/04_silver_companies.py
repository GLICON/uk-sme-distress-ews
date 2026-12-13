# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Silver: sme.silver.companies
# MAGIC
# MAGIC Company details that don't change over time (incorporation date, SIC code, postcode area, type).
# MAGIC Comes from the bulk company file, plus the API for failed companies that have been dissolved
# MAGIC and dropped out of the bulk file.
# MAGIC
# MAGIC Status columns from the bulk file are left out on purpose: they describe the company today,
# MAGIC i.e. possibly after it failed.

# COMMAND ----------

dbutils.widgets.dropdown("reload_company_data", "false", ["true", "false"], "Reload the bulk CSV?")
dbutils.widgets.text("api_limit", "2000", "Max API look-ups this run")
reload_company_data = dbutils.widgets.get("reload_company_data") == "true"
api_limit = int(dbutils.widgets.get("api_limit"))

# COMMAND ----------

from pyspark.sql import functions as F

from sme.config import API_FOLDER, CATALOG, COMPANY_DATA_FOLDER, TABLES
from sme.run_log import log_run, now

started_at = now()
bulk_table = f"{CATALOG}.silver.companies_bulk"

if reload_company_data or not spark.catalog.tableExists(bulk_table):
    # the file escapes quotes by doubling them ("") - without escape='"', names containing quotes
    # shift the columns along and dates end up holding text like "United Kingdom"
    raw = spark.read.option("header", True).option("escape", '"').csv(f"{COMPANY_DATA_FOLDER}/*.csv")
    # headers like "RegAddress.PostCode" are a pain in SQL
    raw = raw.toDF(*[c.strip().replace(".", "_").replace(" ", "_") for c in raw.columns])

    bulk = raw.select(
        F.trim("CompanyNumber").alias("company_number"),
        F.trim("CompanyName").alias("company_name"),
        F.trim("CompanyCategory").alias("company_type"),
        F.expr("try_to_date(IncorporationDate, 'dd/MM/yyyy')").alias("incorporation_date"),   # NULL, not an error, if a date is bad
        F.regexp_extract("SICCode_SicText_1", r"^(\d{4,5})", 1).alias("sic_code"),      # "62020 - IT ..." -> 62020
        F.regexp_extract(F.upper("RegAddress_PostCode"), r"^([A-Z]{1,2})", 1).alias("postcode_area"),
    )
    bulk.write.mode("overwrite").option("overwriteSchema", True).saveAsTable(bulk_table)

# COMMAND ----------

# MAGIC %md ### API look-ups for failed companies missing from the bulk file

# COMMAND ----------

import json
from datetime import datetime

from sme.companies_house import get_profiles

spark.sql(f"CREATE TABLE IF NOT EXISTS {CATALOG}.silver.companies_api "
          "(company_number STRING, company_name STRING, company_type STRING, incorporation_date DATE, "
          "sic_code STRING, postcode_area STRING)")

missing = [row.company_number for row in spark.sql(f"""
    SELECT e.company_number
    FROM {TABLES['insolvency_events']} e
    LEFT ANTI JOIN {bulk_table} b USING (company_number)
    LEFT ANTI JOIN {CATALOG}.silver.companies_api a USING (company_number)
    LIMIT {api_limit}
""").collect()]
print(f"{len(missing):,} companies to look up")

if missing:
    api_key = dbutils.secrets.get(scope="sme", key="companies-house-api-key")   # Key Vault-backed scope
    profiles = list(get_profiles(api_key, missing))

    # keep the raw responses in bronze too
    raw_file = f"{API_FOLDER}/profiles_{datetime.now():%Y%m%d_%H%M%S}.jsonl"
    with open(raw_file, "w") as f:
        f.writelines(json.dumps(p) + "\n" for p in profiles)

    if profiles:
        (spark.read.json(raw_file)
            .select(
                "company_number", "company_name",
                F.col("type").alias("company_type"),
                F.to_date("date_of_creation").alias("incorporation_date"),
                F.element_at("sic_codes", 1).alias("sic_code"),
                F.regexp_extract(F.upper("postcode"), r"^([A-Z]{1,2})", 1).alias("postcode_area"))
            .write.mode("append").saveAsTable(f"{CATALOG}.silver.companies_api"))

# COMMAND ----------

spark.sql(f"""
    CREATE OR REPLACE TABLE {TABLES['companies']} AS
    SELECT * FROM {bulk_table}
    UNION ALL
    SELECT a.* FROM {CATALOG}.silver.companies_api a
    LEFT ANTI JOIN {bulk_table} b USING (company_number)
""")
companies = spark.table(TABLES["companies"]).count()
log_run(spark, "04_silver_companies", companies, started_at)
