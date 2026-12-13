# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///


# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC CREATE OR REPLACE TABLE sme.silver.insolvency_events
# MAGIC AS
# MAGIC WITH notices AS (
# MAGIC     -- daily runs look back 7 days, so the same notice turns up in several files
# MAGIC     SELECT DISTINCT
# MAGIC         notice_id,
# MAGIC         notice_code,
# MAGIC         CAST(publish_date AS DATE) AS publish_date,
# MAGIC         company_number,
# MAGIC         company_name
# MAGIC     FROM read_files('/Volumes/sme/bronze/landing/gazette/', format => 'json')
# MAGIC     WHERE company_number IS NOT NULL
# MAGIC ),
# MAGIC ranked AS (
# MAGIC     SELECT *,
# MAGIC            ROW_NUMBER() OVER (PARTITION BY company_number ORDER BY publish_date, notice_id) AS notice_order
# MAGIC     FROM notices
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     company_number,
# MAGIC     company_name,
# MAGIC     publish_date AS failure_date,
# MAGIC     notice_code  AS failure_notice_code
# MAGIC FROM ranked
# MAGIC WHERE notice_order = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC -- sanity check: should be thousands a year
# MAGIC SELECT YEAR(failure_date) AS year, COUNT(*) AS companies
# MAGIC FROM sme.silver.insolvency_events
# MAGIC GROUP BY YEAR(failure_date)
# MAGIC ORDER BY year;

# COMMAND ----------

# MAGIC %sql
# MAGIC INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
# MAGIC SELECT '03_silver_insolvency_events', '', COUNT(*), current_timestamp()
# MAGIC FROM sme.silver.insolvency_events;
