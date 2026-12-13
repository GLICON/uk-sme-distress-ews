# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Gold: data quality checks
# MAGIC
# MAGIC Each check calls `raise_error()`, so a bad load fails the notebook and the Data Factory run.
# MAGIC A check that passes returns one NULL row.
# MAGIC
# MAGIC Reads: `sme.gold.filings`
# MAGIC Writes: nothing (only the run log)

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Completeness: the table must not be empty
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN COUNT(*) = 0
# MAGIC             THEN RAISE_ERROR('DQ: sme.gold.filings is empty')
# MAGIC     END AS check_not_empty
# MAGIC FROM sme.gold.filings;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Uniqueness: one row per company and balance sheet date
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN COUNT(*) > 0
# MAGIC             THEN RAISE_ERROR('DQ: duplicate company + balance sheet date rows')
# MAGIC     END AS check_unique
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         company_number,
# MAGIC         balance_sheet_date
# MAGIC     FROM sme.gold.filings
# MAGIC     GROUP BY company_number, balance_sheet_date
# MAGIC     HAVING COUNT(*) > 1
# MAGIC ) AS duplicates;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Not null: every row needs its keys
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN COUNT(*) > 0
# MAGIC             THEN RAISE_ERROR('DQ: rows with a missing company number or filing date')
# MAGIC     END AS check_keys
# MAGIC FROM sme.gold.filings
# MAGIC WHERE company_number IS NULL OR filing_date IS NULL;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Valid dates: accounts can't be filed before the balance sheet date
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN COUNT(*) > 0
# MAGIC             THEN RAISE_ERROR('DQ: filing_date before balance_sheet_date')
# MAGIC     END AS check_dates
# MAGIC FROM sme.gold.filings
# MAGIC WHERE filing_date < balance_sheet_date;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Expected range: the failure rate per year should be 0.1%-5% (only years with 1,000+ filings).
# MAGIC -- Far below 0.1% usually means notices stopped matching companies; above 5%, something is double counted.
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN COUNT(*) > 0
# MAGIC             THEN RAISE_ERROR('DQ: failure rate outside 0.1%-5% for at least one filing year')
# MAGIC     END AS check_failure_rate
# MAGIC FROM (
# MAGIC     SELECT
# MAGIC         filing_year,
# MAGIC         AVG(label) AS failure_rate
# MAGIC     FROM sme.gold.filings
# MAGIC     WHERE outcome_known
# MAGIC     GROUP BY filing_year
# MAGIC     HAVING COUNT(*) >= 1000 AND (AVG(label) < 0.001 OR AVG(label) > 0.05)
# MAGIC ) AS yearly_rates;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Add this run to the run log (sme.ops.pipeline_runs) with the table's row count, to monitor loads.
# MAGIC -- SQL notebooks can't call log_run() from sme/run_log.py, so they insert the row directly.
# MAGIC INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
# MAGIC SELECT
# MAGIC     '06_gold_data_quality' AS notebook,
# MAGIC     'all checks passed' AS details,
# MAGIC     COUNT(*) AS rows_written,
# MAGIC     CURRENT_TIMESTAMP() AS finished_at
# MAGIC FROM sme.gold.filings;

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT 'financials' AS source, COUNT(*) AS duplicated_keys
# MAGIC FROM (SELECT company_number, balance_sheet_date FROM sme.silver.financials
# MAGIC       GROUP BY company_number, balance_sheet_date HAVING COUNT(*) > 1) AS f
# MAGIC UNION ALL
# MAGIC SELECT 'companies', COUNT(*)
# MAGIC FROM (SELECT company_number FROM sme.silver.companies
# MAGIC       GROUP BY company_number HAVING COUNT(*) > 1) AS c
# MAGIC UNION ALL
# MAGIC SELECT 'insolvency_events', COUNT(*)
# MAGIC FROM (SELECT company_number FROM sme.silver.insolvency_events
# MAGIC       GROUP BY company_number HAVING COUNT(*) > 1) AS e;
