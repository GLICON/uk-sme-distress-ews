# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: analysis views
# MAGIC
# MAGIC Views behind the Power BI report: sectors, year-on-year change, late filing, negative equity.
# MAGIC Views, not tables, so they always show the latest `sme.gold.filings`.
# MAGIC
# MAGIC Reads: `sme.gold.filings`
# MAGIC Writes: the four `sme.gold.v_...` views below

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Failure rate by sector and year, with each sector's share of the year's failures and its risk rank.
# MAGIC -- Only rows where the 12-month outcome is known.
# MAGIC CREATE OR REPLACE VIEW sme.gold.v_failure_rate_by_sector_year AS
# MAGIC SELECT
# MAGIC     filing_year,
# MAGIC     sector,
# MAGIC     COUNT(*) AS filings,
# MAGIC     SUM(label) AS failures,
# MAGIC     AVG(label) AS failure_rate,
# MAGIC     SUM(label) / SUM(SUM(label)) OVER (PARTITION BY filing_year) AS share_of_year_failures,
# MAGIC     DENSE_RANK() OVER (PARTITION BY filing_year ORDER BY AVG(label) DESC) AS riskiest_rank
# MAGIC FROM sme.gold.filings
# MAGIC WHERE outcome_known
# MAGIC GROUP BY filing_year, sector
# MAGIC -- Small groups are noisy, and could make single companies identifiable
# MAGIC HAVING COUNT(*) >= 20;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Year-on-year change in each sector's failure rate (LAG = the same sector's previous year)
# MAGIC CREATE OR REPLACE VIEW sme.gold.v_sector_trend AS
# MAGIC SELECT
# MAGIC     sector,
# MAGIC     filing_year,
# MAGIC     failure_rate,
# MAGIC     failure_rate - LAG(failure_rate) OVER (PARTITION BY sector ORDER BY filing_year) AS change_vs_last_year
# MAGIC FROM sme.gold.v_failure_rate_by_sector_year;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Failure rate by how long the accounts took to file (the deadline is 9 months).
# MAGIC -- The numbers in the labels keep the groups in order in Power BI.
# MAGIC CREATE OR REPLACE VIEW sme.gold.v_late_filing_effect AS
# MAGIC SELECT
# MAGIC     CASE
# MAGIC         WHEN months_to_file <= 3 THEN '1. Within 3 months'
# MAGIC         WHEN months_to_file <= 6 THEN '2. 3-6 months'
# MAGIC         WHEN months_to_file <= 9 THEN '3. 6-9 months (on time)'
# MAGIC         WHEN months_to_file <= 12 THEN '4. Up to 3 months late'
# MAGIC         ELSE '5. More than 3 months late'
# MAGIC     END AS filing_speed,
# MAGIC     COUNT(*) AS filings,
# MAGIC     AVG(label) AS failure_rate
# MAGIC FROM sme.gold.filings
# MAGIC WHERE outcome_known
# MAGIC GROUP BY filing_speed;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Failure rate for companies with and without negative net assets, per year.
# MAGIC -- AVG over a CASE with no ELSE only counts the matching rows (the others are NULL).
# MAGIC CREATE OR REPLACE VIEW sme.gold.v_balance_sheet_warning_signs AS
# MAGIC SELECT
# MAGIC     filing_year,
# MAGIC     COUNT(*) AS filings,
# MAGIC     AVG(negative_equity) AS share_negative_equity,
# MAGIC     AVG(CASE WHEN negative_equity = 1 THEN label END) AS failure_rate_if_negative,
# MAGIC     AVG(CASE WHEN negative_equity = 0 THEN label END) AS failure_rate_if_positive,
# MAGIC     AVG(CASE WHEN turned_negative = 1 THEN label END) AS failure_rate_if_turned_negative
# MAGIC FROM sme.gold.filings
# MAGIC WHERE outcome_known
# MAGIC GROUP BY filing_year;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sanity check (not saved): filing speed against failure rate.
# MAGIC -- Expect the failure rate to rise as filings get later.
# MAGIC SELECT * FROM sme.gold.v_late_filing_effect
# MAGIC ORDER BY filing_speed;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Add this run to the run log (sme.ops.pipeline_runs) with the table's row count, to monitor loads.
# MAGIC -- SQL notebooks can't call log_run() from sme/run_log.py, so they insert the row directly.
# MAGIC INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
# MAGIC SELECT
# MAGIC     '07_gold_analysis' AS notebook,
# MAGIC     '4 views' AS details,
# MAGIC     COUNT(*) AS rows_written,
# MAGIC     CURRENT_TIMESTAMP() AS finished_at
# MAGIC FROM sme.gold.filings;
