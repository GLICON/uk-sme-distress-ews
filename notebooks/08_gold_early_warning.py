# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: early warning
# MAGIC
# MAGIC Checks each filing for 5 warning signs, flags companies with 2 or more, and measures the flag
# MAGIC against who actually failed within 12 months.
# MAGIC
# MAGIC Reads: `sme.gold.filings`, `sme.silver.insolvency_events`
# MAGIC Writes: `sme.gold.early_warning`, `sme.gold.failed_company_lookback` and two views

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Full rebuild on every run: simple, and fast enough at this data volume.
# MAGIC CREATE OR REPLACE TABLE sme.gold.early_warning
# MAGIC AS
# MAGIC WITH
# MAGIC
# MAGIC -- One column per warning sign: 1 = the sign is present, 0 = not present or not known
# MAGIC signs AS (
# MAGIC     SELECT
# MAGIC         company_number,
# MAGIC         filing_date,
# MAGIC         filing_year,
# MAGIC         sector,
# MAGIC         label,
# MAGIC         outcome_known,
# MAGIC         failure_date,
# MAGIC         months_to_failure,
# MAGIC         -- Debts are bigger than assets
# MAGIC         COALESCE(negative_equity, 0) AS sign_negative_equity,
# MAGIC         -- Net assets or cash fell by half or more since last year
# MAGIC         CASE WHEN net_assets_change <= -0.5 THEN 1 ELSE 0 END AS sign_net_assets_halved,
# MAGIC         CASE WHEN cash_change <= -0.5 THEN 1 ELSE 0 END AS sign_cash_halved,
# MAGIC         -- Bills due within a year are bigger than current assets
# MAGIC         CASE WHEN current_ratio < 1 THEN 1 ELSE 0 END AS sign_short_term_squeeze,
# MAGIC         -- Accounts filed after the 9-month deadline
# MAGIC         COALESCE(filed_late, 0) AS sign_filed_late
# MAGIC     FROM sme.gold.filings
# MAGIC )
# MAGIC
# MAGIC -- The rule: count the signs, flag 2 or more
# MAGIC SELECT
# MAGIC     *,
# MAGIC     sign_negative_equity + sign_net_assets_halved + sign_cash_halved
# MAGIC     + sign_short_term_squeeze + sign_filed_late AS warning_count,
# MAGIC     CASE
# MAGIC         WHEN
# MAGIC             sign_negative_equity + sign_net_assets_halved + sign_cash_halved
# MAGIC             + sign_short_term_squeeze + sign_filed_late >= 2
# MAGIC             THEN 1
# MAGIC         ELSE 0
# MAGIC     END AS flagged
# MAGIC FROM signs;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- How well the flag does each year. flagged * label = 1 only for a flagged company that failed.
# MAGIC -- share_of_failures_caught: failures the flag caught. hit_rate: flags that were right.
# MAGIC CREATE OR REPLACE VIEW sme.gold.v_early_warning_performance AS
# MAGIC SELECT
# MAGIC     filing_year,
# MAGIC     COUNT(*) AS filings,
# MAGIC     SUM(flagged) AS flagged,
# MAGIC     SUM(label) AS failures,
# MAGIC     SUM(flagged * label) AS failures_flagged,
# MAGIC     AVG(flagged) AS share_flagged,
# MAGIC     SUM(flagged * label) / NULLIF(SUM(label), 0) AS share_of_failures_caught,
# MAGIC     SUM(flagged * label) / NULLIF(SUM(flagged), 0) AS hit_rate,
# MAGIC     AVG(label) AS failure_rate,
# MAGIC     (SUM(flagged * label) / NULLIF(SUM(flagged), 0)) / NULLIF(AVG(label), 0) AS times_more_likely_to_fail
# MAGIC FROM sme.gold.early_warning
# MAGIC WHERE outcome_known
# MAGIC GROUP BY filing_year;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Failure rate for each number of warning signs (0 to 5): more signs should mean more failures
# MAGIC CREATE OR REPLACE VIEW sme.gold.v_failure_rate_by_warning_count AS
# MAGIC SELECT
# MAGIC     warning_count,
# MAGIC     COUNT(*) AS filings,
# MAGIC     SUM(label) AS failures,
# MAGIC     AVG(label) AS failure_rate
# MAGIC FROM sme.gold.early_warning
# MAGIC WHERE outcome_known
# MAGIC GROUP BY warning_count;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Failed companies and the warning signs in their last accounts before failing.
# MAGIC -- Only companies that have already failed (a public notice) are named.
# MAGIC CREATE OR REPLACE TABLE sme.gold.failed_company_lookback
# MAGIC AS
# MAGIC WITH
# MAGIC
# MAGIC -- Each failed company's latest filing (rn = 1)
# MAGIC last_filing AS (
# MAGIC     SELECT
# MAGIC         *,
# MAGIC         ROW_NUMBER() OVER (PARTITION BY company_number ORDER BY filing_date DESC) AS rn
# MAGIC     FROM sme.gold.early_warning
# MAGIC     WHERE label = 1
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     e.company_name,
# MAGIC     l.company_number,
# MAGIC     l.sector,
# MAGIC     l.filing_date,
# MAGIC     l.failure_date,
# MAGIC     ROUND(l.months_to_failure) AS months_before_failure,
# MAGIC     l.warning_count,
# MAGIC     l.flagged,
# MAGIC     -- The signs as readable text; CONCAT_WS skips NULLs, so only the signs present are listed
# MAGIC     CONCAT_WS(
# MAGIC         ', ',
# MAGIC         CASE WHEN l.sign_negative_equity = 1 THEN 'Negative net assets' END,
# MAGIC         CASE WHEN l.sign_net_assets_halved = 1 THEN 'Net assets halved' END,
# MAGIC         CASE WHEN l.sign_cash_halved = 1 THEN 'Cash halved' END,
# MAGIC         CASE WHEN l.sign_short_term_squeeze = 1 THEN 'Short-term bills exceed current assets' END,
# MAGIC         CASE WHEN l.sign_filed_late = 1 THEN 'Filed late' END
# MAGIC     ) AS warning_signs
# MAGIC FROM last_filing AS l
# MAGIC INNER JOIN sme.silver.insolvency_events AS e ON l.company_number = e.company_number
# MAGIC WHERE l.rn = 1;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sanity check (not saved): flag performance by year.
# MAGIC -- Expect times_more_likely_to_fail well above 1 if the warning signs work.
# MAGIC SELECT * FROM sme.gold.v_early_warning_performance
# MAGIC ORDER BY filing_year;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Add this run to the run log (sme.ops.pipeline_runs) with the table's row count, to monitor loads.
# MAGIC -- SQL notebooks can't call log_run() from sme/run_log.py, so they insert the row directly.
# MAGIC INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
# MAGIC SELECT
# MAGIC     '08_gold_early_warning' AS notebook,
# MAGIC     '' AS details,
# MAGIC     COUNT(*) AS rows_written,
# MAGIC     CURRENT_TIMESTAMP() AS finished_at
# MAGIC FROM sme.gold.early_warning;
