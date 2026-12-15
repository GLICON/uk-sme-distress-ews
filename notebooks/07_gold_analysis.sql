-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold: analysis views
-- MAGIC
-- MAGIC Views behind the Power BI report: sectors, year-on-year change, late filing, negative equity.
-- MAGIC Views, not tables, so they always show the latest `sme.gold.filings`.
-- MAGIC
-- MAGIC Reads: `sme.gold.filings`
-- MAGIC Writes: the four `sme.gold.v_...` views below

-- COMMAND ----------

-- Failure rate by sector and year, with each sector's share of the year's failures and its risk rank.
-- Only rows where the 12-month outcome is known.
CREATE OR REPLACE VIEW sme.gold.v_failure_rate_by_sector_year AS
SELECT
    filing_year,
    sector,
    COUNT(*) AS filings,
    SUM(label) AS failures,
    AVG(label) AS failure_rate,
    SUM(label) / SUM(SUM(label)) OVER (PARTITION BY filing_year) AS share_of_year_failures,
    DENSE_RANK() OVER (PARTITION BY filing_year ORDER BY AVG(label) DESC) AS riskiest_rank
FROM sme.gold.filings
WHERE outcome_known
GROUP BY filing_year, sector
-- Small groups are noisy, and could make single companies identifiable
HAVING COUNT(*) >= 20;

-- COMMAND ----------

-- Year-on-year change in each sector's failure rate (LAG = the same sector's previous year)
CREATE OR REPLACE VIEW sme.gold.v_sector_trend AS
SELECT
    sector,
    filing_year,
    failure_rate,
    failure_rate - LAG(failure_rate) OVER (PARTITION BY sector ORDER BY filing_year) AS change_vs_last_year
FROM sme.gold.v_failure_rate_by_sector_year;

-- COMMAND ----------

-- Failure rate by how long the accounts took to file (the deadline is 9 months).
-- The numbers in the labels keep the groups in order in Power BI.
CREATE OR REPLACE VIEW sme.gold.v_late_filing_effect AS
SELECT
    CASE
        WHEN months_to_file <= 3 THEN '1. Within 3 months'
        WHEN months_to_file <= 6 THEN '2. 3-6 months'
        WHEN months_to_file <= 9 THEN '3. 6-9 months (on time)'
        WHEN months_to_file <= 12 THEN '4. Up to 3 months late'
        ELSE '5. More than 3 months late'
    END AS filing_speed,
    COUNT(*) AS filings,
    AVG(label) AS failure_rate
FROM sme.gold.filings
WHERE outcome_known
GROUP BY filing_speed;

-- COMMAND ----------

-- Failure rate for companies with and without negative net assets, per year.
-- AVG over a CASE with no ELSE only counts the matching rows (the others are NULL).
CREATE OR REPLACE VIEW sme.gold.v_balance_sheet_warning_signs AS
SELECT
    filing_year,
    COUNT(*) AS filings,
    AVG(negative_equity) AS share_negative_equity,
    AVG(CASE WHEN negative_equity = 1 THEN label END) AS failure_rate_if_negative,
    AVG(CASE WHEN negative_equity = 0 THEN label END) AS failure_rate_if_positive,
    AVG(CASE WHEN turned_negative = 1 THEN label END) AS failure_rate_if_turned_negative
FROM sme.gold.filings
WHERE outcome_known
GROUP BY filing_year;

-- COMMAND ----------

-- Sanity check (not saved): filing speed against failure rate.
-- Expect the failure rate to rise as filings get later.
SELECT * FROM sme.gold.v_late_filing_effect
ORDER BY filing_speed;

-- COMMAND ----------

-- Add this run to the run log (sme.ops.pipeline_runs) with the table's row count, to monitor loads.
-- SQL notebooks can't call log_run() from sme/run_log.py, so they insert the row directly.
INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
SELECT
    '07_gold_analysis' AS notebook,
    '4 views' AS details,
    COUNT(*) AS rows_written,
    CURRENT_TIMESTAMP() AS finished_at
FROM sme.gold.filings;
