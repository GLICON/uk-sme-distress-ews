-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold: early warning
-- MAGIC
-- MAGIC Checks each filing for 5 warning signs, flags companies with 2 or more, and measures the flag
-- MAGIC against who actually failed within 12 months.
-- MAGIC
-- MAGIC Reads: `sme.gold.filings`, `sme.silver.insolvency_events`
-- MAGIC Writes: `sme.gold.early_warning`, `sme.gold.failed_company_lookback` and two views

-- COMMAND ----------

-- Full rebuild on every run: simple, and fast enough at this data volume.
CREATE OR REPLACE TABLE sme.gold.early_warning
AS
WITH

-- One column per warning sign: 1 = the sign is present, 0 = not present or not known
signs AS (
    SELECT
        company_number,
        filing_date,
        filing_year,
        sector,
        label,
        outcome_known,
        failure_date,
        months_to_failure,
        -- Debts are bigger than assets
        COALESCE(negative_equity, 0) AS sign_negative_equity,
        -- Net assets or cash fell by half or more since last year
        CASE WHEN net_assets_change <= -0.5 THEN 1 ELSE 0 END AS sign_net_assets_halved,
        CASE WHEN cash_change <= -0.5 THEN 1 ELSE 0 END AS sign_cash_halved,
        -- Bills due within a year are bigger than current assets
        CASE WHEN current_ratio < 1 THEN 1 ELSE 0 END AS sign_short_term_squeeze,
        -- Accounts filed after the 9-month deadline
        COALESCE(filed_late, 0) AS sign_filed_late
    FROM sme.gold.filings
)

-- The rule: count the signs, flag 2 or more
SELECT
    *,
    sign_negative_equity + sign_net_assets_halved + sign_cash_halved
    + sign_short_term_squeeze + sign_filed_late AS warning_count,
    CASE
        WHEN
            sign_negative_equity + sign_net_assets_halved + sign_cash_halved
            + sign_short_term_squeeze + sign_filed_late >= 2
            THEN 1
        ELSE 0
    END AS flagged
FROM signs;

-- COMMAND ----------

-- How well the flag does each year. flagged * label = 1 only for a flagged company that failed.
-- share_of_failures_caught: failures the flag caught. hit_rate: flags that were right.
CREATE OR REPLACE VIEW sme.gold.v_early_warning_performance AS
SELECT
    filing_year,
    COUNT(*) AS filings,
    SUM(flagged) AS flagged,
    SUM(label) AS failures,
    SUM(flagged * label) AS failures_flagged,
    AVG(flagged) AS share_flagged,
    SUM(flagged * label) / NULLIF(SUM(label), 0) AS share_of_failures_caught,
    SUM(flagged * label) / NULLIF(SUM(flagged), 0) AS hit_rate,
    AVG(label) AS failure_rate,
    (SUM(flagged * label) / NULLIF(SUM(flagged), 0)) / NULLIF(AVG(label), 0) AS times_more_likely_to_fail
FROM sme.gold.early_warning
WHERE outcome_known
GROUP BY filing_year;

-- COMMAND ----------

-- Failure rate for each number of warning signs (0 to 5): more signs should mean more failures
CREATE OR REPLACE VIEW sme.gold.v_failure_rate_by_warning_count AS
SELECT
    warning_count,
    COUNT(*) AS filings,
    SUM(label) AS failures,
    AVG(label) AS failure_rate
FROM sme.gold.early_warning
WHERE outcome_known
GROUP BY warning_count;

-- COMMAND ----------

-- Failed companies and the warning signs in their last accounts before failing.
-- Only companies that have already failed (a public notice) are named.
CREATE OR REPLACE TABLE sme.gold.failed_company_lookback
AS
WITH

-- Each failed company's latest filing (rn = 1)
last_filing AS (
    SELECT
        *,
        ROW_NUMBER() OVER (PARTITION BY company_number ORDER BY filing_date DESC) AS rn
    FROM sme.gold.early_warning
    WHERE label = 1
)

SELECT
    e.company_name,
    l.company_number,
    l.sector,
    l.filing_date,
    l.failure_date,
    ROUND(l.months_to_failure) AS months_before_failure,
    l.warning_count,
    l.flagged,
    -- The signs as readable text; CONCAT_WS skips NULLs, so only the signs present are listed
    CONCAT_WS(
        ', ',
        CASE WHEN l.sign_negative_equity = 1 THEN 'Negative net assets' END,
        CASE WHEN l.sign_net_assets_halved = 1 THEN 'Net assets halved' END,
        CASE WHEN l.sign_cash_halved = 1 THEN 'Cash halved' END,
        CASE WHEN l.sign_short_term_squeeze = 1 THEN 'Short-term bills exceed current assets' END,
        CASE WHEN l.sign_filed_late = 1 THEN 'Filed late' END
    ) AS warning_signs
FROM last_filing AS l
INNER JOIN sme.silver.insolvency_events AS e ON l.company_number = e.company_number
WHERE l.rn = 1;

-- COMMAND ----------

-- Sanity check (not saved): flag performance by year.
-- Expect times_more_likely_to_fail well above 1 if the warning signs work.
SELECT * FROM sme.gold.v_early_warning_performance
ORDER BY filing_year;

-- COMMAND ----------

-- Add this run to the run log (sme.ops.pipeline_runs) with the table's row count, to monitor loads.
-- SQL notebooks can't call log_run() from sme/run_log.py, so they insert the row directly.
INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
SELECT
    '08_gold_early_warning' AS notebook,
    '' AS details,
    COUNT(*) AS rows_written,
    CURRENT_TIMESTAMP() AS finished_at
FROM sme.gold.early_warning;
