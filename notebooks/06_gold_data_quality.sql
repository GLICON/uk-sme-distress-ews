-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold: data quality checks
-- MAGIC
-- MAGIC Each check calls `raise_error()`, so a bad load fails the notebook and the Data Factory run.
-- MAGIC A check that passes returns one NULL row.
-- MAGIC
-- MAGIC Reads: `sme.gold.filings`
-- MAGIC Writes: nothing (only the run log)

-- COMMAND ----------

-- Completeness: the table must not be empty
SELECT
    CASE
        WHEN COUNT(*) = 0
            THEN RAISE_ERROR('DQ: sme.gold.filings is empty')
    END AS check_not_empty
FROM sme.gold.filings;

-- COMMAND ----------

-- Uniqueness: one row per company and balance sheet date
SELECT
    CASE
        WHEN COUNT(*) > 0
            THEN RAISE_ERROR('DQ: duplicate company + balance sheet date rows')
    END AS check_unique
FROM (
    SELECT
        company_number,
        balance_sheet_date
    FROM sme.gold.filings
    GROUP BY company_number, balance_sheet_date
    HAVING COUNT(*) > 1
) AS duplicates;

-- COMMAND ----------

-- Not null: every row needs its keys
SELECT
    CASE
        WHEN COUNT(*) > 0
            THEN RAISE_ERROR('DQ: rows with a missing company number or filing date')
    END AS check_keys
FROM sme.gold.filings
WHERE company_number IS NULL OR filing_date IS NULL;

-- COMMAND ----------

-- Valid dates: accounts can't be filed before the balance sheet date
SELECT
    CASE
        WHEN COUNT(*) > 0
            THEN RAISE_ERROR('DQ: filing_date before balance_sheet_date')
    END AS check_dates
FROM sme.gold.filings
WHERE filing_date < balance_sheet_date;

-- COMMAND ----------

-- Expected range: the failure rate per year should be 0.1%-5% (only years with 1,000+ filings).
-- Far below 0.1% usually means notices stopped matching companies; above 5%, something is double counted.
SELECT
    CASE
        WHEN COUNT(*) > 0
            THEN RAISE_ERROR('DQ: failure rate outside 0.1%-5% for at least one filing year')
    END AS check_failure_rate
FROM (
    SELECT
        filing_year,
        AVG(label) AS failure_rate
    FROM sme.gold.filings
    WHERE outcome_known
    GROUP BY filing_year
    HAVING COUNT(*) >= 1000 AND (AVG(label) < 0.001 OR AVG(label) > 0.05)
) AS yearly_rates;

-- COMMAND ----------

-- Add this run to the run log (sme.ops.pipeline_runs) with the table's row count, to monitor loads.
-- SQL notebooks can't call log_run() from sme/run_log.py, so they insert the row directly.
INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
SELECT
    '06_gold_data_quality' AS notebook,
    'all checks passed' AS details,
    COUNT(*) AS rows_written,
    CURRENT_TIMESTAMP() AS finished_at
FROM sme.gold.filings;
