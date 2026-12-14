-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Silver: insolvency events
-- MAGIC
-- MAGIC One row per company: its first insolvency notice. That date is treated as the day it failed.

-- COMMAND ----------

CREATE OR REPLACE TABLE sme.silver.insolvency_events
AS
WITH notices AS (
    -- daily runs look back 7 days, so the same notice turns up in several files
    SELECT DISTINCT
        notice_id,
        notice_code,
        CAST(publish_date AS DATE) AS publish_date,
        company_number,
        company_name
    FROM read_files('/Volumes/sme/bronze/landing/gazette/', format => 'json')
    WHERE company_number IS NOT NULL
),
ranked AS (
    SELECT *,
           ROW_NUMBER() OVER (PARTITION BY company_number ORDER BY publish_date, notice_id) AS notice_order
    FROM notices
)

SELECT
    company_number,
    company_name,
    publish_date AS failure_date,
    notice_code  AS failure_notice_code
FROM ranked
WHERE notice_order = 1;

-- COMMAND ----------


-- sanity check: should be thousands a year
SELECT YEAR(failure_date) AS year, COUNT(*) AS companies
FROM sme.silver.insolvency_events
GROUP BY YEAR(failure_date)
ORDER BY year;

-- COMMAND ----------


INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
SELECT '03_silver_insolvency_events', '', COUNT(*), current_timestamp()
FROM sme.silver.insolvency_events;
