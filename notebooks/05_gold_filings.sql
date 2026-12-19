-- Databricks notebook source
-- MAGIC %md
-- MAGIC # Gold: filings
-- MAGIC
-- MAGIC One row per set of accounts: ratios, filing behaviour, sector, and `label` = did the company fail
-- MAGIC within 12 months of the accounts being published. Only uses what was public on `filing_date`.

-- COMMAND ----------

-- Full rebuild on every run: simple, and fast enough at this data volume.
CREATE OR REPLACE TABLE sme.gold.filings
AS
WITH

-- Silver accounts plus the totals needed for the ratios
accounts AS (
    SELECT
        f.*,
        -- Total assets = fixed + current assets (NULL only if both are missing), this year and last year
        CASE
            WHEN f.fixed_assets IS NULL AND f.current_assets IS NULL THEN NULL
            ELSE COALESCE(f.fixed_assets, 0) + COALESCE(f.current_assets, 0)
        END AS total_assets,
        CASE
            WHEN f.fixed_assets_prev IS NULL AND f.current_assets_prev IS NULL THEN NULL
            ELSE COALESCE(f.fixed_assets_prev, 0) + COALESCE(f.current_assets_prev, 0)
        END AS total_assets_prev,
        -- Not often tagged, so worked out from current assets minus net current assets
        COALESCE(f.creditors_within_one_year, f.current_assets - f.net_current_assets) AS current_liabilities
    FROM sme.silver.financials AS f
    WHERE
        -- Dormant companies don't trade, so they show no distress
        COALESCE(f.is_dormant, FALSE) = FALSE
        -- Skip filings with too few parsed values
        AND f.n_facts_found >= 3
),

-- Financial ratios. NULLIF(x, 0) avoids dividing by zero: the result is NULL, not an error.
ratios AS (
    SELECT
        company_number,
        filing_date,
        YEAR(filing_date) AS filing_year,
        balance_sheet_date,
        turnover,

        -- Liquidity: can the company pay debts due in the next 12 months?
        current_assets / NULLIF(current_liabilities, 0) AS current_ratio,
        cash / NULLIF(current_liabilities, 0) AS cash_ratio,
        net_current_assets / NULLIF(total_assets, 0) AS working_capital_to_assets,

        -- Solvency: debts compared with assets
        net_assets / NULLIF(total_assets, 0) AS equity_ratio,
        -- 1 = debts are bigger than assets
        CAST(net_assets < 0 AS INT) AS negative_equity,
        (total_assets - net_assets) / NULLIF(total_assets, 0) AS liabilities_to_assets,
        creditors_after_one_year / NULLIF(total_assets, 0) AS long_term_debt_to_assets,

        -- Year-on-year change (each filing also includes last year's figures)
        (net_assets - net_assets_prev) / NULLIF(ABS(net_assets_prev), 0) AS net_assets_change,
        (cash - cash_prev) / NULLIF(ABS(cash_prev), 0) AS cash_change,
        (total_assets - total_assets_prev) / NULLIF(ABS(total_assets_prev), 0) AS asset_growth,
        -- 1 = net assets turned negative this year
        CAST(net_assets_prev >= 0 AND net_assets < 0 AS INT) AS turned_negative,

        -- Profitability (often missing: small companies can skip the profit and loss account)
        profit_loss / NULLIF(turnover, 0) AS profit_margin,
        profit_loss / NULLIF(total_assets, 0) AS return_on_assets,
        CAST(turnover IS NOT NULL AS INT) AS has_profit_and_loss,

        -- Company size on a log scale, so very large companies don't dominate
        LN(1 + ABS(total_assets)) AS log_total_assets,
        employees,

        -- Filing behaviour: private companies have 9 months after their year end to file
        MONTHS_BETWEEN(filing_date, balance_sheet_date) AS months_to_file,
        CAST(MONTHS_BETWEEN(filing_date, balance_sheet_date) > 9 AS INT) AS filed_late
    FROM accounts
),

-- Lookup: SIC 2007 division (first two digits) -> sector, e.g. 62020 -> 62 -> 'J Information & comms'
sic_sections AS (
    SELECT * FROM VALUES
        (1, 3, 'A Agriculture'),
        (5, 9, 'B Mining'),
        (10, 33, 'C Manufacturing'),
        (35, 35, 'D Energy'),
        (36, 39, 'E Water & waste'),
        (41, 43, 'F Construction'),
        (45, 47, 'G Wholesale & retail'),
        (49, 53, 'H Transport'),
        (55, 56, 'I Hospitality'),
        (58, 63, 'J Information & comms'),
        (64, 66, 'K Finance'),
        (68, 68, 'L Real estate'),
        (69, 75, 'M Professional services'),
        (77, 82, 'N Admin & support'),
        (84, 84, 'O Public admin'),
        (85, 85, 'P Education'),
        (86, 88, 'Q Health'),
        (90, 93, 'R Arts & leisure'),
        (94, 96, 'S Other services')
        AS t (first_division, last_division, sector)
),

-- Date of the latest Gazette notice we have; an outcome is only final once its 12 months are covered
gazette_coverage AS (
    SELECT MAX(failure_date) AS last_notice_date FROM sme.silver.insolvency_events
)

SELECT
    r.*,
    c.company_type,
    c.postcode_area,
    COALESCE(s.sector, 'Unknown') AS sector,
    -- Age at the balance sheet date
    MONTHS_BETWEEN(r.balance_sheet_date, c.incorporation_date) / 12 AS company_age_years,
    e.failure_date,
    e.failure_notice_code,
    MONTHS_BETWEEN(e.failure_date, r.filing_date) AS months_to_failure,

    -- Label: 1 if the first insolvency notice comes within 12 months after the filing date.
    -- Point-in-time: earlier notices are filtered out below, so there's no look-ahead bias.
    -- CASE, not CAST, so companies that never failed get 0 instead of NULL.
    CASE
        WHEN
            e.failure_date > r.filing_date
            AND e.failure_date <= ADD_MONTHS(r.filing_date, 12) THEN 1
        ELSE 0
    END AS label,
    -- TRUE once Gazette data covers the full 12 months; the results only use these rows
    ADD_MONTHS(r.filing_date, 12) <= g.last_notice_date AS outcome_known

FROM ratios AS r
-- One row, so it just adds last_notice_date to each filing
CROSS JOIN gazette_coverage AS g
-- LEFT JOINs keep every filing, even when company details or a failure are missing
LEFT JOIN sme.silver.companies AS c ON r.company_number = c.company_number
LEFT JOIN sme.silver.insolvency_events AS e ON r.company_number = e.company_number
LEFT JOIN sic_sections AS s
    ON TRY_CAST(SUBSTR(c.sic_code, 1, 2) AS INT) BETWEEN s.first_division AND s.last_division

WHERE
    -- Drop companies that were already insolvent before filing
    (e.failure_date IS NULL OR e.failure_date > r.filing_date)
    -- SMEs only (turnover limit for periods before April 2025)
    AND COALESCE(r.turnover, 0) <= 36000000;

-- COMMAND ----------

-- Sanity check (not saved): filings and failure rate by year.
-- Expect about 0.5-2% a year once 2023-2024 is fully loaded.
SELECT
    filing_year,
    COUNT(*) AS filings,
    SUM(label) AS failures,
    ROUND(100 * AVG(label), 2) AS failure_rate_pct,
    BOOL_AND(outcome_known) AS all_outcomes_known
FROM sme.gold.filings
GROUP BY filing_year
ORDER BY filing_year;

-- COMMAND ----------

-- Add this run to the run log (sme.ops.pipeline_runs) with the table's row count, to monitor loads.
-- SQL notebooks can't call log_run() from sme/run_log.py, so they insert the row directly.
INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
SELECT
    '05_gold_filings' AS notebook,
    '' AS details,
    COUNT(*) AS rows_written,
    CURRENT_TIMESTAMP() AS finished_at
FROM sme.gold.filings;

-- COMMAND ----------

SELECT sector, COUNT(*) AS filings
FROM sme.gold.filings
GROUP BY sector
ORDER BY filings DESC;
