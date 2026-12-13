# Databricks notebook source
# MAGIC %md
# MAGIC # Gold: filings
# MAGIC
# MAGIC One row per set of accounts: ratios, filing behaviour, sector, and `label` = did the company fail
# MAGIC within 12 months of the accounts being published. Only uses what was public on `filing_date`.

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Full rebuild on every run: simple, and fast enough at this data volume.
# MAGIC CREATE OR REPLACE TABLE sme.gold.filings
# MAGIC AS
# MAGIC WITH
# MAGIC
# MAGIC -- Silver accounts plus the totals needed for the ratios
# MAGIC accounts AS (
# MAGIC     SELECT
# MAGIC         f.*,
# MAGIC         -- Total assets = fixed + current assets (NULL only if both are missing), this year and last year
# MAGIC         CASE
# MAGIC             WHEN f.fixed_assets IS NULL AND f.current_assets IS NULL THEN NULL
# MAGIC             ELSE COALESCE(f.fixed_assets, 0) + COALESCE(f.current_assets, 0)
# MAGIC         END AS total_assets,
# MAGIC         CASE
# MAGIC             WHEN f.fixed_assets_prev IS NULL AND f.current_assets_prev IS NULL THEN NULL
# MAGIC             ELSE COALESCE(f.fixed_assets_prev, 0) + COALESCE(f.current_assets_prev, 0)
# MAGIC         END AS total_assets_prev,
# MAGIC         -- Not often tagged, so worked out from current assets minus net current assets
# MAGIC         COALESCE(f.creditors_within_one_year, f.current_assets - f.net_current_assets) AS current_liabilities
# MAGIC     FROM sme.silver.financials AS f
# MAGIC     WHERE
# MAGIC         -- Dormant companies don't trade, so they show no distress
# MAGIC         COALESCE(f.is_dormant, FALSE) = FALSE
# MAGIC         -- Skip filings with too few parsed values
# MAGIC         AND f.n_facts_found >= 3
# MAGIC ),
# MAGIC
# MAGIC -- Financial ratios. NULLIF(x, 0) avoids dividing by zero: the result is NULL, not an error.
# MAGIC ratios AS (
# MAGIC     SELECT
# MAGIC         company_number,
# MAGIC         filing_date,
# MAGIC         YEAR(filing_date) AS filing_year,
# MAGIC         balance_sheet_date,
# MAGIC         turnover,
# MAGIC
# MAGIC         -- Liquidity: can the company pay debts due in the next 12 months?
# MAGIC         current_assets / NULLIF(current_liabilities, 0) AS current_ratio,
# MAGIC         cash / NULLIF(current_liabilities, 0) AS cash_ratio,
# MAGIC         net_current_assets / NULLIF(total_assets, 0) AS working_capital_to_assets,
# MAGIC
# MAGIC         -- Solvency: debts compared with assets
# MAGIC         net_assets / NULLIF(total_assets, 0) AS equity_ratio,
# MAGIC         -- 1 = debts are bigger than assets
# MAGIC         CAST(net_assets < 0 AS INT) AS negative_equity,
# MAGIC         (total_assets - net_assets) / NULLIF(total_assets, 0) AS liabilities_to_assets,
# MAGIC         creditors_after_one_year / NULLIF(total_assets, 0) AS long_term_debt_to_assets,
# MAGIC
# MAGIC         -- Year-on-year change (each filing also includes last year's figures)
# MAGIC         (net_assets - net_assets_prev) / NULLIF(ABS(net_assets_prev), 0) AS net_assets_change,
# MAGIC         (cash - cash_prev) / NULLIF(ABS(cash_prev), 0) AS cash_change,
# MAGIC         (total_assets - total_assets_prev) / NULLIF(ABS(total_assets_prev), 0) AS asset_growth,
# MAGIC         -- 1 = net assets turned negative this year
# MAGIC         CAST(net_assets_prev >= 0 AND net_assets < 0 AS INT) AS turned_negative,
# MAGIC
# MAGIC         -- Profitability (often missing: small companies can skip the profit and loss account)
# MAGIC         profit_loss / NULLIF(turnover, 0) AS profit_margin,
# MAGIC         profit_loss / NULLIF(total_assets, 0) AS return_on_assets,
# MAGIC         CAST(turnover IS NOT NULL AS INT) AS has_profit_and_loss,
# MAGIC
# MAGIC         -- Company size on a log scale, so very large companies don't dominate
# MAGIC         LN(1 + ABS(total_assets)) AS log_total_assets,
# MAGIC         employees,
# MAGIC
# MAGIC         -- Filing behaviour: private companies have 9 months after their year end to file
# MAGIC         MONTHS_BETWEEN(filing_date, balance_sheet_date) AS months_to_file,
# MAGIC         CAST(MONTHS_BETWEEN(filing_date, balance_sheet_date) > 9 AS INT) AS filed_late
# MAGIC     FROM accounts
# MAGIC ),
# MAGIC
# MAGIC -- Lookup: SIC 2007 division (first two digits) -> sector, e.g. 62020 -> 62 -> 'J Information & comms'
# MAGIC sic_sections AS (
# MAGIC     SELECT * FROM VALUES
# MAGIC         (1, 3, 'A Agriculture'),
# MAGIC         (5, 9, 'B Mining'),
# MAGIC         (10, 33, 'C Manufacturing'),
# MAGIC         (35, 35, 'D Energy'),
# MAGIC         (36, 39, 'E Water & waste'),
# MAGIC         (41, 43, 'F Construction'),
# MAGIC         (45, 47, 'G Wholesale & retail'),
# MAGIC         (49, 53, 'H Transport'),
# MAGIC         (55, 56, 'I Hospitality'),
# MAGIC         (58, 63, 'J Information & comms'),
# MAGIC         (64, 66, 'K Finance'),
# MAGIC         (68, 68, 'L Real estate'),
# MAGIC         (69, 75, 'M Professional services'),
# MAGIC         (77, 82, 'N Admin & support'),
# MAGIC         (84, 84, 'O Public admin'),
# MAGIC         (85, 85, 'P Education'),
# MAGIC         (86, 88, 'Q Health'),
# MAGIC         (90, 93, 'R Arts & leisure'),
# MAGIC         (94, 96, 'S Other services')
# MAGIC         AS t (first_division, last_division, sector)
# MAGIC ),
# MAGIC
# MAGIC -- Date of the latest Gazette notice we have; an outcome is only final once its 12 months are covered
# MAGIC gazette_coverage AS (
# MAGIC     SELECT MAX(failure_date) AS last_notice_date FROM sme.silver.insolvency_events
# MAGIC )
# MAGIC
# MAGIC SELECT
# MAGIC     r.*,
# MAGIC     c.company_type,
# MAGIC     c.postcode_area,
# MAGIC     COALESCE(s.sector, 'Unknown') AS sector,
# MAGIC     -- Age at the balance sheet date
# MAGIC     MONTHS_BETWEEN(r.balance_sheet_date, c.incorporation_date) / 12 AS company_age_years,
# MAGIC     e.failure_date,
# MAGIC     e.failure_notice_code,
# MAGIC     MONTHS_BETWEEN(e.failure_date, r.filing_date) AS months_to_failure,
# MAGIC
# MAGIC     -- Label: 1 if the first insolvency notice comes within 12 months after the filing date.
# MAGIC     -- Point-in-time: earlier notices are filtered out below, so there's no look-ahead bias.
# MAGIC     -- CASE, not CAST, so companies that never failed get 0 instead of NULL.
# MAGIC     CASE
# MAGIC         WHEN
# MAGIC             e.failure_date > r.filing_date
# MAGIC             AND e.failure_date <= ADD_MONTHS(r.filing_date, 12) THEN 1
# MAGIC         ELSE 0
# MAGIC     END AS label,
# MAGIC     -- TRUE once Gazette data covers the full 12 months; the results only use these rows
# MAGIC     ADD_MONTHS(r.filing_date, 12) <= g.last_notice_date AS outcome_known
# MAGIC
# MAGIC FROM ratios AS r
# MAGIC -- One row, so it just adds last_notice_date to each filing
# MAGIC CROSS JOIN gazette_coverage AS g
# MAGIC -- LEFT JOINs keep every filing, even when company details or a failure are missing
# MAGIC LEFT JOIN sme.silver.companies AS c ON r.company_number = c.company_number
# MAGIC LEFT JOIN sme.silver.insolvency_events AS e ON r.company_number = e.company_number
# MAGIC LEFT JOIN sic_sections AS s
# MAGIC     ON CAST(SUBSTR(c.sic_code, 1, 2) AS INT) BETWEEN s.first_division AND s.last_division
# MAGIC
# MAGIC WHERE
# MAGIC     -- Drop companies that were already insolvent before filing
# MAGIC     (e.failure_date IS NULL OR e.failure_date > r.filing_date)
# MAGIC     -- SMEs only (turnover limit for periods before April 2025)
# MAGIC     AND COALESCE(r.turnover, 0) <= 36000000;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Sanity check (not saved): filings and failure rate by year.
# MAGIC -- Expect about 0.5-2% a year once 2023-2024 is fully loaded.
# MAGIC SELECT
# MAGIC     filing_year,
# MAGIC     COUNT(*) AS filings,
# MAGIC     SUM(label) AS failures,
# MAGIC     ROUND(100 * AVG(label), 2) AS failure_rate_pct,
# MAGIC     BOOL_AND(outcome_known) AS all_outcomes_known
# MAGIC FROM sme.gold.filings
# MAGIC GROUP BY filing_year
# MAGIC ORDER BY filing_year;

# COMMAND ----------

# MAGIC %sql
# MAGIC -- Add this run to the run log (sme.ops.pipeline_runs) with the table's row count, to monitor loads.
# MAGIC -- SQL notebooks can't call log_run() from sme/run_log.py, so they insert the row directly.
# MAGIC INSERT INTO sme.ops.pipeline_runs (notebook, details, rows_written, finished_at)
# MAGIC SELECT
# MAGIC     '05_gold_filings' AS notebook,
# MAGIC     '' AS details,
# MAGIC     COUNT(*) AS rows_written,
# MAGIC     CURRENT_TIMESTAMP() AS finished_at
# MAGIC FROM sme.gold.filings;
