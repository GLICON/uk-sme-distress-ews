# UK SME Distress Early-Warning System

Can free public filings warn us that a small UK company is heading for insolvency?

Azure Data Factory · Azure Data Lake Storage · Azure Databricks (PySpark + SQL) · Power BI on Microsoft Fabric ·
GitHub Actions

Work in progress: being built step by step.

## Problems I solved

Real problems I hit while building the pipeline, why they happened, how I fixed them, and what I learned.

### 1. Keep Gazette failure notices by their own code
- **Problem:** Notebook 01 saved 12,838 notices for one week, but only 1,834 were different.
- **Why:** I called the Gazette API once per notice type (7 types), but the API ignores that filter, so every call returned every notice.
- **Fix:** Call the API once and keep only failure notices, using the code inside each notice (`f:notice-code`). Result: 924 notices, no duplicates.
- **What I learned:** Passing tests aren't enough. Check the real data: a number that looks too high is a clue.

### 2. MERGE into silver financials so re-runs are safe
- **Problem:** Running notebook 02 twice on the same batch saved the same accounts twice.
- **Why:** Notebook 02 appended rows, and Data Factory retries failed runs.
- **Fix:** `MERGE` on company number + balance sheet date, so only new accounts are added. A second run adds 0 rows.
- **What I learned:** Loads must be idempotent (safe to re-run), because re-runs always happen.

### 3. Read the company CSV with the right quote escape
- **Problem:** Notebook 04 failed trying to read "United Kingdom" as a date.
- **Why:** The CSV writes a quote inside a name as `""`, so names with quotes split into extra columns.
- **Fix:** Read the CSV with `escape='"'`, and `try_to_date` so one bad date becomes NULL instead of stopping the load.
- **What I learned:** Real files have quirks the docs don't mention. Check how a file is formatted before trusting its columns.

### 4. Save the SQL notebooks as .sql files
- **Problem:** The SQL tests couldn't find notebooks 03 and 05–08.
- **Why:** I created them as Python notebooks with `%sql` cells, so Databricks saved them as `.py` files.
- **Fix:** Changed each notebook's language to SQL, so they are saved as `.sql`. The SQL didn't change.
- **What I learned:** Check the notebook language when creating a notebook. Tests that read files by name catch this early.

### 5. Unzip the accounts in Python and skip nested zips
- **Problem:** Data Factory's unzip step failed on the daily accounts zip ("split or spanned archives").
- **Why:** Some companies file their accounts as a zip, so the daily zip has zips inside it.
- **Fix:** Notebook 02 unzips with tested Python (`sme/accounts_zip.py`) that keeps the `.html` accounts files and skips nested zips.
- **What I learned:** When a tool can't handle real data, move that step into code I can test.

### 6. Use TRY_CAST so empty SIC codes don't stop the gold table
- **Problem:** `PL_Daily` failed at notebook 05: `'' cannot be cast to "INT"`.
- **Why:** Some companies have an empty SIC code, and Databricks (ANSI mode) errors on `CAST('' AS INT)`.
- **Fix:** `TRY_CAST` returns NULL instead, so the company goes in sector 'Unknown'. Added a test company with an empty SIC code.
- **What I learned:** Test data should include the messy cases real data has, like empty values.

### 7. Read Gazette pages that contain raw control characters
- **Problem:** The backfill failed in notebook 01 after about 29 minutes, every time: `JSONDecodeError: Invalid control character`.
- **Why:** One Gazette notice contains a raw tab or line break, and Python's JSON reader is strict by default, so one bad page stopped the whole load.
- **Fix:** Read each page with `json.loads(..., strict=False)`, which accepts those characters. Added a test with a tab inside a notice.
- **What I learned:** Real API data isn't always valid to the letter. Retrying doesn't help when the same page fails each time, so read the error first.
