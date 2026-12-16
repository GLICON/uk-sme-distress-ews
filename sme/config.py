"""Settings shared by the notebooks: table names, lake paths, what counts as failure."""

CATALOG = "sme"

# bronze volume = the "landing" folder Data Factory downloads into
LANDING = f"/Volumes/{CATALOG}/bronze/landing"
ACCOUNTS_ZIPS_FOLDER = f"{LANDING}/accounts_zips"  # the zips as Data Factory downloads them
ACCOUNTS_FOLDER = f"{LANDING}/accounts"          # one sub-folder per zip ("batch")
COMPANY_DATA_FOLDER = f"{LANDING}/company_data"
GAZETTE_FOLDER = f"{LANDING}/gazette"
API_FOLDER = f"{LANDING}/api_profiles"

TABLES = {
    "financials": f"{CATALOG}.silver.financials",
    "companies": f"{CATALOG}.silver.companies",
    "insolvency_events": f"{CATALOG}.silver.insolvency_events",
    "filings": f"{CATALOG}.gold.filings",
    "early_warning": f"{CATALOG}.gold.early_warning",
    "failed_lookback": f"{CATALOG}.gold.failed_company_lookback",
    "pipeline_runs": f"{CATALOG}.ops.pipeline_runs",
}

# Gazette notice codes that mean formal insolvency.
# Members' voluntary liquidations (2431-2435) are left out: those companies are solvent.
# (In Northern Ireland 2443 can also cover a solvent winding-up - a small amount of noise.)
FAILURE_NOTICE_CODES = {
    "2410": "Appointment of administrators",
    "2411": "Administration order",
    "2421": "Appointment of administrative receivers",
    "2441": "Resolution for winding up (creditors' voluntary)",
    "2443": "Appointment of liquidators (creditors' voluntary)",
    "2452": "Winding up order (court)",
    "2454": "Appointment of liquidators (court)",
}

LABEL_WINDOW_MONTHS = 12          # also in notebooks/05_gold_filings.sql

# medium-company turnover limit for periods starting before 6 April 2025 (covers 2023-2024 filings)
SME_MAX_TURNOVER = 36_000_000
