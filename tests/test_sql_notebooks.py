"""
Run the SQL notebooks (03, 05, 06, 07, 08) on a local Spark session with a few hand-made
companies, and check the results. This tests the real SQL that runs on Databricks.
"""

from datetime import date

import pytest
from pyspark.sql import SparkSession

from sme.ixbrl import FIELDS, FINANCIALS_DDL
from tests.sql_runner import run_notebook


@pytest.fixture(scope="module")
def spark():
    session = (SparkSession.builder.master("local[1]").appName("sql-tests")
               .config("spark.sql.shuffle.partitions", "1").config("spark.ui.enabled", "false")
               .config("spark.sql.session.timeZone", "UTC").getOrCreate())
    yield session
    session.stop()


def accounts(company, balance_sheet_date, filing_date, **values):
    """One silver.financials row. Unspecified numbers are empty (None)."""
    row = {"company_number": company, "file_name": f"{company}.html", "balance_sheet_date": balance_sheet_date,
           "is_dormant": False, "n_facts_found": 10, "filing_date": filing_date, "source_batch": "test"}
    for field in FIELDS:
        row[field] = None
        row[field + "_prev"] = None
    row.update(values)
    return row


# A healthy balance sheet and a weak one (owes more than it owns).
HEALTHY = dict(fixed_assets=50_000.0, current_assets=50_000.0, net_current_assets=30_000.0, net_assets=80_000.0,
               cash=20_000.0, net_assets_prev=70_000.0, fixed_assets_prev=40_000.0, current_assets_prev=40_000.0)
WEAK = dict(fixed_assets=10_000.0, current_assets=40_000.0, net_current_assets=-20_000.0, net_assets=-7_500.0,
            cash=2_000.0, net_assets_prev=15_000.0, fixed_assets_prev=15_000.0, current_assets_prev=55_000.0)


@pytest.fixture(scope="module")
def tables(spark):
    financials = [
        accounts("AAAA0001", date(2021, 12, 31), date(2022, 8, 31), **HEALTHY),  # fails 21 months later -> label 0
        accounts("AAAA0001", date(2022, 12, 31), date(2023, 9, 30), **WEAK),     # fails 8 months later  -> label 1
        accounts("BBBB0002", date(2022, 12, 31), date(2023, 6, 30), **HEALTHY),  # never fails           -> label 0
        accounts("CCCC0003", date(2022, 12, 31), date(2023, 6, 30), **HEALTHY, is_dormant=True),  # dormant: dropped
        accounts("EEEE0005", date(2022, 12, 31), date(2023, 6, 30), **HEALTHY),  # blank SIC code -> 'Unknown'
        ]
    spark.createDataFrame(financials, f"{FINANCIALS_DDL}, filing_date DATE, source_batch STRING") \
         .createOrReplaceTempView("silver_financials")

    spark.createDataFrame([
        ("AAAA0001", "A LTD", "Private Limited Company", date(2015, 1, 1), "43390", "M"),
        ("BBBB0002", "B LTD", "Private Limited Company", date(2001, 1, 1), "62020", "SW"),
        ("EEEE0005", "E LTD", "Private Limited Company", date(2012, 1, 1), "", "B"),  # real data has blank SIC codes
       ], "company_number STRING, company_name STRING, company_type STRING, incorporation_date DATE, "
       "sic_code STRING, postcode_area STRING").createOrReplaceTempView("silver_companies")

    # Raw Gazette notices, including a duplicate and a later notice for the same company.
    spark.createDataFrame([
        ("1", "2441", "2024-06-01", "AAAA0001", "A LTD"),
        ("1", "2441", "2024-06-01", "AAAA0001", "A LTD"),    # same notice seen in two daily files
        ("2", "2443", "2024-06-20", "AAAA0001", "A LTD"),    # later notice: not the failure date
        ("3", "2452", "2023-01-15", "DDDD0004", "D LTD"),    # failed before its 2023 filing
        ("4", "2452", "2025-12-01", "ZZZZ9999", "Z LTD"),    # sets how far our Gazette data reaches
        ("5", "2452", "2025-01-01", None, "UNMATCHED LTD"),  # no company number: ignored
    ], "notice_id STRING, notice_code STRING, publish_date STRING, company_number STRING, company_name STRING") \
         .createOrReplaceTempView("bronze_gazette")
    return spark


def test_03_keeps_first_notice_per_company(tables):
    run_notebook(tables, "03_silver_insolvency_events.sql")
    events = {r.company_number: r for r in tables.table("silver_insolvency_events").collect()}
    assert set(events) == {"AAAA0001", "DDDD0004", "ZZZZ9999"}
    assert events["AAAA0001"].failure_date == date(2024, 6, 1)
    assert events["AAAA0001"].failure_notice_code == "2441"


def test_05_builds_ratios_and_labels(tables):
    run_notebook(tables, "03_silver_insolvency_events.sql")
    run_notebook(tables, "05_gold_filings.sql")
    rows = {(r.company_number, r.filing_year): r for r in tables.table("gold_filings").collect()}

    # Dormant companies and companies that had already failed are excluded.
    assert set(rows) == {("AAAA0001", 2022), ("AAAA0001", 2023), ("BBBB0002", 2023), ("EEEE0005", 2023)}

    weak = rows[("AAAA0001", 2023)]
    assert weak.label == 1                                   # failed 8 months after filing
    assert rows[("AAAA0001", 2022)].label == 0               # failure came 21 months later
    assert rows[("BBBB0002", 2023)].label == 0
    assert weak.current_ratio == pytest.approx(40_000 / 60_000)   # current liabilities = 40k - (-20k)
    assert weak.equity_ratio == pytest.approx(-7_500 / 50_000)
    assert weak.negative_equity == 1 and weak.turned_negative == 1
    assert weak.sector == "F Construction"
    assert rows[("EEEE0005", 2023)].sector == "Unknown"      # blank SIC code: no error, just no sector


def test_06_data_quality_passes_on_good_data(tables):
    run_notebook(tables, "05_gold_filings.sql")
    run_notebook(tables, "06_gold_data_quality.sql")         # raises if any check fails


def test_06_data_quality_catches_duplicates(tables):
    run_notebook(tables, "05_gold_filings.sql")
    good = tables.table("gold_filings")
    good.unionAll(good).createOrReplaceTempView("gold_filings")   # every row now appears twice
    with pytest.raises(Exception, match="duplicate"):
        run_notebook(tables, "06_gold_data_quality.sql")


def test_07_analysis_views(tables):
    run_notebook(tables, "05_gold_filings.sql")
    last = run_notebook(tables, "07_gold_analysis.sql")      # ends by selecting the late-filing view
    assert [r.filing_speed for r in last] == ["2. 3-6 months", "3. 6-9 months (on time)"]


def test_08_early_warning_flags_and_scores_the_rule(tables):
    run_notebook(tables, "03_silver_insolvency_events.sql")
    run_notebook(tables, "05_gold_filings.sql")
    last = run_notebook(tables, "08_gold_early_warning.sql")   # ends by selecting the performance view

    flags = {(r.company_number, r.filing_year): r for r in tables.table("gold_early_warning").collect()}
    weak = flags[("AAAA0001", 2023)]
    # WEAK accounts: negative net assets, net assets fell from 15k to -7.5k, current ratio 0.67 -> 3 signs.
    # (No cash figure for last year, so "cash halved" can't fire; filed on time.)
    assert weak.warning_count == 3 and weak.flagged == 1
    assert flags[("BBBB0002", 2023)].flagged == 0

    by_year = {r.filing_year: r for r in last}
    assert by_year[2023].failures == 1 and by_year[2023].share_of_failures_caught == 1.0
    assert by_year[2023].hit_rate == 1.0                           # the only flag really failed

    [lookback] = tables.table("gold_failed_company_lookback").collect()
    assert (lookback.company_name, lookback.company_number) == ("A LTD", "AAAA0001")
    assert lookback.warning_signs.startswith("Negative net assets, Net assets halved")


def test_02_spark_udf_parses_accounts_files(spark):
    """The same binaryFile reader + UDF as notebooks/02_silver_financials.py, on the sample file."""
    from pathlib import Path

    from pyspark.sql import functions as F

    from sme.ixbrl import parse_accounts_file

    parse_udf = F.udf(lambda path, content: parse_accounts_file(path, bytes(content)), f"struct<{FINANCIALS_DDL}>")
    folder = Path(__file__).parent / "fixtures"
    rows = (spark.read.format("binaryFile").option("pathGlobFilter", "*.html").load(str(folder))
                 .select(parse_udf("path", "content").alias("parsed")).select("parsed.*").collect())
    assert len(rows) == 1
    assert rows[0].company_number == "01234567"
    assert rows[0].net_assets == -7_500 and rows[0].cash == 2_000
