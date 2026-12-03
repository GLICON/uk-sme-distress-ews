"""
Tests: do we read the numbers out of an accounts file correctly?
Run with:  pytest -q
"""

from datetime import date
from pathlib import Path

from sme.ixbrl import filing_date_from_batch, parse_accounts_file, to_number

# A tiny made-up accounts file that lives in tests/fixtures/
SAMPLE = Path(__file__).parent / "fixtures" / "Prod224_0001_01234567_20231231.html"
ROW = parse_accounts_file(SAMPLE.name, SAMPLE.read_bytes())


def test_company_number_and_year_end():
    assert ROW["company_number"] == "01234567"
    assert ROW["balance_sheet_date"] == date(2023, 12, 31)


def test_this_year_and_last_year():
    assert ROW["current_assets"] == 40_000        # this year
    assert ROW["current_assets_prev"] == 55_000   # last year
    assert ROW["employees"] == 4


def test_tag_names_are_mapped():
    # The file says "PropertyPlantEquipment"; the taxonomy map turns it into fixed_assets.
    assert ROW["fixed_assets"] == 12_500


def test_scale_and_negative_numbers():
    assert ROW["cash"] == 2_000                   # scale="3" means thousands
    assert ROW["net_assets"] == -7_500            # sign="-" means negative
    assert ROW["net_current_assets_prev"] == 0    # a dash means zero


def test_best_tag_wins_and_breakdowns_ignored():
    # NetAssetsLiabilities (-7,500) beats Equity (999,999) because it is listed first in the map,
    # and the "share capital" breakdown (100) is ignored.
    assert ROW["net_assets"] == -7_500
    assert ROW["net_assets"] == -7_500


def test_dormant_flag():
    assert ROW["is_dormant"] is False


def test_to_number():
    assert to_number("1,234") == 1234
    assert to_number("(1,234)") == -1234          # brackets mean negative
    assert to_number("5", scale="6") == 5_000_000
    assert to_number("-") == 0
    assert to_number("12", sign="-") == -12
    assert to_number("n/a") is None


def test_filing_date_from_batch():
    assert filing_date_from_batch("Accounts_Bulk_Data-2024-01-15") == date(2024, 1, 15)
    assert filing_date_from_batch("Accounts_Monthly_Data-February2024") == date(2024, 2, 29)
    assert filing_date_from_batch("something-else") is None


def test_unreadable_files_are_skipped():
    assert parse_accounts_file("no_company_number.html", b"<html></html>") is None
    assert parse_accounts_file("Prod1_0001_01234567_20231231.html", b"not xml at all") is None
