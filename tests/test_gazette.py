"""Tests for the Gazette API helpers, including the privacy rule (no people's names kept)."""

from datetime import date

from sme.gazette import failure_records, fetch_page, find_company_number, month_windows, slim_record
from sme.gazette import failure_records, find_company_number, month_windows, slim_record


def test_company_number_found_next_to_its_label():
    notice = {"content": "Phone 01234 567890. Company Number: SC123456. Registered office ..."}
    assert find_company_number(notice) == "SC123456"


def test_people_are_never_kept():
    notice = {"id": "https://www.thegazette.co.uk/notice/4871126", "title": "EXAMPLE LTD",
              "published": "2024-03-01T00:10:00", "f:notice-code": "2441",
              "content": "Company number 01234567. Liquidator: A Person"}
    record = slim_record(notice)
    assert record == {"notice_id": "4871126", "notice_code": "2441", "publish_date": "2024-03-01",
                      "company_number": "01234567", "company_name": "EXAMPLE LTD"}
    assert "Person" not in str(record)


def test_only_failure_notices_are_kept():
    # the feed ignores notice-type filters, so we check each notice's own code
    entries = [{"id": "1", "f:notice-code": "2441"},   # resolution for winding up: a failure
               {"id": "2", "f:notice-code": "2442"}]   # meeting of creditors: not a failure
    assert [r["notice_id"] for r in failure_records(entries)] == ["1"]


def test_month_windows_split_on_calendar_months():
    windows = list(month_windows(date(2024, 1, 15), date(2024, 3, 10)))
    assert windows == [(date(2024, 1, 15), date(2024, 1, 31)),
                       (date(2024, 2, 1), date(2024, 2, 29)),
                       (date(2024, 3, 1), date(2024, 3, 10))]


def test_a_short_range_is_one_window():
    # the daily run asks for 7 days, which should stay a single query
    assert list(month_windows(date(2026, 12, 8), date(2026, 12, 15))) == [(date(2026, 12, 8), date(2026, 12, 15))]


class FakeResponse:
    def __init__(self, text):
        self.text = text

    def raise_for_status(self):
        pass


class FakeSession:
    def __init__(self, text):
        self.text = text

    def get(self, url, params, timeout):
        return FakeResponse(self.text)


def test_a_page_with_a_raw_tab_in_a_notice_still_loads():
    # a real Gazette page failed with "Invalid control character": a tab inside a notice title
    page = '{"entry": [{"id": "1", "title": "EXAMPLE\tLTD", "f:notice-code": "2441"}]}'
    entries = fetch_page(FakeSession(page), date(2025, 1, 1), date(2025, 1, 31), 1)
    assert entries[0]["title"] == "EXAMPLE\tLTD"
