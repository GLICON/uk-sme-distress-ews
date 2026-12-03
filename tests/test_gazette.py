"""Tests for the Gazette API helpers, including the privacy rule (no people's names kept)."""

from sme.gazette import find_company_number, slim_record


def test_company_number_found_next_to_its_label():
    notice = {"content": "Phone 01234 567890. Company Number: SC123456. Registered office ..."}
    assert find_company_number(notice) == "SC123456"


def test_people_are_never_kept():
    notice = {"id": "https://www.thegazette.co.uk/notice/4871126", "title": "EXAMPLE LTD",
              "published": "2024-03-01T00:10:00", "content": "Company number 01234567. Liquidator: A Person"}
    record = slim_record(notice, "2441")
    assert record == {"notice_id": "4871126", "notice_code": "2441", "publish_date": "2024-03-01",
                      "company_number": "01234567", "company_name": "EXAMPLE LTD"}
    assert "Person" not in str(record)
