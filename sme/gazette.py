"""
API extraction: corporate insolvency notices from The Gazette.

The notices are the OUTCOMES we test the warning signs against: a company that
gets, say, a winding-up order has failed.

Source: The Gazette's public insolvency feed (JSON, no key needed)
    https://www.thegazette.co.uk/insolvency/notice/data.json
filtered to corporate insolvency (category G205010000). The feed ignores notice-type
filters, so we keep only our failure notice codes by checking each notice's own code.

Privacy by design:
  * Personal insolvency (bankruptcy, IVAs) is never requested.
  * Corporate notices name insolvency practitioners and sometimes directors, so
    the notice TEXT is thrown away. We keep only: notice id, notice code,
    publish date, company number and company name.
"""

import json
import re
import time
from collections.abc import Iterator
from datetime import date, timedelta

import requests

from sme.config import FAILURE_NOTICE_CODES

FEED_URL = "https://www.thegazette.co.uk/insolvency/notice/data.json"
CORPORATE_INSOLVENCY = "G205010000"
PAGE_SIZE = 100

# UK company numbers are 8 characters: 8 digits (01234567) or 2 letters + 6 digits (SC123456).
NUMBER = r"((?:[A-Z]{2}|\d{2})\d{6})"
COMPANY_NUMBER = re.compile(rf"\b{NUMBER}\b")
# More reliable: a number straight after a label like "Company Number:" or "Registered No."
LABEL = r"(?:company\s*(?:registration\s*)?(?:number|no\.?)|registered\s*(?:number|no\.?))"
COMPANY_NUMBER_LABELLED = re.compile(rf"{LABEL}\W{{0,5}}{NUMBER}", re.IGNORECASE)


def month_windows(start: date, end: date) -> Iterator[tuple[date, date]]:
    """Split a long date range into calendar months, so each API query stays small."""
    current = start
    while current <= end:
        next_month = (current.replace(day=1) + timedelta(days=32)).replace(day=1)
        yield current, min(next_month - timedelta(days=1), end)
        current = next_month


def find_company_number(entry: dict) -> str | None:
    """Find the company number anywhere in a notice, preferring one labelled 'Company Number'."""
    text = json.dumps(entry)
    labelled = COMPANY_NUMBER_LABELLED.search(text)
    if labelled:
        return labelled.group(1).upper()
    loose = COMPANY_NUMBER.search(text)
    return loose.group(1).upper() if loose else None


def slim_record(entry: dict) -> dict:
    """Keep ONLY the safe fields we need; everything else (incl. people's names) is dropped."""
    return {
        # id is a URL like https://www.thegazette.co.uk/notice/4871126 -> "4871126"
        "notice_id": str(entry.get("id", "")).rstrip("/").rsplit("/", 1)[-1],
        "notice_code": str(entry.get("f:notice-code", "")),
        "publish_date": str(entry.get("published") or entry.get("updated") or "")[:10],
        "company_number": find_company_number(entry),
        "company_name": (entry.get("title") or "").strip(),
    }


def failure_records(entries: list[dict]) -> list[dict]:

    """Keep only failure notices, judged by each notice's own code, and slim them down."""
    return [slim_record(e) for e in entries if str(e.get("f:notice-code")) in FAILURE_NOTICE_CODES]


def fetch_page(session: requests.Session, start: date, end: date, page: int) -> list[dict]:
    """One API call: all corporate insolvency notices in a date range, one page. Returns the raw notices."""
    params = {
        "categorycode": CORPORATE_INSOLVENCY,
        "start-publish-date": start.isoformat(),
        "end-publish-date": end.isoformat(),
        "results-page-size": PAGE_SIZE,
        "results-page": page,
    }
    response = session.get(FEED_URL, params=params, timeout=60)
    response.raise_for_status()
    # strict=False: some notices contain raw tabs or line breaks, which strict JSON rejects
    entries = json.loads(response.text, strict=False).get("entry", [])
    return entries if isinstance(entries, list) else [entries]   # a single result comes back as a dict


def fetch_notices(start: date, end: date, pause_seconds: float = 1.0) -> Iterator[dict]:
    """
    Yield slim records for the failure notices published between two dates.
    Pages through the results and pauses between calls to be polite to a public service.
    """

    session = requests.Session()
    session.headers["User-Agent"] = "uk-sme-distress-ews (github.com/GLICON/uk-sme-distress-ews)"
    page = 1
    for window_start, window_end in month_windows(start, end):
        page = 1
        while True:
            entries = fetch_page(session, window_start, window_end, page)
            yield from failure_records(entries)
            time.sleep(pause_seconds)
            if len(entries) < PAGE_SIZE:   # a short page means it was the last one
                break
            page += 1
