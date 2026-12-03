"""
API extraction: company profiles from the Companies House REST API.

Why: companies that failed are often DISSOLVED, so they drop out of the bulk
"Basic Company Data" file. The API still has them, so we fill the gaps for
exactly the companies we most need to study.

Rules:
  * Rate limit: 600 requests per 5 minutes. We wait 0.55 s between calls (~545 per
    5 minutes) and back off for 60 s if we still get HTTP 429 "Too Many Requests".
  * The API key comes from a Databricks secret scope - never from code or Git.
  * Only company facts are kept. Officers (people) are never requested.
"""

import time
from collections.abc import Iterable, Iterator

import requests

API = "https://api.company-information.service.gov.uk"
WAIT_SECONDS = 0.55
KEEP = ["company_number", "company_name", "company_status", "type",
        "date_of_creation", "date_of_cessation", "sic_codes"]


def make_session(api_key: str) -> requests.Session:
    """Companies House uses HTTP Basic auth: the key is the username, the password is blank."""
    session = requests.Session()
    session.auth = (api_key, "")
    return session


def get_profile(session: requests.Session, company_number: str) -> dict | None:
    """GET /company/{number} -> a small dict of safe fields, or None if not found."""
    for _attempt in range(5):
        response = session.get(f"{API}/company/{company_number}", timeout=30)
        if response.status_code == 429:          # over the rate limit: wait, then retry
            time.sleep(60)
            continue
        if response.status_code == 404:          # no such company
            return None
        response.raise_for_status()              # anything else (e.g. 401 bad key) stops the run
        data = response.json()
        profile = {field: data.get(field) for field in KEEP}
        # Keep only the postcode from the address - enough to work out a region.
        profile["postcode"] = (data.get("registered_office_address") or {}).get("postal_code")
        return profile
    return None


def get_profiles(api_key: str, company_numbers: Iterable[str]) -> Iterator[dict]:
    """Yield profiles for many companies, staying under the rate limit."""
    session = make_session(api_key)
    for number in company_numbers:
        profile = get_profile(session, number)
        if profile:
            yield profile
        time.sleep(WAIT_SECONDS)
