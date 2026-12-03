"""
Read ONE company's accounts file (iXBRL) and pull out the key numbers.

An iXBRL file is an ordinary web page where every number is wrapped in a tag:

    <ix:nonFraction name="core:Equity" contextRef="cy" scale="0" sign="-">1,234</ix:nonFraction>

    name       -> WHAT the number is          ("Equity")
    contextRef -> WHICH period it belongs to  (this year or last year)
    scale      -> "3" means the number is in thousands
    sign="-"   -> the number is negative

Plain Python (no Spark) so it can be unit-tested; notebook 02 runs it as a UDF.
"""

import calendar
import re
from datetime import date
from pathlib import Path

import yaml
from lxml import etree

# --- Load the taxonomy map ---
TAXONOMY_FILE = Path(__file__).parent / "taxonomy_map.yaml"
TAXONOMY = yaml.safe_load(TAXONOMY_FILE.read_text())
FIELDS = list(TAXONOMY)  # our standard column names

# tag -> (field, priority); priority 0 = best tag for that field
TAG_TO_FIELD = {}
for field, tags in TAXONOMY.items():
    for priority, tag in enumerate(tags):
        TAG_TO_FIELD[tag] = (field, priority)

# return type for the Spark UDF, as a DDL string (keeps pyspark out of this module)
FINANCIALS_DDL = ", ".join(
    ["company_number STRING", "file_name STRING", "balance_sheet_date DATE", "is_dormant BOOLEAN"]
    + [f"{field}{suffix} DOUBLE" for field in FIELDS for suffix in ("", "_prev")]
    + ["n_facts_found INT"]
)

# File names look like: Prod224_0049_01234567_20231231.html
#                                    ^company  ^year-end date
FILE_NAME = re.compile(r"_([A-Z0-9]{8})_(\d{8})\.", re.IGNORECASE)


# --- Small helper functions ---
def to_number(text: str, scale: str = "0", sign: str = "") -> float | None:
    """Turn the text inside a tag into a number: '1,234' -> 1234.0"""
    text = text.strip()
    if text in ("-", "–", "—"):          # a dash means zero
        return 0.0
    negative = sign == "-" or text.startswith("(")   # (1,234) is accountant-speak for -1,234
    digits = re.sub(r"[^\d.]", "", text)             # keep only digits and the decimal point
    if digits == "" or digits.count(".") > 1:
        return None                                  # not a number we can read
    value = float(digits) * 10 ** int(scale or 0)
    return -value if negative else value


def get_period_end_dates(root) -> dict[str, str]:
    """
    Each number points at a 'context' that says which date it belongs to.
    Return {context id: end date}. Contexts with 'dimensions' are breakdowns
    (e.g. share capital per share class), not company totals, so we skip them.
    """
    end_dates = {}
    for context in root.iter("{*}context"):
        is_breakdown = context.find(".//{*}explicitMember") is not None or \
                       context.find(".//{*}typedMember") is not None
        if is_breakdown:
            continue
        date_tag = context.find(".//{*}instant")          # balance sheet items: one date
        if date_tag is None:
            date_tag = context.find(".//{*}endDate")      # profit & loss items: a date range
        if date_tag is not None and date_tag.text:
            end_dates[context.get("id")] = date_tag.text.strip()[:10]
    return end_dates


# --- The main function ---
def parse_accounts_file(file_name: str, content: bytes) -> dict | None:
    """File name + file contents -> one row (dict) of numbers, or None if unreadable."""

    # Step 1: company number and year-end date come from the file name.
    match = FILE_NAME.search(Path(file_name).name)
    if not match:
        return None
    company_number = match.group(1).upper()
    try:
        d = match.group(2)
        year_end = date(int(d[:4]), int(d[4:6]), int(d[6:8]))
    except ValueError:
        return None

    # Step 2: read the file. recover=True copes with small mistakes in the HTML.
    try:
        root = etree.fromstring(content, etree.XMLParser(recover=True, huge_tree=True))
    except (etree.XMLSyntaxError, ValueError):
        return None
    if root is None:
        return None
    end_dates = get_period_end_dates(root)

    # Step 3: collect every number we care about, with the date it belongs to.
    facts = []          # list of (field, priority, date, value)
    is_dormant = None
    for tag in root.iter("{*}nonFraction", "{*}nonNumeric"):
        name = tag.get("name", "").split(":")[-1]     # "core:Equity" -> "Equity"
        period_end = end_dates.get(tag.get("contextRef"))
        if period_end is None:
            continue
        text = "".join(tag.itertext())

        if name == "EntityDormantTruefalse":          # a yes/no flag: is the company dormant?
            is_dormant = text.strip().lower() == "true"
        elif name in TAG_TO_FIELD and tag.tag.endswith("nonFraction"):
            value = to_number(text, tag.get("scale", "0"), tag.get("sign", ""))
            if value is not None:
                field, priority = TAG_TO_FIELD[name]
                facts.append((field, priority, period_end, value))

    if not facts:
        return None

    # Step 4: split into "this year" and "last year".
    # Every set of accounts also shows last year's figures, so from ONE file we
    # can see how the company changed over the year.
    this_year = year_end.isoformat()
    earlier_dates = [when for _, _, when, _ in facts if when < this_year]
    last_year = max(earlier_dates) if earlier_dates else None

    row = {
        "company_number": company_number,
        "file_name": Path(file_name).name,
        "balance_sheet_date": year_end,
        "is_dormant": is_dormant,
    }
    for field in FIELDS:                     # start every column as empty
        row[field] = None
        row[field + "_prev"] = None

    best_priority = {}                       # column -> priority of the tag we used
    for field, priority, when, value in facts:
        if when == this_year:
            column = field
        elif when == last_year:
            column = field + "_prev"
        else:
            continue
        # If two tags mean the same thing, keep the one listed first in the taxonomy map.
        if column not in best_priority or priority < best_priority[column]:
            best_priority[column] = priority
            row[column] = value

    row["n_facts_found"] = len(best_priority)
    return row


# --- When did a batch of accounts become public? ---
MONTH_NUMBERS = {name: number for number, name in enumerate(calendar.month_name) if name}


def filing_date_from_batch(batch_name: str) -> date | None:
    """
    Read the publication date from the zip's name:
      Accounts_Bulk_Data-2024-01-15     -> 15 Jan 2024
      Accounts_Monthly_Data-March2024   -> 31 Mar 2024 (exact day unknown, so we use the
                                           END of the month: never earlier than reality,
                                           which avoids "seeing the future" in the analysis)
    """
    daily = re.search(r"(\d{4})-(\d{2})-(\d{2})", batch_name)
    if daily:
        year, month, day = map(int, daily.groups())
        return date(year, month, day)

    monthly = re.search(r"-([A-Za-z]+)(\d{4})", batch_name)
    if monthly and monthly.group(1).capitalize() in MONTH_NUMBERS:
        year = int(monthly.group(2))
        month = MONTH_NUMBERS[monthly.group(1).capitalize()]
        return date(year, month, calendar.monthrange(year, month)[1])
    return None
