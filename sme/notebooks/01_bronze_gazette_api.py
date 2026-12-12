# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Bronze: Gazette insolvency notices
# MAGIC
# MAGIC Pulls corporate insolvency notices for a date range and saves them as JSON lines in
# MAGIC `/Volumes/sme/bronze/landing/gazette/`. The API logic is in `sme/gazette.py`.

# COMMAND ----------

from datetime import date, timedelta

dbutils.widgets.text("start_date", (date.today() - timedelta(days=7)).isoformat(), "Start date (YYYY-MM-DD)")
dbutils.widgets.text("end_date", date.today().isoformat(), "End date (YYYY-MM-DD)")

start = date.fromisoformat(dbutils.widgets.get("start_date"))
end = date.fromisoformat(dbutils.widgets.get("end_date"))

# COMMAND ----------

import os; print(os.getcwd())

# COMMAND ----------

import json

from sme.config import GAZETTE_FOLDER
from sme.gazette import fetch_notices
from sme.run_log import log_run, now

started_at = now()

# small and rate-limited, so this runs on the driver - no need for Spark
notices = list(fetch_notices(start, end))

# same dates -> same file, so re-runs overwrite rather than duplicate
output_file = f"{GAZETTE_FOLDER}/notices_{start}_{end}.jsonl"
with open(output_file, "w") as f:
    for notice in notices:
        f.write(json.dumps(notice) + "\n")

matched = sum(n["company_number"] is not None for n in notices)
print(f"{len(notices):,} notices saved, {matched:,} with a company number")

# COMMAND ----------

# If the feed format changes we would silently lose company numbers, so we stop instead
if notices and matched / len(notices) < 0.5:
    raise ValueError("Fewer than half of the notices had a company number -  check sme/gazette.py")

# COMMAND ----------

log_run(spark, "01_bronze_gazette_api", len(notices), started_at, details=f"{start} to {end}")

# COMMAND ----------

import requests
from sme.gazette import FEED_URL, CORPORATE_INSOLVENCY

s = requests.Session()
s.headers["User-Agent"] = "uk-sme-distress-ews (github.com/GLICON/uk-sme-distress-ews)"
base = {"categorycode": CORPORATE_INSOLVENCY, "start-publish-date": str(start),
        "end-publish-date": str(end), "results-page-size": 100}

# which parameter name actually filters by notice type? (2452 = winding-up orders)
for name in ["noticetype", "noticetypes", "notice-type"]:
    data = s.get(FEED_URL, params={**base, name: "2452"}, timeout=60).json()
    entries = data.get("entry", [])
    print(name, "->", len(entries) if isinstance(entries, list) else 1, "entries on page 1")

# where does each notice keep its own code? (field names only, no personal data)
print(sorted(data.keys()))
first = entries[0] if isinstance(entries, list) else entries
print(sorted(first.keys()))
print({k: v for k, v in first.items() if "code" in k.lower() or "type" in k.lower()})

# COMMAND ----------

import pandas as pd
df = pd.read_json(output_file, lines=True)
print("rows", len(df), "| unique:", df["notice_id"].unique())
print(df["notice_code"].value_counts())
