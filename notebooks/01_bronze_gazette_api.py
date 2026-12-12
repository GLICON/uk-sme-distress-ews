# Databricks notebook source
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

# if the feed format changes we'd silently lose company numbers, so stop instead
if notices and matched / len(notices) < 0.5:
    raise ValueError("Fewer than half of the notices had a company number - check sme/gazette.py")

# COMMAND ----------

log_run(spark, "01_bronze_gazette_api", len(notices), started_at, details=f"{start} to {end}")
