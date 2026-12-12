"""
A simple run log: every notebook that loads data adds one row to `sme.ops.pipeline_runs`.

It answers the everyday questions about a pipeline: did last night's load run, how many
rows did it write, and how long did it take? Failed runs show up in Data Factory's
Monitor tab and trigger the failure-alert email (see docs/SETUP.md, part 4).
"""

from datetime import datetime, timezone

from sme.config import TABLES

RUN_LOG_COLUMNS = ("notebook STRING, details STRING, rows_written BIGINT, "
                   "started_at TIMESTAMP, finished_at TIMESTAMP, seconds DOUBLE")


def now() -> datetime:
    """The current time in UTC (Databricks clusters also run in UTC)."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


def log_run(spark, notebook: str, rows_written: int, started_at: datetime, details: str = "") -> None:
    """Append one row to the run log. Call it as the last step of a notebook."""
    finished_at = now()
    row = (notebook, details, int(rows_written), started_at, finished_at,
           (finished_at - started_at).total_seconds())
    spark.createDataFrame([row], RUN_LOG_COLUMNS).write.mode("append").saveAsTable(TABLES["pipeline_runs"])
    print(f"Logged run: {notebook} wrote {rows_written:,} rows in {row[-1]:.0f}s")
