"""Test the run log without Spark: a tiny fake 'spark' object records what would be written."""

from datetime import timedelta

from sme.run_log import log_run, now


class FakeWriter:
    def __init__(self, store):
        self.store = store

    def mode(self, mode):
        self.store["mode"] = mode
        return self

    def saveAsTable(self, table):
        self.store["table"] = table


class FakeDataFrame:
    def __init__(self, rows, store):
        store["rows"] = rows
        self.write = FakeWriter(store)


class FakeSpark:
    def __init__(self):
        self.store = {}

    def createDataFrame(self, rows, schema):
        return FakeDataFrame(rows, self.store)


def test_log_run_appends_one_row_to_the_run_log():
    spark = FakeSpark()
    log_run(spark, "02_silver_financials", 1234, now() - timedelta(seconds=30), details="Accounts_Bulk_Data-2026-11-27")

    [row] = spark.store["rows"]
    notebook, details, rows_written, started_at, finished_at, seconds = row
    assert (notebook, details, rows_written) == ("02_silver_financials", "Accounts_Bulk_Data-2026-11-27", 1234)
    assert 29 < seconds < 60
    assert spark.store == {"rows": [row], "mode": "append", "table": "sme.ops.pipeline_runs"}
