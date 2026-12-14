# Databricks notebook source
"""
Run a Databricks SQL notebook on a LOCAL Spark session, so the SQL is tested in CI.

Databricks-only features are swapped for local equivalents (and only in the test):
  * Unity Catalog names   sme.silver.financials -> silver_financials
  * Delta tables / views  CREATE OR REPLACE TABLE / VIEW -> CREATE OR REPLACE TEMP VIEW
  * read_files(<volume>)  -> a temp view (any letter case, as SQLFluff writes READ_FILES) the test has prepared (e.g. bronze_gazette)
  * run-log INSERTs into sme.ops.* are skipped
The SQL logic itself - joins, window functions, CASE, the label - runs unchanged.
"""

import re
from pathlib import Path

NOTEBOOKS = Path(__file__).parents[1] / "notebooks"


def to_local_sql(statement: str) -> str:
    statement = re.sub(r"read_files\('/Volumes/sme/bronze/landing/(\w+)/'[^)]*\)", r"bronze_\1", statement, flags=re.IGNORECASE)
    statement = statement.replace("sme.silver.", "silver_").replace("sme.gold.", "gold_")
    statement = re.sub(r"CREATE OR REPLACE (TABLE|VIEW)", "CREATE OR REPLACE TEMP VIEW", statement)
    statement = re.sub(r"^COMMENT '.*'$", "", statement, flags=re.MULTILINE)   # table comments: Databricks only
    return statement


def statements(notebook_name: str) -> list[str]:
    """Split a SQL notebook into its individual SQL statements (markdown cells are skipped)."""
    text = (NOTEBOOKS / notebook_name).read_text()
    result = []
    for cell in text.split("-- COMMAND ----------"):
        # Drop "-- ..." comments first (they may contain semicolons), then split on ";".
        code = "\n".join(re.sub(r"--.*$", "", line) for line in cell.splitlines())
        for statement in code.split(";"):
            if statement.strip() and "sme.ops." not in statement:
                result.append(to_local_sql(statement))
    return result


def run_notebook(spark, notebook_name: str):
    """Run every statement; return the result of the last one (as a list of Rows)."""
    last = None
    for statement in statements(notebook_name):
        last = spark.sql(statement).collect()
    return last

