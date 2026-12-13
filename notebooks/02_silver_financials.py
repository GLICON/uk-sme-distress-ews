# Databricks notebook source
# MAGIC %md
# MAGIC # Silver: accounts -> sme.silver.financials
# MAGIC
# MAGIC Parses one batch of iXBRL accounts files (already unzipped by Data Factory into
# MAGIC `landing/accounts/<batch>/`) and merges them into the silver table.

# COMMAND ----------

# MAGIC %pip install lxml

# COMMAND ----------

dbutils.widgets.text("batch", "", "Batch folder, e.g. Accounts_Bulk_Data-2026-11-20")
batch = dbutils.widgets.get("batch").strip()
assert batch, "batch is empty - Data Factory passes it in, or type it in when testing"

# COMMAND ----------

from pyspark.sql import Window
from pyspark.sql import functions as F

from sme.config import ACCOUNTS_FOLDER, TABLES
from sme.ixbrl import FINANCIALS_DDL, filing_date_from_batch, parse_accounts_file
from sme.run_log import log_run, now

started_at = now()

filing_date = filing_date_from_batch(batch)
assert filing_date, f"can't get a filing date from '{batch}'"

# the parser is plain Python, so wrap it in a UDF and let Spark run it on the workers
parse_udf = F.udf(lambda path, content: parse_accounts_file(path, bytes(content)), f"struct<{FINANCIALS_DDL}>")

accounts = (
    spark.read.format("binaryFile")
    .option("pathGlobFilter", "*.html")
    .load(f"{ACCOUNTS_FOLDER}/{batch}")
    .select(parse_udf("path", "content").alias("parsed"))
    .where("parsed IS NOT NULL")
    .select("parsed.*")
    .withColumn("filing_date", F.lit(filing_date))
    .withColumn("source_batch", F.lit(batch))
    .withColumn("loaded_at", F.current_timestamp())
)

# an amendment filed the same day puts the same company/year in one batch twice
w = Window.partitionBy("company_number", "balance_sheet_date").orderBy("file_name")
accounts = accounts.withColumn("rn", F.row_number().over(w)).where("rn = 1").drop("rn")

# COMMAND ----------

target = TABLES["financials"]

if not spark.catalog.tableExists(target):
    accounts.limit(0).write.saveAsTable(target)

# MERGE rather than append: re-running a batch must not create duplicates
accounts.createOrReplaceTempView("new_accounts")
result = spark.sql(f"""
    MERGE INTO {target} AS t
    USING new_accounts AS s
      ON  t.company_number = s.company_number
      AND t.balance_sheet_date = s.balance_sheet_date
    WHEN NOT MATCHED THEN INSERT *
""")
display(result)

log_run(spark, "02_silver_financials", result.first()["num_inserted_rows"], started_at, details=batch)
