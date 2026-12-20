# Databricks notebook source
# MAGIC %md
# MAGIC # 02 · Bronze – incremental ingestion with Auto Loader
# MAGIC * `cloudFiles` picks up **only new files** since the last run (state kept in the checkpoint).
# MAGIC * `trigger(availableNow=True)` = process everything new, then stop → batch cost, streaming semantics.
# MAGIC * Schema is inferred once and tracked in `_schemas/`; unexpected columns go to `_rescued_data`
# MAGIC   instead of failing the pipeline (schema evolution).
# MAGIC * Every row is stamped with lineage columns: source file + ingestion time.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
landing = f"/Volumes/{catalog}/retail_raw/landing"

# COMMAND ----------

from pyspark.sql import functions as F

SOURCES = {
    # table name: (file format, extra reader options)
    "customers": ("csv", {"header": "true"}),
    "products": ("csv", {"header": "true"}),
    "orders": ("json", {"cloudFiles.inferColumnTypes": "true"}),
}


def ingest(entity: str, fmt: str, options: dict):
    target = f"{catalog}.retail_bronze.{entity}"
    stream = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaLocation", f"{landing}/_schemas/{entity}")
        .option("cloudFiles.schemaEvolutionMode", "rescue")
        .options(**options)
        .load(f"{landing}/{entity}/")
        .withColumn("_source_file", F.col("_metadata.file_path"))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    query = (
        stream.writeStream
        .option("checkpointLocation", f"{landing}/_checkpoints/bronze_{entity}")
        .option("mergeSchema", "true")
        .trigger(availableNow=True)
        .toTable(target)
    )
    query.awaitTermination()
    progress = query.lastProgress or {}
    print(f"{target}: {progress.get('numInputRows') or 0} new rows")


for entity, (fmt, opts) in SOURCES.items():
    ingest(entity, fmt, opts)

# COMMAND ----------

display(spark.sql(f"""
  SELECT 'customers' AS table, count(*) AS rows FROM {catalog}.retail_bronze.customers
  UNION ALL SELECT 'products', count(*) FROM {catalog}.retail_bronze.products
  UNION ALL SELECT 'orders', count(*) FROM {catalog}.retail_bronze.orders
"""))
