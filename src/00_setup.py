# Databricks notebook source
# MAGIC %md
# MAGIC # 00 · Setup
# MAGIC Creates the Unity Catalog schemas and the landing Volume used by the pipeline.
# MAGIC Safe to re-run (everything is `IF NOT EXISTS`).
# MAGIC
# MAGIC | Object | Purpose |
# MAGIC |---|---|
# MAGIC | `<catalog>.retail_raw.landing` (Volume) | Raw files land here (simulates an S3/ADLS drop zone) |
# MAGIC | `<catalog>.retail_bronze` | Raw data, as-is, plus ingestion metadata |
# MAGIC | `<catalog>.retail_silver` | Cleaned, deduplicated, conformed tables (SCD2 dimension) |
# MAGIC | `<catalog>.retail_gold` | Business-level aggregates for BI |
# MAGIC | `<catalog>.retail_ops` | Data quality results / pipeline metadata |

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")

# COMMAND ----------

for schema in ["retail_raw", "retail_bronze", "retail_silver", "retail_gold", "retail_ops"]:
    spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")

spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.retail_raw.landing")

landing = f"/Volumes/{catalog}/retail_raw/landing"
for sub in ["customers", "products", "orders", "_checkpoints", "_schemas"]:
    dbutils.fs.mkdirs(f"{landing}/{sub}")

display(spark.sql(f"SHOW SCHEMAS IN {catalog} LIKE 'retail_*'"))
