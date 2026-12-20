# Databricks notebook source
# MAGIC %md
# MAGIC # 03 · Silver – clean, validate, deduplicate, model
# MAGIC Reads bronze **incrementally** (Delta streaming + `availableNow`) and applies each micro-batch with
# MAGIC `foreachBatch` + `MERGE`, so re-running is idempotent.
# MAGIC
# MAGIC | Table | Pattern |
# MAGIC |---|---|
# MAGIC | `dim_customers` | **SCD Type 2** – full history of city/country/email changes |
# MAGIC | `dim_products` | **SCD Type 1** – upsert, latest price wins |
# MAGIC | `orders` | Insert-only MERGE on `order_id` → exactly-once despite duplicate deliveries |
# MAGIC | `order_items` | Nested JSON exploded to one row per order line (fact grain) |
# MAGIC | `quarantine` | Rows that failed validation, with the reasons, for later inspection |

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
bronze, silver = f"{catalog}.retail_bronze", f"{catalog}.retail_silver"
checkpoints = f"/Volumes/{catalog}/retail_raw/landing/_checkpoints"

# COMMAND ----------

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from lakehouse.transforms import (
    clean_customers, clean_orders, clean_products, dedupe_latest,
    order_headers, order_items, row_hash, scd2_staging, split_valid,
)

CUSTOMER_TRACKED = ["first_name", "last_name", "email", "city", "country"]

# COMMAND ----------

# MAGIC %md ### Target tables (explicit DDL = explicit contract)

# COMMAND ----------

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver}.dim_customers (
  customer_sk     BIGINT GENERATED ALWAYS AS IDENTITY,
  customer_id     STRING NOT NULL,
  first_name      STRING,
  last_name       STRING,
  email           STRING,
  city            STRING,
  country         STRING,
  signup_date     DATE,
  row_hash        STRING,
  effective_from  TIMESTAMP,
  effective_to    TIMESTAMP,
  is_current      BOOLEAN
) COMMENT 'Customer dimension, SCD Type 2'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver}.dim_products (
  product_id STRING NOT NULL, product_name STRING, category STRING,
  unit_price DECIMAL(10,2), updated_at TIMESTAMP
) COMMENT 'Product dimension, SCD Type 1'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver}.orders (
  order_id STRING NOT NULL, customer_id STRING, order_ts TIMESTAMP, order_date DATE,
  status STRING, payment_method STRING, ship_city STRING, is_express BOOLEAN,
  line_count INT, units INT, order_amount DECIMAL(14,2), _processed_at TIMESTAMP
) CLUSTER BY (order_date) COMMENT 'One row per order'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver}.order_items (
  order_id STRING NOT NULL, line_number INT, order_ts TIMESTAMP, order_date DATE, status STRING,
  product_id STRING, quantity INT, unit_price DECIMAL(10,2), line_amount DECIMAL(14,2)
) CLUSTER BY (order_date) COMMENT 'One row per order line'
""")

spark.sql(f"""
CREATE TABLE IF NOT EXISTS {silver}.quarantine (
  entity STRING, record STRING, errors ARRAY<STRING>, source_file STRING, quarantined_at TIMESTAMP
) COMMENT 'Records rejected by silver validation rules'
""")

# COMMAND ----------

def quarantine(invalid: DataFrame, entity: str):
    payload = [c for c in invalid.columns if c not in ("_dq_errors", "_source_file")]
    (invalid.select(
        F.lit(entity).alias("entity"),
        F.to_json(F.struct(*payload)).alias("record"),
        F.col("_dq_errors").alias("errors"),
        F.col("_source_file").alias("source_file"),
        F.current_timestamp().alias("quarantined_at"),
    ).write.mode("append").saveAsTable(f"{silver}.quarantine"))


# COMMAND ----------

# MAGIC %md ### Customers → SCD Type 2

# COMMAND ----------

def upsert_customers(batch: DataFrame, batch_id: int):
    cleaned = clean_customers(batch)
    valid, invalid = split_valid(cleaned)
    quarantine(invalid, "customers")

    updates = (dedupe_latest(valid.drop("_source_file"), ["customer_id"], "updated_at")
               .withColumn("row_hash", row_hash(CUSTOMER_TRACKED)))
    current = batch.sparkSession.table(f"{silver}.dim_customers").filter("is_current")
    scd2_staging(updates, current, "customer_id", CUSTOMER_TRACKED).createOrReplaceTempView("staged_customers")

    batch.sparkSession.sql(f"""
      MERGE INTO {silver}.dim_customers t
      USING staged_customers s
      ON t.customer_id = s.merge_key AND t.is_current
      WHEN MATCHED AND t.row_hash <> s.row_hash THEN
        UPDATE SET is_current = false, effective_to = s.updated_at
      WHEN NOT MATCHED THEN INSERT
        (customer_id, first_name, last_name, email, city, country, signup_date,
         row_hash, effective_from, effective_to, is_current)
      VALUES
        (s.customer_id, s.first_name, s.last_name, s.email, s.city, s.country, s.signup_date,
         s.row_hash, s.updated_at, NULL, true)
    """)

# COMMAND ----------

# MAGIC %md ### Products → SCD Type 1

# COMMAND ----------

def upsert_products(batch: DataFrame, batch_id: int):
    valid, invalid = split_valid(clean_products(batch))
    quarantine(invalid, "products")
    dedupe_latest(valid.drop("_source_file"), ["product_id"], "updated_at").createOrReplaceTempView("staged_products")
    batch.sparkSession.sql(f"""
      MERGE INTO {silver}.dim_products t
      USING staged_products s ON t.product_id = s.product_id
      WHEN MATCHED AND s.updated_at > t.updated_at THEN UPDATE SET *
      WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

# MAGIC %md ### Orders → orders + order_items (idempotent)

# COMMAND ----------

def upsert_orders(batch: DataFrame, batch_id: int):
    valid, invalid = split_valid(clean_orders(batch))
    quarantine(invalid, "orders")
    valid = valid.drop("_source_file").dropDuplicates(["order_id"])

    order_headers(valid).withColumn("_processed_at", F.current_timestamp()).createOrReplaceTempView("staged_orders")
    order_items(valid).createOrReplaceTempView("staged_items")

    batch.sparkSession.sql(f"""
      MERGE INTO {silver}.orders t USING staged_orders s ON t.order_id = s.order_id
      WHEN NOT MATCHED THEN INSERT *
    """)
    batch.sparkSession.sql(f"""
      MERGE INTO {silver}.order_items t USING staged_items s
      ON t.order_id = s.order_id AND t.line_number = s.line_number
      WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

def run(entity: str, handler):
    q = (spark.readStream.table(f"{bronze}.{entity}")
         .writeStream
         .foreachBatch(handler)
         .option("checkpointLocation", f"{checkpoints}/silver_{entity}")
         .trigger(availableNow=True)
         .start())
    q.awaitTermination()
    print(f"silver {entity}: processed {sum((p.get('numInputRows') or 0) for p in q.recentProgress)} bronze rows")


run("customers", upsert_customers)
run("products", upsert_products)
run("orders", upsert_orders)

# COMMAND ----------

display(spark.sql(f"""
  SELECT customer_id, city, effective_from, effective_to, is_current
  FROM {silver}.dim_customers
  WHERE customer_id IN (SELECT customer_id FROM {silver}.dim_customers GROUP BY 1 HAVING count(*) > 1)
  ORDER BY customer_id, effective_from
  LIMIT 20
"""))
