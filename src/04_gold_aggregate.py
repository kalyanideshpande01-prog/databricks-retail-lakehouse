# Databricks notebook source
# MAGIC %md
# MAGIC # 04 · Gold – business aggregates
# MAGIC Small, BI-ready tables rebuilt from silver on every run (cheap at this size, always consistent).
# MAGIC
# MAGIC * `daily_sales` – revenue KPIs per day
# MAGIC * `sales_by_customer_city` – uses a **point-in-time join** to the SCD2 dimension:
# MAGIC   revenue is credited to the city the customer lived in *when the order was placed*
# MAGIC * `customer_360` – lifetime value, recency/frequency, RFM-style segment
# MAGIC * `product_performance` – units, revenue and rank within category

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
silver, gold = f"{catalog}.retail_silver", f"{catalog}.retail_gold"

# Orders that count as revenue
REVENUE_STATUSES = "('PLACED', 'SHIPPED', 'DELIVERED')"

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gold}.daily_sales
COMMENT 'Daily revenue KPIs (cancelled/returned orders excluded from revenue)'
AS
SELECT
  order_date,
  count(*)                                                        AS total_orders,
  count_if(status IN {REVENUE_STATUSES})                          AS revenue_orders,
  count(DISTINCT customer_id)                                     AS active_customers,
  sum(CASE WHEN status IN {REVENUE_STATUSES} THEN units END)      AS units_sold,
  sum(CASE WHEN status IN {REVENUE_STATUSES} THEN order_amount END) AS revenue,
  round(avg(CASE WHEN status IN {REVENUE_STATUSES} THEN order_amount END), 2) AS avg_order_value,
  round(count_if(status = 'RETURNED') / count(*), 4)              AS return_rate,
  round(count_if(is_express) / count(*), 4)                       AS express_share
FROM {silver}.orders
GROUP BY order_date
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gold}.sales_by_customer_city
COMMENT 'Revenue by the customer home city valid at order time (SCD2 point-in-time join)'
AS
WITH dim AS (
  -- The first known version of a customer is treated as valid since the beginning of time,
  -- so orders placed before our first snapshot still find a match.
  SELECT *,
    CASE WHEN row_number() OVER (PARTITION BY customer_id ORDER BY effective_from) = 1
         THEN TIMESTAMP'1900-01-01' ELSE effective_from END AS valid_from
  FROM {silver}.dim_customers
)
SELECT
  o.order_date,
  coalesce(c.country, 'UNKNOWN') AS country,
  coalesce(c.city, 'UNKNOWN')    AS city,
  count(*)                       AS orders,
  sum(o.order_amount)            AS revenue
FROM {silver}.orders o
LEFT JOIN dim c
  ON  o.customer_id = c.customer_id
  AND o.order_ts >= c.valid_from
  AND (o.order_ts < c.effective_to OR c.effective_to IS NULL)
WHERE o.status IN {REVENUE_STATUSES}
GROUP BY ALL
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gold}.customer_360
COMMENT 'One row per current customer: lifetime value, recency, frequency, segment'
AS
WITH stats AS (
  SELECT
    customer_id,
    count(*)                         AS lifetime_orders,
    sum(order_amount)                AS lifetime_value,
    min(order_ts)                    AS first_order_ts,
    max(order_ts)                    AS last_order_ts
  FROM {silver}.orders
  WHERE status IN {REVENUE_STATUSES}
  GROUP BY customer_id
)
SELECT
  c.customer_id,
  c.first_name, c.last_name, c.email, c.city, c.country, c.signup_date,
  coalesce(s.lifetime_orders, 0)                          AS lifetime_orders,
  coalesce(s.lifetime_value, 0)                           AS lifetime_value,
  round(s.lifetime_value / s.lifetime_orders, 2)          AS avg_order_value,
  s.first_order_ts, s.last_order_ts,
  datediff(current_date(), s.last_order_ts)               AS days_since_last_order,
  CASE
    WHEN s.customer_id IS NULL                        THEN 'Never purchased'
    WHEN ntile(10) OVER (ORDER BY s.lifetime_value) = 10 THEN 'VIP'
    WHEN s.lifetime_orders >= 3                       THEN 'Loyal'
    WHEN datediff(current_date(), s.last_order_ts) > 60 THEN 'At risk'
    ELSE 'Regular'
  END                                                     AS segment
FROM {silver}.dim_customers c
LEFT JOIN stats s USING (customer_id)
WHERE c.is_current
""")

# COMMAND ----------

spark.sql(f"""
CREATE OR REPLACE TABLE {gold}.product_performance
COMMENT 'Units and revenue per product with rank inside its category'
AS
SELECT
  p.product_id, p.product_name, p.category, p.unit_price AS current_price,
  coalesce(sum(i.quantity), 0)                       AS units_sold,
  coalesce(sum(i.line_amount), 0)                    AS revenue,
  count(DISTINCT i.order_id)                         AS orders,
  dense_rank() OVER (PARTITION BY p.category ORDER BY coalesce(sum(i.line_amount), 0) DESC) AS rank_in_category
FROM {silver}.dim_products p
LEFT JOIN {silver}.order_items i
  ON i.product_id = p.product_id AND i.status IN {REVENUE_STATUSES}
GROUP BY p.product_id, p.product_name, p.category, p.unit_price
""")

# COMMAND ----------

display(spark.table(f"{gold}.daily_sales").orderBy("order_date"))
