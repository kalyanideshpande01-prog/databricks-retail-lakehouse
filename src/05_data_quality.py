# Databricks notebook source
# MAGIC %md
# MAGIC # 05 · Data quality gate
# MAGIC Declarative checks over silver and gold. Each check is a SQL query that returns the number of
# MAGIC **bad** rows. Results are appended to `retail_ops.dq_results` (a history you can chart), and the
# MAGIC task **fails the job** if any `error`-severity check fails, so bad data never reaches consumers silently.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
catalog = dbutils.widgets.get("catalog")
s, g, ops = f"{catalog}.retail_silver", f"{catalog}.retail_gold", f"{catalog}.retail_ops"

# COMMAND ----------

from datetime import datetime, timezone
import uuid

CHECKS = [
    # (name, severity, SQL returning count of violating rows)
    ("orders.order_id unique", "error",
     f"SELECT count(*) FROM (SELECT order_id FROM {s}.orders GROUP BY 1 HAVING count(*) > 1)"),
    ("orders.order_amount non-negative", "error",
     f"SELECT count(*) FROM {s}.orders WHERE order_amount < 0"),
    ("order_items match order header totals", "error",
     f"""SELECT count(*) FROM {s}.orders o
         JOIN (SELECT order_id, sum(line_amount) amt FROM {s}.order_items GROUP BY 1) i USING (order_id)
         WHERE o.order_amount <> i.amt"""),
    ("dim_customers exactly one current row per customer", "error",
     f"SELECT count(*) FROM (SELECT customer_id FROM {s}.dim_customers GROUP BY 1 HAVING count_if(is_current) <> 1)"),
    ("dim_customers no overlapping SCD2 windows", "error",
     f"""SELECT count(*) FROM (
           SELECT effective_to, lead(effective_from) OVER (PARTITION BY customer_id ORDER BY effective_from) nxt
           FROM {s}.dim_customers) WHERE effective_to IS DISTINCT FROM nxt"""),
    ("gold revenue reconciles with silver", "error",
     f"""SELECT CASE WHEN (SELECT coalesce(sum(revenue),0) FROM {g}.daily_sales)
                      = (SELECT coalesce(sum(order_amount),0) FROM {s}.orders
                         WHERE status IN ('PLACED','SHIPPED','DELIVERED')) THEN 0 ELSE 1 END"""),
    ("orders reference a known customer (orphans)", "warn",
     f"""SELECT count(*) FROM {s}.orders o
         LEFT ANTI JOIN {s}.dim_customers c ON o.customer_id = c.customer_id"""),
    ("order_items reference a known product", "warn",
     f"""SELECT count(*) FROM {s}.order_items i
         LEFT ANTI JOIN {s}.dim_products p ON i.product_id = p.product_id"""),
    ("quarantine rate below 5% (latest hour)", "warn",
     f"""SELECT CASE WHEN q.n > 0.05 * greatest(o.n, 1) THEN q.n ELSE 0 END
         FROM (SELECT count(*) n FROM {s}.quarantine WHERE quarantined_at > current_timestamp() - INTERVAL 1 HOUR) q,
              (SELECT count(*) n FROM {s}.orders WHERE _processed_at > current_timestamp() - INTERVAL 1 HOUR) o"""),
]

# COMMAND ----------

run_id, run_ts = str(uuid.uuid4()), datetime.now(timezone.utc)
results = []
for name, severity, sql in CHECKS:
    failed_rows = spark.sql(sql).first()[0]
    results.append((run_id, run_ts, name, severity, int(failed_rows), failed_rows == 0))

df = spark.createDataFrame(
    results, "run_id string, run_ts timestamp, check_name string, severity string, failed_rows long, passed boolean")
df.write.mode("append").saveAsTable(f"{ops}.dq_results")
display(df)

# COMMAND ----------

errors = [r for r in results if r[3] == "error" and not r[5]]
warnings = [r for r in results if r[3] == "warn" and not r[5]]
for r in warnings:
    print(f"WARN  {r[2]}: {r[4]} rows")
if errors:
    raise AssertionError("Data quality gate failed: " + "; ".join(f"{r[2]} ({r[4]} rows)" for r in errors))
print(f"Data quality gate passed ({len(results) - len(warnings)}/{len(results)} clean, {len(warnings)} warnings)")
