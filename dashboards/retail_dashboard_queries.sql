-- Queries for a Databricks AI/BI dashboard (Dashboards -> Create -> add each as a dataset).
-- Replace `workspace` with your catalog if different.

-- 1. KPI tiles: revenue, orders, AOV, return rate (last 7 days)
SELECT sum(revenue) AS revenue, sum(total_orders) AS orders,
       round(sum(revenue) / sum(revenue_orders), 2) AS avg_order_value,
       round(avg(return_rate) * 100, 2) AS return_rate_pct
FROM workspace.retail_gold.daily_sales
WHERE order_date >= current_date() - INTERVAL 7 DAYS;

-- 2. Line chart: daily revenue trend
SELECT order_date, revenue, revenue_orders FROM workspace.retail_gold.daily_sales ORDER BY order_date;

-- 3. Bar chart: revenue by country / city (point-in-time correct)
SELECT country, city, sum(revenue) AS revenue
FROM workspace.retail_gold.sales_by_customer_city GROUP BY ALL ORDER BY revenue DESC;

-- 4. Pie / bar: customer segments
SELECT segment, count(*) AS customers, round(sum(lifetime_value), 2) AS ltv
FROM workspace.retail_gold.customer_360 GROUP BY segment;

-- 5. Table: top 3 products per category
SELECT category, rank_in_category, product_name, units_sold, revenue
FROM workspace.retail_gold.product_performance
WHERE rank_in_category <= 3 ORDER BY category, rank_in_category;

-- 6. Data quality history (pipeline health)
SELECT run_ts, check_name, severity, failed_rows, passed
FROM workspace.retail_ops.dq_results ORDER BY run_ts DESC;

-- 7. Why were records rejected?
SELECT entity, explode(errors) AS reason, count(*) AS records
FROM workspace.retail_silver.quarantine GROUP BY ALL ORDER BY records DESC;
