# Databricks notebook source
# MAGIC %md
# MAGIC # 01 · Generate raw data (source system simulator)
# MAGIC Each run drops **one new batch** of files into the landing Volume, like a nightly export
# MAGIC from an operational e-commerce system:
# MAGIC
# MAGIC * `customers/*.csv` – full customer records; later batches contain **updates** (people move city) → drives SCD Type 2
# MAGIC * `products/*.csv` – product catalog; later batches contain **price changes** → SCD Type 1
# MAGIC * `orders/*.json` – nested JSON orders with line items
# MAGIC
# MAGIC Dirty data is injected on purpose (duplicates, null keys, bad emails, negative quantities,
# MAGIC unknown customers) so the silver layer and quality checks have something real to do.
# MAGIC
# MAGIC Run it several times, then run the pipeline after each run to see incremental processing.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace", "Catalog")
dbutils.widgets.text("num_orders", "2000", "Orders per batch")
catalog = dbutils.widgets.get("catalog")
num_orders = int(dbutils.widgets.get("num_orders"))
landing = f"/Volumes/{catalog}/retail_raw/landing"

# COMMAND ----------

import csv
import json
import os
import random
import uuid
from datetime import datetime, timedelta, timezone

now = datetime.now(timezone.utc)
batch_id = now.strftime("%Y%m%dT%H%M%S")
rng = random.Random()

FIRST = ["Aarav", "Diya", "Liam", "Emma", "Noah", "Olivia", "Kabir", "Ananya", "Lucas", "Mia",
         "Arjun", "Sofia", "Ethan", "Isha", "Mateo", "Zara", "Rohan", "Chloe", "Vihaan", "Ava"]
LAST = ["Sharma", "Patel", "Smith", "Garcia", "Kumar", "Brown", "Deshmukh", "Lee", "Martin", "Rao"]
CITIES = [("Pune", "IN"), ("Mumbai", "IN"), ("Bengaluru", "IN"), ("London", "GB"), ("Manchester", "GB"),
          ("New York", "US"), ("Austin", "US"), ("Berlin", "DE"), ("Toronto", "CA"), ("Sydney", "AU")]
CATEGORIES = {
    "Electronics": (40, 900), "Books": (5, 60), "Home": (10, 300),
    "Sports": (8, 250), "Beauty": (4, 80), "Toys": (6, 120),
}
NUM_CUSTOMERS = 500
NUM_PRODUCTS = 120
STATUSES = ["PLACED", "SHIPPED", "DELIVERED", "DELIVERED", "DELIVERED", "CANCELLED", "RETURNED"]
PAYMENTS = ["CARD", "UPI", "PAYPAL", "WALLET", "COD"]

# Deterministic "master data" so IDs/prices are stable across batches
master = random.Random(42)
customers = []
for i in range(1, NUM_CUSTOMERS + 1):
    fn, ln = master.choice(FIRST), master.choice(LAST)
    city, country = master.choice(CITIES)
    customers.append({
        "customer_id": f"C{i:05d}",
        "first_name": fn,
        "last_name": ln,
        "email": f"{fn}.{ln}{i}@example.com".lower(),
        "city": city,
        "country": country,
        "signup_date": (datetime(2023, 1, 1) + timedelta(days=master.randint(0, 600))).date().isoformat(),
    })
products = []
for i in range(1, NUM_PRODUCTS + 1):
    cat = master.choice(list(CATEGORIES))
    lo, hi = CATEGORIES[cat]
    products.append({
        "product_id": f"P{i:04d}",
        "product_name": f"{cat} item {i}",
        "category": cat,
        "unit_price": round(master.uniform(lo, hi), 2),
    })

is_first_batch = not any(f.name.endswith(".csv") for f in dbutils.fs.ls(f"{landing}/customers"))
print(f"batch_id={batch_id} first_batch={is_first_batch}")

# COMMAND ----------

def write_csv(path, rows, fields):
    os.makedirs(os.path.dirname(path), exist_ok=True)
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.DictWriter(f, fieldnames=fields)
        w.writeheader()
        w.writerows(rows)

ts = now.isoformat()

# --- Customers: full load on first batch, then ~5% changed records (+ a few dirty rows)
if is_first_batch:
    cust_rows = [dict(c, updated_at=ts) for c in customers]
else:
    cust_rows = []
    for c in rng.sample(customers, k=NUM_CUSTOMERS // 20):
        city, country = rng.choice(CITIES)
        cust_rows.append(dict(c, city=city, country=country, updated_at=ts))
# dirty: duplicate row, bad email, null id, upper-case/whitespace email
cust_rows.append(dict(cust_rows[0]))
cust_rows.append(dict(rng.choice(customers), email="not-an-email", updated_at=ts))
cust_rows.append(dict(rng.choice(customers), customer_id="", updated_at=ts))
c = rng.choice(customers)
cust_rows.append(dict(c, email="  " + c["email"].upper() + " ", updated_at=ts))
write_csv(f"{landing}/customers/customers_{batch_id}.csv", cust_rows, list(cust_rows[0].keys()))

# --- Products: full load first, then ~10% price changes
if is_first_batch:
    prod_rows = [dict(p, updated_at=ts) for p in products]
else:
    prod_rows = [dict(p, unit_price=round(p["unit_price"] * rng.uniform(0.8, 1.2), 2), updated_at=ts)
                 for p in rng.sample(products, k=NUM_PRODUCTS // 10)]
write_csv(f"{landing}/products/products_{batch_id}.csv", prod_rows, list(prod_rows[0].keys()))

# --- Orders: nested JSON lines spread over the last 3 days
orders = []
for _ in range(num_orders):
    items = []
    for p in rng.sample(products, k=rng.randint(1, 4)):
        items.append({"product_id": p["product_id"], "quantity": rng.randint(1, 3), "unit_price": p["unit_price"]})
    orders.append({
        "order_id": str(uuid.uuid4()),
        "customer_id": rng.choice(customers)["customer_id"],
        "order_ts": (now - timedelta(minutes=rng.randint(0, 3 * 24 * 60))).isoformat(),
        "status": rng.choice(STATUSES),
        "payment_method": rng.choice(PAYMENTS),
        "shipping": {"city": rng.choice(CITIES)[0], "express": rng.random() < 0.2},
        "items": items,
    })
# dirty data (~2%)
for o in rng.sample(orders, k=max(1, num_orders // 100)):
    orders.append(dict(o))                                   # exact duplicate (at-least-once delivery)
for o in rng.sample(orders, k=max(1, num_orders // 200)):
    o["items"][0]["quantity"] = -1                           # negative quantity
for o in rng.sample(orders, k=max(1, num_orders // 200)):
    o["customer_id"] = "C99999"                              # unknown customer (orphan)
for o in rng.sample(orders, k=max(1, num_orders // 300)):
    o["order_id"] = None                                     # missing key

path = f"{landing}/orders/orders_{batch_id}.json"
with open(path, "w", encoding="utf-8") as f:
    for o in orders:
        f.write(json.dumps(o) + "\n")

print(f"Wrote {len(cust_rows)} customers, {len(prod_rows)} products, {len(orders)} orders for batch {batch_id}")
