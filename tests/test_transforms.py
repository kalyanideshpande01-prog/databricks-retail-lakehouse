from datetime import datetime
from decimal import Decimal

from pyspark.sql import Row
from pyspark.sql import functions as F

from lakehouse.transforms import (
    clean_customers, clean_orders, clean_products, dedupe_latest,
    order_headers, order_items, row_hash, scd2_staging, split_valid,
)

CUST_COLS = ["customer_id", "first_name", "last_name", "email", "city", "country", "signup_date", "updated_at"]
TRACKED = ["first_name", "last_name", "email", "city", "country"]


def customers_df(spark, rows):
    return spark.createDataFrame(rows, ", ".join(f"{c} string" for c in CUST_COLS))


# ----------------------------------------------------------------------------- customers
def test_clean_customers_standardises_and_flags(spark):
    df = customers_df(spark, [
        (" c00001 ", "aarav", "sharma", "  Aarav.Sharma1@Example.COM ", "pune", "in", "2024-01-05", "2026-12-01T10:00:00+00:00"),
        ("", "Diya", "Patel", "diya@example.com", "Pune", "IN", "2024-01-05", "2026-12-01T10:00:00+00:00"),
        ("C00003", "Liam", "Smith", "not-an-email", "London", "GB", "2024-01-05", "2026-12-01T10:00:00+00:00"),
    ])
    valid, invalid = split_valid(clean_customers(df))

    v = valid.collect()
    assert len(v) == 1
    assert v[0].customer_id == "C00001"
    assert v[0].email == "aarav.sharma1@example.com"
    assert v[0].first_name == "Aarav" and v[0].country == "IN"
    # format inside Spark (session tz = UTC) so the test doesn't depend on the machine's time zone
    assert valid.select(F.date_format("updated_at", "yyyy-MM-dd HH:mm")).first()[0] == "2026-12-01 10:00"

    errors = {r.customer_id: r._dq_errors for r in invalid.collect()}
    assert errors[""] == ["customer_id is missing"]
    assert errors["C00003"] == ["email is invalid"]


def test_lineage_column_is_carried_through(spark):
    df = customers_df(spark, [("C1", "a", "b", "a@b.co", "x", "y", "2024-01-01", "2026-01-01T00:00:00")]) \
        .withColumn("_source_file", F.lit("/Volumes/x/customers_1.csv"))
    assert clean_customers(df).first()._source_file == "/Volumes/x/customers_1.csv"


def test_dedupe_latest_keeps_newest(spark):
    df = spark.createDataFrame(
        [("C1", "old", 1), ("C1", "new", 2), ("C2", "only", 1)], "customer_id string, v string, ts int")
    out = {r.customer_id: r.v for r in dedupe_latest(df, ["customer_id"], "ts").collect()}
    assert out == {"C1": "new", "C2": "only"}


# ----------------------------------------------------------------------------- products
def test_clean_products_rejects_bad_price(spark):
    df = spark.createDataFrame(
        [("p1", "Lamp", "home", "19.99", "2026-12-01T00:00:00"),
         ("p2", "Free", "home", "0", "2026-12-01T00:00:00")],
        "product_id string, product_name string, category string, unit_price string, updated_at string")
    valid, invalid = split_valid(clean_products(df))
    assert [(r.product_id, r.unit_price, r.category) for r in valid.collect()] == [("P1", Decimal("19.99"), "Home")]
    assert invalid.first()._dq_errors == ["unit_price must be > 0"]


# ----------------------------------------------------------------------------- orders
ORDER_SCHEMA = """
  order_id string, customer_id string, order_ts string, status string, payment_method string,
  shipping struct<city:string, express:boolean>,
  items array<struct<product_id:string, quantity:long, unit_price:double>>
"""


def test_orders_validation_rules(spark):
    ts = "2026-12-01T10:00:00+00:00"
    df = spark.createDataFrame([
        ("o1", "C1", ts, "delivered", "card", ("pune", True), [("p1", 2, 10.5), ("p2", 1, 4.0)]),
        (None, "C1", ts, "PLACED", "UPI", ("pune", False), [("p1", 1, 10.5)]),
        ("o3", "C1", ts, "PLACED", "UPI", ("pune", False), [("p1", -1, 10.5)]),
        ("o4", "C1", ts, "LOST", "UPI", ("pune", False), []),
    ], ORDER_SCHEMA)
    valid, invalid = split_valid(clean_orders(df))

    assert [r.order_id for r in valid.collect()] == ["o1"]
    errs = {r.order_id: set(r._dq_errors) for r in invalid.collect()}
    assert errs[None] == {"order_id is missing"}
    assert errs["o3"] == {"quantity must be > 0"}
    assert errs["o4"] == {"status is unknown", "order has no items"}


def test_order_headers_and_items_agree(spark):
    df = spark.createDataFrame([
        ("o1", "c1", "2026-12-01T10:00:00", "DELIVERED", "CARD", ("Pune", True), [("p1", 2, 10.5), ("p2", 3, 4.25)]),
    ], ORDER_SCHEMA)
    valid, _ = split_valid(clean_orders(df))

    h = order_headers(valid).first()
    assert h.customer_id == "C1" and h.line_count == 2 and h.units == 5
    assert h.order_amount == Decimal("33.75")
    assert str(h.order_date) == "2026-12-01"

    items = order_items(valid).orderBy("line_number").collect()
    assert [(i.line_number, i.product_id, i.line_amount) for i in items] == [
        (1, "P1", Decimal("21.00")), (2, "P2", Decimal("12.75"))]
    assert sum(i.line_amount for i in items) == h.order_amount


# ----------------------------------------------------------------------------- SCD2
def _with_hash(df):
    return df.withColumn("row_hash", row_hash(TRACKED))


def test_scd2_staging(spark):
    t0, t1 = datetime(2026, 12, 1), datetime(2026, 12, 2)
    current = _with_hash(spark.createDataFrame([
        Row(customer_id="C1", first_name="A", last_name="B", email="a@x.io", city="Pune", country="IN", effective_from=t0),
        Row(customer_id="C2", first_name="C", last_name="D", email="c@x.io", city="Pune", country="IN", effective_from=t0),
        Row(customer_id="C3", first_name="E", last_name="F", email="e@x.io", city="Pune", country="IN", effective_from=t1),
    ]))
    updates = _with_hash(spark.createDataFrame([
        Row(customer_id="C1", first_name="A", last_name="B", email="a@x.io", city="Mumbai", country="IN", updated_at=t1),  # moved
        Row(customer_id="C2", first_name="C", last_name="D", email="c@x.io", city="Pune", country="IN", updated_at=t1),    # unchanged
        Row(customer_id="C3", first_name="E", last_name="F", email="e@x.io", city="Goa", country="IN", updated_at=t0),     # late/stale
        Row(customer_id="C4", first_name="G", last_name="H", email="g@x.io", city="Pune", country="IN", updated_at=t1),    # new
    ]))

    staged = sorted(((r.customer_id, r.merge_key) for r in
                    scd2_staging(updates, current, "customer_id", TRACKED).collect()),
                    key=lambda t: (t[0], t[1] or ""))
    # C1: one row to close the old version (merge_key=C1) + one to insert the new one (merge_key=None)
    # C2 unchanged and C3 stale -> nothing; C4 new -> insert via non-matching merge_key
    assert staged == [("C1", None), ("C1", "C1"), ("C4", "C4")]


def test_row_hash_detects_change_and_handles_nulls(spark):
    df = spark.createDataFrame(
        [("C1", "A", None, "a@x.io", "Pune", "IN"), ("C1", "A", None, "a@x.io", "Mumbai", "IN"),
         ("C1", "A", "", "a@x.io", "Pune", "IN")],
        "customer_id string, first_name string, last_name string, email string, city string, country string")
    hashes = [r.row_hash for r in _with_hash(df).collect()]
    assert len(set(hashes)) == 3  # city change detected; NULL and '' are distinguished
