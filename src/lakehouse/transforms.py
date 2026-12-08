"""Silver-layer transformations.

Every ``clean_*`` function returns the input standardised and typed, plus a
``_dq_errors`` array column. An empty array means the row is valid; otherwise it
lists the rules the row broke. ``split_valid`` turns that into (valid, quarantine).
"""
from __future__ import annotations

from pyspark.sql import Column, DataFrame, Window
from pyspark.sql import functions as F

EMAIL_REGEX = r"^[^@\s]+@[^@\s]+\.[^@\s]+$"
ORDER_STATUSES = ["PLACED", "SHIPPED", "DELIVERED", "CANCELLED", "RETURNED"]
NULL_TOKEN = "<null>"
LINEAGE_COLS = ["_source_file"]


def _dq_errors(*checks: tuple[Column, str]) -> Column:
    """Build an array of error messages for the checks whose condition is true."""
    flagged = F.array(*[F.when(is_bad, F.lit(message)) for is_bad, message in checks])
    return F.filter(flagged, lambda e: e.isNotNull())


def _lineage(df: DataFrame) -> list[str]:
    """Bronze lineage columns are carried through cleaning when present."""
    return [c for c in LINEAGE_COLS if c in df.columns]


def _blank(col: str) -> Column:
    return F.col(col).isNull() | (F.trim(F.col(col)) == "")


def split_valid(df: DataFrame) -> tuple[DataFrame, DataFrame]:
    """Split a cleaned frame into (valid rows without _dq_errors, invalid rows with it)."""
    valid = df.filter(F.size("_dq_errors") == 0).drop("_dq_errors")
    invalid = df.filter(F.size("_dq_errors") > 0)
    return valid, invalid


def dedupe_latest(df: DataFrame, keys: list[str], order_col: str) -> DataFrame:
    """Keep one row per key: the one with the greatest ``order_col``."""
    w = Window.partitionBy(*keys).orderBy(F.col(order_col).desc_nulls_last())
    return df.withColumn("_rn", F.row_number().over(w)).filter("_rn = 1").drop("_rn")


# --------------------------------------------------------------------------- customers
def clean_customers(df: DataFrame) -> DataFrame:
    out = df.select(
        F.upper(F.trim("customer_id")).alias("customer_id"),
        F.initcap(F.trim("first_name")).alias("first_name"),
        F.initcap(F.trim("last_name")).alias("last_name"),
        F.lower(F.trim("email")).alias("email"),
        F.initcap(F.trim("city")).alias("city"),
        F.upper(F.trim("country")).alias("country"),
        F.to_date("signup_date").alias("signup_date"),
        F.to_timestamp("updated_at").alias("updated_at"),
        *_lineage(df),
    )
    return out.withColumn(
        "_dq_errors",
        _dq_errors(
            (_blank("customer_id"), "customer_id is missing"),
            (~F.coalesce(F.col("email").rlike(EMAIL_REGEX), F.lit(False)), "email is invalid"),
            (F.col("updated_at").isNull(), "updated_at is missing"),
        ),
    )


# --------------------------------------------------------------------------- products
def clean_products(df: DataFrame) -> DataFrame:
    out = df.select(
        F.upper(F.trim("product_id")).alias("product_id"),
        F.trim("product_name").alias("product_name"),
        F.initcap(F.trim("category")).alias("category"),
        F.col("unit_price").cast("decimal(10,2)").alias("unit_price"),
        F.to_timestamp("updated_at").alias("updated_at"),
        *_lineage(df),
    )
    return out.withColumn(
        "_dq_errors",
        _dq_errors(
            (_blank("product_id"), "product_id is missing"),
            (F.col("unit_price").isNull() | (F.col("unit_price") <= 0), "unit_price must be > 0"),
        ),
    )


# --------------------------------------------------------------------------- orders
def clean_orders(df: DataFrame) -> DataFrame:
    """Type and validate nested order records (one row per order, items kept as array)."""
    items = F.transform(
        F.coalesce(F.col("items"), F.array()),
        lambda i: F.struct(
            F.upper(i["product_id"]).alias("product_id"),
            i["quantity"].cast("int").alias("quantity"),
            i["unit_price"].cast("decimal(10,2)").alias("unit_price"),
        ),
    )
    out = df.select(
        F.col("order_id").cast("string").alias("order_id"),
        F.upper(F.trim("customer_id")).alias("customer_id"),
        F.to_timestamp("order_ts").alias("order_ts"),
        F.upper("status").alias("status"),
        F.upper("payment_method").alias("payment_method"),
        F.initcap(F.col("shipping.city")).alias("ship_city"),
        F.coalesce(F.col("shipping.express").cast("boolean"), F.lit(False)).alias("is_express"),
        items.alias("items"),
        *_lineage(df),
    )
    return out.withColumn(
        "_dq_errors",
        _dq_errors(
            (_blank("order_id"), "order_id is missing"),
            (_blank("customer_id"), "customer_id is missing"),
            (F.col("order_ts").isNull(), "order_ts is missing or unparseable"),
            (~F.col("status").isin(ORDER_STATUSES), "status is unknown"),
            (F.size("items") == 0, "order has no items"),
            (F.exists("items", lambda i: F.coalesce(i["quantity"] <= 0, F.lit(True))), "quantity must be > 0"),
            (F.exists("items", lambda i: F.coalesce(i["unit_price"] < 0, F.lit(True))), "unit_price must be >= 0"),
        ),
    )


def order_headers(valid_orders: DataFrame) -> DataFrame:
    """One row per order with derived totals."""
    return valid_orders.select(
        "order_id",
        "customer_id",
        "order_ts",
        F.to_date("order_ts").alias("order_date"),
        "status",
        "payment_method",
        "ship_city",
        "is_express",
        F.size("items").alias("line_count"),
        F.aggregate("items", F.lit(0), lambda acc, i: acc + i["quantity"]).alias("units"),
        F.aggregate(
            "items",
            F.lit(0).cast("decimal(14,2)"),
            lambda acc, i: (acc + i["quantity"] * i["unit_price"]).cast("decimal(14,2)"),
        ).alias("order_amount"),
    )


def order_items(valid_orders: DataFrame) -> DataFrame:
    """Explode nested items into one row per order line (the fact table grain)."""
    return (
        valid_orders.select(
            "order_id", "order_ts", F.to_date("order_ts").alias("order_date"), "status",
            F.posexplode("items").alias("pos", "item"),
        )
        .select(
            "order_id",
            (F.col("pos") + 1).alias("line_number"),
            "order_ts",
            "order_date",
            "status",
            F.col("item.product_id").alias("product_id"),
            F.col("item.quantity").alias("quantity"),
            F.col("item.unit_price").alias("unit_price"),
            (F.col("item.quantity") * F.col("item.unit_price")).cast("decimal(14,2)").alias("line_amount"),
        )
    )


# --------------------------------------------------------------------------- SCD type 2
def row_hash(cols: list[str]) -> Column:
    """Stable hash of the tracked attributes, used to detect real changes."""
    return F.sha2(F.concat_ws("||", *[F.coalesce(F.col(c).cast("string"), F.lit(NULL_TOKEN)) for c in cols]), 256)


def scd2_staging(updates: DataFrame, current: DataFrame, key: str, tracked_cols: list[str]) -> DataFrame:
    """Prepare the MERGE source for a Type 2 slowly changing dimension.

    ``updates``: deduplicated incoming rows (one per key) with ``row_hash``.
    ``current``: the target's *current* rows (is_current = true) with ``row_hash``.

    Returns rows with a ``merge_key``:
      * ``merge_key = key``  -> matches the current version; MERGE closes it if the hash changed,
                                or inserts it if the key is brand new.
      * ``merge_key = NULL`` -> never matches; MERGE inserts it as the new current version.
    Unchanged rows are dropped so they cause no writes.
    """
    u, c = updates.alias("u"), current.alias("c")
    joined = u.join(c, F.col(f"u.{key}") == F.col(f"c.{key}"), "left")
    new_keys = joined.filter(F.col(f"c.{key}").isNull()).select("u.*")
    changed = joined.filter(
        F.col(f"c.{key}").isNotNull()
        & (F.col("u.row_hash") != F.col("c.row_hash"))
        & (F.col("u.updated_at") > F.col("c.effective_from"))  # ignore late/out-of-order data
    ).select("u.*")

    return (
        new_keys.withColumn("merge_key", F.col(key))
        .unionByName(changed.withColumn("merge_key", F.col(key)))            # closes old version
        .unionByName(changed.withColumn("merge_key", F.lit(None).cast("string")))  # inserts new version
    )
