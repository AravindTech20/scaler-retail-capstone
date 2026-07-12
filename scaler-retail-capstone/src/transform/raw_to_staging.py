"""
============================================================================
PROBLEM STATEMENT 2 : Raw -> Staging  (PySpark on YARN, Hive-enabled)
============================================================================

Contract
  IN  : {login}_raw.{customers, products, stores, orders, order_items,
                     payments, inventory, clickstream_logs}
  OUT : {login}_staging.{customers_stg, products_stg, stores_stg, orders_stg,
                         order_items_stg, payments_stg, inventory_stg,
                         clickstream_stg}

Guarantees
  * raw tables are NEVER written to (read-only session against DB_RAW)
  * orders_stg     partitioned by order_date
  * clickstream_stg partitioned by event_date (derived from event_timestamp)
  * every rejected row is counted and logged; nothing disappears quietly

Run
  spark-submit --master yarn --deploy-mode client \
      --py-files src.zip src/transform/raw_to_staging.py
============================================================================
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.utils.spark_utils import (
    assert_unique, blank_to_null, dedupe, get_logger, get_spark,
    load_conf, profile, trim_all_strings,
)

LOG = get_logger("raw_to_staging")

VALID_CUSTOMER_TYPES = ["Online", "Offline", "Both"]
VALID_ORDER_STATUS   = ["Placed", "Shipped", "Delivered", "Cancelled"]
VALID_PAYMENT_STATUS = ["Success", "Failed"]
VALID_PAYMENT_METHOD = ["Upi", "Card", "Netbanking", "Cash"]
VALID_LOCATION_TYPE  = ["Store", "Warehouse"]
VALID_EVENT_TYPE     = ["view", "add_to_cart", "purchase", "search"]

# how many days before an inventory snapshot is considered stale
STALE_INVENTORY_DAYS = 90


# --------------------------------------------------------------------------- #
def _reject_report(before: int, after: int, label: str) -> None:
    lost = before - after
    pct = 100.0 * lost / max(before, 1)
    LOG.info("%-28s in=%-9d out=%-9d rejected=%-7d (%.2f%%)",
             label, before, after, lost, pct)


# --------------------------------------------------------------------------- #
# A. CUSTOMERS
# --------------------------------------------------------------------------- #
def clean_customers(raw: DataFrame) -> DataFrame:
    n0 = raw.count()
    df = trim_all_strings(raw)

    df = (
        df
        # Standardize email to lowercase
        .withColumn("email", F.lower(F.col("email")))
        # Trim whitespace from names (trim_all_strings did the trim; now collapse
        # internal double-spaces which trim does not touch)
        .withColumn("first_name", F.regexp_replace(F.col("first_name"), r"\s+", " "))
        .withColumn("last_name",  F.regexp_replace(F.col("last_name"),  r"\s+", " "))
        .withColumn("full_name",
                    F.trim(F.concat_ws(" ", F.col("first_name"), F.col("last_name"))))
        # Handle null phone numbers: normalise to digits, keep last 10, else NULL.
        # We flag rather than drop -- a customer with no phone is still a customer.
        .withColumn("phone_digits",
                    F.regexp_replace(F.coalesce(F.col("phone_number"), F.lit("")), r"\D", ""))
        .withColumn(
            "phone_number",
            F.when(F.length("phone_digits") >= 10, F.substring(F.col("phone_digits"), -10, 10))
             .otherwise(F.lit(None).cast("string")),
        )
        .withColumn("has_valid_phone", F.col("phone_number").isNotNull())
        .drop("phone_digits")
        # Validate customer_type -- anything unrecognised becomes 'Unknown',
        # NOT dropped, so the row count reconciles with source.
        .withColumn("customer_type", F.initcap(F.col("customer_type")))
        .withColumn(
            "customer_type",
            F.when(F.col("customer_type").isin(VALID_CUSTOMER_TYPES), F.col("customer_type"))
             .otherwise(F.lit("Unknown")),
        )
        # Cheap email sanity flag for downstream marketing use-cases
        .withColumn("is_valid_email",
                    F.col("email").rlike(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$"))
        .withColumn("registration_year", F.year("signup_date"))
        .withColumn("is_active", F.coalesce(F.col("is_active"), F.lit(True)))
    )

    # Remove duplicate customer_id -- keep most recent signup
    df = dedupe(df, ["customer_id"], order_by="signup_date")
    df = df.filter(F.col("customer_id").isNotNull())

    out = df.select(
        "customer_id", "first_name", "last_name", "full_name", "email",
        "is_valid_email", "phone_number", "has_valid_phone", "city", "state",
        "signup_date", "registration_year", "customer_type", "is_active",
    )
    _reject_report(n0, out.count(), "customers")
    return out


# --------------------------------------------------------------------------- #
# PRODUCTS  (not explicitly listed in the brief's cleaning section but required
#            by the enrichment step and by dim_product)
# --------------------------------------------------------------------------- #
def clean_products(raw: DataFrame) -> DataFrame:
    n0 = raw.count()
    df = trim_all_strings(raw)
    df = (
        df
        .withColumn("category", F.initcap("category"))
        .withColumn("brand", F.initcap("brand"))
        # a product cannot sell below zero; guard against source sign errors
        .filter(F.col("price").isNotNull() & (F.col("price") > 0))
        .withColumn("cost_price",
                    F.when(F.col("cost_price") < 0, None).otherwise(F.col("cost_price")))
        .withColumn(
            "margin_pct",
            F.when(F.col("price") > 0,
                   F.round(((F.col("price") - F.col("cost_price")) / F.col("price")) * 100, 2))
             .otherwise(F.lit(None)).cast("decimal(6,2)"),
        )
        .withColumn("launch_year", F.year("launch_date"))
        .withColumn("is_active", F.coalesce(F.col("is_active"), F.lit(True)))
    )
    df = dedupe(df, ["product_id"], order_by="launch_date")
    out = df.select(
        "product_id", "product_name", "category", "sub_category", "brand",
        "price", "cost_price", "margin_pct", "launch_date", "launch_year", "is_active",
    )
    _reject_report(n0, out.count(), "products")
    return out


# --------------------------------------------------------------------------- #
# STORES
# --------------------------------------------------------------------------- #
TIER1_CITIES = ["Mumbai", "Delhi", "Bengaluru", "Bangalore", "Chennai",
                "Kolkata", "Hyderabad", "Pune", "Ahmedabad"]


def clean_stores(raw: DataFrame) -> DataFrame:
    n0 = raw.count()
    df = trim_all_strings(raw)
    df = (
        df
        .withColumn("region", F.initcap("region"))
        .withColumn("city", F.initcap("city"))
        .withColumn(
            "region",
            F.when(F.col("region").isin("North", "South", "East", "West"), F.col("region"))
             .otherwise(F.lit("Unknown")),
        )
        # store_tier is DERIVED -- the brief asks for Tier1/Tier2 in dim_store.
        # Metro cities -> Tier1, everything else Tier2.
        .withColumn(
            "store_tier",
            F.when(F.col("city").isin(TIER1_CITIES), F.lit("Tier1")).otherwise(F.lit("Tier2")),
        )
        .withColumn(
            "years_operating",
            F.floor(F.datediff(F.current_date(), F.col("opening_date")) / 365.25).cast("int"),
        )
    )
    df = dedupe(df, ["store_id"], order_by="opening_date")
    out = df.select(
        "store_id", "store_name", "city", "state", "region", "store_type",
        "store_tier", "opening_date", "years_operating",
    )
    _reject_report(n0, out.count(), "stores")
    return out


# --------------------------------------------------------------------------- #
# B. ORDERS  (+ enrichment with customer_city)
# --------------------------------------------------------------------------- #
def clean_orders(raw: DataFrame, customers_stg: DataFrame) -> DataFrame:
    n0 = raw.count()
    df = trim_all_strings(raw)

    df = (
        df
        .withColumn("order_status",  F.initcap("order_status"))
        .withColumn("order_channel", F.initcap("order_channel"))
        # Remove orders with negative total_amount
        .filter(F.col("total_amount").isNotNull() & (F.col("total_amount") >= 0))
        # Filter out invalid order_status values
        .filter(F.col("order_status").isin(VALID_ORDER_STATUS))
        # Ensure order_date is not null
        .filter(F.col("order_date").isNotNull())
        # Convert timestamps properly. If the timestamp is missing or nonsensical,
        # fall back to midnight of order_date rather than dropping the order.
        .withColumn(
            "order_timestamp",
            F.coalesce(F.col("order_timestamp"), F.to_timestamp(F.col("order_date"))),
        )
        # Guard: a timestamp that disagrees with its own date column is corrupt.
        .withColumn(
            "order_timestamp",
            F.when(F.to_date("order_timestamp") == F.col("order_date"),
                   F.col("order_timestamp"))
             .otherwise(F.to_timestamp(F.col("order_date"))),
        )
        # store_id is NULL by design for Online. Normalise blanks to NULL and
        # assert the invariant: Store channel => store_id present.
        .withColumn("store_id", F.when(F.length("store_id") == 0, None).otherwise(F.col("store_id")))
        .withColumn(
            "channel_integrity_ok",
            F.when((F.col("order_channel") == "Store") & F.col("store_id").isNull(), F.lit(False))
             .when((F.col("order_channel") == "Online") & F.col("store_id").isNotNull(), F.lit(False))
             .otherwise(F.lit(True)),
        )
        # Handle cancelled orders correctly.
        # Decision: KEEP them (cancellations are a first-class business metric --
        # you cannot compute a cancellation rate from a table with no
        # cancellations). Flag them instead, and zero out the REVENUE-BEARING
        # amount so that any naive SUM(net_revenue_amount) is automatically
        # correct while total_amount still preserves the original booked value.
        .withColumn("is_cancelled", F.col("order_status") == "Cancelled")
        .withColumn("is_revenue_recognised",
                    F.col("order_status").isin("Placed", "Shipped", "Delivered"))
        .withColumn(
            "net_revenue_amount",
            F.when(F.col("is_revenue_recognised"), F.col("total_amount"))
             .otherwise(F.lit(0).cast("decimal(12,2)")),
        )
        .withColumn("order_year",  F.year("order_date"))
        .withColumn("order_month", F.month("order_date"))
        .withColumn("order_hour",  F.hour("order_timestamp"))
    )

    df = dedupe(df, ["order_id"], order_by="order_timestamp")

    # --- 4. Business Enrichment: join orders with customers -> customer_city
    cust = customers_stg.select(
        F.col("customer_id"),
        F.col("city").alias("customer_city"),
        F.col("state").alias("customer_state"),
        F.col("customer_type"),
    )
    # broadcast: customers is a dimension, orders is the high-volume fact
    df = df.join(F.broadcast(cust), on="customer_id", how="left")
    df = df.withColumn("customer_city", F.coalesce("customer_city", F.lit("Unknown")))
    # orphan FK -> flagged, not deleted
    df = df.withColumn("is_orphan_customer", F.col("customer_type").isNull())

    out = df.select(
        "order_id", "customer_id", "customer_city", "customer_state",
        "order_channel", "store_id", "order_source", "order_timestamp",
        "order_status", "is_cancelled", "is_revenue_recognised",
        "total_amount", "net_revenue_amount", "payment_id",
        "channel_integrity_ok", "is_orphan_customer",
        "order_year", "order_month", "order_hour",
        "order_date",            # <-- partition col LAST
    )
    _reject_report(n0, out.count(), "orders")
    return out


# --------------------------------------------------------------------------- #
# D. ORDER ITEMS (+ enrichment with product category)
# --------------------------------------------------------------------------- #
def clean_order_items(raw: DataFrame, products_stg: DataFrame) -> DataFrame:
    n0 = raw.count()
    df = trim_all_strings(raw)

    df = (
        df
        # Remove records with null product_id
        .filter(F.col("product_id").isNotNull() & (F.length("product_id") > 0))
        # Ensure quantity > 0
        .filter(F.col("quantity").isNotNull() & (F.col("quantity") > 0))
        .filter(F.col("item_price").isNotNull() & (F.col("item_price") >= 0))
        .withColumn("discount_amount", F.coalesce(F.col("discount_amount"), F.lit(0.00)))
        # a discount cannot be negative, nor exceed the gross
        .withColumn("gross_amount",
                    (F.col("quantity") * F.col("item_price")).cast("decimal(14,2)"))
        .withColumn(
            "discount_amount",
            F.when(F.col("discount_amount") < 0, F.lit(0.00))
             .when(F.col("discount_amount") > F.col("gross_amount"), F.col("gross_amount"))
             .otherwise(F.col("discount_amount")).cast("decimal(14,2)"),
        )
        # Derived column REQUIRED by the brief:
        #   item_total = quantity * item_price - discount_amount
        .withColumn("item_total",
                    (F.col("gross_amount") - F.col("discount_amount")).cast("decimal(14,2)"))
        # Reconcile against the source-supplied line_total. We TRUST our own
        # computation and keep the source value only as an audit flag.
        .withColumn(
            "line_total_mismatch",
            F.when(F.col("line_total").isNull(), F.lit(False))
             .otherwise(F.abs(F.col("line_total") - F.col("item_total")) > F.lit(0.01)),
        )
    )

    df = dedupe(df, ["order_item_id"], order_by="order_id")

    # --- Enrichment: join order_items with products -> category
    prod = products_stg.select(
        "product_id",
        F.col("category"), F.col("sub_category"), F.col("brand"),
        F.col("cost_price"),
    )
    df = df.join(F.broadcast(prod), on="product_id", how="left")
    df = df.withColumn("category", F.coalesce("category", F.lit("Unknown")))
    df = df.withColumn(
        "line_cost", (F.col("quantity") * F.col("cost_price")).cast("decimal(14,2)")
    )
    df = df.withColumn(
        "line_margin", (F.col("item_total") - F.col("line_cost")).cast("decimal(14,2)")
    )

    out = df.select(
        "order_item_id", "order_id", "product_id", "category", "sub_category",
        "brand", "quantity", "item_price", "gross_amount", "discount_amount",
        "item_total", "line_total", "line_total_mismatch", "line_cost", "line_margin",
    )
    _reject_report(n0, out.count(), "order_items")
    return out


# --------------------------------------------------------------------------- #
# C. PAYMENTS (+ enrichment: join payments with orders)
# --------------------------------------------------------------------------- #
def clean_payments(raw: DataFrame, orders_stg: DataFrame) -> DataFrame:
    n0 = raw.count()
    df = trim_all_strings(raw)

    df = (
        df
        .withColumn("payment_status", F.initcap("payment_status"))
        .withColumn("payment_method", F.initcap("payment_method"))
        .withColumn(
            "payment_status",
            F.when(F.col("payment_status").isin(VALID_PAYMENT_STATUS), F.col("payment_status"))
             .otherwise(F.lit("Unknown")),
        )
        .withColumn(
            "payment_method",
            F.when(F.col("payment_method").isin(VALID_PAYMENT_METHOD), F.col("payment_method"))
             .otherwise(F.lit("Other")),
        )
        # Separate failed payments into a flag column (brief, C)
        .withColumn("is_failed", F.col("payment_status") == "Failed")
        .withColumn("is_successful", F.col("payment_status") == "Success")
        # failure_reason only makes sense on a failure -- null it out otherwise
        .withColumn(
            "failure_reason",
            F.when(F.col("is_failed"), F.coalesce(F.col("failure_reason"), F.lit("Unspecified")))
             .otherwise(F.lit(None).cast("string")),
        )
        .withColumn("amount_paid", F.coalesce(F.col("amount_paid"), F.lit(0.00)))
        .filter(F.col("amount_paid") >= 0)
    )

    # Remove duplicate payment_id records -- keep latest timestamp
    df = dedupe(df, ["payment_id"], order_by="payment_timestamp")

    # --- Enrichment + validation: join payments with orders
    ords = orders_stg.select(
        "order_id",
        F.col("total_amount").alias("order_total_amount"),
        F.col("order_status"),
        F.col("order_channel"),
        F.col("order_date"),
        F.col("customer_id"),
    )
    df = df.join(ords, on="order_id", how="left")

    df = (
        df
        .withColumn("is_orphan_order", F.col("order_total_amount").isNull())
        # "Ensure payment amount matches order total (basic validation)"
        # Tolerance of 1 paisa absorbs rounding. A mismatch is FLAGGED, not
        # dropped -- a genuine payment/order discrepancy is exactly the kind of
        # thing finance needs to see, and deleting it would hide the problem.
        .withColumn(
            "amount_variance",
            (F.col("amount_paid") - F.coalesce(F.col("order_total_amount"), F.lit(0.00)))
            .cast("decimal(14,2)"),
        )
        .withColumn(
            "amount_matches_order",
            F.when(F.col("is_orphan_order"), F.lit(False))
             .when(F.col("is_failed"), F.lit(True))   # failed payments legitimately pay 0
             .otherwise(F.abs(F.col("amount_variance")) <= F.lit(0.01)),
        )
        .withColumn("payment_date", F.to_date("payment_timestamp"))
    )

    out = df.select(
        "payment_id", "order_id", "customer_id", "payment_method", "payment_status",
        "is_failed", "is_successful", "failure_reason", "payment_timestamp",
        "payment_date", "amount_paid", "order_total_amount", "amount_variance",
        "amount_matches_order", "is_orphan_order", "order_status", "order_channel",
        "order_date",
    )
    _reject_report(n0, out.count(), "payments")
    return out


# --------------------------------------------------------------------------- #
# E. INVENTORY
# --------------------------------------------------------------------------- #
def clean_inventory(raw: DataFrame, products_stg: DataFrame) -> DataFrame:
    n0 = raw.count()
    df = trim_all_strings(raw)

    df = (
        df
        # Ensure quantity_available >= 0
        .filter(F.col("quantity_available").isNotNull() & (F.col("quantity_available") >= 0))
        # Standardize location_type values
        .withColumn("location_type", F.initcap("location_type"))
        .withColumn(
            "location_type",
            F.when(F.lower(F.col("location_type")).startswith("stor"), F.lit("Store"))
             .when(F.lower(F.col("location_type")).startswith("ware"), F.lit("Warehouse"))
             .otherwise(F.lit("Unknown")),
        )
        .filter(F.col("location_type").isin(VALID_LOCATION_TYPE))
        .withColumn("recorder_level", F.coalesce(F.col("recorder_level"), F.lit(0)))
        .filter(F.col("last_updated").isNotNull())
        # Remove stale records: keep only the LATEST snapshot per
        # (product_id, location_id) -- an inventory table is a snapshot fact,
        # older rows are superseded, not additive.
        .withColumn("snapshot_age_days",
                    F.datediff(F.current_date(), F.to_date("last_updated")))
        .withColumn("is_stale", F.col("snapshot_age_days") > STALE_INVENTORY_DAYS)
        .withColumn("needs_reorder", F.col("quantity_available") <= F.col("recorder_level"))
        .withColumn(
            "stock_status",
            F.when(F.col("quantity_available") == 0, F.lit("Out Of Stock"))
             .when(F.col("quantity_available") <= F.col("recorder_level"), F.lit("Low Stock"))
             .otherwise(F.lit("In Stock")),
        )
    )

    # latest snapshot per product+location
    df = dedupe(df, ["product_id", "location_id"], order_by="last_updated")
    df = df.filter(~F.col("is_stale"))

    prod = products_stg.select("product_id", "category", "price")
    df = df.join(F.broadcast(prod), on="product_id", how="left")
    df = df.withColumn(
        "stock_value", (F.col("quantity_available") * F.col("price")).cast("decimal(16,2)")
    )

    out = df.select(
        "inventory_id", "product_id", "category", "location_type", "location_id",
        "quantity_available", "recorder_level", "needs_reorder", "stock_status",
        "stock_value", "last_updated", "snapshot_age_days",
    )
    _reject_report(n0, out.count(), "inventory")
    return out


# --------------------------------------------------------------------------- #
# CLICKSTREAM
# --------------------------------------------------------------------------- #
def clean_clickstream(raw: DataFrame) -> DataFrame:
    n0 = raw.count()
    df = trim_all_strings(raw)

    df = (
        df
        .filter(F.col("event_timestamp").isNotNull())
        .withColumn("event_type", F.lower(F.col("event_type")))
        .filter(F.col("event_type").isin(VALID_EVENT_TYPE))
        .withColumn("device_type", F.initcap("device_type"))
        .withColumn(
            "device_type",
            F.when(F.col("device_type").isin("Mobile", "Desktop"), F.col("device_type"))
             .otherwise(F.lit("Other")),
        )
        .withColumn("location_city", F.initcap("location_city"))
        .withColumn("referrer_source",
                    F.coalesce(F.col("referrer_source"), F.lit("direct")))
        # anonymous browsing is legitimate -- do NOT drop null customer_id
        .withColumn("is_anonymous", F.col("customer_id").isNull())
        .withColumn("is_conversion_event", F.col("event_type") == "purchase")
        .withColumn("event_hour", F.hour("event_timestamp"))
        # 5. Partition key: event_date DERIVED from event_timestamp (per brief)
        .withColumn("event_date", F.to_date("event_timestamp"))
    )

    df = dedupe(df, ["event_id"], order_by="event_timestamp")

    out = df.select(
        "event_id", "customer_id", "is_anonymous", "session_id", "event_type",
        "is_conversion_event", "product_id", "event_timestamp", "event_hour",
        "device_type", "location_city", "page_url", "referrer_source",
        "event_date",            # <-- partition col LAST
    )
    _reject_report(n0, out.count(), "clickstream")
    return out


# --------------------------------------------------------------------------- #
# Writers
# --------------------------------------------------------------------------- #
def write_stg(df: DataFrame, table: str, partition_by: str | None = None) -> None:
    """
    Managed Parquet+Snappy staging tables.

    MANAGED (not external) is the right call here: staging is a DERIVED layer,
    fully rebuildable from raw in one job run. There is no data-recovery
    argument for external, and managed keeps the lifecycle simple.

    Overwrite is used 'carefully' (per brief): with
    partitionOverwriteMode=dynamic, a partitioned overwrite replaces ONLY the
    partitions present in this batch. A weekly re-run of one week does not
    nuke the entire history.
    """
    w = df.write.mode("overwrite").format("parquet").option("compression", "snappy")
    if partition_by:
        w = w.partitionBy(partition_by)
    w.saveAsTable(table)
    LOG.info("wrote %s (partitionBy=%s)", table, partition_by)


# --------------------------------------------------------------------------- #
def main() -> None:
    conf = load_conf()
    db_raw, db_stg = conf["DB_RAW"], conf["DB_STAGING"]
    stg_loc = conf.get("HDFS_STAGING", f"/user/{conf['LOGIN_USERNAME']}/warehouse/staging")

    spark = get_spark("PS2_Raw_To_Staging")

    # 1. Create Staging Database
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db_stg} LOCATION '{stg_loc}'")
    spark.sql(f"USE {db_stg}")
    LOG.info("staging database ready: %s", db_stg)

    # 2. Read Raw Hive Tables Using Spark
    raw = {t: spark.table(f"{db_raw}.{t}") for t in [
        "customers", "products", "stores", "orders", "order_items",
        "payments", "inventory", "clickstream_logs",
    ]}
    for t, d in raw.items():
        LOG.info("read %s.%-18s rows=%d", db_raw, t, d.count())

    # 3. Clean  (order matters: dims first, they feed the fact enrichment)
    customers_stg = clean_customers(raw["customers"]).cache()
    products_stg  = clean_products(raw["products"]).cache()
    stores_stg    = clean_stores(raw["stores"]).cache()

    orders_stg      = clean_orders(raw["orders"], customers_stg).cache()
    order_items_stg = clean_order_items(raw["order_items"], products_stg)
    payments_stg    = clean_payments(raw["payments"], orders_stg)
    inventory_stg   = clean_inventory(raw["inventory"], products_stg)
    clickstream_stg = clean_clickstream(raw["clickstream_logs"])

    # DQ gates -- fail the job rather than publish a duplicated staging layer
    assert_unique(customers_stg,   ["customer_id"],   "customers_stg")
    assert_unique(products_stg,    ["product_id"],    "products_stg")
    assert_unique(stores_stg,      ["store_id"],      "stores_stg")
    assert_unique(orders_stg,      ["order_id"],      "orders_stg")
    assert_unique(order_items_stg, ["order_item_id"], "order_items_stg")
    assert_unique(payments_stg,    ["payment_id"],    "payments_stg")

    # 6. Write back to Hive
    write_stg(customers_stg,   f"{db_stg}.customers_stg")
    write_stg(products_stg,    f"{db_stg}.products_stg")
    write_stg(stores_stg,      f"{db_stg}.stores_stg")
    write_stg(order_items_stg, f"{db_stg}.order_items_stg")
    write_stg(payments_stg,    f"{db_stg}.payments_stg")
    write_stg(inventory_stg,   f"{db_stg}.inventory_stg")
    # 5. Partition strategy
    write_stg(orders_stg,      f"{db_stg}.orders_stg",      partition_by="order_date")
    write_stg(clickstream_stg, f"{db_stg}.clickstream_stg", partition_by="event_date")

    profile(spark.table(f"{db_stg}.orders_stg"), "orders_stg")
    LOG.info("PS-2 complete.")
    spark.stop()


if __name__ == "__main__":
    main()
