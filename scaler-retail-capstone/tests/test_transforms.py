"""
Unit tests for the cleaning + modelling logic.

    pytest tests/ -v

These assert the *behaviours the brief asks for*, using small hand-built
DataFrames so each rule is tested in isolation.
"""
from __future__ import annotations

import sys
from datetime import date, datetime
from decimal import Decimal
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DateType, DecimalType, IntegerType, StringType, StructField,
    StructType, TimestampType,
)

from src.analytics.staging_to_analytics import build_dim_product, build_fact_sales
from src.transform.raw_to_staging import (
    clean_customers, clean_inventory, clean_order_items, clean_orders,
    clean_payments,
)
from src.utils.spark_utils import dedupe


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.appName("tests").master("local[2]")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
        .getOrCreate()
    )
    s.sparkContext.setLogLevel("ERROR")
    yield s
    s.stop()


D = lambda v: Decimal(str(v))  # noqa: E731


# --------------------------------------------------------------------- utils
def test_dedupe_is_deterministic_and_keeps_newest(spark):
    df = spark.createDataFrame(
        [("C1", "old@x.com", date(2024, 1, 1)),
         ("C1", "new@x.com", date(2025, 1, 1)),
         ("C2", "b@x.com", date(2024, 6, 1))],
        ["customer_id", "email", "signup_date"],
    )
    out = dedupe(df, ["customer_id"], order_by="signup_date")
    assert out.count() == 2
    # must keep the MOST RECENT row, not an arbitrary one
    kept = out.filter(F.col("customer_id") == "C1").collect()[0]
    assert kept["email"] == "new@x.com"


# ----------------------------------------------------------------- customers
def test_customers_dedupe_lowercase_email_and_trim(spark):
    df = spark.createDataFrame(
        [("C1", "  Arjun ", " Nair ", "Arjun.NAIR@Mail.COM", "+91-9876543210",
          "Bengaluru", "KA", date(2024, 1, 1), "Online", True),
         ("C1", "Arjun", "Nair", "dup@mail.com", "9876543210",
          "Bengaluru", "KA", date(2025, 1, 1), "Online", True),
         ("C2", "Priya", "Iyer", "P@Mail.com", None,
          "Chennai", "TN", date(2024, 5, 1), "weird_type", True)],
        ["customer_id", "first_name", "last_name", "email", "phone_number",
         "city", "state", "signup_date", "customer_type", "is_active"],
    )
    out = clean_customers(df)
    rows = {r["customer_id"]: r for r in out.collect()}

    assert out.count() == 2                               # dup removed
    assert rows["C1"]["email"] == "dup@mail.com"          # lowercase + newest kept
    assert rows["C2"]["email"] == "p@mail.com"            # lowercased
    assert rows["C2"]["customer_type"] == "Unknown"       # invalid enum -> Unknown, not dropped
    assert rows["C2"]["phone_number"] is None
    assert rows["C2"]["has_valid_phone"] is False


def test_customers_phone_normalised_to_last_10_digits(spark):
    df = spark.createDataFrame(
        [("C1", "A", "B", "a@b.com", "+91-98765-43210", "X", "Y",
          date(2024, 1, 1), "Both", True)],
        ["customer_id", "first_name", "last_name", "email", "phone_number",
         "city", "state", "signup_date", "customer_type", "is_active"],
    )
    r = clean_customers(df).collect()[0]
    assert r["phone_number"] == "9876543210"
    assert r["has_valid_phone"] is True


# -------------------------------------------------------------------- orders
# Explicit schema: an all-None column (store_id, for online-only fixtures)
# cannot be type-inferred by createDataFrame.
_ORDERS_SCHEMA = StructType([
    StructField("order_id", StringType()),
    StructField("customer_id", StringType()),
    StructField("order_channel", StringType()),
    StructField("store_id", StringType()),
    StructField("order_source", StringType()),
    StructField("order_date", DateType()),
    StructField("order_timestamp", TimestampType()),
    StructField("order_status", StringType()),
    StructField("total_amount", DecimalType(12, 2)),
    StructField("payment_id", StringType()),
])


def _orders_df(spark, rows):
    return spark.createDataFrame(rows, schema=_ORDERS_SCHEMA)


def _cust_stub(spark):
    return spark.createDataFrame(
        [("C1", "Bengaluru", "KA", "Online")],
        ["customer_id", "city", "state", "customer_type"],
    )


def test_orders_drops_negative_total_and_invalid_status(spark):
    o = _orders_df(spark, [
        ("O1", "C1", "Online", None, "Web", date(2025, 1, 1),
         datetime(2025, 1, 1, 10), "Delivered", D(100), "P1"),
        ("O2", "C1", "Online", None, "Web", date(2025, 1, 1),
         datetime(2025, 1, 1, 11), "Delivered", D(-50), "P2"),   # negative
        ("O3", "C1", "Online", None, "Web", date(2025, 1, 1),
         datetime(2025, 1, 1, 12), "IN_TRANSIT", D(80), "P3"),   # bad enum
    ])
    out = clean_orders(o, _cust_stub(spark))
    ids = {r["order_id"] for r in out.collect()}
    assert ids == {"O1"}


def test_orders_keeps_cancelled_but_zeroes_revenue(spark):
    """The key PS-2 decision: cancellations survive, revenue does not."""
    o = _orders_df(spark, [
        ("O1", "C1", "Online", None, "Web", date(2025, 1, 1),
         datetime(2025, 1, 1, 10), "Cancelled", D(500), "P1"),
        ("O2", "C1", "Online", None, "Web", date(2025, 1, 1),
         datetime(2025, 1, 1, 11), "Delivered", D(300), "P2"),
    ])
    rows = {r["order_id"]: r for r in clean_orders(o, _cust_stub(spark)).collect()}

    assert len(rows) == 2                                  # cancelled NOT dropped
    assert rows["O1"]["is_cancelled"] is True
    assert rows["O1"]["total_amount"] == D(500)            # booked value preserved
    assert rows["O1"]["net_revenue_amount"] == D(0)        # but revenue is zero
    assert rows["O2"]["net_revenue_amount"] == D(300)


def test_orders_enriched_with_customer_city_and_orphan_flagged(spark):
    o = _orders_df(spark, [
        ("O1", "C1", "Online", None, "Web", date(2025, 1, 1),
         datetime(2025, 1, 1, 10), "Placed", D(10), "P1"),
        ("O2", "C_MISSING", "Online", None, "Web", date(2025, 1, 1),
         datetime(2025, 1, 1, 10), "Placed", D(10), "P2"),
    ])
    rows = {r["order_id"]: r for r in clean_orders(o, _cust_stub(spark)).collect()}
    assert rows["O1"]["customer_city"] == "Bengaluru"
    assert rows["O1"]["is_orphan_customer"] is False
    # orphan is FLAGGED, not deleted
    assert rows["O2"]["is_orphan_customer"] is True
    assert rows["O2"]["customer_city"] == "Unknown"


# --------------------------------------------------------------- order_items
def _prod_stub(spark):
    return spark.createDataFrame(
        [("P1", "Widget", "Electronics", "Audio", "Acme", D(100), D(60), D(40), date(2024, 1, 1), 2024, True)],
        ["product_id", "product_name", "category", "sub_category", "brand",
         "price", "cost_price", "margin_pct", "launch_date", "launch_year", "is_active"],
    )


def test_order_items_item_total_formula_and_filters(spark):
    oi = spark.createDataFrame(
        [("I1", "O1", "P1", 3, D(100), D(50), D(250)),    # good: 3*100-50 = 250
         ("I2", "O1", "P1", 0, D(100), D(0),  D(0)),      # qty 0 -> drop
         ("I3", "O1", None, 2, D(100), D(0),  D(200)),    # null product -> drop
         ("I4", "O1", "P1", 2, D(100), D(999), D(0))],    # discount > gross -> capped
        ["order_item_id", "order_id", "product_id", "quantity", "item_price",
         "discount_amount", "line_total"],
    )
    rows = {r["order_item_id"]: r
            for r in clean_order_items(oi, _prod_stub(spark)).collect()}

    assert set(rows) == {"I1", "I4"}
    # item_total = quantity * item_price - discount_amount
    assert rows["I1"]["item_total"] == D(250)
    assert rows["I1"]["category"] == "Electronics"        # enriched from products
    # discount capped at gross -> item_total floors at 0, never negative
    assert rows["I4"]["discount_amount"] == D(200)
    assert rows["I4"]["item_total"] == D(0)


# ------------------------------------------------------------------ payments
def test_payments_flags_failures_and_amount_mismatch(spark):
    orders = spark.createDataFrame(
        [("O1", D(100), "Delivered", "Online", date(2025, 1, 1), "C1"),
         ("O2", D(200), "Delivered", "Online", date(2025, 1, 1), "C1")],
        ["order_id", "total_amount", "order_status", "order_channel",
         "order_date", "customer_id"],
    )
    pay = spark.createDataFrame(
        [("PAY1", "O1", "Upi", "Success", None, datetime(2025, 1, 1, 10), D(100)),
         ("PAY2", "O2", "Card", "Success", None, datetime(2025, 1, 1, 10), D(250)),
         ("PAY3", "O1", "Upi", "Failed", "Bank Timeout", datetime(2025, 1, 1, 9), D(0))],
        ["payment_id", "order_id", "payment_method", "payment_status",
         "failure_reason", "payment_timestamp", "amount_paid"],
    )
    rows = {r["payment_id"]: r for r in clean_payments(pay, orders).collect()}

    assert rows["PAY1"]["amount_matches_order"] is True
    # mismatch is FLAGGED, not dropped -- finance needs to see it
    assert rows["PAY2"]["amount_matches_order"] is False
    assert rows["PAY2"]["amount_variance"] == D(50)
    assert rows["PAY3"]["is_failed"] is True
    assert rows["PAY3"]["failure_reason"] == "Bank Timeout"


def test_payments_dedupe_on_payment_id(spark):
    orders = spark.createDataFrame(
        [("O1", D(100), "Delivered", "Online", date(2025, 1, 1), "C1")],
        ["order_id", "total_amount", "order_status", "order_channel",
         "order_date", "customer_id"],
    )
    pay = spark.createDataFrame(
        [("PAY1", "O1", "Upi", "Failed", "x", datetime(2025, 1, 1, 9), D(0)),
         ("PAY1", "O1", "Upi", "Success", None, datetime(2025, 1, 1, 10), D(100))],
        ["payment_id", "order_id", "payment_method", "payment_status",
         "failure_reason", "payment_timestamp", "amount_paid"],
    )
    out = clean_payments(pay, orders)
    assert out.count() == 1
    assert out.collect()[0]["payment_status"] == "Success"   # latest wins


# ----------------------------------------------------------------- inventory
def test_inventory_rejects_negative_and_standardises_location(spark):
    inv = spark.createDataFrame(
        [("I1", "P1", "store",     "S1", 50, 10, datetime.now()),
         ("I2", "P1", "WAREHOUSE", "W1", 5,  10, datetime.now()),
         ("I3", "P1", "Store",     "S2", -5, 10, datetime.now())],   # negative -> drop
        ["inventory_id", "product_id", "location_type", "location_id",
         "quantity_available", "recorder_level", "last_updated"],
    )
    rows = {r["inventory_id"]: r
            for r in clean_inventory(inv, _prod_stub(spark)).collect()}

    assert set(rows) == {"I1", "I2"}
    assert rows["I1"]["location_type"] == "Store"          # standardised
    assert rows["I2"]["location_type"] == "Warehouse"      # standardised
    assert rows["I2"]["needs_reorder"] is True             # 5 <= 10
    assert rows["I1"]["needs_reorder"] is False


# ---------------------------------------------------------------- dim/fact
def test_price_band_is_category_relative(spark):
    """A cheap laptop must not be 'Low' just because groceries exist."""
    prods = spark.createDataFrame(
        [(f"P{i}", f"N{i}", cat, "sub", "Acme",
          D(price), D(price * 0.6), D(40), date(2024, 1, 1), 2024, True)
         for cat, prices in [("Electronics", [10000, 50000, 90000]),
                             ("Grocery", [50, 200, 900])]
         for i, price in enumerate(prices, start=1 if cat == "Electronics" else 4)],
        ["product_id", "product_name", "category", "sub_category", "brand",
         "price", "cost_price", "margin_pct", "launch_date", "launch_year", "is_active"],
    )
    dim = build_dim_product(prods).filter(F.col("product_key") != -1)
    bands = {(r["category"], r["price_band"]) for r in dim.collect()}
    # each category must span all three bands independently
    for cat in ("Electronics", "Grocery"):
        assert (cat, "Low") in bands
        assert (cat, "Premium") in bands


def test_fact_never_drops_a_sale_on_orphan_fk(spark):
    """LEFT JOIN + -1 sentinel: an orphan FK must not delete revenue."""
    orders = spark.createDataFrame(
        [("O1", "C_GHOST", "Online", None, "Placed", "Delivered",
          date(2025, 3, 5), True)],
        schema=StructType([
            StructField("order_id", StringType()),
            StructField("customer_id", StringType()),
            StructField("order_channel", StringType()),
            StructField("store_id", StringType()),          # all-None -> needs explicit type
            StructField("order_source", StringType()),
            StructField("order_status", StringType()),
            StructField("order_date", DateType()),
            StructField("is_revenue_recognised", BooleanType()),
        ]),
    )
    items = spark.createDataFrame(
        [("I1", "O1", "P_GHOST", 2, D(100), D(0), D(200))],
        ["order_item_id", "order_id", "product_id", "quantity", "item_price",
         "discount_amount", "item_total"],
    )
    pays = spark.createDataFrame(
        [("O1", "Upi", "Success", True, datetime(2025, 3, 5, 10))],
        ["order_id", "payment_method", "payment_status", "is_successful",
         "payment_timestamp"],
    )
    dim_c = spark.createDataFrame([(-1, "UNKNOWN"), (1, "C1")],
                                  ["customer_key", "customer_id"])
    dim_p = spark.createDataFrame([(-1, "UNKNOWN"), (1, "P1")],
                                  ["product_key", "product_id"])
    dim_s = spark.createDataFrame([(-1, "ONLINE"), (1, "S1")],
                                  ["store_key", "store_id"])

    fact = build_fact_sales(orders, items, pays, dim_c, dim_p, dim_s)
    rows = fact.collect()

    assert len(rows) == 1                     # the sale SURVIVED
    r = rows[0]
    assert r["customer_key"] == -1            # ...on the Unknown member
    assert r["product_key"] == -1
    assert r["store_key"] == -1               # online -> ONLINE member
    assert r["gross_amount"] == D(200)        # quantity * item_price
    assert r["net_amount"] == D(200)          # gross - discount
    assert r["date_key"] == 20250305          # YYYYMMDD
    assert (r["year"], r["month"]) == (2025, 3)
