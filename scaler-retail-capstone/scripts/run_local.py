"""
LOCAL end-to-end runner (no Hadoop cluster required).

Runs the EXACT SAME transform functions as the cluster jobs, but against
local[*] Spark with a Derby metastore and a local warehouse dir. This lets you
verify the whole pipeline on a laptop before submitting to YARN.

    python scripts/run_local.py

Outputs land in ./_local_out/ (a stand-in for {login}_analytics_output/).
"""
from __future__ import annotations

import shutil
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))

from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    BooleanType, DateType, DecimalType, IntegerType, StringType, StructField,
    StructType, TimestampType,
)

from src.analytics.staging_to_analytics import (
    build_dim_customer, build_dim_date, build_dim_product, build_dim_store,
    build_fact_sales,
)
from src.transform.raw_to_staging import (
    clean_clickstream, clean_customers, clean_inventory, clean_order_items,
    clean_orders, clean_payments, clean_products, clean_stores,
)
from src.utils.spark_utils import assert_unique

WH = ROOT / "_local_warehouse"
OUT = ROOT / "_local_out"
for p in (WH, OUT):
    shutil.rmtree(p, ignore_errors=True)

spark = (
    SparkSession.builder
    .appName("LocalPipelineTest")
    .master("local[*]")
    .config("spark.sql.warehouse.dir", str(WH))
    .config("spark.sql.shuffle.partitions", "8")
    .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
    .config("spark.driver.memory", "3g")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("ERROR")

DEC = DecimalType(12, 2)

# The RAW schemas -- identical to what the Hive raw tables expose. Reading the
# CSVs with these types reproduces exactly what Spark sees on the cluster.
SCHEMAS = {
    "customers": StructType([
        StructField("customer_id", StringType()), StructField("first_name", StringType()),
        StructField("last_name", StringType()), StructField("email", StringType()),
        StructField("phone_number", StringType()), StructField("city", StringType()),
        StructField("state", StringType()), StructField("signup_date", DateType()),
        StructField("customer_type", StringType()), StructField("is_active", StringType()),
    ]),
    "stores": StructType([
        StructField("store_id", StringType()), StructField("store_name", StringType()),
        StructField("city", StringType()), StructField("state", StringType()),
        StructField("region", StringType()), StructField("opening_date", DateType()),
        StructField("store_type", StringType()),
    ]),
    "products": StructType([
        StructField("product_id", StringType()), StructField("product_name", StringType()),
        StructField("category", StringType()), StructField("sub_category", StringType()),
        StructField("brand", StringType()), StructField("price", DEC),
        StructField("cost_price", DEC), StructField("launch_date", DateType()),
        StructField("is_active", StringType()),
    ]),
    "inventory": StructType([
        StructField("inventory_id", StringType()), StructField("product_id", StringType()),
        StructField("location_type", StringType()), StructField("location_id", StringType()),
        StructField("quantity_available", IntegerType()),
        StructField("recorder_level", IntegerType()),
        StructField("last_updated", TimestampType()),
    ]),
    "orders": StructType([
        StructField("order_id", StringType()), StructField("customer_id", StringType()),
        StructField("order_channel", StringType()), StructField("store_id", StringType()),
        StructField("order_source", StringType()), StructField("order_date", DateType()),
        StructField("order_timestamp", TimestampType()),
        StructField("order_status", StringType()), StructField("total_amount", DEC),
        StructField("payment_id", StringType()),
    ]),
    "order_items": StructType([
        StructField("order_item_id", StringType()), StructField("order_id", StringType()),
        StructField("product_id", StringType()), StructField("quantity", IntegerType()),
        StructField("item_price", DEC), StructField("discount_amount", DEC),
        StructField("line_total", DEC),
    ]),
    "payments": StructType([
        StructField("payment_id", StringType()), StructField("order_id", StringType()),
        StructField("payment_method", StringType()), StructField("payment_status", StringType()),
        StructField("failure_reason", StringType()),
        StructField("payment_timestamp", TimestampType()), StructField("amount_paid", DEC),
    ]),
    "clickstream_logs": StructType([
        StructField("event_id", StringType()), StructField("customer_id", StringType()),
        StructField("session_id", StringType()), StructField("event_type", StringType()),
        StructField("product_id", StringType()), StructField("event_timestamp", TimestampType()),
        StructField("device_type", StringType()), StructField("location_city", StringType()),
        StructField("page_url", StringType()), StructField("referrer_source", StringType()),
    ]),
}


def read_raw(name: str):
    df = (
        spark.read
        .option("header", "true")
        .option("emptyValue", "")
        .schema(SCHEMAS[name])
        .csv(str(ROOT / "data" / f"{name}.csv"))
    )
    # emulate the Hive raw-load cast of is_active STRING -> BOOLEAN
    if "is_active" in df.columns:
        lc = F.lower(F.trim(F.col("is_active")))
        df = df.withColumn(
            "is_active",
            F.when(lc.isin("true", "1", "y", "yes", "t"), F.lit(True))
             .when(lc.isin("false", "0", "n", "no", "f"), F.lit(False))
             .otherwise(F.lit(None).cast(BooleanType())),
        )
    # emulate NULLIF(TRIM(col),'') on the nullable-by-design columns
    for c in ("store_id", "payment_id", "order_source", "failure_reason",
              "customer_id", "product_id", "referrer_source", "phone_number"):
        if c in df.columns:
            df = df.withColumn(
                c, F.when(F.length(F.trim(F.col(c))) == 0, None).otherwise(F.col(c))
            )
    return df


BAR = "=" * 78
print(BAR); print("RAW"); print(BAR)
raw = {}
for t in SCHEMAS:
    raw[t] = read_raw(t)
    print(f"  raw.{t:<20s} {raw[t].count():>8,}")

print(BAR); print("PS-2  RAW -> STAGING"); print(BAR)
customers_stg = clean_customers(raw["customers"]).cache()
products_stg  = clean_products(raw["products"]).cache()
stores_stg    = clean_stores(raw["stores"]).cache()
orders_stg    = clean_orders(raw["orders"], customers_stg).cache()
items_stg     = clean_order_items(raw["order_items"], products_stg).cache()
payments_stg  = clean_payments(raw["payments"], orders_stg).cache()
inv_stg       = clean_inventory(raw["inventory"], products_stg).cache()
clicks_stg    = clean_clickstream(raw["clickstream_logs"]).cache()

assert_unique(customers_stg, ["customer_id"], "customers_stg")
assert_unique(orders_stg,    ["order_id"],    "orders_stg")
assert_unique(payments_stg,  ["payment_id"],  "payments_stg")
assert_unique(items_stg,     ["order_item_id"], "order_items_stg")

print("\n  DQ flags captured (not dropped):")
print(f"    orders  channel_integrity violations : "
      f"{orders_stg.filter(~F.col('channel_integrity_ok')).count():,}")
print(f"    orders  orphan customer FK           : "
      f"{orders_stg.filter(F.col('is_orphan_customer')).count():,}")
print(f"    payments amount != order total       : "
      f"{payments_stg.filter(~F.col('amount_matches_order')).count():,}")
print(f"    order_items line_total mismatch      : "
      f"{items_stg.filter(F.col('line_total_mismatch')).count():,}")
print(f"    inventory needing reorder            : "
      f"{inv_stg.filter(F.col('needs_reorder')).count():,}")

print(BAR); print("PS-3  STAGING -> STAR SCHEMA"); print(BAR)
dim_date = build_dim_date(spark, orders_stg, clicks_stg)
dim_cust = build_dim_customer(customers_stg, orders_stg, items_stg).cache()
dim_prod = build_dim_product(products_stg).cache()
dim_stor = build_dim_store(stores_stg).cache()
fact = build_fact_sales(orders_stg, items_stg, payments_stg,
                        dim_cust, dim_prod, dim_stor).cache()

print(f"  dim_date     {dim_date.count():>8,}")
print(f"  dim_customer {dim_cust.count():>8,}")
print(f"  dim_product  {dim_prod.count():>8,}")
print(f"  dim_store    {dim_stor.count():>8,}")
print(f"  fact_sales   {fact.count():>8,}")

# Referential integrity: no fact row may point at a nonexistent dim member.
for dim, key, label in [(dim_cust, "customer_key", "dim_customer"),
                        (dim_prod, "product_key", "dim_product"),
                        (dim_stor, "store_key", "dim_store"),
                        (dim_date, "date_key", "dim_date")]:
    orphans = fact.join(dim.select(key), on=key, how="left_anti").count()
    status = "PASS" if orphans == 0 else "FAIL"
    print(f"  [RI {status}] fact -> {label:<13s} orphans={orphans}")
    assert orphans == 0, f"referential integrity broken against {label}"

print("\n  price_band distribution:")
dim_prod.filter(F.col("product_key") != -1) \
        .groupBy("category", "price_band").count() \
        .orderBy("category", "price_band").show(20, False)

print("  customer_segment distribution:")
dim_cust.groupBy("customer_segment").count().orderBy(F.col("count").desc()).show()

print(BAR); print("BUSINESS OUTPUTS"); print(BAR)
rev = fact.filter((F.col("order_status") != "Cancelled")
                  & (F.col("payment_status") == "Success")).cache()
print(f"  realised-revenue rows: {rev.count():,}\n")

print("  01 Top 10 Products by Revenue")
(rev.join(F.broadcast(dim_prod), "product_key")
    .groupBy("product_id", "product_name", "category")
    .agg(F.round(F.sum("net_amount"), 2).alias("total_revenue"),
         F.sum("quantity").alias("units_sold"))
    .orderBy(F.col("total_revenue").desc()).limit(10)).show(10, False)

print("  02 Top 10 Customers by Spending")
(rev.join(F.broadcast(dim_cust), "customer_key")
    .filter(F.col("customer_id") != "UNKNOWN")
    .groupBy("customer_id", "full_name", "customer_segment")
    .agg(F.round(F.sum("net_amount"), 2).alias("total_spend"),
         F.countDistinct("order_id").alias("orders"))
    .orderBy(F.col("total_spend").desc()).limit(10)).show(10, False)

print("  04 Repeat Customer %")
(rev.groupBy("customer_key").agg(F.countDistinct("order_id").alias("oc"))
    .filter(F.col("customer_key") != -1)
    .agg(F.count("*").alias("purchasing_customers"),
         F.sum(F.when(F.col("oc") > 1, 1).otherwise(0)).alias("repeat_customers"))
    .withColumn("repeat_customer_pct",
                F.round(100.0 * F.col("repeat_customers")
                        / F.col("purchasing_customers"), 2))).show()

print("  06 Average Order Value (order-level, not line-level)")
(rev.groupBy("order_id", "order_channel")
    .agg(F.sum("net_amount").alias("ov"))
    .groupBy("order_channel")
    .agg(F.round(F.avg("ov"), 2).alias("avg_order_value"),
         F.countDistinct("order_id").alias("orders"))).show()

print("  09 Revenue per Region")
(rev.join(F.broadcast(dim_stor), "store_key")
    .groupBy("region")
    .agg(F.round(F.sum("net_amount"), 2).alias("total_revenue"),
         F.countDistinct("store_id").alias("stores"))
    .orderBy(F.col("total_revenue").desc())).show()

# Prove the fact partitions the way the brief demands.
OUT.mkdir(exist_ok=True)
(fact.write.mode("overwrite").format("parquet")
     .option("compression", "snappy")
     .partitionBy("year", "month")
     .save(str(OUT / "fact_sales_analytics")))
parts = sorted(p.name for p in (OUT / "fact_sales_analytics").glob("year=*"))
print(f"  fact written, Parquet+Snappy, partitions: {parts}")

print("\n" + BAR)
print("LOCAL PIPELINE: ALL STAGES PASSED")
print(BAR)
spark.stop()
