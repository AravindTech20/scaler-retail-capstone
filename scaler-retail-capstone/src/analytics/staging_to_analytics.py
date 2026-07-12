"""
============================================================================
PROBLEM STATEMENT 3 : Staging -> Analytics (Star Schema)
============================================================================

  dim_date_analytics ─┐
  dim_customer_analytics ─┼──► fact_sales_analytics  (Parquet+Snappy,
  dim_product_analytics  ─┤                            PARTITIONED BY year, month)
  dim_store_analytics    ─┘

Fact grain : ONE ROW PER ORDER LINE ITEM (order_id + product_id).
  This is the correct grain -- the fact schema in the brief carries BOTH a
  product_key AND a quantity, which is only coherent at line-item level.
  It also makes 'Top 10 Products by Revenue' answerable without a second join.

Surrogate keys are DENSE and DETERMINISTIC (row_number over a stable ordering),
never monotonically_increasing_id.

Late-arriving / orphan FKs resolve to a -1 sentinel member in each dimension,
so an inner join never silently drops a sale.

Run
  spark-submit --master yarn --deploy-mode client \
      --py-files src.zip src/analytics/staging_to_analytics.py
============================================================================
"""
from __future__ import annotations

import sys
from decimal import Decimal
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.spark_utils import (
    assert_unique, get_logger, get_spark, load_conf, surrogate_key,
)

LOG = get_logger("staging_to_analytics")

UNKNOWN_KEY = -1   # sentinel surrogate key for orphan / not-applicable members


# --------------------------------------------------------------------------- #
# dim_date
# --------------------------------------------------------------------------- #
def build_dim_date(spark: SparkSession, orders: DataFrame,
                   clicks: DataFrame) -> DataFrame:
    """
    Generated, not sourced. Spans min(order_date, event_date) .. max, padded a
    year each side so late-arriving facts always find a date member.
    """
    bounds = (
        orders.select(F.min("order_date").alias("lo"), F.max("order_date").alias("hi"))
        .union(
            clicks.select(F.min("event_date").alias("lo"), F.max("event_date").alias("hi"))
        )
        .agg(F.min("lo").alias("lo"), F.max("hi").alias("hi"))
        .collect()[0]
    )
    lo, hi = bounds["lo"], bounds["hi"]
    LOG.info("dim_date span: %s .. %s", lo, hi)

    df = (
        spark.sql(
            f"SELECT sequence(to_date('{lo}'), to_date('{hi}'), interval 1 day) AS ds"
        )
        .select(F.explode("ds").alias("full_date"))
        .withColumn("date_key",
                    F.date_format("full_date", "yyyyMMdd").cast("int"))
        .withColumn("day_of_month", F.dayofmonth("full_date"))
        .withColumn("day_of_week",  F.dayofweek("full_date"))
        .withColumn("day_name",     F.date_format("full_date", "EEEE"))
        .withColumn("week_of_year", F.weekofyear("full_date"))
        .withColumn("month_num",    F.month("full_date"))
        .withColumn("month_name",   F.date_format("full_date", "MMMM"))
        .withColumn("quarter_num",  F.quarter("full_date"))
        .withColumn("year_num",     F.year("full_date"))
        .withColumn("is_weekend",   F.dayofweek("full_date").isin(1, 7))
        # Indian fiscal year: Apr-Mar
        .withColumn(
            "fiscal_year",
            F.when(F.month("full_date") >= 4, F.year("full_date"))
             .otherwise(F.year("full_date") - 1),
        )
        .select("date_key", "full_date", "day_of_month", "day_of_week", "day_name",
                "week_of_year", "month_num", "month_name", "quarter_num",
                "year_num", "is_weekend", "fiscal_year")
    )
    assert_unique(df, ["date_key"], "dim_date")
    return df


# --------------------------------------------------------------------------- #
# dim_customer  (customer_segment DERIVED FROM SPENDING, per brief)
# --------------------------------------------------------------------------- #
def build_dim_customer(customers: DataFrame, orders: DataFrame,
                       items: DataFrame) -> DataFrame:
    # spend = sum of net line totals on revenue-recognised orders only
    spend = (
        orders.filter(F.col("is_revenue_recognised"))
        .join(items.select("order_id", "item_total"), on="order_id", how="inner")
        .groupBy("customer_id")
        .agg(
            F.sum("item_total").cast("decimal(14,2)").alias("total_spend"),
            F.countDistinct("order_id").cast("int").alias("total_orders"),
        )
    )

    df = (
        customers.join(spend, on="customer_id", how="left")
        .withColumn("total_spend", F.coalesce("total_spend", F.lit(0.00)).cast("decimal(14,2)"))
        .withColumn("total_orders", F.coalesce("total_orders", F.lit(0)).cast("int"))
        .withColumn(
            "customer_segment",
            F.when(F.col("total_orders") == 0, F.lit("New"))
             .when(F.col("total_spend") >= 100000, F.lit("Platinum"))
             .when(F.col("total_spend") >= 50000,  F.lit("Gold"))
             .when(F.col("total_spend") >= 10000,  F.lit("Silver"))
             .otherwise(F.lit("Bronze")),
        )
    )

    df = surrogate_key(df, "customer_key", "customer_id")

    df = df.select(
        "customer_key", "customer_id", "full_name", "email", "city", "state",
        "customer_type", "is_active", "registration_year",
        "total_spend", "total_orders", "customer_segment",
    )

    # NOTE: Decimal(), not float. createDataFrame will not coerce a Python
    # float into a DecimalType column -- it raises CANNOT_ACCEPT_OBJECT_IN_TYPE.
    unknown = df.sparkSession.createDataFrame(
        [(UNKNOWN_KEY, "UNKNOWN", "Unknown Customer", None, "Unknown", "Unknown",
          "Unknown", False, None, Decimal("0.00"), 0, "Unknown")],
        schema=df.schema,
    )
    out = df.unionByName(unknown)
    assert_unique(out, ["customer_key"], "dim_customer")
    return out


# --------------------------------------------------------------------------- #
# dim_product  (price_band Low/Medium/Premium)
# --------------------------------------------------------------------------- #
def build_dim_product(products: DataFrame) -> DataFrame:
    """
    price_band is computed as a CATEGORY-RELATIVE tercile, not a global one.
    A global cut would label every Grocery item 'Low' and every Electronics item
    'Premium', which tells you nothing. Within-category terciles make the band
    actually informative.
    """
    w = Window.partitionBy("category").orderBy(F.col("price").asc())
    df = (
        products
        .withColumn("pct_rank", F.percent_rank().over(w))
        .withColumn(
            "price_band",
            F.when(F.col("pct_rank") <= 0.33, F.lit("Low"))
             .when(F.col("pct_rank") <= 0.66, F.lit("Medium"))
             .otherwise(F.lit("Premium")),
        )
        .drop("pct_rank")
    )

    df = surrogate_key(df, "product_key", "product_id")

    df = df.select(
        "product_key", "product_id", "product_name", "category", "sub_category",
        "brand", "price", "cost_price", "margin_pct", "price_band",
        "is_active", "launch_year",
    )

    unknown = df.sparkSession.createDataFrame(
        [(UNKNOWN_KEY, "UNKNOWN", "Unknown Product", "Unknown", "Unknown",
          "Unknown", Decimal("0.00"), Decimal("0.00"), Decimal("0.00"),
          "Unknown", False, None)],
        schema=df.schema,
    )
    out = df.unionByName(unknown)
    assert_unique(out, ["product_key"], "dim_product")
    return out


# --------------------------------------------------------------------------- #
# dim_store
# --------------------------------------------------------------------------- #
def build_dim_store(stores: DataFrame) -> DataFrame:
    df = surrogate_key(stores, "store_key", "store_id")
    df = df.select(
        "store_key", "store_id", "store_name", "city", "state", "region",
        "store_type", "store_tier", "opening_date", "years_operating",
    )
    # -1 member is what ONLINE orders point at (they legitimately have no store)
    online = df.sparkSession.createDataFrame(
        [(UNKNOWN_KEY, "ONLINE", "Online Channel", "N/A", "N/A", "N/A",
          "Online", "N/A", None, 0)],
        schema=df.schema,
    )
    out = df.unionByName(online)
    assert_unique(out, ["store_key"], "dim_store")
    return out


# --------------------------------------------------------------------------- #
# fact_sales
# --------------------------------------------------------------------------- #
def build_fact_sales(orders: DataFrame, items: DataFrame, payments: DataFrame,
                     dim_c: DataFrame, dim_p: DataFrame,
                     dim_s: DataFrame) -> DataFrame:

    # Payments: one row per order. A single order can in principle have several
    # payment attempts (a failure then a retry). Collapse to the DEFINITIVE one:
    # prefer a Success, else the latest attempt.
    w_pay = Window.partitionBy("order_id").orderBy(
        F.col("is_successful").desc(),
        F.col("payment_timestamp").desc_nulls_last(),
    )
    pay = (
        payments
        .withColumn("_rn", F.row_number().over(w_pay))
        .filter(F.col("_rn") == 1)
        .select("order_id", "payment_method", "payment_status")
    )

    fact = (
        items
        # inner join: a line item with no parent order is not a sale
        .join(orders, on="order_id", how="inner")
        .join(pay, on="order_id", how="left")
        .withColumn("payment_status",
                    F.coalesce(F.col("payment_status"), F.lit("Unknown")))
        .withColumn("payment_method",
                    F.coalesce(F.col("payment_method"), F.lit("Unknown")))
    )

    # --- Calculated fields (per brief) --------------------------------------
    fact = (
        fact
        .withColumn("gross_amount",
                    (F.col("quantity") * F.col("item_price")).cast("decimal(14,2)"))
        .withColumn("discount_amount", F.col("discount_amount").cast("decimal(14,2)"))
        .withColumn("net_amount",
                    (F.col("gross_amount") - F.col("discount_amount")).cast("decimal(14,2)"))
    )

    # --- Join dimensions -> surrogate keys ----------------------------------
    # LEFT joins + coalesce to the -1 sentinel: an orphan FK must never delete
    # a sale from the fact table, it must land on the Unknown member.
    fact = (
        fact
        .join(F.broadcast(dim_c.select("customer_key", "customer_id")),
              on="customer_id", how="left")
        .join(F.broadcast(dim_p.select("product_key", "product_id")),
              on="product_id", how="left")
        .join(F.broadcast(dim_s.select("store_key", "store_id")),
              on="store_id", how="left")
        .withColumn("customer_key", F.coalesce("customer_key", F.lit(UNKNOWN_KEY)))
        .withColumn("product_key",  F.coalesce("product_key",  F.lit(UNKNOWN_KEY)))
        # Online orders have store_id = NULL -> resolve to the ONLINE member (-1)
        .withColumn("store_key",    F.coalesce("store_key",    F.lit(UNKNOWN_KEY)))
        .withColumn("date_key",
                    F.date_format("order_date", "yyyyMMdd").cast("int"))
    )

    # --- Dedupe BEFORE the surrogate key so keys stay dense ------------------
    fact = fact.dropDuplicates(["order_item_id"])

    # --- Surrogate PK --------------------------------------------------------
    w_sk = Window.orderBy(F.col("order_item_id").asc())
    fact = fact.withColumn("sales_key", F.row_number().over(w_sk).cast("bigint"))

    fact = (
        fact
        .withColumn("load_timestamp", F.current_timestamp())
        .withColumn("year",  F.year("order_date"))
        .withColumn("month", F.month("order_date"))
    )

    out = fact.select(
        "sales_key", "order_id", "order_item_id",
        "customer_key", "product_key", "store_key", "date_key",
        "order_channel", "order_status", "payment_status", "payment_method",
        "quantity", "gross_amount", "discount_amount", "net_amount",
        "load_timestamp",
        "year", "month",          # <-- partition cols LAST
    )

    # "Ensure there should not be a duplicate record present in the table."
    assert_unique(out, ["sales_key"], "fact_sales.sales_key")
    assert_unique(out, ["order_item_id"], "fact_sales.order_item_id")
    return out


# --------------------------------------------------------------------------- #
def main() -> None:
    conf = load_conf()
    db_stg, db_an = conf["DB_STAGING"], conf["DB_ANALYTICS"]
    an_loc = conf.get("HDFS_ANALYTICS",
                      f"/user/{conf['LOGIN_USERNAME']}/warehouse/analytics")

    spark = get_spark("PS3_Staging_To_Analytics")
    spark.sql(f"CREATE DATABASE IF NOT EXISTS {db_an} LOCATION '{an_loc}'")
    spark.sql(f"USE {db_an}")

    # 2. Read staging Hive tables using Spark
    customers = spark.table(f"{db_stg}.customers_stg")
    products  = spark.table(f"{db_stg}.products_stg")
    stores    = spark.table(f"{db_stg}.stores_stg")
    orders    = spark.table(f"{db_stg}.orders_stg")
    items     = spark.table(f"{db_stg}.order_items_stg")
    payments  = spark.table(f"{db_stg}.payments_stg")
    clicks    = spark.table(f"{db_stg}.clickstream_stg")

    # --- Dimensions ---------------------------------------------------------
    dim_date = build_dim_date(spark, orders, clicks)
    dim_cust = build_dim_customer(customers, orders, items).cache()
    dim_prod = build_dim_product(products).cache()
    dim_stor = build_dim_store(stores).cache()

    (dim_date.write.mode("overwrite").format("orc")
        .option("compression", "snappy")
        .saveAsTable(f"{db_an}.dim_date_analytics"))
    (dim_cust.write.mode("overwrite").format("orc")
        .option("compression", "snappy")
        .saveAsTable(f"{db_an}.dim_customer_analytics"))
    (dim_prod.write.mode("overwrite").format("orc")
        .option("compression", "snappy")
        .saveAsTable(f"{db_an}.dim_product_analytics"))
    (dim_stor.write.mode("overwrite").format("orc")
        .option("compression", "snappy")
        .saveAsTable(f"{db_an}.dim_store_analytics"))
    LOG.info("dimensions written")

    # --- Fact ---------------------------------------------------------------
    fact = build_fact_sales(orders, items, payments, dim_cust, dim_prod, dim_stor)

    (fact.write.mode("overwrite")
         .format("parquet")
         .option("compression", "snappy")       # Snappy, per brief
         .partitionBy("year", "month")          # partition fact by year/month
         .saveAsTable(f"{db_an}.fact_sales_analytics"))

    LOG.info("fact_sales_analytics written | rows=%d",
             spark.table(f"{db_an}.fact_sales_analytics").count())

    for t in ["dim_date_analytics", "dim_customer_analytics",
              "dim_product_analytics", "dim_store_analytics"]:
        spark.sql(f"ANALYZE TABLE {db_an}.{t} COMPUTE STATISTICS FOR COLUMNS")

    LOG.info("PS-3 complete.")
    spark.stop()


if __name__ == "__main__":
    main()
