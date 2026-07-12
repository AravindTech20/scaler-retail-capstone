"""
============================================================================
BUSINESS OUTPUTS
----------------------------------------------------------------------------
Answers every question in the "Problem to Solve" section and writes one CSV
per question to HDFS:

    {HDFS_OUTPUT}/  ==  /user/{login}/{login}_analytics_output/
        01_top_10_products_by_revenue/
        02_top_10_customers_by_spending/
        03_top_performing_stores/
        04_repeat_customer_pct/
        05_customer_lifetime_value/
        06_average_order_value/
        07_monthly_active_customers/
        08_revenue_per_store/
        09_revenue_per_region/
        10_store_wise_conversion/

Revenue convention (stated once, applied everywhere):
    revenue = SUM(net_amount) WHERE order_status <> 'Cancelled'
                                AND payment_status = 'Success'
    A cancelled order is not revenue. A failed payment is not revenue.
    Every number below obeys this, so the outputs reconcile with each other.
============================================================================
"""
from __future__ import annotations

import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.window import Window

from src.utils.spark_utils import get_logger, get_spark, load_conf, write_single_csv

LOG = get_logger("business_outputs")


def revenue_filter(fact: DataFrame) -> DataFrame:
    """The single definition of 'realised revenue' used by every output."""
    return fact.filter(
        (F.col("order_status") != "Cancelled")
        & (F.col("payment_status") == "Success")
    )


def main() -> None:
    conf = load_conf()
    db_an, db_stg = conf["DB_ANALYTICS"], conf["DB_STAGING"]
    out_base = conf["HDFS_OUTPUT"]

    spark = get_spark("Business_Outputs")

    fact = spark.table(f"{db_an}.fact_sales_analytics")
    dim_c = spark.table(f"{db_an}.dim_customer_analytics")
    dim_p = spark.table(f"{db_an}.dim_product_analytics")
    dim_s = spark.table(f"{db_an}.dim_store_analytics")
    dim_d = spark.table(f"{db_an}.dim_date_analytics")

    rev = revenue_filter(fact).cache()
    LOG.info("realised-revenue fact rows: %d", rev.count())

    # ================================================================= TOP 10
    # 1. Top 10 Products by Revenue
    top_products = (
        rev.join(F.broadcast(dim_p), on="product_key", how="inner")
        .groupBy("product_id", "product_name", "category", "brand", "price_band")
        .agg(
            F.round(F.sum("net_amount"), 2).alias("total_revenue"),
            F.sum("quantity").alias("units_sold"),
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("discount_amount"), 2).alias("total_discount"),
        )
        .withColumn("avg_selling_price",
                    F.round(F.col("total_revenue") / F.col("units_sold"), 2))
        .orderBy(F.col("total_revenue").desc())
        .limit(10)
    )
    write_single_csv(top_products, f"{out_base}/01_top_10_products_by_revenue")

    # 2. Top 10 Customers by Spending
    top_customers = (
        rev.join(F.broadcast(dim_c), on="customer_key", how="inner")
        .filter(F.col("customer_id") != "UNKNOWN")
        .groupBy("customer_id", "full_name", "city", "state",
                 "customer_type", "customer_segment")
        .agg(
            F.round(F.sum("net_amount"), 2).alias("total_spend"),
            F.countDistinct("order_id").alias("total_orders"),
            F.sum("quantity").alias("total_units"),
        )
        .withColumn("avg_order_value",
                    F.round(F.col("total_spend") / F.col("total_orders"), 2))
        .orderBy(F.col("total_spend").desc())
        .limit(10)
    )
    write_single_csv(top_customers, f"{out_base}/02_top_10_customers_by_spending")

    # 3. Top Performing Stores
    #    "Performing" is ranked on revenue, but we also surface AOV and unique
    #    customers so a small high-margin store is not mistaken for a bad one.
    top_stores = (
        rev.filter(F.col("order_channel") == "Store")
        .join(F.broadcast(dim_s), on="store_key", how="inner")
        .filter(F.col("store_id") != "ONLINE")
        .groupBy("store_id", "store_name", "city", "region", "store_tier")
        .agg(
            F.round(F.sum("net_amount"), 2).alias("total_revenue"),
            F.countDistinct("order_id").alias("total_orders"),
            F.countDistinct("customer_key").alias("unique_customers"),
            F.sum("quantity").alias("units_sold"),
        )
        .withColumn("avg_order_value",
                    F.round(F.col("total_revenue") / F.col("total_orders"), 2))
        .withColumn("revenue_rank",
                    F.rank().over(Window.orderBy(F.col("total_revenue").desc())))
        .orderBy("revenue_rank")
    )
    write_single_csv(top_stores, f"{out_base}/03_top_performing_stores")

    # ====================================================== CUSTOMER INSIGHTS
    # 4. Repeat Customer %
    per_cust = (
        rev.groupBy("customer_key")
        .agg(F.countDistinct("order_id").alias("order_count"))
        .filter(F.col("customer_key") != -1)
    )
    repeat = (
        per_cust.agg(
            F.count("*").alias("total_purchasing_customers"),
            F.sum(F.when(F.col("order_count") > 1, 1).otherwise(0))
             .alias("repeat_customers"),
            F.sum(F.when(F.col("order_count") == 1, 1).otherwise(0))
             .alias("one_time_customers"),
        )
        .withColumn(
            "repeat_customer_pct",
            F.round(100.0 * F.col("repeat_customers")
                    / F.col("total_purchasing_customers"), 2),
        )
    )
    write_single_csv(repeat, f"{out_base}/04_repeat_customer_pct")

    # 5. Customer Lifetime Value (CLV)
    #    Historical CLV = total realised net revenue per customer, plus the
    #    tenure and frequency components a predictive CLV model would need.
    clv = (
        rev.join(F.broadcast(dim_c), on="customer_key", how="inner")
        .filter(F.col("customer_id") != "UNKNOWN")
        .join(F.broadcast(dim_d.select("date_key", "full_date")),
              on="date_key", how="left")
        .groupBy("customer_id", "full_name", "customer_segment",
                 "city", "registration_year")
        .agg(
            F.round(F.sum("net_amount"), 2).alias("lifetime_value"),
            F.countDistinct("order_id").alias("total_orders"),
            F.min("full_date").alias("first_purchase_date"),
            F.max("full_date").alias("last_purchase_date"),
        )
        .withColumn("avg_order_value",
                    F.round(F.col("lifetime_value") / F.col("total_orders"), 2))
        .withColumn("tenure_days",
                    F.datediff("last_purchase_date", "first_purchase_date"))
        .withColumn(
            "purchase_frequency_per_month",
            F.round(
                F.col("total_orders")
                / F.greatest(F.col("tenure_days") / 30.0, F.lit(1.0)), 2),
        )
        .withColumn("days_since_last_purchase",
                    F.datediff(F.current_date(), F.col("last_purchase_date")))
        .orderBy(F.col("lifetime_value").desc())
    )
    write_single_csv(clv, f"{out_base}/05_customer_lifetime_value")

    # 6. Average Order Value (AOV)
    #    AOV must be computed at ORDER level, not line level -- averaging line
    #    totals would give average line value, a different (and wrong) number.
    order_level = (
        rev.groupBy("order_id", "order_channel", "year", "month")
        .agg(F.sum("net_amount").alias("order_value"))
    )
    aov_overall = (
        order_level.agg(
            F.lit("OVERALL").alias("dimension"),
            F.lit("ALL").alias("dimension_value"),
            F.round(F.avg("order_value"), 2).alias("avg_order_value"),
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("order_value"), 2).alias("total_revenue"),
        )
    )
    aov_channel = (
        order_level.groupBy("order_channel")
        .agg(
            F.round(F.avg("order_value"), 2).alias("avg_order_value"),
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("order_value"), 2).alias("total_revenue"),
        )
        .select(
            F.lit("CHANNEL").alias("dimension"),
            F.col("order_channel").alias("dimension_value"),
            "avg_order_value", "order_count", "total_revenue",
        )
    )
    aov_month = (
        order_level.groupBy("year", "month")
        .agg(
            F.round(F.avg("order_value"), 2).alias("avg_order_value"),
            F.countDistinct("order_id").alias("order_count"),
            F.round(F.sum("order_value"), 2).alias("total_revenue"),
        )
        .select(
            F.lit("MONTH").alias("dimension"),
            F.concat_ws("-", F.col("year"),
                        F.lpad(F.col("month"), 2, "0")).alias("dimension_value"),
            "avg_order_value", "order_count", "total_revenue",
        )
    )
    aov = (aov_overall.unionByName(aov_channel)
                      .unionByName(aov_month)
                      .orderBy("dimension", "dimension_value"))
    write_single_csv(aov, f"{out_base}/06_average_order_value")

    # 7. Monthly Active Customers
    mac = (
        rev.groupBy("year", "month")
        .agg(
            F.countDistinct("customer_key").alias("monthly_active_customers"),
            F.countDistinct("order_id").alias("orders"),
            F.round(F.sum("net_amount"), 2).alias("revenue"),
        )
        .withColumn("year_month",
                    F.concat_ws("-", F.col("year"), F.lpad(F.col("month"), 2, "0")))
        .orderBy("year", "month")
    )
    w_prev = Window.orderBy("year", "month")
    mac = (
        mac.withColumn("prev_mac", F.lag("monthly_active_customers").over(w_prev))
           .withColumn(
               "mom_growth_pct",
               F.round(
                   100.0 * (F.col("monthly_active_customers") - F.col("prev_mac"))
                   / F.col("prev_mac"), 2),
           )
           .select("year_month", "year", "month", "monthly_active_customers",
                   "prev_mac", "mom_growth_pct", "orders", "revenue")
    )
    write_single_csv(mac, f"{out_base}/07_monthly_active_customers")

    # ====================================================== STORE PERFORMANCE
    # 8. Revenue per Store
    rev_store = (
        rev.join(F.broadcast(dim_s), on="store_key", how="inner")
        .groupBy("store_id", "store_name", "city", "state", "region",
                 "store_type", "store_tier")
        .agg(
            F.round(F.sum("net_amount"), 2).alias("total_revenue"),
            F.round(F.sum("gross_amount"), 2).alias("gross_revenue"),
            F.round(F.sum("discount_amount"), 2).alias("total_discount"),
            F.countDistinct("order_id").alias("total_orders"),
            F.countDistinct("customer_key").alias("unique_customers"),
            F.sum("quantity").alias("units_sold"),
        )
        .withColumn("avg_order_value",
                    F.round(F.col("total_revenue") / F.col("total_orders"), 2))
        .withColumn("discount_rate_pct",
                    F.round(100.0 * F.col("total_discount")
                            / F.col("gross_revenue"), 2))
        .withColumn("revenue_per_customer",
                    F.round(F.col("total_revenue")
                            / F.col("unique_customers"), 2))
        .orderBy(F.col("total_revenue").desc())
    )
    write_single_csv(rev_store, f"{out_base}/08_revenue_per_store")

    # 9. Revenue per Region
    #    Online orders map to the ONLINE store member, whose region is 'N/A'.
    #    That is correct: online revenue is not attributable to a geography.
    total_rev = rev.agg(F.sum("net_amount")).collect()[0][0] or 1
    rev_region = (
        rev.join(F.broadcast(dim_s), on="store_key", how="inner")
        .groupBy("region")
        .agg(
            F.round(F.sum("net_amount"), 2).alias("total_revenue"),
            F.countDistinct("store_id").alias("store_count"),
            F.countDistinct("order_id").alias("total_orders"),
            F.countDistinct("customer_key").alias("unique_customers"),
        )
        .withColumn("pct_of_total_revenue",
                    F.round(100.0 * F.col("total_revenue") / F.lit(total_rev), 2))
        .withColumn(
            "avg_revenue_per_store",
            F.round(F.col("total_revenue")
                    / F.greatest(F.col("store_count"), F.lit(1)), 2),
        )
        .orderBy(F.col("total_revenue").desc())
    )
    write_single_csv(rev_region, f"{out_base}/09_revenue_per_region")

    # 10. Store-wise Conversion (clickstream added)
    #     Clickstream has location_city, not store_id -- there is no store FK on
    #     a web event, and inventing one would be fabrication. So conversion is
    #     computed at CITY grain and then attributed to the stores in that city,
    #     which is the honest interpretation the data supports.
    clicks = spark.table(f"{db_stg}.clickstream_stg")
    city_funnel = (
        clicks.groupBy("location_city")
        .agg(
            F.countDistinct("session_id").alias("sessions"),
            F.countDistinct(
                F.when(F.col("event_type") == "view", F.col("session_id"))
            ).alias("sessions_with_view"),
            F.countDistinct(
                F.when(F.col("event_type") == "add_to_cart", F.col("session_id"))
            ).alias("sessions_with_cart"),
            F.countDistinct(
                F.when(F.col("event_type") == "purchase", F.col("session_id"))
            ).alias("sessions_with_purchase"),
        )
        .withColumn(
            "view_to_cart_pct",
            F.round(100.0 * F.col("sessions_with_cart")
                    / F.greatest(F.col("sessions_with_view"), F.lit(1)), 2),
        )
        .withColumn(
            "cart_to_purchase_pct",
            F.round(100.0 * F.col("sessions_with_purchase")
                    / F.greatest(F.col("sessions_with_cart"), F.lit(1)), 2),
        )
        .withColumn(
            "overall_conversion_pct",
            F.round(100.0 * F.col("sessions_with_purchase")
                    / F.greatest(F.col("sessions"), F.lit(1)), 2),
        )
    )

    store_rev_city = (
        rev.join(F.broadcast(dim_s), on="store_key", how="inner")
        .filter(F.col("store_id") != "ONLINE")
        .groupBy(F.col("store_id"), F.col("store_name"),
                 F.col("city").alias("location_city"), F.col("region"))
        .agg(
            F.round(F.sum("net_amount"), 2).alias("store_revenue"),
            F.countDistinct("order_id").alias("store_orders"),
        )
    )

    conversion = (
        store_rev_city.join(city_funnel, on="location_city", how="left")
        .select(
            "store_id", "store_name", "location_city", "region",
            "store_revenue", "store_orders",
            "sessions", "sessions_with_view", "sessions_with_cart",
            "sessions_with_purchase", "view_to_cart_pct",
            "cart_to_purchase_pct", "overall_conversion_pct",
        )
        .orderBy(F.col("overall_conversion_pct").desc_nulls_last())
    )
    write_single_csv(conversion, f"{out_base}/10_store_wise_conversion")

    LOG.info("all business outputs written to %s", out_base)
    spark.stop()


if __name__ == "__main__":
    main()
