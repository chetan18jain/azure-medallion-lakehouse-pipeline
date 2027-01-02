"""Gold: business-ready aggregates for reporting.

Outputs:
  gold/daily_sales        revenue and order counts per day/category
  gold/customer_summary   per-customer lifetime orders and spend

Only COMPLETED orders count toward revenue. Tables are partitioned
by event_date (daily_sales) and written with a bounded file count;
see src/maintenance.py for OPTIMIZE / Z-ORDER upkeep.
"""
import argparse, sys, os
from pyspark.sql import functions as F
sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from bronze_ingest import get_spark
from data_quality import assert_all, check_min_rows

def daily_sales(orders, products):
    completed = orders.filter(F.col("status") == "COMPLETED")
    return (completed.join(products, "product_id", "left")
            .groupBy("event_date", "category")
            .agg(F.countDistinct("order_id").alias("orders"),
                 F.sum("quantity").alias("units_sold"),
                 F.sum("amount").alias("revenue"))
            .orderBy("event_date", "category"))

def check_no_orphans(completed, dimension, key: str, label: str) -> dict:
    """Completed orders must resolve to a dimension row.

    Both Gold joins are LEFT joins, so an order whose customer_id /
    product_id is missing from Silver reference data (or NULL --
    NULL never equals NULL, so it matches nothing) does not fail:
    its revenue lands under a NULL category in daily_sales, or in
    customer_summary with NULL name/city, and totals still reconcile
    while every per-category / per-customer report is wrong. Silver
    gates the dimensions themselves (non-NULL unique keys), but
    nothing checked that orders actually point at them. A left_anti
    join keeps exactly the completed orders with no match -- NULL
    keys included, since they match no dimension row.
    """
    orphans = (completed.join(dimension.select(key), key, "left_anti")
               .count())
    return {"check": f"no_orphans:{label}", "passed": orphans == 0,
            "detail": f"completed orders with no {label} match={orphans}"}

def customer_summary(orders, customers):
    completed = orders.filter(F.col("status") == "COMPLETED")
    return (completed.groupBy("customer_id")
            .agg(F.countDistinct("order_id").alias("total_orders"),
                 F.sum("amount").alias("lifetime_spend"),
                 F.max("event_date").alias("last_order_date"))
            .join(customers.select("customer_id", "customer_name", "city"),
                  "customer_id", "left"))

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--silver", default="data/silver")
    parser.add_argument("--gold", default="data/gold")
    args = parser.parse_args()
    spark = get_spark("gold-aggregate")
    try:
        orders = spark.read.format("delta").load(f"{args.silver}/orders")
        customers = spark.read.format("delta").load(
            f"{args.silver}/customers")
        products = spark.read.format("delta").load(f"{args.silver}/products")

        sales = daily_sales(orders, products)
        summary = customer_summary(orders, customers)
        # Every gate runs before any Gold write: previously
        # daily_sales was already overwritten when customer_summary
        # was even built, so a failure mid-job left Gold half new,
        # half yesterday. Orphan checks cover completed orders only
        # -- cancelled/refunded orders never reach Gold, so a stale
        # reference on one of those must not block reporting.
        completed = orders.filter(F.col("status") == "COMPLETED")
        assert_all([
            check_min_rows(sales, 1),
            check_no_orphans(completed, customers, "customer_id",
                             "customer"),
            check_no_orphans(completed, products, "product_id",
                             "product"),
        ])
        # Coalesce before write: small daily partitions otherwise
        # produce thousands of tiny files that slow every scan.
        (sales.coalesce(1).write.format("delta").mode("overwrite")
         .partitionBy("event_date").save(f"{args.gold}/daily_sales"))
        (summary.write.format("delta").mode("overwrite")
         .save(f"{args.gold}/customer_summary"))
        print("Gold tables written.")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
