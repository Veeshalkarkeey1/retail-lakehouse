from pyspark import pipelines as dp
from pyspark.sql import functions as F

CAT = spark.conf.get("catalog")
SILVER = f"{CAT}.{spark.conf.get('silver_schema')}"
GOLD = f"{CAT}.{spark.conf.get('gold_schema')}"

@dp.materialized_view(name=f"{GOLD}.daily_revenue_by_category")
def daily_revenue():
    o = spark.read.table(f"{SILVER}.orders").alias("o")
    p = spark.read.table(f"{SILVER}.products").alias("p")
    on = ((F.col("o.product_id") == F.col("p.product_id"))
          & (F.to_date("o.order_ts") >= F.col("p.__START_AT"))
          & (F.col("p.__END_AT").isNull()
             | (F.to_date("o.order_ts") < F.col("p.__END_AT"))))
    return (o.join(p, on, "left")
            .groupBy(F.to_date("o.order_ts").alias("order_date"), "p.category")
            .agg(F.round(F.sum("o.amount"), 2).alias("revenue")))

@dp.materialized_view(name=f"{GOLD}.customer_ltv")
def customer_ltv():
    totals = (spark.read.table(f"{SILVER}.orders")
              .groupBy("customer_id")
              .agg(F.round(F.sum("amount"), 2).alias("lifetime_value")))
    names = spark.read.table(f"{SILVER}.customers").select("customer_id", "name")
    return totals.join(names, "customer_id", "left")

@dp.materialized_view(name=f"{GOLD}.top_customers")
def top_customers():
    return (spark.read.table(f"{GOLD}.customer_ltv")
            .orderBy(F.desc("lifetime_value"))
            .limit(10))