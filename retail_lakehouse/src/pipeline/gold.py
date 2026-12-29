from pyspark import pipelines as dp
from pyspark.sql import functions as F

from transforms.rules import lifetime_value, revenue_by_category

CAT = spark.conf.get("catalog")
SILVER = f"{CAT}.{spark.conf.get('silver_schema')}"
GOLD = f"{CAT}.{spark.conf.get('gold_schema')}"


@dp.materialized_view(name=f"{GOLD}.daily_revenue_by_category")
def daily_revenue():
    return revenue_by_category(
        spark.read.table(f"{SILVER}.orders"),
        spark.read.table(f"{SILVER}.products"))


@dp.materialized_view(name=f"{GOLD}.customer_ltv")
def customer_ltv():
    return lifetime_value(
        spark.read.table(f"{SILVER}.orders"),
        spark.read.table(f"{SILVER}.customers"))


@dp.materialized_view(name=f"{GOLD}.top_customers")
def top_customers():
    return (spark.read.table(f"{GOLD}.customer_ltv")
            .orderBy(F.desc("lifetime_value"))
            .limit(10))
