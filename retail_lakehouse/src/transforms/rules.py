"""Transformation logic with no pipeline imports, so it can be unit tested."""

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

VALID_ORDER = "order_id IS NOT NULL AND amount IS NOT NULL AND amount >= 0"


def invalid_orders(orders: DataFrame) -> DataFrame:
    return orders.where(f"NOT coalesce({VALID_ORDER}, false)")


def revenue_by_category(orders: DataFrame, products: DataFrame) -> DataFrame:
    o = orders.alias("o")
    p = products.alias("p")
    order_date = F.to_date("o.order_ts")
    on = (
        (F.col("o.product_id") == F.col("p.product_id"))
        & (order_date >= F.col("p.__START_AT"))
        & (F.col("p.__END_AT").isNull() | (order_date < F.col("p.__END_AT")))
    )
    return (
        o.join(p, on, "left")
        .groupBy(order_date.alias("order_date"), F.col("p.category"))
        .agg(F.round(F.sum("o.amount"), 2).alias("revenue"))
    )


def lifetime_value(orders: DataFrame, customers: DataFrame) -> DataFrame:
    totals = orders.groupBy("customer_id").agg(
        F.round(F.sum("amount"), 2).alias("lifetime_value")
    )
    return totals.join(customers.select("customer_id", "name"), "customer_id", "left")
