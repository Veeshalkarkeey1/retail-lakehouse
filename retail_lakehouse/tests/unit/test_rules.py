from datetime import date, datetime

import pytest
from pyspark.sql import SparkSession

from transforms.rules import invalid_orders, lifetime_value, revenue_by_category


@pytest.fixture(scope="session")
def spark():
    return SparkSession.builder.master("local[1]").getOrCreate()


def test_invalid_orders(spark):
    df = spark.createDataFrame(
        [("O1", 10.0), (None, 5.0), ("O2", -1.0), ("O3", None), ("O4", 0.0)],
        "order_id string, amount double")
    assert sorted(str(r.order_id) for r in invalid_orders(df).collect()) == [
        "None", "O2", "O3"]


def test_revenue_uses_product_version_at_order_time(spark):
    orders = spark.createDataFrame(
        [("P1", 10.0, datetime(2026, 1, 5, 10)), ("P1", 20.0, datetime(2026, 1, 6, 10))],
        "product_id string, amount double, order_ts timestamp")
    products = spark.createDataFrame(
        [("P1", "Old", date(2026, 1, 5), date(2026, 1, 6)),
         ("P1", "New", date(2026, 1, 6), None)],
        "product_id string, category string, __START_AT date, __END_AT date")
    rows = revenue_by_category(orders, products).collect()
    assert {(r.category, r.revenue) for r in rows} == {("Old", 10.0), ("New", 20.0)}


def test_lifetime_value_keeps_deleted_customers(spark):
    orders = spark.createDataFrame(
        [("C1", 1.5), ("C1", 2.0), ("C2", 4.0)], "customer_id string, amount double")
    customers = spark.createDataFrame([("C1", "Asha")], "customer_id string, name string")
    rows = lifetime_value(orders, customers).collect()
    assert {(r.customer_id, r.name, r.lifetime_value) for r in rows} == {
        ("C1", "Asha", 3.5), ("C2", None, 4.0)}
