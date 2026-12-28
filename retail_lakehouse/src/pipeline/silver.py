from pyspark import pipelines as dp
from pyspark.sql import functions as F

CAT = spark.conf.get("catalog")
BRONZE = f"{CAT}.{spark.conf.get('bronze_schema')}"
SILVER = f"{CAT}.{spark.conf.get('silver_schema')}"
VALID = "order_id IS NOT NULL AND amount IS NOT NULL AND amount >= 0"

# Orders: drop bad rows, keep them in quarantine, deduplicate
@dp.temporary_view()
@dp.expect_or_drop("valid_order", VALID)
def orders_valid():
    return spark.readStream.table(f"{BRONZE}.orders_raw")

@dp.table(name=f"{SILVER}.orders_quarantine")
def orders_quarantine():
    return (spark.readStream.table(f"{BRONZE}.orders_raw")
            .where(f"NOT coalesce({VALID}, false)"))

@dp.temporary_view()
@dp.expect_or_fail("has_customer", "customer_id IS NOT NULL")
def orders_checked():
    return spark.readStream.table("orders_valid")

dp.create_streaming_table(f"{SILVER}.orders")
dp.create_auto_cdc_flow(
    target=f"{SILVER}.orders", source="orders_checked",
    keys=["order_id"], sequence_by="ingested_at",
    stored_as_scd_type=1)

# Customers: SCD Type 1
dp.create_streaming_table(f"{SILVER}.customers")
dp.create_auto_cdc_flow(
    target=f"{SILVER}.customers", source=f"{BRONZE}.customers_raw",
    keys=["customer_id"], sequence_by="seq",
    apply_as_deletes=F.expr("operation = 'D'"),
    except_column_list=["operation", "seq", "_rescued_data"],
    stored_as_scd_type=1)

# Products: SCD Type 2
dp.create_streaming_table(f"{SILVER}.products")
dp.create_auto_cdc_flow(
    target=f"{SILVER}.products", source=f"{BRONZE}.products_raw",
    keys=["product_id"], sequence_by="snapshot_date",
    track_history_column_list=["name", "category", "price"],
    stored_as_scd_type=2)