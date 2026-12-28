from pyspark import pipelines as dp
from pyspark.sql import functions as F

SRC = spark.conf.get("source_path")
BRONZE = f"{spark.conf.get('catalog')}.{spark.conf.get('bronze_schema')}"

def ingest(folder, fmt, hints):
    return (spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", fmt)
        .option("cloudFiles.schemaEvolutionMode", "addNewColumns")
        .option("cloudFiles.schemaHints", hints)
        .option("rescuedDataColumn", "_rescued_data")
        .option("header", "true")
        .load(f"{SRC}/{folder}/")
        .select("*",
                F.col("_metadata.file_path").alias("source_file"),
                F.current_timestamp().alias("ingested_at")))

@dp.table(name=f"{BRONZE}.orders_raw")
def orders_raw():
    return ingest("orders", "json", "qty INT, amount DOUBLE, order_ts TIMESTAMP")

@dp.table(name=f"{BRONZE}.customers_raw")
def customers_raw():
    return ingest("customers", "csv", "event_ts TIMESTAMP, seq BIGINT")

@dp.table(name=f"{BRONZE}.products_raw")
def products_raw():
    return ingest("products", "csv", "price DOUBLE, snapshot_date DATE")