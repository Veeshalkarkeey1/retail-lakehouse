"""Load the three batches into the test target, run the pipeline, check results."""

import io
import subprocess
import time

from databricks.sdk import WorkspaceClient

LANDING = "/Volumes/test_catalog/bronze/landing"
w = WorkspaceClient()
warehouse_id = next(iter(w.warehouses.list())).id


def order(order_id, cust, prod, qty, amount, ts, extra=""):
    return (f'{{"order_id":{order_id},"customer_id":"{cust}","product_id":"{prod}",'
            f'"qty":{qty},"amount":{amount},"order_ts":"{ts}"{extra}}}')


CUSTOMER_HEADER = "customer_id,name,email,city,operation,event_ts,seq"
PRODUCT_HEADER = "product_id,name,category,price,snapshot_date"
O1002 = order('"O1002"', "C002", "P101", 1, "24.50", "2026-01-05T10:17:30Z")

BATCHES = [
    {
        "orders/orders_001.json": [
            order('"O1001"', "C001", "P100", 2, "59.98", "2026-01-05T10:15:00Z"),
            O1002,
            O1002,
            order("null", "C003", "P100", 1, "-10.00", "2026-01-05T10:20:00Z"),
            '{"order_id":"O1003","customer_id":"C004","product_id":"P10',
        ],
        "customers/customers_cdc_001.csv": [
            CUSTOMER_HEADER,
            "C001,Asha Rai,asha@example.com,Pokhara,I,2026-01-05T09:00:00Z,1",
            "C002,Ravi Shah,ravi@example.com,Kathmandu,I,2026-01-05T09:01:00Z,2",
            "C001,Asha Rai,asha.rai@example.com,Pokhara,U,2026-01-06T11:00:00Z,3",
            "C002,,,,D,2026-01-07T08:00:00Z,4",
        ],
        "products/snapshot_2026-01-05.csv": [
            PRODUCT_HEADER,
            "P100,Running Shoes,Footwear,29.99,2026-01-05",
            "P101,Water Bottle,Accessories,24.50,2026-01-05",
        ],
    },
    {
        "orders/orders_002.json": [
            order('"O1004"', "C001", "P101", 3, "73.50", "2026-01-06T09:05:00Z",
                  ',"coupon_code":"WINTER10"'),
            order('"O1005"', "C002", "P100", 1, "34.99", "2026-01-06T09:12:40Z",
                  ',"coupon_code":null'),
        ],
        "products/snapshot_2026-01-06.csv": [
            PRODUCT_HEADER,
            "P100,Running Shoes,Footwear,34.99,2026-01-06",
            "P101,Water Bottle,Outdoor,24.50,2026-01-06",
        ],
    },
    {
        "customers/customers_cdc_003.csv": [
            CUSTOMER_HEADER,
            "C001,Asha Rai,asha.old@example.com,Pokhara,U,2026-01-05T12:00:00Z,2",
            "C003,Mina Thapa,mina@example.com,Butwal,I,2026-01-08T10:30:00Z,5",
        ],
    },
]


def sql(statement):
    r = w.statement_execution.execute_statement(
        warehouse_id=warehouse_id, statement=statement, wait_timeout="50s")
    while r.status.state.value in ("PENDING", "RUNNING"):
        time.sleep(5)
        r = w.statement_execution.get_statement(r.statement_id)
    if r.status.state.value != "SUCCEEDED":
        raise RuntimeError(f"{statement}: {r.status}")
    return (r.result.data_array or []) if r.result else []


def reset_landing():
    sql("CREATE CATALOG IF NOT EXISTS test_catalog")
    for schema in ("bronze", "silver", "gold"):
        sql(f"CREATE SCHEMA IF NOT EXISTS test_catalog.{schema}")
    sql("CREATE VOLUME IF NOT EXISTS test_catalog.bronze.landing")
    for folder in ("orders", "customers", "products"):
        path = f"{LANDING}/{folder}"
        w.files.create_directory(path)
        for f in list(w.files.list_directory_contents(path)):
            w.files.delete(f.path)


def run_pipeline(*flags):
    cmd = ["databricks", "bundle", "run", "retail", "-t", "test", *flags]
    if subprocess.run(cmd).returncode != 0:
        # one retry: a new column stops the stream once
        subprocess.run(cmd, check=True)


def check(name, query, expected):
    actual = sql(query)
    assert actual == expected, f"{name}: expected {expected}, got {actual}"
    print("OK", name)


def main():
    reset_landing()
    for number, batch in enumerate(BATCHES):
        for name, lines in batch.items():
            data = ("\n".join(lines) + "\n").encode()
            w.files.upload(f"{LANDING}/{name}", io.BytesIO(data), overwrite=True)
        run_pipeline(*(["--full-refresh-all"] if number == 0 else []))

    s = "test_catalog.silver"
    check("orders", f"SELECT order_id FROM {s}.orders ORDER BY 1",
          [["O1001"], ["O1002"], ["O1004"], ["O1005"]])
    check("quarantine", f"SELECT count(*) FROM {s}.orders_quarantine", [["2"]])
    check("customers",
          f"SELECT customer_id, email FROM {s}.customers ORDER BY 1",
          [["C001", "asha.rai@example.com"], ["C003", "mina@example.com"]])
    check("products SCD2",
          f"""SELECT product_id, category, CAST(price AS DECIMAL(10,2)),
                     CAST(__START_AT AS STRING), CAST(__END_AT AS STRING)
              FROM {s}.products ORDER BY product_id, __START_AT""",
          [["P100", "Footwear", "29.99", "2026-01-05", "2026-01-06"],
           ["P100", "Footwear", "34.99", "2026-01-06", None],
           ["P101", "Accessories", "24.50", "2026-01-05", "2026-01-06"],
           ["P101", "Outdoor", "24.50", "2026-01-06", None]])
    check("revenue",
          """SELECT CAST(order_date AS STRING), category, CAST(revenue AS DECIMAL(10,2))
             FROM test_catalog.gold.daily_revenue_by_category ORDER BY 1, 2""",
          [["2026-01-05", "Accessories", "24.50"], ["2026-01-05", "Footwear", "59.98"],
           ["2026-01-06", "Footwear", "34.99"], ["2026-01-06", "Outdoor", "73.50"]])


if __name__ == "__main__":
    main()
