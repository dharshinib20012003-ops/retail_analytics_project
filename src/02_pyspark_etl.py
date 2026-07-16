"""
STEP 2-7: PySpark ETL job
This is the script that, in production, Airflow triggers nightly at 1 AM.
It does 4 distinct jobs back to back: EXTRACT -> VALIDATE -> CLEAN -> TRANSFORM.
Run: spark-submit 02_pyspark_etl.py
"""
import sys
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import *

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_PATH = str(PROJECT_ROOT / "data" / "raw")
OUT_PATH = str(PROJECT_ROOT / "data" / "staging")

spark = (
    SparkSession.builder
    .appName("RetailETL")
    .config("spark.sql.shuffle.partitions", "8")  # small cluster setting, kept low for a laptop-sized job
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# -------------------------------------------------------------------
# 1) EXTRACT - read the raw landing files exactly as POS/S3 produced them
# -------------------------------------------------------------------
order_schema = StructType([
    StructField("order_id", IntegerType()),
    StructField("customer_id", DoubleType()),   # DoubleType on purpose: lets nulls/NaNs through so VALIDATE can catch them
    StructField("product_id", IntegerType()),
    StructField("quantity", IntegerType()),
    StructField("price", DoubleType()),
    StructField("store_id", IntegerType()),
    StructField("order_date", DateType()),
])

orders_raw = spark.read.csv(f"{RAW_PATH}/orders.csv", header=True, schema=order_schema)
customers_raw = spark.read.csv(f"{RAW_PATH}/customers.csv", header=True, inferSchema=True)
products_raw = spark.read.csv(f"{RAW_PATH}/products.csv", header=True, inferSchema=True)
stores_raw = spark.read.csv(f"{RAW_PATH}/stores.csv", header=True, inferSchema=True)

raw_count = orders_raw.count()
print(f"[EXTRACT] orders_raw rows           : {raw_count:,}")

# -------------------------------------------------------------------
# 2) VALIDATE - fail fast / quarantine instead of silently corrupting downstream reports
# -------------------------------------------------------------------
required_cols = {"order_id", "customer_id", "product_id", "quantity", "price", "store_id", "order_date"}
missing_cols = required_cols - set(orders_raw.columns)
if missing_cols:
    print(f"[VALIDATE] FATAL: missing required columns {missing_cols} - stopping pipeline")
    sys.exit(1)

if raw_count == 0:
    print("[VALIDATE] FATAL: today's file is empty - stopping pipeline")
    sys.exit(1)

# tag every row with WHY it would fail, instead of just dropping it blind
validated = orders_raw.withColumn(
    "dq_flag",
    F.when(F.col("customer_id").isNull(), "missing_customer_id")
     .when(F.col("product_id").isNull() | (F.col("product_id") <= 0), "invalid_product_id")
     .when(F.col("quantity").isNull() | (F.col("quantity") <= 0), "invalid_quantity")
     .when(F.col("price").isNull() | (F.col("price") <= 0), "invalid_price")
     .otherwise("ok")
)

bad_rows = validated.filter(F.col("dq_flag") != "ok")
good_rows = validated.filter(F.col("dq_flag") == "ok")

bad_count = bad_rows.count()
print(f"[VALIDATE] rows quarantined          : {bad_count:,} ({bad_count/raw_count*100:.2f}% of raw)")
bad_rows.groupBy("dq_flag").count().show()

# quarantine bad rows to their own table for the data-eng team to inspect - never silently delete in real pipelines
bad_rows.write.mode("overwrite").parquet(f"{OUT_PATH}/quarantine_orders")

# -------------------------------------------------------------------
# 3) CLEAN - de-dupe + standardize on the rows that passed validation
# -------------------------------------------------------------------
deduped = good_rows.dropDuplicates(
    ["customer_id", "product_id", "store_id", "order_date", "quantity", "price"]
)
dupe_count = good_rows.count() - deduped.count()
print(f"[CLEAN] duplicate transactions removed: {dupe_count:,}")

clean_orders = deduped.drop("dq_flag")

clean_customers = customers_raw.withColumn("city", F.initcap(F.trim(F.col("city"))))

print(f"[CLEAN] final clean order rows        : {clean_orders.count():,}")

# -------------------------------------------------------------------
# 4) TRANSFORM - turn IDs into business meaning, compute the metric the business actually wants
# -------------------------------------------------------------------
enriched = (
    clean_orders.alias("o")
    .join(products_raw.alias("p"), "product_id", "left")
    .join(clean_customers.alias("c"), "customer_id", "left")
    .join(stores_raw.alias("s"), "store_id", "left")
    .withColumn("revenue", F.round(F.col("o.quantity") * F.col("o.price"), 2))
    .select(
        F.col("o.order_id"),
        F.col("o.order_date"),
        F.col("c.customer_id"),
        F.col("c.customer_name"),
        F.col("c.city").alias("customer_city"),
        F.col("p.product_id"),
        F.col("p.product_name"),
        F.col("p.category"),
        F.col("s.store_id"),
        F.col("s.store_name"),
        F.col("o.quantity"),
        F.col("o.price").alias("unit_price"),
        F.col("revenue"),
    )
)

enriched.write.mode("overwrite").parquet(f"{OUT_PATH}/fact_orders_clean")
print(f"[TRANSFORM] enriched fact rows written : {enriched.count():,}")
print(f"[TRANSFORM] total revenue (raw spark)  : {enriched.agg(F.sum('revenue')).collect()[0][0]:,.2f}")

# also drop a flat CSV for the loader script (psycopg2 COPY is far faster than JDBC row-inserts for bulk load)
enriched.coalesce(1).write.mode("overwrite").option("header", True).csv(f"{OUT_PATH}/fact_orders_clean_csv")

spark.stop()
print("[DONE] ETL job finished")
