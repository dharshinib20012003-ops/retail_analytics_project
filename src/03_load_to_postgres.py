"""
STEP 8: Load into PostgreSQL (AWS RDS in production)
Spark DataFrames are in-memory and disappear when the Spark session ends -
this script is what makes the cleaned data durable by writing it through the
JDBC driver into PostgreSQL. Run AFTER 02_pyspark_etl.py.
"""
from pathlib import Path
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

PROJECT_ROOT = Path(__file__).resolve().parent.parent
RAW_PATH = str(PROJECT_ROOT / "data" / "raw")
OUT_PATH = str(PROJECT_ROOT / "data" / "staging")
JAR_PATH = str(PROJECT_ROOT / "postgresql-42.7.2.jar")

JDBC_URL = "jdbc:postgresql://localhost:5432/retail_dw"
JDBC_PROPS = {"user": "postgres", "password": "postgres", "driver": "org.postgresql.Driver"}

spark = (
    SparkSession.builder
    .appName("RetailLoad")
    .config("spark.jars", JAR_PATH)
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

# ---- dimension tables (small, load straight from raw - they don't need ETL) ----
customers = spark.read.csv(f"{RAW_PATH}/customers.csv", header=True, inferSchema=True) \
    .withColumn("city", F.initcap(F.trim(F.col("city"))))
products = spark.read.csv(f"{RAW_PATH}/products.csv", header=True, inferSchema=True)
stores = spark.read.csv(f"{RAW_PATH}/stores.csv", header=True, inferSchema=True)

for name, df in [("dim_customer", customers), ("dim_product", products), ("dim_store", stores)]:
    (df.write.mode("append")
       .jdbc(JDBC_URL, table=name, properties=JDBC_PROPS))
    print(f"[LOAD] {name:<14} -> {df.count():,} rows written to PostgreSQL")

# ---- fact table: the cleaned, enriched output of the ETL job ----
fact = spark.read.parquet(f"{OUT_PATH}/fact_orders_clean").select(
    "order_id", "order_date", "customer_id", "product_id", "store_id",
    "quantity", "unit_price", "revenue"
)
fact.write.mode("append").jdbc(JDBC_URL, table="fact_orders", properties=JDBC_PROPS)
print(f"[LOAD] fact_orders     -> {fact.count():,} rows written to PostgreSQL")

# ---- quarantine table: rejected rows, for the data quality / governance trail ----
quarantine = spark.read.parquet(f"{OUT_PATH}/quarantine_orders")
quarantine.write.mode("append").jdbc(JDBC_URL, table="quarantine_orders", properties=JDBC_PROPS)
print(f"[LOAD] quarantine_orders -> {quarantine.count():,} rows written to PostgreSQL")

spark.stop()
print("[DONE] Load complete - data now durable in PostgreSQL")
