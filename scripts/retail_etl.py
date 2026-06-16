from pyspark.sql import SparkSession
from pyspark.sql.functions import col
import pandas as pd

df = pd.read_csv("data/orders.csv")

print(df.head(20))
df.drop_duplicates()
print("\nTotal Rows:", len(df))
# Create Spark Session
spark = SparkSession.builder \
    .appName("RetailAnalyticsETL") \
    .getOrCreate()

# Read CSV
df = spark.read.csv(
    "data/orders.csv",
    header=True,
    inferSchema=True
)

print("Dataset Loaded Successfully")

# Show schema
df.printSchema()

# Count before cleaning
print("Before Cleaning:", df.count())

# Data Cleaning
df = df.drop_duplicates()
df = df.na.drop()
df = df.filter(df.quantity > 0)

print("After Cleaning:", df.count())

# Revenue Calculation
df = df.withColumn(
    "revenue",
    col("quantity") * col("price")
)

# Revenue by City
city_sales = df.groupBy("city").sum("revenue")

print("Revenue By City")
city_sales.show()

# Top Products
product_sales = (
    df.groupBy("product")
      .sum("quantity")
      .orderBy("sum(quantity)", ascending=False)
)

print("Top Products")
product_sales.show()

# Save Processed Data
# df.write.mode("overwrite").parquet(
#     "output/processed_orders"
# ) 
# print("Processed data saved successfully")


print("Revenue Preview")

df.select(
    "order_id",
    "product",
    "quantity",
    "price",
    "revenue"
).show(10, truncate=False)