from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("SparkSQLAnalysis") \
    .getOrCreate()

df = spark.read.csv(
    "data/orders.csv",
    header=True,
    inferSchema=True
)

# Same cleaning as ETL
df = df.filter(col("quantity") > 0)

df = df.withColumn(
    "revenue",
    col("quantity") * col("price")
)

# Create SQL table
df.createOrReplaceTempView("orders")

city_revenue = spark.sql("""
SELECT
    city,
    SUM(revenue) AS total_revenue
FROM orders
GROUP BY city
ORDER BY total_revenue DESC
""")

print("Revenue By City")
city_revenue.show()

top_products = spark.sql("""
SELECT
    product,
    SUM(quantity) AS units_sold
FROM orders
GROUP BY product
ORDER BY units_sold DESC
""")

print("Top Products")
top_products.show()

monthly_sales = spark.sql("""
SELECT
    MONTH(order_date) AS month,
    SUM(revenue) AS total_revenue
FROM orders
GROUP BY MONTH(order_date)
ORDER BY month
""")

print("Monthly Sales Trend")
monthly_sales.show()