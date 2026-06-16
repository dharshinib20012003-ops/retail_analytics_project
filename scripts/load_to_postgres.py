from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder \
    .appName("LoadToPostgres") \
    .config(
        "spark.jars",
         r"C:\Users\dhars\retail-analytics-project\drivers\postgresql-42.7.11.jar"
    ) \
    .getOrCreate()

# Read source file
df = spark.read.csv(
    "data/orders.csv",
    header=True,
    inferSchema=True
)

# Clean data
df = df.filter(col("quantity") > 0)

# Revenue column
df = df.withColumn(
    "revenue",
    col("quantity") * col("price")
)

jdbc_url = "jdbc:postgresql://localhost:5432/employee_dw"

properties = {
    "user": "postgres",
    "password": "postgres123",
    "driver": "org.postgresql.Driver"
}

df.write \
    .mode("overwrite") \
    .jdbc(
        url=jdbc_url,
        table="fact_sales",
        properties=properties
    )

print("Data loaded successfully into PostgreSQL")

spark.stop()