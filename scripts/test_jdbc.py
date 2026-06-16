from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("JDBCTest") \
    .config(
        "spark.jars",
        "drivers/postgresql-42.7.11.jar"
    ) \
    .getOrCreate()

print("Spark + JDBC Loaded Successfully")

spark.stop()