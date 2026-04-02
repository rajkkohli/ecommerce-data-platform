from pyspark.sql import SparkSession

spark = SparkSession.builder \
    .appName("EcommerceAnalytics") \
    .getOrCreate()

df = spark.read.json("data/orders.json")

df.groupBy("product").sum("amount").show()