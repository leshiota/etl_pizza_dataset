from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import col

spark = SparkSession.builder.master("local[*]").appName("teste").getOrCreate()

#Sales by category and size
df_order = spark.read.format("parquet").option("header", "true").load("../data/gold/summary/")
df_order.groupBy("pizza_category", "pizza_size").agg(F.sum("total_sales").alias("total_sales"), F.sum("quantity").alias("quantity")).orderBy(col("quantity").desc()).show()

#Sales by category, size and period of the day
df_order.groupBy("pizza_category", "pizza_size", "period_time").agg(F.sum("quantity").alias("quantity")).orderBy(col("quantity").desc()).show()

#Sales by period of the day
df_order.groupBy("period_time").agg(F.sum("quantity").alias("quantity")).orderBy(col("quantity").desc()).show()

#Sale by size and period of the day
df_order.groupBy("pizza_size","period_time").agg(F.sum("quantity").alias("quantity")).orderBy(col("quantity").desc()).show()

#Day with highest sales
df_order.groupBy("order_date").agg(F.sum("quantity").alias("quantity")).orderBy(col("quantity").desc()).show()

