from pyspark.sql import SparkSession
from pyspark.sql import *
from pyspark.sql import functions as F
from pyspark.sql.functions import col, to_date, coalesce, expr, trim, when

spark = SparkSession.builder.appName("ETL_Raw").getOrCreate()

class etl_silver():
    def __init__(self):
        pass

    def load(self,path: str) -> DataFrame:
        return spark.read.format("parquet").option("header", "true").load(path)
    
    def remove_duplicates(self, df: DataFrame) -> DataFrame:
        return df.dropDuplicates()
    

    def save(self, df: DataFrame, path: str):
        df.write.format("parquet").option("header", "true").mode("overwrite").save(path)
    
    def run(self, input_path: str, output_path: str, data_quality_path: str):
        df_order = self.load(input_path + "orders/")
        df_pizza = self.load(input_path + "pizzas/")
        df_order = self.remove_duplicates(df_order)
        df_pizza = self.remove_duplicates(df_pizza)
        df_order_invalid = df_order.filter(col("pizza_id").isNull() | col("order_id").isNull())
        df_pizza_invalid = df_pizza.filter(col("pizza_id").isNull())
        df_order = df_order.filter(col("pizza_id").isNotNull() & col("order_id").isNotNull())
        df_pizza = df_pizza.filter(col("pizza_id").isNotNull())

        df_join = df_order.join(df_pizza, "pizza_id", "inner")\
                        .select(df_order["*"], df_pizza["pizza_name_id"], df_pizza["pizza_category"], df_pizza["pizza_size"])
                    
       
        
        df_aggregated = df_join.groupBy("pizza_category", "pizza_size", "order_date", "order_time", "pizza_name_id","pizza_id","order_id")\
                                    .agg(F.sum("total_price").alias("total_sales"), F.sum("quantity").alias("quantity"))\
                                    .withColumn("period_time", when(col("order_time").between("00:00:00", "11:59:59"), "Morning")
                                                .when(col("order_time").between("12:00:00", "17:59:59"), "Afternoon")
                                                .otherwise("Evening"))\
                                    .orderBy(col("total_sales").desc())

    
        self.save(df_aggregated, output_path)
        self.save(df_order_invalid, data_quality_path + "orders_invalid/")
        self.save(df_pizza_invalid, data_quality_path + "pizzas_invalid/")
        print("ETL Silver completed successfully!")

if __name__ == "__main__":
    etl = etl_silver()
    etl.run("../data/silver/", "../data/gold/summary/", "../data/silver/data_quality/")