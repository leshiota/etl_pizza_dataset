from pyspark.sql import SparkSession
from pyspark.sql import *
from pyspark.sql.functions import col, to_date, coalesce, expr, trim, when, current_date


spark = SparkSession.builder.appName("ETL_Raw").getOrCreate()

class etl_raw:
    def __init__(self):
        pass

    def load(self,path: str) -> DataFrame:
        return spark.read.format("csv").option("header", "true").load(path)
    
    def date_load(self,df: DataFrame) -> DataFrame:
        return df.withColumn("load_date", current_date())
    
    
    def save(self, df: DataFrame, path: str):
        df.write.format("parquet").option("header", "true").mode("overwrite").save(path)
    
    def run(self, input_path: str, output_path: str):
        df = self.load(input_path)
        df = self.date_load(df)
        df_order = df.select(col("order_id"),col("unit_price"),col("total_price"),col("pizza_id")\
                             , col("order_date"),col("quantity"),col("order_time"), col("load_date"))
        
        df_order = df_order.withColumn("order_date",  coalesce(
        expr("try_to_timestamp(trim(order_date), 'dd-MM-yyyy')"),
        expr("try_to_timestamp(trim(order_date), 'M/d/yyyy')")))\
                           .withColumn("unit_price", col("unit_price").cast("double"))\
                           .withColumn("total_price", col("total_price").cast("double"))\
                           .withColumn("quantity", col("quantity").cast("float").cast("integer"))\
                           .withColumn("pizza_id", col("pizza_id").cast("float").cast("integer"))\
                           .withColumn("order_id", col("order_id").cast("float").cast("integer"))

        df_pizza = df.select(col("pizza_id"),col("pizza_name_id"),col("pizza_category"),col("pizza_size"))
        df_pizza = df_pizza.withColumn("pizza_id", col("pizza_id").cast("float").cast("integer"))

        output_path_orders = output_path + "orders/"
        output_path_pizzas = output_path + "pizzas/"
        self.save(df_order, output_path_orders)
        self.save(df_pizza, output_path_pizzas)
        print("ETL Raw completed successfully!")

if __name__ == "__main__":
    etl = etl_raw()
    etl.run("../data/raw/sales.csv", "../data/silver/")
