from utils import get_spark
from pyspark.sql import *
from pyspark.sql.functions import col, to_date, coalesce, expr, trim, when, current_date


spark = get_spark()

class etl_raw:

    def load(self,path: str) -> DataFrame:
        return spark.read.format("csv").option("header", "true").load(path)
    
    def date_load(self,df: DataFrame) -> DataFrame:
        return df.withColumn("load_date", current_date())
    
    def transformation_order(self, df: DataFrame) -> DataFrame:
        return df.select(col("order_id"),col("unit_price"),col("total_price"),col("pizza_id")\
                             , col("order_date"),col("quantity"),col("order_time"), col("load_date"))\
                             .withColumn("order_date",  coalesce(
                                expr("try_to_timestamp(trim(order_date), 'dd-MM-yyyy')"),
                                expr("try_to_timestamp(trim(order_date), 'M/d/yyyy')")))\
                           .withColumn("unit_price", col("unit_price").cast("double"))\
                           .withColumn("total_price", col("total_price").cast("double"))\
                           .withColumn("quantity", col("quantity").cast("float").cast("integer"))\
                           .withColumn("pizza_id", col("pizza_id").cast("float").cast("integer"))\
                           .withColumn("order_id", col("order_id").cast("float").cast("integer"))
                           
    def transformation_pizza(self, df: DataFrame) -> DataFrame:
        return df.select(col("pizza_id"),col("pizza_name_id"),col("pizza_category"),col("pizza_size"))\
                             .withColumn("pizza_id", col("pizza_id").cast("float").cast("integer"))
    
    def save(self, df: DataFrame, path: str):
        df.write.format("parquet").option("header", "true").mode("overwrite").save(path)
    
    def run(self, input_path: str, silver_path: str):
        df = self.load(input_path)
        df = self.date_load(df)
        df_order = self.transformation_order(df)
        df_pizza = self.transformation_pizza(df)

        output_path_orders = silver_path + "orders/"
        output_path_pizzas = silver_path + "pizzas/"
        self.save(df_order, f'{silver_path}orders/')
        self.save(df_pizza, f'{silver_path}pizzas/')


#if __name__ == "__main__":
#    etl = etl_raw()
#    etl.run("../data/raw/sales.csv", "../data/silver/")
