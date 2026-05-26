from pyspark.sql import *
from pyspark.sql import functions as F
from pyspark.sql.functions import col, to_date, coalesce, expr, trim, when
from utils import get_spark

spark = get_spark()

class etl_silver():

    def load(self,path: str) -> DataFrame:
        return spark.read.format("parquet").option("header", "true").load(path)
    
    def remove_duplicates(self, df: DataFrame) -> DataFrame:
        return df.dropDuplicates()
    
    def order_id_invalid(self, df: DataFrame) -> DataFrame:
        return df.filter(col("pizza_id").isNull() | col("order_id").isNull())
    
    def pizza_id_invalid(self, df: DataFrame) -> DataFrame:
        return df.filter(col("pizza_id").isNull())
    
    def transformation(self, df_order: DataFrame, df_pizza: DataFrame) -> DataFrame:
        return df_order.join(df_pizza, "pizza_id", "inner")\
                    .groupBy("pizza_category", "pizza_size", "order_date", "order_time", "pizza_name_id",df_pizza["pizza_id"],"order_id")\
                                    .agg(F.sum("total_price").alias("total_sales"), F.sum("quantity").alias("quantity"))\
                                    .withColumn("period_time", when(col("order_time").between("00:00:00", "11:59:59"), "Morning")
                                                .when(col("order_time").between("12:00:00", "17:59:59"), "Afternoon")
                                                .otherwise("Evening"))\
                                    .orderBy(col("total_sales").desc())
        
    
    def remove_id_invalid(self, df: DataFrame, column: str) -> DataFrame:
        return df.filter(col(column).isNotNull())



    def save(self, df: DataFrame, path: str):
        df.write.format("parquet").option("header", "true").mode("overwrite").save(path)
    
    def run(self, silver_path: str, gold_path: str):
        df_order = self.load(silver_path + "orders/")
        df_pizza = self.load(silver_path + "pizzas/")
        df_order = self.remove_duplicates(df_order)
        df_pizza = self.remove_duplicates(df_pizza)
        df_order_invalid = self.order_id_invalid(df_order)
        df_pizza_invalid = self.pizza_id_invalid(df_pizza)
     
        df_order = self.remove_id_invalid(df_order, "pizza_id")
        df_pizza = self.remove_id_invalid(df_pizza, "pizza_id")

        df = self.transformation(df_order, df_pizza)
       
        self.save(df, gold_path)
        self.save(df_order_invalid, f'{silver_path}data_quality/orders_invalid/')
        self.save(df_pizza_invalid, f'{silver_path}data_quality/pizzas_invalid/')
      
#if __name__ == "__main__":
#    etl = etl_silver()
#    etl.run("../data/silver/", "../data/gold/summary/", "../data/silver/data_quality/")