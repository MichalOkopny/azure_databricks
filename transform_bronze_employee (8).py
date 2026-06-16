
from pyspark.sql.functions import current_timestamp, input_file_name
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame

def transform_bronze_mapping(df: DataFrame):
    return df \
        .withColumn("source_file_name", input_file_name()) \
        .withColumn("ingestion_timestamp", current_timestamp()) \
        .withColumnRenamed("State short", "state_code")

if __name__ == "_main__" or "dbutils" in globals():


    spark = SparkSession.builder.getOrCreate()

    

    df_raw = spark.read.format("csv") \
        .option("header", True) \
        .option("inferSchema", True) \
        .load("abfss://raw@mokopnypoca1.dfs.core.windows.net/city_state_mapping")

    df_bronze = transform_bronze_mapping(df_raw)
    
    df_bronze.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable("bronze.city_state_mapping")




