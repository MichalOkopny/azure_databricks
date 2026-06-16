

from pyspark.sql.functions import explode, sequence, to_date, current_date, col, date_format, year, month, dayofmonth, dayofweek
from pyspark.sql import SparkSession
from pyspark.sql import DataFrame

spark = SparkSession.builder.getOrCreate()

df_dates = spark.sql("SELECT explode(sequence(to_date('2010-01-01'), current_date(), interval 1 day)) as date")

def silver_dim_date(df_dates: DataFrame) -> DataFrame:

    return df_dates \
        .withColumn("PK", date_format(col("date"), "yyyyMMdd").cast("int")) \
        .withColumn("day_of_month", dayofmonth(col("date"))) \
        .withColumn("day_of_week", dayofweek(col("date"))) \
        .withColumn("month", month(col("date"))) \
        .withColumn("year", year(col("date")))


if __name__ == "__main__" or "dbutils" in globals():
    spark = SparkSession.builder.getOrCreate()

    df_dates = spark.sql("SELECT explode(sequence(to_date('2010-01-01'), current_date(), interval 1 day)) as date")

    df_dim_date = silver_dim_date(df_dates)

    df_dim_date.write.format("delta") \
        .mode("overwrite") \
        .saveAsTable("silver.dim_date")

