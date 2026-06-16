# Unit tests for transform_orders function
# Tests cover input, output schema, aggregation logic, and edge cases

from pyspark.sql.types import StructType, StructField, IntegerType, StringType, DoubleType, LongType
from pyspark.sql.functions import col, sum, count, avg, round
from transform_gold_fact_orders import transform_orders


def _create_sample_df(spark):
    schema = StructType([
        StructField("employee_fk", IntegerType(), True),
        StructField("date_fk", StringType(), True),
        StructField("order_id", IntegerType(), True),
        StructField("quantity", IntegerType(), True),
        StructField("total_price", DoubleType(), True),
        StructField("unit_price", DoubleType(), True)
    ])
    data = [
        (1, "2026-05-28", 101, 2, 20.0, 10.0),
        (1, "2026-05-28", 102, 3, 30.0, 10.0),
        (2, "2026-05-28", 201, 1, 15.0, 15.0),
        (1, "2026-05-29", 103, 1, 10.0, 10.0)
    ]
    return spark.createDataFrame(data, schema)

def test_run_transform_orders_tests(spark):
    # Test output schema
    df = _create_sample_df(spark)
    result = transform_orders(df)
    expected_fields = {"employee_fk", "date_fk", "total_orders", "total_quantity", "dayly_revenue", "avg_unit_price"}
    assert expected_fields.issubset(set(result.columns))

    # Test aggregation logic
    expected_data = [
        (1, "2026-05-28", 2, 5, 50.0, 10.0),
        (2, "2026-05-28", 1, 1, 15.0, 15.0),
        (1, "2026-05-29", 1, 1, 10.0, 10.0)
    ]
    expected_schema = StructType([
        StructField("employee_fk", IntegerType(), True),
        StructField("date_fk", StringType(), True),
        StructField("total_orders", LongType(), False),
        StructField("total_quantity", LongType(), True),
        StructField("dayly_revenue", DoubleType(), True),
        StructField("avg_unit_price", DoubleType(), True)
    ])
    expected_df = spark.createDataFrame(expected_data, expected_schema)
    assert result.orderBy("employee_fk", "date_fk").collect() == expected_df.orderBy("employee_fk", "date_fk").collect()

    # Test empty DataFrame
    empty_schema = df.schema
    empty_df = spark.createDataFrame([], empty_schema)
    result_empty = transform_orders(empty_df)
    assert result_empty.count() == 0

    # Test null values
    null_data = [(1, "2026-05-28", None, None, None, None)]
    null_df = spark.createDataFrame(null_data, empty_schema)
    result_null = transform_orders(null_df)
    row = result_null.collect()[0]
    assert row.total_orders == 0
    assert row.total_quantity is None
    assert row.dayly_revenue is None
    assert row.avg_unit_price is None

