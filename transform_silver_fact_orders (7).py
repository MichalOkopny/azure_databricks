

from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    IntegerType,
    TimestampType
)

from transform_bronze_employee import transform_bronze_employee
from transform_bronze_city_to_state_mapping import transform_bronze_mapping
from transform_bronze_orders import transform_bronze_orders

from conftest import spark


def test_emp_schema(spark):
    """
    Test that the transform_bronze_employee function returns a DataFrame
    with the expected schema, including additional metadata columns
    'source_file_name' and 'ingestion_timestamp'.
    """
    dummy_imput_schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("address", StringType(), True),
            StructField("department", StringType(), True),
            StructField("status", StringType(), True),
            StructField("age", IntegerType(), True),
            StructField("salary", IntegerType(), True),
            StructField("phone", StringType(), True),
            StructField("city", StringType(), True),
        ]
    )

    except_schema = StructType(
        [
            StructField("id", IntegerType(), True),
            StructField("name", StringType(), True),
            StructField("address", StringType(), True),
            StructField("department", StringType(), True),
            StructField("status", StringType(), True),
            StructField("age", IntegerType(), True),
            StructField("salary", IntegerType(), True),
            StructField("phone", StringType(), True),
            StructField("city", StringType(), True),
            StructField("source_file_name", StringType(), True),
            StructField("ingestion_timestamp", TimestampType(), True),
        ]
    )
    empty_rdd = spark.sparkContext.emptyRDD()
    df_input = spark.createDataFrame(empty_rdd, schema=dummy_imput_schema)
    df_result = transform_bronze_employee(df_input)

    assert[(f.name, f.dataType) for f in df_result.schema.fields] == \
          [(f.name, f.dataType) for f in except_schema.fields]


def test_orders_schema(spark):
    """
    Test that the transform_bronze_orders function returns a DataFrame
    with the expected schema, including additional metadata columns
    'source_file_name' and 'ingestion_timestamp'.
    """
    expected_schema = StructType(
        [
            StructField("id", StringType(), True),
            StructField("time", TimestampType(), True),
            StructField("employee_email", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("product_category", StringType(), True),
            StructField("unit_price", StringType(), True),
            StructField("quantity", StringType(), True),
            StructField("total_price", StringType(), True),
            StructField("source_file_name", StringType(), True),
            StructField("ingestion_timestamp", TimestampType(), True),
        ]
    )

    input_schema = StructType(
        [
            StructField("id", StringType(), True),
            StructField("time", TimestampType(), True),
            StructField("employee_email", StringType(), True),
            StructField("product_id", StringType(), True),
            StructField("product_category", StringType(), True),
            StructField("unit_price", StringType(), True),
            StructField("quantity", StringType(), True),
            StructField("total_price", StringType(), True),
        ]
    )

    empty_rdd = spark.sparkContext.emptyRDD()
    df_input = spark.createDataFrame(empty_rdd, schema=input_schema)

    df_result = transform_bronze_orders(df_input)

    assert[(f.name, f.dataType) for f in df_result.schema.fields] == \
          [(f.name, f.dataType) for f in expected_schema.fields]
    


def test_mapping_schema(spark):
    """
    Test that the transform_bronze_mapping function returns a DataFrame
    with the expected schema, including additional metadata columns
    'source_file_name' and 'ingestion_timestamp'.
    """
    expected_schema = StructType(
        [
            StructField("City", StringType(), True),
            StructField("State_code", StringType(), True),
            StructField("source_file_name", StringType(), True),
            StructField("ingestion_timestamp", TimestampType(), True),
        ]
    )

    input_schema = StructType(
        [
            StructField("City", StringType(), True),
            StructField("State_code", StringType(), True),
        ]
    )
    
    empty_rdd = spark.sparkContext.emptyRDD()
    df_input = spark.createDataFrame(empty_rdd, schema=input_schema)
    df_result = transform_bronze_mapping(df_input)

    assert[(f.name, f.dataType) for f in df_result.schema.fields] == \
          [(f.name, f.dataType) for f in expected_schema.fields]
