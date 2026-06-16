from datetime import date

from transform_silver_fact_orders import transform_orders

def create_test_data(spark):
    """
    Create test dataframes for orders, employees, and dates.

    Args:
        spark: SparkSession object.

    Returns:
        Tuple of (df_bronze_orders, df_dim_date, df_dim_emp) Spark DataFrames.
    """
    orders_data = [
        ("ORD_001", "MICHAL.OKOPNY@TEST.PL", "RTV", "2026-05-26 14:30:00", "2", "PROD_1", "200.50", "100.25"),
        ("ORD_002", "nieznany@test.pl", "AGD", "2026-05-27 14:30:00", "1", "PROD_2", "50.00", "50.00"),
        ("ORD_003", "MICHAL.OKOPNY@TEST.PL", "RTV", "2026-05-28 14:30:00", "3", "PROD_3", "300.00", "100.00"),
        ("ORD_004", "other@domain.com", "RTV", "2026-05-29 14:30:00", "4", "PROD_4", "400.00", "100.00")
    ]
    orders_cols = ["id", "employee_email", "product_category", "time", "quantity", "product_id", "total_price", "unit_price"]
    df_bronze_orders = spark.createDataFrame(orders_data, orders_cols)

    emp_data = [
        ("michal.okopny@test.pl", 999),
        ("other@domain.com", 1000)
    ]
    emp_cols = ["email", 'PK']
    df_dim_emp = spark.createDataFrame(emp_data, emp_cols)

    date_data = [
        (date(2026, 5, 26), 20260526),
        (date(2026, 5, 27), 20260527),
        (date(2026, 5, 28), 20260528)
    ]
    date_cols = ["date", "PK"]
    df_dim_date = spark.createDataFrame(date_data, date_cols)

    return df_bronze_orders, df_dim_date, df_dim_emp

def row_count(result_df):
    """
    Assert that the result DataFrame contains 4 rows.
    """
    result_data = result_df.collect()
    assert len(result_data) == 4

def expected_columns(result_df):
    """
    Assert that the result DataFrame contains the expected columns.
    """
    expected_columns = ["order_id", "date_fk", "employee_fk", "quantity", "product_id", "total_price", "unit_price"]
    for col_name in expected_columns:
        assert col_name in result_df.columns

def employee_join(result_df):
    """
    Assert correct employee foreign key mapping after join.
    """
    result_data = result_df.collect()
    order_1 = next(row for row in result_data if row["order_id"] == "ORD_001")
    order_2 = next(row for row in result_data if row["order_id"] == "ORD_002")
    order_3 = next(row for row in result_data if row["order_id"] == "ORD_003")
    order_4 = next(row for row in result_data if row["order_id"] == "ORD_004")
    assert order_1["employee_fk"] == 999
    assert order_3["employee_fk"] == 999
    assert order_4["employee_fk"] == 1000
    assert order_2["employee_fk"] is None

def date_join(result_df):
    """
    Assert correct date foreign key mapping after join.
    """
    result_data = result_df.collect()
    order_1 = next(row for row in result_data if row["order_id"] == "ORD_001")
    order_2 = next(row for row in result_data if row["order_id"] == "ORD_002")
    order_3 = next(row for row in result_data if row["order_id"] == "ORD_003")
    order_4 = next(row for row in result_data if row["order_id"] == "ORD_004")
    assert order_1["date_fk"] == 20260526
    assert order_2["date_fk"] == 20260527
    assert order_3["date_fk"] == 20260528
    assert order_4["date_fk"] is None

def type_casting(result_df):
    """
    Assert correct data types for quantity, total_price, and unit_price columns.
    """
    result_data = result_df.collect()
    for order in result_data:
        assert isinstance(order["quantity"], int)
        assert isinstance(order["total_price"], float)
        assert isinstance(order["unit_price"], float)

def lowercase_transformation(result_df):
    """
    Assert that employee email matching is case-insensitive and transformation is correct.
    """
    result_data = result_df.collect()
    order_1 = next(row for row in result_data if row["order_id"] == "ORD_001")
    order_3 = next(row for row in result_data if row["order_id"] == "ORD_003")
    assert all(row["order_id"] in ["ORD_001", "ORD_003"] and row["employee_fk"] == 999 for row in [order_1, order_3])

def test_transform_orders(spark):
    """
    Test the transform_orders function for correct joins, column types, and transformations.

    Args:
        spark: SparkSession object.
    """
    df_bronze_orders, df_dim_date, df_dim_emp = create_test_data(spark)
    result_df = transform_orders(df_bronze_orders, df_dim_date, df_dim_emp)
    display(df_dim_date)
    display(result_df)
    row_count(result_df)
    expected_columns(result_df)
    employee_join(result_df)
    date_join(result_df)
    type_casting(result_df)
    lowercase_transformation(result_df)