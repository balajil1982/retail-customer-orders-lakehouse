
from pyspark.sql import SparkSession
from src.transformations import (
    standardize_customers,
    standardize_orders,
    deduplicate_orders
)


def test_standardize_customers(spark):
    data = [
        (" c001 ", "john smith", " JOHN@GMAIL.COM ", "virginia", "2025-01-10")
    ]

    columns = [
        "customer_id", "customer_name", "email", "state", "signup_date"
    ]

    df = spark.createDataFrame(data, columns)
    result = standardize_customers(df).first()

    assert result.customer_id == "C001"
    assert result.customer_name == "John Smith"
    assert result.email == "john@gmail.com"
    assert result.state == "Virginia"


def test_standardize_orders(spark):
    data = [(" o1001 ", " c001 ", "2025-09-01", "250.00")]
    columns = ["order_id", "customer_id", "order_date", "order_amount"]

    df = spark.createDataFrame(data, columns)
    result = standardize_orders(df).first()

    assert result.order_id == "O1001"
    assert result.customer_id == "C001"
    assert str(result.order_amount) == "250.00"


def test_deduplicate_orders(spark):
    data = [
        ("O1001", "C001", "2025-09-01", 250.0, "2025-12-01 10:00:00"),
        ("O1001", "C001", "2025-09-01", 250.0, "2025-12-01 10:01:00")
    ]

    columns = [
        "order_id", "customer_id", "order_date",
        "order_amount", "ingestion_timestamp"
    ]

    df = spark.createDataFrame(data, columns)
    result = deduplicate_orders(df)

    assert result.count() == 1
