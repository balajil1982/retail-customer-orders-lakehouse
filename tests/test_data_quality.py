
from src.data_quality import (
    count_records,
    count_nulls,
    duplicate_count,
    validate_positive_amounts,
    reconcile_counts
)


def test_count_records(spark):
    df = spark.createDataFrame([(1,), (2,), (3,)], ["id"])
    assert count_records(df) == 3


def test_count_nulls(spark):
    df = spark.createDataFrame(
        [(1,), (None,), (3,)], ["id"]
    )
    assert count_nulls(df, "id") == 1


def test_duplicate_count(spark):
    df = spark.createDataFrame(
        [("O1",), ("O1",), ("O2",)], ["order_id"]
    )
    assert duplicate_count(df, "order_id") == 1


def test_positive_amount_validation(spark):
    df = spark.createDataFrame(
        [(100.0,), (-50.0,), (0.0,)], ["order_amount"]
    )
    assert validate_positive_amounts(df).count() == 2


def test_reconciliation(spark):
    source = spark.createDataFrame([(1,), (2,), (3,)], ["id"])
    valid = spark.createDataFrame([(1,), (2,)], ["id"])
    rejected = spark.createDataFrame([(3,)], ["id"])

    result = reconcile_counts(source, valid, rejected)

    assert result["reconciled"] is True
