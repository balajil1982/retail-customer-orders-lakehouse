
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def count_records(df: DataFrame) -> int:
    """Return the number of records."""
    return df.count()


def count_nulls(df: DataFrame, column_name: str) -> int:
    """Count null values in a selected column."""
    return df.filter(
        F.col(column_name).isNull()
    ).count()


def duplicate_count(df: DataFrame, key_column: str) -> int:
    """Count records beyond the distinct business keys."""
    return (
        df.count()
        - df.select(key_column).distinct().count()
    )


def validate_positive_amounts(
    df: DataFrame,
    amount_column: str = "order_amount"
) -> DataFrame:
    """Return orders with missing or non-positive amounts."""
    return df.filter(
        F.col(amount_column).isNull()
        | (F.col(amount_column) <= 0)
    )


def reconcile_counts(
    source_df: DataFrame,
    valid_df: DataFrame,
    rejected_df: DataFrame
) -> dict:
    """Check source-to-valid-and-rejected count reconciliation."""
    source_count = source_df.count()
    valid_count = valid_df.count()
    rejected_count = rejected_df.count()

    return {
        "source_count": source_count,
        "valid_count": valid_count,
        "rejected_count": rejected_count,
        "reconciled": source_count == valid_count + rejected_count
    }
