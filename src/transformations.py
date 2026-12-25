
from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def standardize_customers(df: DataFrame) -> DataFrame:
    """Standardize customer attributes."""
    return (
        df
        .withColumn("customer_id", F.upper(F.trim("customer_id")))
        .withColumn("customer_name", F.initcap(F.trim("customer_name")))
        .withColumn("email", F.lower(F.trim("email")))
        .withColumn("state", F.initcap(F.trim("state")))
        .withColumn("signup_date", F.to_date("signup_date"))
    )


def standardize_orders(df: DataFrame) -> DataFrame:
    """Standardize order attributes."""
    return (
        df
        .withColumn("order_id", F.upper(F.trim("order_id")))
        .withColumn("customer_id", F.upper(F.trim("customer_id")))
        .withColumn("order_date", F.to_date("order_date"))
        .withColumn(
            "order_amount",
            F.col("order_amount").cast("decimal(18,2)")
        )
    )


def deduplicate_orders(df: DataFrame) -> DataFrame:
    """Keep one record per order ID."""
    window_spec = (
        Window.partitionBy("order_id")
        .orderBy(F.col("ingestion_timestamp").asc_nulls_last())
    )

    return (
        df
        .withColumn("_row_number", F.row_number().over(window_spec))
        .filter(F.col("_row_number") == 1)
        .drop("_row_number")
    )


def customer_sales_aggregation(
    customers_df: DataFrame,
    orders_df: DataFrame
) -> DataFrame:
    """Create customer-level sales metrics, including zero-order customers."""
    return (
        customers_df.alias("c")
        .join(
            orders_df.alias("o"),
            F.col("c.customer_id") == F.col("o.customer_id"),
            "left"
        )
        .groupBy(
            F.col("c.customer_id"),
            F.col("c.customer_name"),
            F.col("c.email"),
            F.col("c.state"),
            F.col("c.signup_date")
        )
        .agg(
            F.count("o.order_id").alias("total_orders"),
            F.coalesce(
                F.sum("o.order_amount"),
                F.lit(0)
            ).cast("decimal(18,2)").alias("total_sales"),
            F.avg("o.order_amount").cast(
                "decimal(19,2)"
            ).alias("average_order_value"),
            F.max("o.order_amount").cast(
                "decimal(18,2)"
            ).alias("highest_order_value")
        )
    )
