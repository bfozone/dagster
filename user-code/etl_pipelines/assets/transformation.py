"""Transformation assets that clean and aggregate data."""

import dagster as dg
import polars as pl

from etl_pipelines.assets.ingestion import daily_partitions


@dg.asset(
    group_name="transformation",
    kinds={"python", "polars"},
    partitions_def=daily_partitions,
)
def cleaned_orders(
    context: dg.AssetExecutionContext,
    raw_orders: pl.DataFrame,
) -> pl.DataFrame:
    """Clean and validate raw orders data.

    Filters out negative/zero amounts and rounds to 2 decimal places.

    Args:
        context: Dagster execution context.
        raw_orders: Raw orders DataFrame from ingestion.

    Returns:
        Cleaned orders with validated amounts.
    """
    context.log.info(f"Cleaning {len(raw_orders)} orders")
    return raw_orders.filter(pl.col("amount") > 0).with_columns(
        pl.col("amount").round(2).alias("amount"),
    )


@dg.asset(
    group_name="transformation",
    kinds={"python", "polars"},
    partitions_def=daily_partitions,
)
def customer_summary(
    context: dg.AssetExecutionContext,
    cleaned_orders: pl.DataFrame,
    raw_customers: pl.DataFrame,
) -> pl.DataFrame:
    """Build customer summary with aggregated order statistics.

    Joins customer data with order aggregations to produce total spend
    and order count per customer.

    Args:
        context: Dagster execution context.
        cleaned_orders: Cleaned orders DataFrame.
        raw_customers: Raw customer DataFrame.

    Returns:
        Customer summary with total_spent and order_count columns.
    """
    context.log.info("Building customer summary")
    order_stats = cleaned_orders.group_by("customer_id").agg(
        pl.col("amount").sum().alias("total_spent"),
        pl.col("order_id").count().alias("order_count"),
    )
    return raw_customers.join(
        order_stats,
        on="customer_id",
        how="left",
    ).with_columns(
        pl.col("total_spent").fill_null(0),
        pl.col("order_count").fill_null(0),
    )
