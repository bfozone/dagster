"""Ingestion assets that extract raw data from source systems."""

import dagster as dg
import polars as pl

from etl_pipelines.resources.database import DatabaseResource

daily_partitions = dg.DailyPartitionsDefinition(start_date="2024-01-01")


@dg.asset(
    group_name="ingestion",
    kinds={"python", "postgres"},
    partitions_def=daily_partitions,
)
def raw_orders(
    context: dg.AssetExecutionContext,
    database: DatabaseResource,
) -> pl.DataFrame:
    """Extract raw orders from the source system for a given date.

    Args:
        context: Dagster execution context with partition key.
        database: Database connection resource.

    Returns:
        Raw orders data for the partition date.
    """
    partition_date = context.partition_key
    context.log.info(
        f"Extracting orders for {partition_date} from {database.host}",
    )
    return pl.DataFrame(
        {
            "order_id": [1, 2, 3],
            "customer_id": [101, 102, 101],
            "amount": [99.99, 149.50, 25.00],
            "order_date": [partition_date] * 3,
        },
    )


@dg.asset(
    group_name="ingestion",
    kinds={"python", "postgres"},
    partitions_def=daily_partitions,
)
def raw_customers(
    context: dg.AssetExecutionContext,
    database: DatabaseResource,
) -> pl.DataFrame:
    """Extract raw customer records from the source system.

    Args:
        context: Dagster execution context with partition key.
        database: Database connection resource.

    Returns:
        Raw customer data.
    """
    partition_date = context.partition_key
    context.log.info(
        f"Extracting customers for {partition_date} from {database.host}",
    )
    return pl.DataFrame(
        {
            "customer_id": [101, 102, 103],
            "name": ["Alice", "Bob", "Charlie"],
            "signup_date": ["2023-06-15", "2023-08-20", "2024-01-01"],
        },
    )
