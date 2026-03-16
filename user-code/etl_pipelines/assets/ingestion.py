"""Ingestion assets that extract raw data from source systems."""

from collections.abc import Iterator

import dagster as dg
import polars as pl

from etl_pipelines.resources.database import DatabaseResource

daily_partitions = dg.DailyPartitionsDefinition(start_date="2024-01-01")

_ingestion_retry_policy = dg.RetryPolicy(
    max_retries=3,
    delay=10,
    backoff=dg.Backoff.EXPONENTIAL,
    jitter=dg.Jitter.PLUS_MINUS,
)

ORDERS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn(
            "order_id",
            "Int64",
            description="Unique order identifier",
        ),
        dg.TableColumn("customer_id", "Int64", description="FK to customers"),
        dg.TableColumn("amount", "Float64", description="Order total in USD"),
        dg.TableColumn(
            "order_date",
            "String",
            description="Partition date (YYYY-MM-DD)",
        ),
    ],
)

CUSTOMERS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn(
            "customer_id",
            "Int64",
            description="Unique customer identifier",
        ),
        dg.TableColumn("name", "String", description="Customer full name"),
        dg.TableColumn(
            "signup_date",
            "String",
            description="Date the customer signed up",
        ),
    ],
)


def _polars_metadata(df: pl.DataFrame) -> dict:
    """Build standard Dagster metadata from a Polars DataFrame."""
    null_counts = {col: df[col].null_count() for col in df.columns}
    return {
        "dagster/row_count": dg.MetadataValue.int(len(df)),
        "columns": dg.MetadataValue.text(", ".join(df.columns)),
        "null_counts": dg.MetadataValue.json(null_counts),
    }


@dg.asset(
    group_name="ingestion",
    kinds={"python", "postgres"},
    partitions_def=daily_partitions,
    retry_policy=_ingestion_retry_policy,
    owners=["team:data-eng"],
    tags={"domain": "orders"},
    metadata={"dagster/column_schema": ORDERS_SCHEMA},
    check_specs=[
        dg.AssetCheckSpec(
            name="no_null_ids",
            asset="raw_orders",
            blocking=True,
        ),
    ],
)
def raw_orders(
    context: dg.AssetExecutionContext,
    database: DatabaseResource,
) -> Iterator[dg.Output | dg.AssetCheckResult]:
    """Extract raw orders from the source system for a given date.

    Args:
        context: Dagster execution context with partition key.
        database: Database connection resource.
    """
    partition_date = context.partition_key
    context.log.info(
        "Extracting orders for %s from %s",
        partition_date,
        database.host,
    )
    df = pl.DataFrame(
        {
            "order_id": [1, 2, 3],
            "customer_id": [101, 102, 101],
            "amount": [99.99, 149.50, 25.00],
            "order_date": [partition_date] * 3,
        },
    )
    yield dg.Output(df, metadata=_polars_metadata(df))

    null_order_ids = df["order_id"].null_count()
    null_customer_ids = df["customer_id"].null_count()
    total_nulls = null_order_ids + null_customer_ids
    yield dg.AssetCheckResult(
        check_name="no_null_ids",
        passed=total_nulls == 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={
            "null_order_ids": dg.MetadataValue.int(null_order_ids),
            "null_customer_ids": dg.MetadataValue.int(null_customer_ids),
        },
    )


@dg.asset(
    group_name="ingestion",
    kinds={"python", "postgres"},
    partitions_def=daily_partitions,
    retry_policy=_ingestion_retry_policy,
    owners=["team:data-eng"],
    tags={"domain": "customers"},
    metadata={"dagster/column_schema": CUSTOMERS_SCHEMA},
    check_specs=[
        dg.AssetCheckSpec(
            name="unique_ids",
            asset="raw_customers",
            blocking=True,
        ),
    ],
)
def raw_customers(
    context: dg.AssetExecutionContext,
    database: DatabaseResource,
) -> Iterator[dg.Output | dg.AssetCheckResult]:
    """Extract raw customer records from the source system.

    Args:
        context: Dagster execution context with partition key.
        database: Database connection resource.
    """
    partition_date = context.partition_key
    context.log.info(
        "Extracting customers for %s from %s",
        partition_date,
        database.host,
    )
    df = pl.DataFrame(
        {
            "customer_id": [101, 102, 103],
            "name": ["Alice", "Bob", "Charlie"],
            "signup_date": ["2023-06-15", "2023-08-20", "2024-01-01"],
        },
    )
    yield dg.Output(df, metadata=_polars_metadata(df))

    total = len(df)
    unique = df["customer_id"].n_unique()
    duplicates = total - unique
    yield dg.AssetCheckResult(
        check_name="unique_ids",
        passed=duplicates == 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={"duplicate_count": dg.MetadataValue.int(duplicates)},
    )
