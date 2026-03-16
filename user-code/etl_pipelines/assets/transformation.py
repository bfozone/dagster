"""Transformation assets that clean and aggregate data."""

from collections.abc import Iterator

import dagster as dg
import polars as pl

from etl_pipelines.assets.ingestion import _polars_metadata, daily_partitions

CLEANED_ORDERS_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn(
            "order_id",
            "Int64",
            description="Unique order identifier",
        ),
        dg.TableColumn("customer_id", "Int64", description="FK to customers"),
        dg.TableColumn(
            "amount",
            "Float64",
            description="Validated order total in USD",
        ),
        dg.TableColumn(
            "order_date",
            "String",
            description="Partition date (YYYY-MM-DD)",
        ),
    ],
)

CUSTOMER_SUMMARY_SCHEMA = dg.TableSchema(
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
        dg.TableColumn(
            "total_spent",
            "Float64",
            description="Lifetime spend in USD",
        ),
        dg.TableColumn(
            "order_count",
            "UInt32",
            description="Total number of orders",
        ),
    ],
)


@dg.asset(
    group_name="transformation",
    kinds={"python", "polars"},
    partitions_def=daily_partitions,
    owners=["team:data-eng"],
    tags={"domain": "orders"},
    metadata={"dagster/column_schema": CLEANED_ORDERS_SCHEMA},
    check_specs=[
        dg.AssetCheckSpec(
            name="positive_amounts",
            asset="cleaned_orders",
            blocking=True,
        ),
    ],
)
def cleaned_orders(
    raw_orders: pl.DataFrame,
) -> Iterator[dg.Output | dg.AssetCheckResult]:
    """Clean and validate raw orders data.

    Filters out negative/zero amounts and rounds to 2 decimal places.

    Args:
        raw_orders: Raw orders DataFrame from ingestion.
    """
    initial_count = len(raw_orders)
    df = raw_orders.filter(pl.col("amount") > 0).with_columns(
        pl.col("amount").round(2).alias("amount"),
    )
    rows_dropped = initial_count - len(df)
    yield dg.Output(
        df,
        metadata={
            **_polars_metadata(df),
            "rows_dropped": dg.MetadataValue.int(rows_dropped),
        },
    )

    invalid = df.filter(pl.col("amount") <= 0)
    yield dg.AssetCheckResult(
        check_name="positive_amounts",
        passed=len(invalid) == 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={"invalid_count": dg.MetadataValue.int(len(invalid))},
    )


@dg.asset(
    group_name="transformation",
    kinds={"python", "polars"},
    partitions_def=daily_partitions,
    owners=["team:data-eng"],
    tags={"domain": "customers"},
    metadata={"dagster/column_schema": CUSTOMER_SUMMARY_SCHEMA},
    check_specs=[
        dg.AssetCheckSpec(name="no_negative_spend", asset="customer_summary"),
    ],
)
def customer_summary(
    cleaned_orders: pl.DataFrame,
    raw_customers: pl.DataFrame,
) -> Iterator[dg.Output | dg.AssetCheckResult]:
    """Build customer summary with aggregated order statistics.

    Joins customer data with order aggregations to produce total spend
    and order count per customer.

    Args:
        cleaned_orders: Cleaned orders DataFrame.
        raw_customers: Raw customer DataFrame.
    """
    order_stats = cleaned_orders.group_by("customer_id").agg(
        pl.col("amount").sum().alias("total_spent"),
        pl.col("order_id").count().alias("order_count"),
    )
    df = raw_customers.join(
        order_stats,
        on="customer_id",
        how="left",
    ).with_columns(
        pl.col("total_spent").fill_null(0),
        pl.col("order_count").fill_null(0),
    )
    yield dg.Output(df, metadata=_polars_metadata(df))

    negative = df.filter(pl.col("total_spent") < 0)
    yield dg.AssetCheckResult(
        check_name="no_negative_spend",
        passed=len(negative) == 0,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"negative_spend_count": dg.MetadataValue.int(len(negative))},
    )
