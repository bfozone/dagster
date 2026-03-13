"""Dagster Definitions entry point.

Wires together all assets, schedules, and resources for the ETL pipeline.
"""

import dagster as dg
from dagster_polars import PolarsParquetIOManager

from etl_pipelines.assets.ingestion import raw_customers, raw_orders
from etl_pipelines.assets.transformation import (
    cleaned_orders,
    customer_summary,
)
from etl_pipelines.resources.database import DatabaseResource
from etl_pipelines.schedules.daily import daily_etl_schedule

defs = dg.Definitions(
    assets=[raw_orders, raw_customers, cleaned_orders, customer_summary],
    schedules=[daily_etl_schedule],
    resources={
        "io_manager": PolarsParquetIOManager(
            base_dir="/opt/dagster/io",
        ),
        "database": DatabaseResource(
            host=dg.EnvVar("DAGSTER_PG_HOST"),
            port=5432,
            username=dg.EnvVar("DAGSTER_PG_USERNAME"),
            password=dg.EnvVar("DAGSTER_PG_PASSWORD"),
            db_name=dg.EnvVar("DAGSTER_PG_DB"),
        ),
    },
)
