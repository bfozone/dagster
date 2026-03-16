"""Daily ETL schedule that materializes all assets for the previous day."""

import dagster as dg

daily_etl_job = dg.define_asset_job(
    name="daily_etl_job",
    selection=dg.AssetSelection.groups("ingestion", "transformation"),
)

daily_etl_schedule = dg.build_schedule_from_partitioned_job(
    job=daily_etl_job,
    hour_of_day=6,
    minute_of_hour=0,
)
