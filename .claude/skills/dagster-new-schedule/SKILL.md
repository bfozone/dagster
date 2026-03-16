---
name: dagster-new-schedule
description: Scaffold a new Dagster schedule or sensor following project best practices. Use when adding automated materialization triggers.
argument-hint: <name> [schedule|sensor]
---

# Create automation: `$ARGUMENTS[0]`

Type: `$ARGUMENTS[1]` (default: schedule)

## Choose the right pattern

| Pattern | When to use |
|---|---|
| `build_schedule_from_partitioned_job` | Assets are partitioned and you want to materialize the latest partition on a cadence (most common) |
| `ScheduleDefinition` | Fixed cron schedule targeting specific assets or a job, no partitions involved |
| `@dg.schedule` | Dynamic logic needed to compute run config, partition keys, or conditional execution |
| `@dg.sensor` | Triggered by external events (new files, upstream changes, API webhooks), not time-based |

## Pattern 1: Partitioned schedule (preferred for this project)

All assets in this project use `DailyPartitionsDefinition`. Use this pattern:

```python
import dagster as dg

my_job = dg.define_asset_job(
    name="$ARGUMENTS[0]_job",
    selection=dg.AssetSelection.groups("group_name"),
    # Do NOT set partitions_def here — Dagster infers it from the assets.
    # Setting it redundantly can cause issues if assets have different partition defs.
)

my_schedule = dg.build_schedule_from_partitioned_job(
    job=my_job,
    hour_of_day=6,      # UTC
    minute_of_hour=0,
)
```

Key points per Dagster docs:
- `build_schedule_from_partitioned_job` automatically triggers for the most recently completed partition
- Default timezone is UTC — set `execution_timezone="America/New_York"` only if needed
- The schedule name is derived from the job name

## Pattern 2: Simple cron schedule

For unpartitioned assets on a fixed cadence:

```python
import dagster as dg

my_schedule = dg.ScheduleDefinition(
    name="$ARGUMENTS[0]",
    cron_schedule="0 6 * * *",  # 06:00 UTC daily
    target=[asset_a, asset_b],  # can be a list of assets or a job
    # execution_timezone="UTC",  # default
)
```

## Pattern 3: Dynamic schedule

When you need runtime logic (conditional runs, dynamic config):

```python
import dagster as dg

@dg.schedule(cron_schedule="0 6 * * *", job=my_job)
def my_schedule(context: dg.ScheduleEvaluationContext):
    scheduled_date = context.scheduled_execution_time.strftime("%Y-%m-%d")
    return dg.RunRequest(
        run_key=scheduled_date,
        run_config={...},
    )
```

## Pattern 4: Sensor

For event-driven triggers. Per Dagster docs, use `run_key` to prevent duplicate runs, and `context.cursor` to track state across evaluations:

```python
import dagster as dg

@dg.sensor(
    job=my_job,
    minimum_interval_seconds=30,
    default_status=dg.DefaultSensorStatus.RUNNING,
)
def my_sensor(context: dg.SensorEvaluationContext):
    last_processed = float(context.cursor) if context.cursor else 0

    # Check for new events...
    new_events = check_for_events(since=last_processed)

    if not new_events:
        yield dg.SkipReason("No new events")
        return

    for event in new_events:
        yield dg.RunRequest(
            run_key=event.id,  # prevents duplicate runs
            run_config={...},
        )

    context.update_cursor(str(new_events[-1].timestamp))
```

Key sensor points:
- `minimum_interval_seconds` is a minimum, not exact — evaluations may take longer
- `run_key` deduplicates: a single run is created per unique key
- `default_status=RUNNING` starts the sensor automatically; otherwise enable in UI
- Use `SkipReason` when there's nothing to process (visible in UI for debugging)

## After creating

1. Place in `etl_pipelines/schedules/` (for schedules) or `etl_pipelines/sensors/` (for sensors)
2. Register in `etl_pipelines/definitions.py`:

```python
defs = dg.Definitions(
    ...
    schedules=[..., my_schedule],
    # or
    sensors=[..., my_sensor],
)
```

3. For schedules: enable in UI under **Automation > Schedules**, or set `default_status=dg.DefaultScheduleStatus.RUNNING`
4. For sensors: enable in UI under **Automation > Sensors**, or set `default_status=dg.DefaultSensorStatus.RUNNING`
5. The Dagster daemon must be running to execute schedules and sensors

## What NOT to do

- Do not set `partitions_def` on the job when using `build_schedule_from_partitioned_job` and all assets share the same partition definition — Dagster infers it
- Do not use `os.getenv()` inside schedule/sensor functions — use resource config via `dg.EnvVar()`
- Do not create schedules with intervals shorter than 1 minute — use sensors for high-frequency polling
- Do not forget to register in `definitions.py`
