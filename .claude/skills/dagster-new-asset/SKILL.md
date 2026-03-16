---
name: dagster-new-asset
description: Scaffold a new Dagster asset following project best practices. Use when creating a new asset, adding an ingestion source, or adding a transformation.
argument-hint: <asset-name> [group-name]
---

# Create a new Dagster asset

Create a new asset named `$ARGUMENTS[0]` in group `$ARGUMENTS[1]` (default: infer from context).

## Required structure

Every asset MUST include all of these. Do not skip any:

### 1. Decorator fields

```python
@dg.asset(
    group_name="<group>",
    kinds={"python", "<source>"},          # e.g. "postgres", "polars", "api"
    partitions_def=daily_partitions,        # reuse from ingestion.py
    owners=["team:data-eng"],
    tags={"domain": "<domain>"},            # e.g. "orders", "customers"
    metadata={"dagster/column_schema": <SCHEMA>},
    retry_policy=dg.RetryPolicy(max_retries=3, delay=10, backoff=dg.Backoff.EXPONENTIAL, jitter=dg.Jitter.PLUS_MINUS),  # for ingestion assets
    code_version="1",                          # increment when asset logic changes to avoid redundant computation
    check_specs=[
        dg.AssetCheckSpec(name="<check_name>", asset="<asset_name>", blocking=True),
    ],
)
```

### 2. Column schema (definition metadata)

Define a `TableSchema` constant ABOVE the asset function:

```python
MY_ASSET_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("col_name", "DType", description="What this column contains"),
    ],
)
```

### 3. Runtime metadata

Use `yield dg.Output(df, metadata=...)` instead of `return df`:

```python
yield dg.Output(df, metadata=_polars_metadata(df))
```

Import `_polars_metadata` from `etl_pipelines.assets.ingestion`. For transformation assets that filter rows, add `"rows_dropped": dg.MetadataValue.int(count)` to the metadata dict.

### 4. Inline asset checks

Yield `AssetCheckResult` AFTER `Output` in the same function:

```python
yield dg.AssetCheckResult(
    check_name="<check_name>",
    passed=<bool_condition>,
    severity=dg.AssetCheckSeverity.ERROR,  # ERROR for data integrity, WARN for anomalies
    metadata={...},
)
```

Use `blocking=True` on the `AssetCheckSpec` for checks that protect data integrity (null PKs, duplicates, invariant violations). Use `blocking=False` + `severity=WARN` for anomaly detection.

### 5. Resources via dependency injection

Inject resources as function parameters. Never import credentials or construct connections inside the asset:

```python
def my_asset(context: dg.AssetExecutionContext, database: DatabaseResource):
```

## After creating the asset

1. Register it in `etl_pipelines/definitions.py` — add to the `assets` list
2. If it belongs to the `ingestion` or `transformation` group, the daily schedule picks it up automatically
3. Run `make test` and `make check` to verify

## File placement

- Ingestion assets → `etl_pipelines/assets/ingestion.py` (or a new file in `assets/`)
- Transformation assets → `etl_pipelines/assets/transformation.py` (or a new file in `assets/`)
- New domain → create `etl_pipelines/assets/<domain>.py`

## What NOT to do

- Do not use `return df` — always `yield dg.Output(df, metadata=...)`
- Do not use standalone `@dg.asset_check` — use inline `check_specs` + `yield AssetCheckResult`. In this project's DockerRunLauncher setup, standalone checks on partitioned assets fail with `FileNotFoundError` because they run as separate steps without access to the DataFrame
- Do not use `os.getenv()` for config — use `dg.EnvVar()` on resources
- Do not hardcode connection strings or credentials in asset code
- Do not skip `owners`, `tags`, or `dagster/column_schema` — they are required
