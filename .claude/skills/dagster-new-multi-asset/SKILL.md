---
name: dagster-new-multi-asset
description: Scaffold a Dagster multi_asset that produces multiple outputs from a single operation. Use when one API call or computation yields several related datasets.
argument-hint: <asset-one> <asset-two> [group-name]
---

# Create a multi-asset: `$ARGUMENTS[0]`, `$ARGUMENTS[1]`

Use `@dg.multi_asset` when a **single operation** (API call, query, shared computation) produces multiple related datasets. If each dataset comes from an independent operation, use separate `@dg.asset` functions instead.

## When to use multi_asset vs asset

| Scenario | Use |
|---|---|
| One API call returns orders + line items | `@multi_asset` |
| Shared in-memory DataFrame split into multiple outputs | `@multi_asset` |
| Two independent database queries | Two `@asset` functions |

## Required structure

### 1. Define AssetSpecs

Use `AssetSpec` (not the older `outs` dict) to declare each output asset:

```python
import dagster as dg
import polars as pl

from etl_pipelines.assets.ingestion import daily_partitions, _polars_metadata
from etl_pipelines.resources.database import DatabaseResource

$ARGUMENTS[0]_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("col_name", "DType", description="What this column contains"),
    ],
)

$ARGUMENTS[1]_SCHEMA = dg.TableSchema(
    columns=[
        dg.TableColumn("col_name", "DType", description="What this column contains"),
    ],
)

@dg.multi_asset(
    specs=[
        dg.AssetSpec(
            "$ARGUMENTS[0]",
            group_name="<group>",
            kinds={"python", "<source>"},
            owners=["team:data-eng"],
            tags={"domain": "<domain>"},
            metadata={"dagster/column_schema": $ARGUMENTS[0]_SCHEMA},
        ),
        dg.AssetSpec(
            "$ARGUMENTS[1]",
            group_name="<group>",
            kinds={"python", "<source>"},
            owners=["team:data-eng"],
            tags={"domain": "<domain>"},
            metadata={"dagster/column_schema": $ARGUMENTS[1]_SCHEMA},
        ),
    ],
    partitions_def=daily_partitions,
    check_specs=[
        dg.AssetCheckSpec(name="no_null_pks", asset="$ARGUMENTS[0]", blocking=True),
        dg.AssetCheckSpec(name="no_null_pks", asset="$ARGUMENTS[1]", blocking=True),
    ],
    retry_policy=dg.RetryPolicy(max_retries=3, delay=10),  # for ingestion; omit for transformations
)
def <function_name>(
    context: dg.AssetExecutionContext,
    database: DatabaseResource,
) -> Iterator[dg.Output | dg.AssetCheckResult]:
```

### 2. Yield outputs with metadata

Yield one `dg.Output` per asset, using the `output_name` matching the asset key:

```python
    partition_date = context.partition_key

    # Single operation that produces both datasets
    raw_data = database.query(f"SELECT * FROM source WHERE date = '{partition_date}'")

    df_one = pl.DataFrame(...)  # first dataset
    df_two = pl.DataFrame(...)  # second dataset

    yield dg.Output(df_one, output_name="$ARGUMENTS[0]", metadata=_polars_metadata(df_one))
    yield dg.Output(df_two, output_name="$ARGUMENTS[1]", metadata=_polars_metadata(df_two))
```

### 3. Inline asset checks

Yield `AssetCheckResult` after the outputs, same as single assets:

```python
    yield dg.AssetCheckResult(
        check_name="no_null_pks",
        asset_key=dg.AssetKey("$ARGUMENTS[0]"),
        passed=df_one["pk_column"].null_count() == 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={"null_count": dg.MetadataValue.int(df_one["pk_column"].null_count())},
    )
    yield dg.AssetCheckResult(
        check_name="no_null_pks",
        asset_key=dg.AssetKey("$ARGUMENTS[1]"),
        passed=df_two["pk_column"].null_count() == 0,
        severity=dg.AssetCheckSeverity.ERROR,
        metadata={"null_count": dg.MetadataValue.int(df_two["pk_column"].null_count())},
    )
```

### 4. Subsettable multi-assets (optional)

If the outputs can be materialized independently, add `can_subset=True` and mark each spec as `skippable=True`. Then check which assets were selected:

```python
@dg.multi_asset(
    specs=[
        dg.AssetSpec("$ARGUMENTS[0]", skippable=True, ...),
        dg.AssetSpec("$ARGUMENTS[1]", skippable=True, ...),
    ],
    can_subset=True,
    ...
)
def <function_name>(context: dg.AssetExecutionContext, ...):
    selected = context.selected_asset_keys

    if dg.AssetKey("$ARGUMENTS[0]") in selected:
        yield dg.Output(df_one, output_name="$ARGUMENTS[0]", metadata=...)

    if dg.AssetKey("$ARGUMENTS[1]") in selected:
        yield dg.Output(df_two, output_name="$ARGUMENTS[1]", metadata=...)
```

Only use `can_subset=True` when the outputs are independently computable. If they share an expensive operation (single API call), keep `can_subset=False` (the default) so they always materialize together.

## After creating

1. Register in `etl_pipelines/definitions.py` — add the function to the `assets` list (both output assets are registered automatically)
2. If it belongs to the `ingestion` or `transformation` group, the daily schedule picks it up automatically
3. Run `make test` and `make check` to verify

## File placement

Same as single assets:
- Ingestion → `etl_pipelines/assets/ingestion.py` (or a new file in `assets/`)
- Transformation → `etl_pipelines/assets/transformation.py`
- New domain → `etl_pipelines/assets/<domain>.py`

## What NOT to do

- Do not use `@multi_asset` when each output comes from an independent operation — use separate `@asset` functions
- Do not use the older `outs={"name": AssetOut(...)}` dict — use `specs=[AssetSpec(...)]` which is the current API
- Do not use `return (df_one, df_two)` — use `yield dg.Output(df, output_name=...)` to attach metadata and emit checks
- Do not use standalone `@dg.asset_check` with multi-assets — use inline `check_specs` + `yield AssetCheckResult` (same Docker constraint as single assets)
- Do not forget `output_name` on each `dg.Output` — without it Dagster can't map the output to the correct asset
