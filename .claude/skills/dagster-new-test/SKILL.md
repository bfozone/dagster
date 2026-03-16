---
name: dagster-new-test
description: Scaffold tests for Dagster assets, resources, or schedules following project testing patterns.
argument-hint: <asset-or-resource-name> [asset|resource|schedule]
---

# Create tests for: `$ARGUMENTS[0]`

Type: `$ARGUMENTS[1]` (default: infer from the target)

## Project testing setup

- Tests live in `user-code/tests/`
- Run with `make test` (which does `cd user-code && uv run pytest -v`)
- Config in `pyproject.toml` under `[tool.pytest.ini_options]`
- Ruff lint rules allow `assert` and unused fixture args in `tests/**/*.py`

## Pattern 1: Asset integration test (materialize full pipeline)

This is the primary pattern used in this project. It materializes assets with real IO managers and checks outputs:

```python
"""Integration tests for <asset_name>."""

from __future__ import annotations

from pathlib import Path

import dagster as dg
import polars as pl
import pytest


@pytest.fixture
def _set_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path):
    """Set required environment variables for Dagster resource resolution."""
    monkeypatch.setenv("DAGSTER_PG_HOST", "localhost")
    monkeypatch.setenv("DAGSTER_PG_USERNAME", "dagster")
    monkeypatch.setenv("DAGSTER_PG_PASSWORD", "dagster")
    monkeypatch.setenv("DAGSTER_PG_DB", "dagster")
    monkeypatch.setenv("DAGSTER_IO_MANAGER_BASE_DIR", str(tmp_path / "io"))


@pytest.mark.usefixtures("_set_env")
def test_<asset_name>_materializes(tmp_path: Path) -> None:
    """The asset materializes successfully and writes expected output."""
    from etl_pipelines.definitions import defs

    result = dg.materialize(
        [*defs.assets],
        partition_key="2024-01-02",
        resources=defs.resources,
    )

    assert result.success
    # Verify parquet output exists
    assert (tmp_path / "io" / "<asset_name>" / "2024-01-02.parquet").exists()
    # Optionally read and verify contents
    df = pl.read_parquet(tmp_path / "io" / "<asset_name>" / "2024-01-02.parquet")
    assert len(df) > 0
    assert "expected_column" in df.columns
```

Key points per Dagster docs:
- `dg.materialize()` runs assets in-process with real IO managers
- Pass `partition_key` for partitioned assets
- Pass `resources=defs.resources` to use the same resource config as production
- `EnvVar` values resolve from the monkeypatched environment

## Pattern 2: Direct asset invocation (unit test)

Per Dagster docs, call the asset function directly with test inputs. Best for transformation assets that take DataFrames:

```python
import polars as pl
from etl_pipelines.assets.transformation import cleaned_orders


def test_cleaned_orders_filters_negative_amounts() -> None:
    """Negative and zero amounts are removed."""
    raw = pl.DataFrame({
        "order_id": [1, 2, 3],
        "customer_id": [101, 102, 103],
        "amount": [10.0, -5.0, 0.0],
        "order_date": ["2024-01-01"] * 3,
    })

    # Direct invocation — call the generator and collect outputs
    outputs = list(cleaned_orders(raw))
    df = next(o.value for o in outputs if isinstance(o, dg.Output))

    assert len(df) == 1
    assert df["amount"][0] == 10.0
```

For assets that need `context`, use `dg.build_asset_context()`:

```python
context = dg.build_asset_context(partition_key="2024-01-02")
outputs = list(my_asset(context, mock_resource))
```

## Pattern 3: Resource unit test

Test resource methods independently without Dagster infrastructure:

```python
from etl_pipelines.resources.database import DatabaseResource


def test_connection_string_url_encodes_credentials() -> None:
    """Reserved URI characters in credentials are percent-encoded."""
    resource = DatabaseResource(
        host="db.example.com",
        port=5432,
        username="svc@example.com",
        password="pa@ss:word",  # noqa: S106
        db_name="warehouse/reporting",
    )

    assert resource.connection_string == (
        "postgresql://svc%40example.com:pa%40ss%3Aword@"
        "db.example.com:5432/warehouse%2Freporting"
    )
```

Key points:
- Construct the resource directly with test values
- No need for `dg.EnvVar()` in tests — pass plain strings
- Test behavior (methods, properties), not just that fields exist
- Use `# noqa: S106` for test passwords to suppress bandit warnings

## Pattern 4: Asset check test

Inline checks are tested automatically when you `dg.materialize()` the asset. To verify check results specifically:

```python
@pytest.mark.usefixtures("_set_env")
def test_asset_checks_pass(tmp_path: Path) -> None:
    """All inline asset checks pass on valid data."""
    from etl_pipelines.definitions import defs

    result = dg.materialize(
        [*defs.assets],
        partition_key="2024-01-02",
        resources=defs.resources,
    )

    assert result.success
    # Check that all asset checks passed
    check_events = result.get_asset_check_evaluations()
    for check_eval in check_events:
        assert check_eval.passed, f"Check failed: {check_eval.check_name}"
```

## File naming and placement

| Target | Test file |
|---|---|
| `etl_pipelines/assets/ingestion.py` | `tests/test_ingestion.py` |
| `etl_pipelines/assets/transformation.py` | `tests/test_transformation.py` |
| `etl_pipelines/resources/database.py` | `tests/test_database_resource.py` |
| `etl_pipelines/definitions.py` | `tests/test_definitions.py` |
| Full pipeline integration | `tests/test_definitions.py` |

## What NOT to do

- Do not test assets by importing and calling `os.getenv()` — use `monkeypatch.setenv()` for env vars
- Do not use `importlib.reload()` — `dg.EnvVar()` resolves lazily so reloading is unnecessary
- Do not mock the IO manager unless testing IO manager logic itself — use real `PolarsParquetIOManager` with a `tmp_path`
- Do not test Dagster framework internals (scheduling mechanics, partition resolution) — test your business logic
- Do not skip the `# noqa: S106` comment on test passwords — ruff's bandit rules flag hardcoded passwords
