"""Integration tests for Dagster definitions."""

from __future__ import annotations

from pathlib import Path

import dagster as dg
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
def test_local_materialization_writes_partitioned_parquet(
    tmp_path: Path,
) -> None:
    """The default Dagster definitions can materialize assets locally."""
    from etl_pipelines.definitions import defs

    result = dg.materialize(
        [*defs.assets],
        partition_key="2024-01-02",
        resources=defs.resources,
    )

    assert result.success
    assert (tmp_path / "io" / "raw_orders" / "2024-01-02.parquet").exists()
    assert (tmp_path / "io" / "raw_customers" / "2024-01-02.parquet").exists()
    assert (tmp_path / "io" / "cleaned_orders" / "2024-01-02.parquet").exists()
    assert (tmp_path / "io" / "customer_summary" / "2024-01-02.parquet").exists()
