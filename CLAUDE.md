# Dagster ETL Platform

Production Dagster deployment on Docker Compose with isolated run execution via DockerRunLauncher.

## Quick reference

```bash
make up          # Build images and start all services
make down        # Stop all services
make dev         # Run Dagster dev server locally (loads .env)
make test        # Run pytest
make check       # Run ruff lint + basedpyright + format check
make logs        # Tail all logs (make logs SVC=dagster-daemon for one)
make shell       # Shell into code-location container
```

## Project structure

```text
system/                          # Webserver + daemon image
  dagster.yaml                   # Instance config (storage, run launcher, coordinator)
  workspace.yaml                 # Code location pointer (gRPC on port 4000)
user-code/                       # Code location + run container image
  etl_pipelines/
    definitions.py               # Single Definitions entry point — all assets, schedules, resources
    assets/ingestion.py          # Raw data extraction (daily partitioned, retry policy)
    assets/transformation.py     # Cleaning and aggregation
    resources/database.py        # DatabaseResource (ConfigurableResource)
    schedules/daily.py           # Daily ETL schedule (06:00 UTC)
  tests/                         # pytest tests
```

## Code conventions

### Assets

- Every asset MUST have: `group_name`, `kinds`, `partitions_def`, `owners`, `tags`, `metadata` with `dagster/column_schema`
- Use `yield dg.Output(df, metadata=...)` not `return df`
- Report `dagster/row_count` via `_polars_metadata()` helper from `ingestion.py`
- Ingestion assets get `retry_policy=RetryPolicy(max_retries=3, delay=10)`
- Inject resources as function parameters, never use `os.getenv()` in assets

### Asset checks

- ALWAYS use inline checks: `check_specs` on `@dg.asset` + `yield dg.AssetCheckResult`
- NEVER use standalone `@dg.asset_check` — it fails with partitioned assets in Docker run containers
- `blocking=True` + `severity=ERROR` for data integrity (null PKs, duplicates)
- `blocking=False` + `severity=WARN` for anomaly detection

### Resources

- Extend `dg.ConfigurableResource`
- Use `dg.EnvVar()` in Definitions for all config, never `os.getenv()` at module level
- Give fields sensible defaults (e.g., `port: int = 5432`)
- URL-encode credentials in connection strings with `urllib.parse.quote(value, safe="")`

### Environment variables

Adding a new env var requires updating ALL of these locations:

1. `.env.example` (and local `.env`)
2. `docker-compose.yml` → code-location `environment:`
3. `system/dagster.yaml` → `run_launcher.config.env_vars`
4. `user-code/Dockerfile` `ENV` (only for path defaults)

Run containers do NOT inherit ENV from the Dockerfile. Missing from `dagster.yaml` = `DagsterInvalidConfigError` at runtime.

## Tech stack

- Python 3.14, Dagster 1.12.x, Polars 1.x, PostgreSQL 16
- uv for dependency management (`--frozen` in Docker)
- ruff for linting/formatting, basedpyright for type checking
- PolarsParquetIOManager for asset serialization

## Testing

- `make test` runs `cd user-code && uv run pytest -v`
- Use `monkeypatch.setenv()` for env vars, not `os.environ`
- Use `dg.materialize()` with `partition_key` and `resources=defs.resources` for integration tests
- Use `tmp_path` for IO manager base dir
- No `importlib.reload()` needed — `dg.EnvVar()` resolves lazily

## Docker deployment

- Two images: `dagster-system` (webserver/daemon) and `dagster-user-code` (code-location/runs)
- `no_proxy`/`NO_PROXY` set on all services and run containers (corporate proxy)
- Non-root containers with `chmod 775` for OpenShift compatibility
- `container_entrypoint.py` runs as root to fix volume permissions, then drops to dagster user

## Skills available

Use `/dagster-*` skills for scaffolding and review:

- `/dagster-new-asset` `/dagster-new-resource` `/dagster-new-schedule` `/dagster-new-test`
- `/dagster-add-env-var` `/dagster-review` `/dagster-troubleshoot`
