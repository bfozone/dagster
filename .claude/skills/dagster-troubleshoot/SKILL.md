---
name: dagster-troubleshoot
description: Diagnose common Dagster deployment errors. Use when pasting error messages or logs from Dagster webserver, daemon, or run containers.
argument-hint: [error-message-or-description]
---

# Dagster Troubleshooting Guide

Match the error against these known patterns. If $ARGUMENTS is provided, start by identifying which pattern matches.

## Error patterns

### 1. `DagsterInvalidConfigError: You have attempted to fetch the environment variable "..." which is not set`

**Cause**: A `dg.EnvVar("VAR_NAME")` is used in a resource or IO manager, but the environment variable is not available in the process resolving it.

**Where it happens**:
- **In run containers** (most common): The variable is missing from `system/dagster.yaml` → `run_launcher.config.env_vars`. Run containers do NOT inherit `ENV` from the Dockerfile or variables from the code-location container.
- **In code-location**: The variable is missing from `docker-compose.yml` → `dagster-code-location` → `environment`.
- **In local dev**: The variable is missing from `.env` (loaded by `make dev`).

**Fix**: Use `/dagster-add-env-var VAR_NAME` to add it to all required locations.

### 2. `DagsterExecutionLoadInputError: FileNotFoundError: .../asset_name/partition.parquet`

**Cause**: An asset check or downstream asset tries to load data via the IO manager, but the parquet file doesn't exist.

**Common scenarios**:
- **Standalone `@dg.asset_check`** loading partitioned data from IO manager in a Docker run container — the check runs as a separate step and can't access the file.
- **First run ever** for a partition — upstream asset hasn't been materialized yet.
- **Volume not mounted** on run container — check `dagster.yaml` `container_kwargs.volumes`.

**Fix**: Use inline checks (`check_specs` + `yield AssetCheckResult`) instead of standalone `@dg.asset_check`. Inline checks run in the same step as the asset and have direct DataFrame access.

### 3. `DagsterUserCodeUnreachableError: Could not reach user code server. gRPC Error code: UNAVAILABLE`

**Cause**: The webserver or daemon can't connect to the code-location gRPC server on port 4000.

**Common scenarios**:
- **During restart**: Normal. The code-location container is restarting and the gRPC server is temporarily down. Look for `LOCATION_UPDATED` event in logs to confirm recovery.
- **Persistent**: The code-location container failed to start. Check `docker compose logs dagster-code-location` for Python import errors or missing dependencies.
- **After code change**: A syntax error or import error in user code prevents the gRPC server from loading definitions.

**Fix**: If transient (during `make up`), wait — the webserver/daemon auto-reconnect when the code-location comes back. If persistent, check code-location logs for the root cause.

### 4. `QueuePool limit of size 1 overflow 20 reached, connection timed out`

**Cause**: The webserver's SQLAlchemy connection pool to PostgreSQL is exhausted.

**Common scenarios**:
- **During restart**: Burst of requests when code-location reconnects. Self-resolving — Dagster retries automatically.
- **Persistent**: PostgreSQL is overloaded or too many concurrent runs.

**Fix**: If transient, ignore. If persistent, consider increasing PostgreSQL `max_connections` or adding connection pool params to `dagster.yaml` storage config.

### 5. `DEADLINE_EXCEEDED` / `User code server request timed out`

**Cause**: A gRPC request to the code-location took longer than the timeout (typically 2s for health checks).

**Common scenarios**:
- **During restart**: The code-location is loading definitions (importing modules, resolving resources). Normal for first load.
- **Large codebase**: Too many assets/resources causes slow definition loading.

**Fix**: If transient during restart, ignore. If persistent, check if module imports are slow (e.g., importing heavy libraries at module level).

### 6. `dagster._core.errors.DagsterRunNotFoundError` in run containers

**Cause**: The run container can't find its run record in PostgreSQL.

**Common scenarios**:
- **Wrong database**: Run container has different `DAGSTER_PG_*` values than the daemon.
- **Database reset**: `make clean` was run between queuing and executing the run.

**Fix**: Verify all `DAGSTER_PG_*` env vars match across daemon, webserver, and `dagster.yaml` `env_vars`.

### 7. Run container starts but immediately exits

**Cause**: The entrypoint or command fails before Dagster can report status.

**Debug steps**:
1. Check if the image exists: `docker images | grep dagster-user-code`
2. Run the container manually: `docker run --rm dagster-user-code:latest python -c "import etl_pipelines.definitions"`
3. Check entrypoint: If using `container_entrypoint.py`, verify it can find the dagster user and the IO directory exists
4. Check volume mounts: Ensure `dagster-io-data` volume exists (`docker volume ls`)

### 8. Assets materialize but data isn't visible across runs

**Cause**: Docker named volume mismatch. Docker Compose prefixes volume names with the project name (e.g., `dagster_dagster-io-data`), but `dagster.yaml` references `dagster-io-data`.

**Fix**: Use `docker volume ls` to find the actual volume name. Update `dagster.yaml` `container_kwargs.volumes` to match, OR set a fixed network name in `docker-compose.yml` (as this project does with `name: dagster-network`).

## General debugging steps

1. **Check all service health**: `make ps`
2. **Tail specific service**: `make logs SVC=dagster-code-location`
3. **Shell into code-location**: `make shell` then test imports manually
4. **Check run container env**: Add `env` to the run command temporarily to dump all variables
5. **Inspect failed runs**: In the Dagster UI, click the failed run → view step logs → expand the error
