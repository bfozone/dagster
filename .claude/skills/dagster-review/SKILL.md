---
name: dagster-review
description: Review Dagster assets, resources, and configuration against project best practices. Use when reviewing code, creating PRs, or auditing pipeline quality.
argument-hint: [file-or-directory]
---

# Dagster Best Practices Review

Review the specified files (or all `etl_pipelines/` if none given) against these best practices. Report each finding as PASS, FAIL, or WARN with the specific file and line.

## Asset checklist

For every `@dg.asset`:

- [ ] Has `group_name`
- [ ] Has `kinds` with at least `"python"` and the source/tool type
- [ ] Has `partitions_def` (unless explicitly unpartitioned)
- [ ] Has `owners=["team:..."]`
- [ ] Has `tags={"domain": "..."}` for catalog filtering
- [ ] Has `metadata={"dagster/column_schema": TableSchema(...)}` with all columns documented
- [ ] Uses `yield dg.Output(df, metadata=...)` not `return df`
- [ ] Reports `dagster/row_count` in runtime metadata
- [ ] Has at least one inline check via `check_specs`
- [ ] Ingestion assets have `retry_policy` (they hit external systems)
- [ ] Ingestion assets inject resources via parameters, not direct imports
- [ ] No `os.getenv()` at module level for config — use `dg.EnvVar()` on resources

## Asset check checklist

- [ ] Checks are inline (`check_specs` + `yield AssetCheckResult`), NOT standalone `@dg.asset_check`
- [ ] Data integrity checks (null PKs, duplicates, post-cleaning invariants) are `blocking=True` + `severity=ERROR`
- [ ] Anomaly detection checks are `blocking=False` + `severity=WARN`
- [ ] Every check reports metadata explaining what was found

## Resource checklist

- [ ] Extends `dg.ConfigurableResource`
- [ ] Sensitive fields use `dg.EnvVar()` in Definitions, not `os.getenv()`
- [ ] Has default values for fields that rarely change (e.g., `port: int = 5432`)
- [ ] Encapsulates behavior (methods), not just config — if it only holds fields, it should have methods for the operations assets need
- [ ] `connection_string` properties URL-encode credentials with `urllib.parse.quote`

## IO Manager checklist

- [ ] `base_dir` uses `dg.EnvVar()`, not `os.getenv()` or hardcoded paths
- [ ] The env var is set in: `.env` (local dev), Dockerfile `ENV` (code-location), `dagster.yaml` `env_vars` (run containers)
- [ ] IO managers are appropriate for the use case (not used for SQL-first workflows or data that doesn't fit in memory)

## Schedule / Job checklist

- [ ] Jobs use `AssetSelection.groups(...)` to select assets
- [ ] `build_schedule_from_partitioned_job` used for partitioned schedules
- [ ] `partitions_def` not redundantly set on the job when all assets share the same partition definition

## Docker / Deployment checklist

- [ ] Every env var an asset or resource needs is listed in `dagster.yaml` `run_launcher.config.env_vars`
- [ ] `no_proxy` / `NO_PROXY` set on all services and run containers
- [ ] Run containers have the IO data volume mounted
- [ ] Non-root user with `chmod 775` for OpenShift compatibility
- [ ] `run_retries` enabled in `dagster.yaml` (protects against container crashes)
- [ ] `run_monitoring` enabled in `dagster.yaml` (detects zombie runs from crashed containers)
- [ ] Ingestion retry policies use `Backoff.EXPONENTIAL` + `Jitter.PLUS_MINUS` (prevents thundering herd on external systems)

## Definitions checklist

- [ ] Single `dg.Definitions(...)` in `definitions.py`
- [ ] All assets registered in `assets` list
- [ ] No `asset_checks` list — checks are inline via `check_specs`
- [ ] All resources wired with `dg.EnvVar()` for secrets

## Output format

```
## Review: <file>

| # | Check | Status | Detail |
|---|-------|--------|--------|
| 1 | owners set | PASS | team:data-eng |
| 2 | column_schema | FAIL | missing on raw_orders |
```

End with a summary count: X PASS, Y FAIL, Z WARN.
