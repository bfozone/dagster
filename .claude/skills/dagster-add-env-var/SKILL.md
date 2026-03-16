---
name: dagster-add-env-var
description: Add a new environment variable across all required locations for Dagster Docker deployment. Prevents the common footgun of forgetting a location and getting runtime errors in run containers.
argument-hint: <VAR_NAME> [default-value]
---

# Add environment variable: `$ARGUMENTS[0]`

When adding a new environment variable to this Dagster deployment, it MUST be added to ALL of the following locations. Missing any one causes runtime errors — most commonly `DagsterInvalidConfigError` in run containers.

## Checklist — update every location

### 1. `.env.example` (and your local `.env`)

Add with a sensible default or placeholder:

```
$ARGUMENTS[0]=$ARGUMENTS[1]
```

This is loaded by `make dev` via `set -a && . ./.env && set +a`.

### 2. `docker-compose.yml` → code-location service `environment:`

The code-location container needs the variable for gRPC server startup and `dg.EnvVar()` resolution:

```yaml
dagster-code-location:
  environment:
    $ARGUMENTS[0]: ${$ARGUMENTS[0]}
```

### 3. `system/dagster.yaml` → `run_launcher.config.env_vars`

This is the most commonly forgotten location. Run containers launched by `DockerRunLauncher` do NOT inherit environment variables from the Dockerfile `ENV` or from the code-location container. They ONLY receive variables explicitly listed here.

Two formats:
- `$ARGUMENTS[0]` — passes through the value from the daemon's environment
- `"$ARGUMENTS[0]=hardcoded-value"` — sets a fixed value (use for paths that differ between code-location and run containers)

```yaml
run_launcher:
  config:
    env_vars:
      - $ARGUMENTS[0]
```

### 4. `user-code/Dockerfile` (if needed as build-time default)

Only add an `ENV` directive if the variable needs a default baked into the image (e.g., file paths). For secrets, do NOT bake them — use `dagster.yaml` `env_vars` instead.

```dockerfile
ENV $ARGUMENTS[0]=$ARGUMENTS[1]
```

### 5. `docker-compose.yml` → webserver and daemon `environment:` (if they need it)

Only needed if the webserver or daemon process itself uses the variable (not common — most variables are for user code only).

## How `dg.EnvVar()` resolution works

`EnvVar` resolves in the process that constructs the resource, not at a single fixed point:
- **Code-location process**: resolves when the gRPC server constructs `Definitions` at startup (needs the var in its container environment)
- **Run containers**: resolves at step execution time when the resource is initialized (needs the var via `dagster.yaml` `env_vars`)
- `os.getenv()` resolves at Python import time — avoid this for Dagster config

## After adding

1. Copy `.env.example` updates to your local `.env`
2. Run `make up` to rebuild and restart
3. Verify with `make shell` then `echo $<VAR_NAME>` inside the code-location container
4. Trigger a test run and check run container logs for resolution errors

## Common errors when a location is missed

| Missing from | Error |
|---|---|
| `dagster.yaml` `env_vars` | `DagsterInvalidConfigError: You have attempted to fetch the environment variable "..." which is not set` in run container |
| `docker-compose.yml` code-location | `EnvVar` resolution fails at gRPC server startup, code location shows as `LOCATION_ERROR` |
| `.env` | `make dev` fails locally with the same `EnvVar` error |
