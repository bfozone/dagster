---
name: dagster-new-resource
description: Scaffold a new Dagster ConfigurableResource for an external service. Use when adding a new database, API client, or external system connection.
argument-hint: <resource-name>
---

# Create a new Dagster resource

Create a new `ConfigurableResource` named `$ARGUMENTS`.

## Required structure

```python
"""<Service> resource for connecting to <external system>."""

import dagster as dg


class <Name>Resource(dg.ConfigurableResource):
    """Configurable <service> connection resource.

    Attributes:
        host: Service hostname.
        ...
    """

    host: str
    port: int = <default>
    username: str
    password: str

    # Encapsulate behavior — don't just hold config
    def query(self, sql: str) -> ...:
        """Execute a query against the service."""
        ...

    @property
    def connection_string(self) -> str:
        """Build a connection URI with URL-encoded credentials."""
        from urllib.parse import quote
        encoded_user = quote(self.username, safe="")
        encoded_pass = quote(self.password, safe="")
        return f"<scheme>://{encoded_user}:{encoded_pass}@{self.host}:{self.port}/..."
```

## Best practices

### Configuration
- Give fields sensible defaults for values that rarely change (ports, timeouts)
- Sensitive fields (`password`, `api_key`) will use `dg.EnvVar()` when wired in Definitions — the resource class itself uses plain `str`
- For integer fields without defaults, use `dg.EnvVar.int("VAR_NAME")` in Definitions (e.g., `port=dg.EnvVar.int("SERVICE_PORT")`)
- Do NOT use `os.getenv()` inside the resource class

### Behavior
- Resources must encapsulate the interaction, not just hold config
- Provide methods for operations assets need: `query()`, `read()`, `write()`, `fetch()`
- Handle connection lifecycle (open/close) within the resource
- URL-encode credentials in connection strings using `urllib.parse.quote(value, safe="")`

### Security
- Never log passwords or full connection strings
- Use `@property` for connection strings so they're computed on access, not stored

## After creating the resource

1. Place in `etl_pipelines/resources/<name>.py`
2. Wire in `etl_pipelines/definitions.py`:

```python
from etl_pipelines.resources.<name> import <Name>Resource

defs = dg.Definitions(
    ...
    resources={
        ...,
        "<key>": <Name>Resource(
            host=dg.EnvVar("<SERVICE>_HOST"),
            username=dg.EnvVar("<SERVICE>_USERNAME"),
            password=dg.EnvVar("<SERVICE>_PASSWORD"),
        ),
    },
)
```

3. Add env vars to:
   - `.env.example` (local dev defaults)
   - `dagster.yaml` `run_launcher.config.env_vars` (for run containers)
   - Docker Compose `environment:` section (for code-location container)
4. Add a unit test in `tests/test_<name>_resource.py`
5. Run `make test` and `make check`

## What NOT to do

- Do not create a resource that only holds config fields with no methods — that's a dataclass, not a resource
- Do not import credentials from env vars inside the resource — use `dg.EnvVar()` in Definitions
- Do not forget to add the env var to `dagster.yaml` `env_vars` — run containers won't have it otherwise
