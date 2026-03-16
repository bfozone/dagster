FROM python:3.14-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

ENV UV_PROJECT_ENVIRONMENT=/opt/dagster/app/.venv

WORKDIR /build

COPY pyproject.toml uv.lock /build/

RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable --no-install-project

COPY etl_pipelines/ /build/etl_pipelines/

RUN --mount=type=cache,target=/root/.cache/uv \
    uv sync --frozen --no-dev --no-editable

FROM python:3.14-slim AS runtime

RUN groupadd -r dagster && \
    useradd -r -g dagster -d /opt/dagster -s /sbin/nologin dagster

RUN mkdir -p /opt/dagster/app /opt/dagster/io && \
    chown -R dagster:dagster /opt/dagster && \
    chmod -R 775 /opt/dagster

WORKDIR /opt/dagster/app

COPY --from=builder --chown=dagster:dagster /opt/dagster/app/.venv /opt/dagster/app/.venv

COPY --chown=dagster:dagster container_entrypoint.py /opt/dagster/app/container_entrypoint.py
COPY --chown=dagster:dagster etl_pipelines/ /opt/dagster/app/etl_pipelines/

ENV PATH="/opt/dagster/app/.venv/bin:$PATH" \
    DAGSTER_IO_MANAGER_BASE_DIR=/opt/dagster/io \
    PYTHONUNBUFFERED=1

EXPOSE 4000

HEALTHCHECK --interval=15s --timeout=10s --start-period=30s --retries=5 \
    CMD ["dagster", "api", "grpc-health-check", "-p", "4000"]

ENTRYPOINT ["python", "/opt/dagster/app/container_entrypoint.py"]
CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "4000", "-m", "etl_pipelines.definitions"]
