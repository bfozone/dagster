FROM python:3.14-slim AS builder

COPY --from=ghcr.io/astral-sh/uv:latest /uv /uvx /bin/

RUN --mount=type=cache,target=/root/.cache/uv \
    uv pip install --system \
    dagster==1.12.19 \
    dagster-graphql==1.12.19 \
    dagster-webserver==1.12.19 \
    dagster-postgres==0.28.19 \
    dagster-docker==0.28.19

FROM python:3.14-slim AS runtime

RUN apt-get update && \
    apt-get install -y --no-install-recommends curl && \
    rm -rf /var/lib/apt/lists/*

COPY --from=builder /usr/local/lib/python3.14/site-packages /usr/local/lib/python3.14/site-packages
COPY --from=builder /usr/local/bin/dagster* /usr/local/bin/

RUN groupadd -r dagster && \
    useradd -r -g dagster -d /opt/dagster -s /sbin/nologin dagster

ENV DAGSTER_HOME=/opt/dagster/dagster_home \
    PYTHONUNBUFFERED=1

RUN mkdir -p ${DAGSTER_HOME} && \
    chown -R dagster:dagster /opt/dagster && \
    chmod -R 775 /opt/dagster

COPY --chown=dagster:dagster dagster.yaml ${DAGSTER_HOME}/dagster.yaml
COPY --chown=dagster:dagster workspace.yaml ${DAGSTER_HOME}/workspace.yaml

WORKDIR ${DAGSTER_HOME}

USER dagster

EXPOSE 3000
