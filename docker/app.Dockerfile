# One image for the probes simulator, the edge gateway and Dagster (webserver, daemon, runs).
FROM astral/uv:0.13.7@sha256:96f40d3904aad8d0bd010539001d36c8e2188b981e1334471a90c4a1d93bb490 AS uv

FROM python:3.12.15-slim-trixie@sha256:a0f57064cbdcd6285fa45f51237ab0b35ea8ebaed06a1f5973e89e19dfb86704
COPY --from=uv /uv /usr/local/bin/uv
ENV UV_COMPILE_BYTECODE=1 UV_LINK_MODE=copy UV_PROJECT_ENVIRONMENT=/opt/venv PATH=/opt/venv/bin:$PATH \
    PYTHONUNBUFFERED=1 DAGSTER_HOME=/opt/dagster DBT_PROJECT_DIR=/app/dbt MODEL_DIR=/data/models
WORKDIR /app

COPY pyproject.toml uv.lock README.md ./
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-install-project --no-dev --extra orchestration

COPY src ./src
COPY dagster_farm ./dagster_farm
COPY dbt ./dbt
COPY docker/dagster /opt/dagster
RUN --mount=type=cache,target=/root/.cache/uv uv sync --frozen --no-dev --extra orchestration \
 # dagster-dbt loads the dbt manifest at import time: parse once at build (no database needed)
 && cd dbt && dbt parse --profiles-dir . --quiet \
 && useradd --system --uid 10001 --home /app app \
 && mkdir -p /data/models && chown -R app /app /opt/dagster /data
USER app
CMD ["farm", "--help"]
