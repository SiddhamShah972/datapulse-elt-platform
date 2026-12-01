# ---- DataPulse ELT platform image -----------------------------------------
FROM python:3.12-slim AS base

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1 \
    PIP_NO_CACHE_DIR=1 \
    DP_CONFIG=/app/config/pipeline.yml

WORKDIR /app

COPY pyproject.toml README.md ./
COPY datapulse ./datapulse
COPY mock_api ./mock_api
RUN pip install ".[s3]"

COPY config ./config
COPY sql ./sql
COPY data/landing ./data/landing

# run as an unprivileged user
RUN useradd --create-home --uid 1000 datapulse && mkdir -p /app/data && chown -R datapulse /app
USER datapulse

ENTRYPOINT ["datapulse"]
CMD ["run"]
