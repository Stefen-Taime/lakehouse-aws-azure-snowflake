FROM python:3.11-slim

# Install system deps
RUN apt-get update && apt-get install -y --no-install-recommends \
    git \
    && rm -rf /var/lib/apt/lists/*

WORKDIR /opt/dagster/app

# Install Python dependencies
RUN pip install --no-cache-dir \
    dagster \
    dagster-webserver \
    dagster-dbt \
    dagster-aws \
    dagster-k8s \
    dbt-core \
    dbt-snowflake

# Copy dbt project
COPY dbt/vitrex /opt/dagster/app/dbt/vitrex

# Copy dagster code
COPY dagster/vitrex_pipeline /opt/dagster/app/dagster/vitrex_pipeline
COPY dagster/setup.py /opt/dagster/app/dagster/setup.py

# Install dagster user code package
RUN pip install --no-cache-dir -e /opt/dagster/app/dagster

# Install dbt deps
WORKDIR /opt/dagster/app/dbt/vitrex
RUN dbt deps --profiles-dir . 2>/dev/null || true

# Generate dbt manifest (needed by dagster-dbt at import time)
# Placeholder credentials — dbt parse only needs to read project structure, not connect
RUN SNOWFLAKE_ACCOUNT=placeholder SNOWFLAKE_USER=placeholder SNOWFLAKE_PASSWORD=placeholder \
    SNOWFLAKE_DATABASE=VITREX_POC_DEV SNOWFLAKE_WAREHOUSE=VITREX_WH_XS SNOWFLAKE_ROLE=SYSADMIN \
    dbt parse --profiles-dir . || true

WORKDIR /opt/dagster/app

# Dagster gRPC server
EXPOSE 3030

ENV DAGSTER_CURRENT_IMAGE=vitrex-dagster-user-code

CMD ["dagster", "api", "grpc", "-h", "0.0.0.0", "-p", "3030", "-m", "vitrex_pipeline.definitions"]
