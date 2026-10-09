FROM python:3.12-slim
# Pinned together: an unpinned install can pick a dbt-core that this adapter does not support yet.
RUN pip install --no-cache-dir dbt-core==1.11.12 dbt-clickhouse==1.10.1
