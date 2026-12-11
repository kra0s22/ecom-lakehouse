# Airflow image (LocalExecutor) with the project dependencies.
#
# IMPORTANT: Airflow only ORCHESTRATES. Heavy Spark tasks run in the dedicated
# `spark` container (via `docker exec`, using the mounted socket), NOT inside
# this container: running Spark here starves the scheduler/webserver JVM.
FROM apache/airflow:2.10.5-python3.11

# Docker CLI (to launch tasks in the `spark` container).
USER root
RUN curl -fsSL https://download.docker.com/linux/static/stable/x86_64/docker-27.3.1.tgz -o /tmp/docker.tgz \
    && tar -xzf /tmp/docker.tgz -C /tmp \
    && mv /tmp/docker/docker /usr/local/bin/docker \
    && chmod +x /usr/local/bin/docker \
    && rm -rf /tmp/docker /tmp/docker.tgz

USER airflow
RUN pip install --no-cache-dir \
    boto3 \
    requests \
    python-dotenv \
    tenacity \
    dbt-duckdb \
    streamlit \
    kafka-python
