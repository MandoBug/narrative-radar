FROM python:3.14-slim
WORKDIR /dbt
RUN pip install --no-cache-dir dbt-core==1.12.8 dbt-postgres==1.11.0
COPY . .

# This user cannot write next to the code, so dbt keeps its notes in /tmp.
ENV DBT_PROFILES_DIR=/dbt DBT_TARGET_PATH=/tmp/target DBT_LOG_PATH=/tmp/logs
USER nobody
ENTRYPOINT ["dbt"]
