# dbt on DuckDB, using the dbt-snowflake-order-analytics project unchanged.
# The project arrives through the "dbt_project" build context set in docker-compose.yml.
FROM python:3.12-slim
RUN pip install --no-cache-dir "dbt-core~=1.12.0" "dbt-duckdb~=1.12.0" "duckdb==2.0.1"
WORKDIR /project
COPY --from=dbt_project . /project
COPY profiles.yml /root/.dbt/profiles.yml
COPY run.sh /usr/local/bin/run-dbt
ENV DBT_SEND_ANONYMOUS_USAGE_STATS=false
ENTRYPOINT ["run-dbt"]
