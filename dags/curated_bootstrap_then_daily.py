# dags/weather_curated_pipeline.py
from __future__ import annotations
from datetime import datetime, timedelta

import os
import pendulum

from airflow import DAG
from airflow.operators.empty import EmptyOperator
from airflow.operators.python import BranchPythonOperator
from airflow.providers.amazon.aws.hooks.glue_catalog import GlueCatalogHook
from airflow.providers.amazon.aws.operators.athena import AthenaOperator

AWS_REGION     = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
ATHENA_BUCKET  = os.getenv("ATHENA_BUCKET")  # e.g. de-weather-athena-123
CURATED_BUCKET = os.getenv("CURATED_BUCKET") # e.g. de-weather-curated-123
DB_NAME        = "weather_db"
TABLE_NAME     = "curated_weather"

# Overwrite one date partition, then insert fresh rows
REPAIR_SQL = "MSCK REPAIR TABLE weather_db.curated_weather;"

default_args = {"retries": 1, "retry_delay": timedelta(minutes=3)}

def render_sql_template(file_name: str) -> str:
    sql_path = f"/opt/airflow/include/sql/{file_name}"
    with open(sql_path, "r") as f:
        sql = f.read()
    return sql

def ctas_sql() -> str:
    if not CURATED_BUCKET:
        raise RuntimeError("CURATED_BUCKET env var not set")
    sql = render_sql_template("01_ctas_weather_curated.sql")
    return sql.replace("<CURATED_BUCKET>", CURATED_BUCKET)

CTAS_SQL = render_sql_template("01_ctas_weather_curated.sql")
CTAS_SQL = ctas_sql()

INSERT_SQL = render_sql_template("insert_curated_weather.sql")

with DAG(
    dag_id="curated_bootstrap_then_daily",
    start_date=datetime(2025, 10, 1),
    schedule="0 7 * * *",  # daily; adjust as needed
    catchup=True,
    default_args=default_args,
    tags=["weather","athena","curated"],
) as dag:

    start = EmptyOperator(task_id="start")

    def choose_path(**_):
        hook = GlueCatalogHook(aws_conn_id="aws_default", region_name=AWS_REGION)
        try:
            hook.get_table(database_name=DB_NAME, table_name=TABLE_NAME)
            return "skip_bootstrap"
        except Exception:
            return "bootstrap_ctas"

    branch = BranchPythonOperator(
        task_id="branch_bootstrap_or_skip",
        python_callable=choose_path,
        provide_context=True,
    )

    # Run once (first time only): create empty curated table with correct schema/partitioning
    bootstrap_ctas = AthenaOperator(
        task_id="bootstrap_ctas",
        query=CTAS_SQL,
        database=DB_NAME,
        output_location=f"s3://{ATHENA_BUCKET}/results/",
        aws_conn_id="aws_default",
    )

    skip_bootstrap = EmptyOperator(task_id="skip_bootstrap")

    # Daily idempotent partition overwrite + insert for {{ ds }}
    athena_insert = AthenaOperator(
        task_id="athena_overwrite_and_insert_curated",
        query=INSERT_SQL,
        database=DB_NAME,
        output_location=f"s3://{ATHENA_BUCKET}/results/",
        aws_conn_id="aws_default",
    )

    # Optional: refresh partitions if you find they aren't auto-registered
    athena_repair = AthenaOperator(
        task_id="athena_msck_repair",
        query=REPAIR_SQL,
        database=DB_NAME,
        output_location=f"s3://{ATHENA_BUCKET}/results/",
        aws_conn_id="aws_default",
        trigger_rule="all_done",
    )

    end = EmptyOperator(task_id="end")

    # Flow
    start >> branch
    branch >> bootstrap_ctas >> athena_insert >> athena_repair >> end
    branch >> skip_bootstrap   >> athena_insert >> athena_repair >> end
