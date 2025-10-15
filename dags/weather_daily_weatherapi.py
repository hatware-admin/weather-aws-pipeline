# dags/weather_daily_weatherapi.py
from __future__ import annotations
import json
import os
from datetime import datetime, timedelta

import yaml
import requests
import pendulum

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.empty import EmptyOperator

from airflow.providers.amazon.aws.hooks.base_aws import AwsBaseHook
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator

# --- Config via env ---
AWS_REGION     = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
RAW_BUCKET     = os.getenv("RAW_BUCKET")
GLUE_DB        = os.getenv("GLUE_DB", "weather_db")
GLUE_ROLE_ARN  = os.getenv("GLUE_ROLE_ARN")
CRAWLER_NAME   = os.getenv("GLUE_CRAWLER_NAME", "weather-bronze-crawler")
CITIES_FILE    = os.getenv("CITIES_FILE", "/opt/airflow/include/cities.yml")

# Weather API (swap to your provider if needed)
WEATHERAPI_KEY = os.getenv("WEATHERAPI_KEY")
WEATHER_URL    = "https://api.weatherapi.com/v1/forecast.json"

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=3),
}

def _load_cities() -> list[dict]:
    if os.path.exists(CITIES_FILE):
        with open(CITIES_FILE) as f:
            return yaml.safe_load(f)
    # Fallback sample
    return [
        {"name": "Los_Angeles", "lat": 34.0522, "lon": -118.2437},
        {"name": "Toronto", "lat": 43.6532, "lon": -79.3832},
        {"name": "London", "lat": 51.5074, "lon": -0.1278},
    ]

def extract_to_s3_weatherapi(execution_date: str, **_):
    """
    Calls WeatherAPI for each city and writes JSON to RAW S3:
    s3://<RAW_BUCKET>/weather/raw/date=YYYY-MM-DD/city=<City>/raw_<timestamp>.json
    """
    assert RAW_BUCKET, "RAW_BUCKET env var is required"
    assert WEATHERAPI_KEY, "WEATHERAPI_KEY env var is required"

    # Build AWS session for S3Hook to use (aws_default or env/profile)
    s3_hook = S3Hook(aws_conn_id="aws_default")
    cities = _load_cities()

    ds = execution_date[:10]  # 'YYYY-MM-DD'
    for c in cities:
        q = {"key": WEATHERAPI_KEY, "q": f"{c['lat']},{c['lon']}", "days": 2, "aqi": "no", "alerts": "no"}
        r = requests.get(WEATHER_URL, params=q, timeout=30)
        r.raise_for_status()
        payload = r.json()
        key = f"weather/raw/date={ds}/city={c['name']}/raw_{ds}.json"
        # S3Hook has load_string to put simple text content
        s3_hook.load_string(
            string_data=json.dumps(payload),
            key=key,
            bucket_name=RAW_BUCKET,
            replace=True,
        )

with DAG(
    dag_id="weather_daily_weatherapi",
    start_date=datetime(2025, 10, 1),
    schedule="0 6 * * *",  # run ingestion earlier; curated DAG can wait on it
    catchup=True,
    default_args=default_args,
    tags=["weather", "ingest", "raw", "glue"],
) as dag:

    t_extract = PythonOperator(
        task_id="extract_to_s3_weatherapi",
        python_callable=extract_to_s3_weatherapi,
        op_kwargs={"execution_date": "{{ ds }}"},
    )

    # IMPORTANT: Crawl RAW, not curated
    t_crawl_bronze = GlueCrawlerOperator(
        task_id="glue_crawl_bronze",
        config={
            "Name": CRAWLER_NAME,
            "Role": GLUE_ROLE_ARN,
            "DatabaseName": GLUE_DB,
            "Targets": {"S3Targets": [{"Path": f"s3://{RAW_BUCKET}/weather/raw/"}]},
            # optional, safer schema changes:
            "SchemaChangePolicy": {"UpdateBehavior": "LOG", "DeleteBehavior": "LOG"},
        },
        wait_for_completion=True,
        aws_conn_id="aws_default",
        region_name=AWS_REGION,
    )

    ingestion_done = EmptyOperator(task_id="ingestion_done")

    t_extract >> t_crawl_bronze >> ingestion_done