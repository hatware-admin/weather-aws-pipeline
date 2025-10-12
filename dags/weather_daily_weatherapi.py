from __future__ import annotations
from datetime import datetime, timedelta
import os, json, yaml, requests, time

import boto3
from requests.adapters import HTTPAdapter, Retry
from airflow import DAG
from airflow.providers.amazon.aws.hooks.s3 import S3Hook
from airflow.operators.python import PythonOperator
from airflow.providers.amazon.aws.operators.athena import AthenaOperator
from airflow.providers.amazon.aws.operators.glue_crawler import GlueCrawlerOperator

AWS_REGION = os.getenv("AWS_REGION", os.getenv("AWS_DEFAULT_REGION", "us-east-1"))
RAW_BUCKET = os.getenv("RAW_BUCKET")
CURATED_BUCKET = os.getenv("CURATED_BUCKET")
ATHENA_BUCKET = os.getenv("ATHENA_BUCKET")
SNS_ARN = os.getenv("SNS_ARN")
WEATHERAPI_KEY = os.getenv("WEATHERAPI_KEY")
BASE_URL = "https://api.weatherapi.com/v1/history.json"

# s3 = boto3.client("s3", region_name=AWS_REGION)
sns = boto3.client("sns", region_name=AWS_REGION)
s3 = S3Hook(aws_conn_id="aws_default", region_name=AWS_REGION).get_conn()
    
def on_failure_callback(context):
    try:
        msg = f"[FAIL] DAG={context['dag'].dag_id} TASK={context['task_instance'].task_id} at {context['ts']}"
        if SNS_ARN:
            sns.publish(TopicArn=SNS_ARN, Message=msg, Subject="Weather DAG Failure")
    except Exception as e:
        print("SNS publish failed:", e)

def _session():
    sess = requests.Session()
    r = Retry(total=3, backoff_factor=1.5, status_forcelist=[429,500,502,503,504])
    sess.mount("https://", HTTPAdapter(max_retries=r))
    return sess

def load_cities():
    # Primary: env var CITIES_JSON='[{"name":"LA","lat":...,"lon":...}]'
    cj = os.getenv("CITIES_JSON")
    if cj:
        try:
            return json.loads(cj)
        except Exception as e:
            raise RuntimeError(f"Invalid CITIES_JSON env: {e}")

    # Fallback: file in include/
    path = "/opt/airflow/include/cities.yml"
    if not os.path.exists(path):
        raise FileNotFoundError(f"cities file not found at {path} (mount include/ in compose)")

    with open(path, "r") as f:
        return yaml.safe_load(f)


def s3_key(city: str, d: str, immutable=False):
    if immutable:
        ts = datetime.utcnow().strftime("%Y%m%d%H%M%S")
        return f"weather/raw/date={d}/city={city}/ingestion_ts={ts}/raw.json"
    return f"weather/raw/date={d}/city={city}/raw_{d}.json"

def fetch_and_store_raw(ds: str, immutable=False):
    if not RAW_BUCKET:
        raise RuntimeError("RAW_BUCKET env var not set")
    if not WEATHERAPI_KEY:
        raise RuntimeError("WEATHERAPI_KEY env var not set")

    cities = load_cities()
    sess = _session()

    for c in cities:
        url = f"{BASE_URL}?key={WEATHERAPI_KEY}&q={c['lat']},{c['lon']}&dt={ds}"
        resp = sess.get(url, timeout=30)
        resp.raise_for_status()
        body = resp.json()

        # validation: must have hourly array
        hours = (((body or {}).get("forecast") or {}).get("forecastday") or [{}])[0].get("hour") or []
        if not hours:
            raise ValueError(f"No hourly data for {c['name']} on {ds}")

        key = s3_key(c['name'], ds, immutable=immutable)
        s3.put_object(
            Bucket=RAW_BUCKET,
            Key=key,
            Body=json.dumps(body).encode("utf-8"),
            Metadata={
                "source": "weatherapi.com",
                "city": c["name"],
                "ingestion_date": datetime.utcnow().strftime("%Y-%m-%d"),
                "schema_ver": "v1"
            }
        )
        print("PUT", key)
        time.sleep(0.2)

def render_sql_template():
    sql_path = "/opt/airflow/include/sql/01_ctas_weather_curated.sql"
    with open(sql_path, "r") as f:
        sql = f.read()
    if not CURATED_BUCKET:
        raise RuntimeError("CURATED_BUCKET env var not set")
    return sql.replace("<CURATED_BUCKET>", CURATED_BUCKET)

def validate_today_rowcount():
    if not ATHENA_BUCKET:
        raise RuntimeError("ATHENA_BUCKET env var not set")
    ath = boto3.client("athena", region_name=AWS_REGION)
    q = "SELECT COUNT(*) AS c FROM weather_db.bronze_curated WHERE cast (date AS DATE) = current_date"
    res = ath.start_query_execution(
        QueryString=q,
        QueryExecutionContext={"Database":"weather_db"},
        ResultConfiguration={"OutputLocation": f"s3://{ATHENA_BUCKET}/results/"}
    )
    qid = res["QueryExecutionId"]
    state = "RUNNING"
    while state in ("RUNNING","QUEUED"):
        import time as _t; _t.sleep(2)
        state = ath.get_query_execution(QueryExecutionId=qid)["QueryExecution"]["Status"]["State"]
    if state != "SUCCEEDED":
        raise RuntimeError(f"Athena validation failed with state={state}")
    rows = ath.get_query_results(QueryExecutionId=qid)["ResultSet"]["Rows"]
    cnt = int(rows[1]["Data"][0]["VarCharValue"]) if len(rows) > 1 else 0
    if cnt == 0:
        raise AssertionError("Validation failed: No curated rows for today")
    print("Validation OK, rowcount =", cnt)

default_args = {
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
    "on_failure_callback": on_failure_callback
}

GLUE_CRAWLER_CONFIG = {
    "Name": "weather-bronze-crawler",
    "Role": "arn:aws:iam::237871399966:role/AWSGlueServiceRoleWeather",  # ← replace with your real ARN
    "DatabaseName": "weather_db",
    "Targets": {
        "S3Targets": [
            {"Path": "s3://de-weather-raw-123/weather/raw/"}
        ]
    },
    "TablePrefix": "bronze_",
}


with DAG(
    "weather_daily_weatherapi",
    start_date=datetime(2025, 10, 1),
    schedule="0 7 * * *",
    catchup=True,
    max_active_runs=1,
    default_args=default_args,
    tags=["weather","aws","weatherapi"]
) as dag:

    t_extract = PythonOperator(
        task_id="extract_to_s3_weatherapi",
        python_callable=lambda ds, **_: fetch_and_store_raw(ds, immutable=False),
    )

    t_crawl_bronze = GlueCrawlerOperator(
        task_id="glue_crawl_bronze",
        config=GLUE_CRAWLER_CONFIG,
        wait_for_completion=True,
    )

    t_ctas_curated = AthenaOperator(
        task_id="athena_ctas_curated",
        query=render_sql_template(),
        database="weather_db",
        output_location=f"s3://{ATHENA_BUCKET}/results/"
    )

    t_validate = PythonOperator(
        task_id="validate_today",
        python_callable=validate_today_rowcount,
    )

    t_extract >> t_crawl_bronze >> t_ctas_curated >> t_validate
