
from datetime import datetime, timedelta
import os

from airflow import DAG
from airflow.operators.python import PythonOperator

from utils.extract import fetch_api_data
from utils.transform import transform_to_kpis
from utils.loaders import upload_to_s3, load_csv_to_postgres

default_args = {
    "owner": "airflow",
    "depends_on_past": False,
    "email_on_failure": False,
    "email_on_retry": False,
    "retries": 1,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="daily_etl_to_s3_and_db",
    default_args=default_args,
    start_date=datetime(2024, 1, 1),
    schedule_interval="@daily",
    catchup=False,
    doc_md="""
### Orchestrated daily ETL
- Extract JSON via API
- Transform in Python to KPIs
- Load to S3 (MinIO) and Postgres
- Use the resulting CSV for a Power BI dashboard
""",
) as dag:

    def _extract(ti, **context):
        filepath = fetch_api_data(context['ds'])
        ti.xcom_push(key='raw_path', value=filepath)

    def _transform(ti, **context):
        raw_path = ti.xcom_pull(task_ids='extract', key='raw_path')
        csv_path = transform_to_kpis(raw_path)
        ti.xcom_push(key='csv_path', value=csv_path)

    def _load_s3(ti, **context):
        csv_path = ti.xcom_pull(task_ids='transform', key='csv_path')
        key = f"kpis/{os.path.basename(csv_path)}"
        s3_uri = upload_to_s3(csv_path, key)
        ti.xcom_push(key='s3_uri', value=s3_uri)

    def _load_db(ti, **context):
        csv_path = ti.xcom_pull(task_ids='transform', key='csv_path')
        load_csv_to_postgres(csv_path, table_name='daily_kpis')

    extract = PythonOperator(task_id="extract", python_callable=_extract)
    transform = PythonOperator(task_id="transform", python_callable=_transform)
    load_s3 = PythonOperator(task_id="load_s3", python_callable=_load_s3)
    load_db = PythonOperator(task_id="load_db", python_callable=_load_db)

    extract >> transform >> [load_s3, load_db]
