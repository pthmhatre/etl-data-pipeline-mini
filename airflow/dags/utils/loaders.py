
import os
import boto3
import psycopg2
from urllib.parse import urlparse

def upload_to_s3(file_path: str, key: str) -> str:
    s3 = boto3.client(
        's3',
        endpoint_url=os.getenv('S3_ENDPOINT'),
        aws_access_key_id=os.getenv('S3_ACCESS_KEY'),
        aws_secret_access_key=os.getenv('S3_SECRET_KEY'),
        region_name=os.getenv('S3_REGION', 'us-east-1'),
    )
    bucket = os.getenv('S3_BUCKET')
    s3.upload_file(file_path, bucket, key)
    return f"s3://{bucket}/{key}"

def load_csv_to_postgres(file_path: str, table_name: str = 'daily_kpis'):
    conn = psycopg2.connect(
        host=os.getenv('TARGET_DB_HOST', 'postgres'),
        port=int(os.getenv('TARGET_DB_PORT', '5432')),
        dbname=os.getenv('TARGET_DB_NAME', 'airflow'),
        user=os.getenv('TARGET_DB_USER', 'airflow'),
        password=os.getenv('TARGET_DB_PASSWORD', 'airflow'),
    )
    cur = conn.cursor()
    # Ensure table exists
    cur.execute(f'''
        CREATE TABLE IF NOT EXISTS {table_name} (
            record_count INTEGER,
            completed_count INTEGER,
            completion_rate DOUBLE PRECISION
        );
        TRUNCATE TABLE {table_name};
    ''')
    # Simple CSV copy
    with open(file_path, 'r') as f:
        next(f)  # skip header
        cur.copy_expert(f"COPY {table_name} FROM STDIN WITH CSV", f)
    conn.commit()
    cur.close()
    conn.close()
