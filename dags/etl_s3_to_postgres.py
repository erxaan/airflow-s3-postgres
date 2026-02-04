"""ETL S3 (MinIO) - PostgreSQL по расписанию каждый час"""

from __future__ import annotations

import os
import sys
from datetime import datetime, timedelta
from io import BytesIO

import boto3
import pandas as pd
import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator, ShortCircuitOperator
from airflow.operators.trigger_dagrun import TriggerDagRunOperator
from botocore.client import Config

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
from utils.telegram_alerts import on_success_callback, on_failure_callback

# конфиг из env
AWS_ACCESS_KEY = os.environ.get('AWS_ACCESS_KEY_ID', 'minioadmin')
AWS_SECRET_KEY = os.environ.get('AWS_SECRET_ACCESS_KEY', 'minioadmin')
AWS_ENDPOINT_URL = os.environ.get('AWS_ENDPOINT_URL', 'http://minio:9000')
S3_BUCKET = os.environ.get('S3_BUCKET_NAME', 'sales-data')

DB_HOST = os.environ.get('TARGET_DB_HOST', 'postgres')
DB_PORT = os.environ.get('TARGET_DB_PORT', '5432')
DB_NAME = os.environ.get('TARGET_DB_NAME', 'etl_target')
DB_USER = os.environ.get('TARGET_DB_USER', 'etl_user')
DB_PASS = os.environ.get('TARGET_DB_PASSWORD', 'etl_password')


def get_s3():
    """s3 клиент"""
    return boto3.client(
        's3',
        endpoint_url=AWS_ENDPOINT_URL,
        aws_access_key_id=AWS_ACCESS_KEY,
        aws_secret_access_key=AWS_SECRET_KEY,
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )


def get_db():
    """postgres подключение"""
    return psycopg2.connect(
        host=DB_HOST, port=DB_PORT,
        dbname=DB_NAME, user=DB_USER, password=DB_PASS
    )


def get_unprocessed_file(**ctx):
    """найти необработанный файл"""
    s3 = get_s3()
    
    try:
        resp = s3.list_objects_v2(Bucket=S3_BUCKET)
        files = [o['Key'] for o in resp.get('Contents', []) if o['Key'].endswith('.parquet')]
    except Exception as e:
        print(f"Ошибка S3: {e}")
        return None
    
    if not files:
        print("Нет parquet файлов")
        return None
    
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT file_name FROM processed_files")
            processed = {r[0] for r in cur.fetchall()}
    finally:
        conn.close()
    
    for f in sorted(files):
        if f not in processed:
            print(f"Файл для обработки: {f}")
            ctx['ti'].xcom_push(key='file_name', value=f)
            return f
    
    print("Все файлы обработаны")
    return None


def check_file_exists(**ctx):
    """проверить наличие файла"""
    return bool(ctx['ti'].xcom_pull(task_ids='get_unprocessed_file', key='file_name'))


def download_and_read(**ctx):
    """скачать и прочитать parquet"""
    file_name = ctx['ti'].xcom_pull(task_ids='get_unprocessed_file', key='file_name')
    if not file_name:
        raise ValueError("Файл не найден")
    
    s3 = get_s3()
    buf = BytesIO()
    s3.download_fileobj(S3_BUCKET, file_name, buf)
    buf.seek(0)
    
    df = pd.read_parquet(buf)
    rows = len(df)
    print(f"Прочитано {rows} строк из {file_name}")
    
    ctx['ti'].xcom_push(key='data', value=df.to_json(orient='records'))
    ctx['ti'].xcom_push(key='rows', value=rows)
    return rows


def load_to_postgres(**ctx):
    """загрузить в postgres"""
    file_name = ctx['ti'].xcom_pull(task_ids='get_unprocessed_file', key='file_name')
    data = ctx['ti'].xcom_pull(task_ids='download_and_read', key='data')
    
    df = pd.read_json(data, orient='records')
    df['source_file'] = file_name
    
    conn = get_db()
    try:
        with conn.cursor() as cur:
            for _, row in df.iterrows():
                cur.execute(
                    "INSERT INTO sales (product_id, quantity, price, sale_date, source_file) VALUES (%s, %s, %s, %s, %s)",
                    (int(row['product_id']), int(row['quantity']), float(row['price']), row['sale_date'], row['source_file'])
                )
            conn.commit()
        print(f"Загружено {len(df)} строк")
    finally:
        conn.close()
    
    ctx['ti'].xcom_push(key='inserted', value=len(df))
    return len(df)


def mark_processed(**ctx):
    """отметить файл обработанным"""
    file_name = ctx['ti'].xcom_pull(task_ids='get_unprocessed_file', key='file_name')
    rows = ctx['ti'].xcom_pull(task_ids='download_and_read', key='rows')
    
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO processed_files (file_name, rows_count) VALUES (%s, %s) ON CONFLICT (file_name) DO UPDATE SET rows_count = EXCLUDED.rows_count",
                (file_name, rows)
            )
            conn.commit()
        print(f"Файл {file_name} отмечен ({rows} строк)")
    finally:
        conn.close()


# DAG
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=5),
    'on_failure_callback': on_failure_callback,
}

with DAG(
    dag_id='etl_s3_to_postgres',
    default_args=default_args,
    description='ETL: S3 parquet → PostgreSQL',
    schedule_interval='0 * * * *',
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['etl', 's3', 'postgres'],
    on_success_callback=on_success_callback,
) as dag:
    
    t1 = PythonOperator(task_id='get_unprocessed_file', python_callable=get_unprocessed_file)
    t2 = ShortCircuitOperator(task_id='check_file', python_callable=check_file_exists)
    t3 = PythonOperator(task_id='download_and_read', python_callable=download_and_read)
    t4 = PythonOperator(task_id='load_to_postgres', python_callable=load_to_postgres)
    t5 = PythonOperator(task_id='mark_processed', python_callable=mark_processed)
    t6 = TriggerDagRunOperator(task_id='trigger_dq', trigger_dag_id='dq_check', wait_for_completion=False)
    
    t1 >> t2 >> t3 >> t4 >> t5 >> t6
