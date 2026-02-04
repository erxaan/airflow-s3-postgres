"""DQ проверка качества данных"""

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


def get_file_to_check(**ctx):
    """найти файл для проверки"""
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT pf.file_name, pf.rows_count
                FROM processed_files pf
                LEFT JOIN dq_results dq ON pf.file_name = dq.file_name
                WHERE dq.id IS NULL
                ORDER BY pf.processed_at
                LIMIT 1
            """)
            row = cur.fetchone()
            
            if row:
                print(f"Файл для проверки: {row[0]}")
                ctx['ti'].xcom_push(key='file_name', value=row[0])
                ctx['ti'].xcom_push(key='expected', value=row[1])
                return row[0]
            
            print("Нет файлов для проверки")
            return None
    finally:
        conn.close()


def check_exists(**ctx):
    """проверить наличие файла"""
    return bool(ctx['ti'].xcom_pull(task_ids='get_file_to_check', key='file_name'))


def count_source(**ctx):
    """строк в файле S3"""
    file_name = ctx['ti'].xcom_pull(task_ids='get_file_to_check', key='file_name')
    
    s3 = get_s3()
    buf = BytesIO()
    s3.download_fileobj(S3_BUCKET, file_name, buf)
    buf.seek(0)
    
    df = pd.read_parquet(buf)
    rows = len(df)
    print(f"В файле {file_name}: {rows} строк")
    ctx['ti'].xcom_push(key='source_rows', value=rows)
    return rows


def count_loaded(**ctx):
    """строк в БД"""
    file_name = ctx['ti'].xcom_pull(task_ids='get_file_to_check', key='file_name')
    
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM sales WHERE source_file = %s", (file_name,))
            rows = cur.fetchone()[0]
            print(f"В БД для {file_name}: {rows} строк")
            ctx['ti'].xcom_push(key='loaded_rows', value=rows)
            return rows
    finally:
        conn.close()


def compare_and_save(**ctx):
    """сравнить и сохранить результат"""
    file_name = ctx['ti'].xcom_pull(task_ids='get_file_to_check', key='file_name')
    source = ctx['ti'].xcom_pull(task_ids='count_source', key='source_rows')
    loaded = ctx['ti'].xcom_pull(task_ids='count_loaded', key='loaded_rows')
    
    is_valid = source == loaded
    error = None if is_valid else f"Несоответствие: файл={source}, БД={loaded}"
    
    status = "✓ OK" if is_valid else "✗ FAIL"
    print(f"DQ {status}: {file_name} (файл={source}, БД={loaded})")
    
    conn = get_db()
    try:
        with conn.cursor() as cur:
            cur.execute(
                "INSERT INTO dq_results (file_name, source_rows, loaded_rows, is_valid, error_message) VALUES (%s, %s, %s, %s, %s)",
                (file_name, source, loaded, is_valid, error)
            )
            conn.commit()
    finally:
        conn.close()
    
    ctx['ti'].xcom_push(key='result', value={'file': file_name, 'source': source, 'loaded': loaded, 'valid': is_valid})
    return is_valid


def report(**ctx):
    """отчёт"""
    result = ctx['ti'].xcom_pull(task_ids='compare_and_save', key='result')
    if not result:
        return
    
    status = "PASS" if result['valid'] else "FAIL"
    print(f"""
=== DQ Report ===
File: {result['file']}
Source: {result['source']}
Loaded: {result['loaded']}
Status: {status}
=================""")


# DAG
default_args = {
    'owner': 'airflow',
    'retries': 1,
    'retry_delay': timedelta(minutes=2),
    'on_failure_callback': on_failure_callback,
}

with DAG(
    dag_id='dq_check',
    default_args=default_args,
    description='DQ: проверка строк S3 vs PostgreSQL',
    schedule_interval=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=['dq', 'quality'],
    on_success_callback=on_success_callback,
) as dag:
    
    t1 = PythonOperator(task_id='get_file_to_check', python_callable=get_file_to_check)
    t2 = ShortCircuitOperator(task_id='check_exists', python_callable=check_exists)
    t3 = PythonOperator(task_id='count_source', python_callable=count_source)
    t4 = PythonOperator(task_id='count_loaded', python_callable=count_loaded)
    t5 = PythonOperator(task_id='compare_and_save', python_callable=compare_and_save)
    t6 = PythonOperator(task_id='report', python_callable=report)
    
    t1 >> t2 >> [t3, t4] >> t5 >> t6
