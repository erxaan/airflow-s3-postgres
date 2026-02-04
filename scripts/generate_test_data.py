from __future__ import annotations

import argparse
import random
from datetime import datetime, timedelta
from io import BytesIO

import boto3
import pandas as pd
from botocore.client import Config


def create_sales_df(rows: int, idx: int) -> pd.DataFrame:
    """создать dataframe с данными о продажах"""
    random.seed(42 + idx)
    base_date = datetime(2024, 1, 1) + timedelta(days=idx * 7)
    
    return pd.DataFrame({
        'product_id': [random.randint(1, 100) for _ in range(rows)],
        'quantity': [random.randint(1, 50) for _ in range(rows)],
        'price': [round(random.uniform(10.0, 1000.0), 2) for _ in range(rows)],
        'sale_date': [(base_date + timedelta(days=random.randint(0, 6))).strftime('%Y-%m-%d') for _ in range(rows)]
    })


def get_s3(endpoint: str, access_key: str, secret_key: str):
    """s3 клиент"""
    return boto3.client(
        's3',
        endpoint_url=endpoint,
        aws_access_key_id=access_key,
        aws_secret_access_key=secret_key,
        config=Config(signature_version='s3v4'),
        region_name='us-east-1'
    )


def ensure_bucket(s3, bucket: str) -> None:
    """создать bucket если нет"""
    try:
        s3.head_bucket(Bucket=bucket)
    except Exception:
        s3.create_bucket(Bucket=bucket)
        print(f"Bucket '{bucket}' создан")


def upload_parquet(s3, bucket: str, df: pd.DataFrame, name: str) -> int:
    """загрузить parquet в s3"""
    buf = BytesIO()
    df.to_parquet(buf, index=False, engine='pyarrow')
    buf.seek(0)
    s3.upload_fileobj(buf, bucket, name)
    return len(df)


def main():
    parser = argparse.ArgumentParser(description='Генерация тестовых Parquet файлов')
    parser.add_argument('--num-files', type=int, default=5, help='Количество файлов')
    parser.add_argument('--rows-per-file', type=int, default=100, help='Строк в файле')
    parser.add_argument('--endpoint', type=str, default='http://localhost:9000', help='MinIO URL')
    parser.add_argument('--bucket', type=str, default='sales-data', help='Bucket')
    parser.add_argument('--access-key', type=str, default='minioadmin')
    parser.add_argument('--secret-key', type=str, default='minioadmin')
    args = parser.parse_args()
    
    print(f"Генерация {args.num_files} файлов по {args.rows_per_file} строк")
    
    try:
        s3 = get_s3(args.endpoint, args.access_key, args.secret_key)
        ensure_bucket(s3, args.bucket)
    except Exception as e:
        print(f"Ошибка подключения к MinIO: {e}")
        print("Запустите: docker-compose up -d minio")
        return 1
    
    total = 0
    for i in range(args.num_files):
        name = f"sales_data_{i+1:03d}.parquet"
        df = create_sales_df(args.rows_per_file, i)
        rows = upload_parquet(s3, args.bucket, df, name)
        total += rows
        print(f"✓ {name} ({rows} строк)")
    
    print(f"\nЗагружено {args.num_files} файлов ({total} строк)")
    return 0


if __name__ == '__main__':
    exit(main())
