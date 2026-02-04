-- Инициализация БД для ETL

-- целевая бд
CREATE DATABASE etl_target;
CREATE USER etl_user WITH PASSWORD 'etl_password';
GRANT ALL PRIVILEGES ON DATABASE etl_target TO etl_user;

\connect etl_target;

GRANT ALL ON SCHEMA public TO etl_user;

-- таблица продаж (данные из S3)
CREATE TABLE IF NOT EXISTS sales (
    id SERIAL PRIMARY KEY,
    product_id INTEGER NOT NULL,
    quantity INTEGER NOT NULL,
    price DECIMAL(10, 2) NOT NULL,
    sale_date DATE NOT NULL,
    source_file VARCHAR(255),
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_sales_source_file ON sales(source_file);
CREATE INDEX IF NOT EXISTS idx_sales_date ON sales(sale_date);

-- реестр обработанных файлов
CREATE TABLE IF NOT EXISTS processed_files (
    id SERIAL PRIMARY KEY,
    file_name VARCHAR(255) UNIQUE NOT NULL,
    processed_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    rows_count INTEGER,
    status VARCHAR(50) DEFAULT 'success'
);

CREATE INDEX IF NOT EXISTS idx_processed_files_name ON processed_files(file_name);

-- результаты DQ-проверок
CREATE TABLE IF NOT EXISTS dq_results (
    id SERIAL PRIMARY KEY,
    file_name VARCHAR(255) NOT NULL,
    source_rows INTEGER NOT NULL,
    loaded_rows INTEGER NOT NULL,
    is_valid BOOLEAN NOT NULL,
    error_message TEXT,
    checked_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE INDEX IF NOT EXISTS idx_dq_results_file ON dq_results(file_name);
CREATE INDEX IF NOT EXISTS idx_dq_results_valid ON dq_results(is_valid);

-- права
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO etl_user;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO etl_user;
