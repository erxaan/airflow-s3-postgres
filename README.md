# Airflow ETL S3 - PostgreSQL

ETL-пайплайн на Apache Airflow. Загрузка Parquet файлов из MinIO (S3) в PostgreSQL с проверкой качества данных (DQ) и уведомлениями в Telegram 

### Быстрый старт

```bash
cp .env.example .env    # создать .env 
make up                 # запуск 
make generate-data      # генерация 5 тестовых parquet файлов
```

Открыть http://localhost:8080 (airflow/airflow):
1. Включить DAG `etl_s3_to_postgres`
2. Включить DAG `dq_check`

```bash
make verify             # проверить результат
```

**Ожидаемый результат:**
- `processed_files` появятся записи об обработанных файлах
- `sales` данные из parquet файлов
- `dq_results` результаты DQ-проверки

### Проверка уведомлений в Telegram 

Уведомления уже настроены и работают из коробки

1. **Подпишись на канал** https://t.me/airflow_etl
2. Запусти проект и DAG
3. Уведомления автоматически появятся в канале

Токен бота и chat_id прописаны в `.env.example`.

---

## Компоненты
- **Airflow** оркестрация ETL (LocalExecutor)
- **MinIO** S3-совместимое хранилище для Parquet файлов
- **PostgreSQL** целевая БД и метаданные Airflow

## Команды

```bash
make all           # полный цикл (up и генерация данных)
make up            # запуск сервисов
make down          # остановка
make generate-data # генерация тестовых parquet
make verify        # проверка данных в БД
make logs          # логи всех сервисов
make airflow-logs  # логи scheduler
make psql          # подключение к postgres
make clean         # остановить и удалить все данные
```

## Доступ к сервисам

| Сервис | URL | Логин | Пароль |
|--------|-----|-------|--------|
| Airflow UI | http://localhost:8080 | airflow | airflow |
| MinIO Console | http://localhost:9001 | minioadmin | minioadmin |
| PostgreSQL | localhost:5432 | etl_user | etl_password |

БД: `etl_target`

## DAG №1: etl_s3_to_postgres

**Расписание:** каждый час

**Логика работы:**
1. Получает список Parquet файлов из MinIO bucket `sales-data`
2. Сравнивает с таблицей `processed_files` находит первый необработанный
3. Скачивает файл, читает через PyArrow
4. Загружает данные в таблицу `sales` с указанием `source_file`
5. Отмечает файл в `processed_files`
6. Запускает DAG `dq_check` для проверки качества

```
get_unprocessed_file - check_file - download_and_read - load_to_postgres - mark_processed - trigger_dq
```

## DAG №2: dq_check

**Расписание:** по триггеру от DAG №1

**Логика работы:**
1. Находит файл, который загружен, но ещё не проверен
2. Скачивает файл из MinIO, считает строки
3. Считает строки в `sales` для этого файла
4. Сравнивает: если равны `is_valid = true`
5. Сохраняет результат в `dq_results`

```
get_file_to_check - check_exists - [count_source, count_loaded] - compare_and_save - report
```

## Схема данных

### sales (данные о продажах)
| Поле | Тип | Описание |
|------|-----|----------|
| id | serial | PK |
| product_id | integer | ID продукта |
| quantity | integer | Количество |
| price | decimal(10,2) | Цена |
| sale_date | date | Дата продажи |
| source_file | varchar | Имя исходного файла |
| loaded_at | timestamp | Время загрузки |

### processed_files (реестр обработанных файлов)
| Поле | Тип | Описание |
|------|-----|----------|
| id | serial | PK |
| file_name | varchar | Имя файла в S3 |
| processed_at | timestamp | Время обработки |
| rows_count | integer | Количество загруженных строк |

### dq_results (результаты DQ-проверок)
| Поле | Тип | Описание |
|------|-----|----------|
| id | serial | PK |
| file_name | varchar | Имя файла |
| source_rows | integer | Строк в файле |
| loaded_rows | integer | Строк в БД |
| is_valid | boolean | Результат проверки |
| checked_at | timestamp | Время проверки |


## Telegram уведомления

**Канал с алертами:** https://t.me/airflow_etl

Уведомления отправляются:
- при успешном завершении ETL и DQ
- при ошибках (с указанием task, даты и ссылки на логи)

## Troubleshooting

**DAG не появляется в ui**
```bash
docker-compose logs airflow-scheduler | grep -i error
```

**Ошибка подключения к MinIO**
```bash
docker-compose ps minio  
```

**Проверить данные вручную**
```bash
make psql
# и в psql:
SELECT * FROM sales LIMIT 5;
SELECT * FROM processed_files;
SELECT * FROM dq_results;
```
