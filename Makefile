.PHONY: help up down restart logs build generate-data verify psql minio clean status airflow-logs all

help:
	@echo "make all          - полный цикл"
	@echo "make up           - запуск"
	@echo "make down         - остановка"
	@echo "make generate-data - генерация parquet"
	@echo "make verify       - проверка данных"
	@echo "make logs         - логи"
	@echo "make psql         - postgres cli"
	@echo "make clean        - удалить все"

up:
	docker-compose up -d
	@echo "Ожидание запуска..."
	@sleep 30
	@docker-compose ps
	@echo ""
	@echo "Airflow: http://localhost:8080 (airflow/airflow)"
	@echo "MinIO: http://localhost:9001 (minioadmin/minioadmin)"

down:
	docker-compose down

restart:
	docker-compose restart

build:
	docker-compose build

generate-data:
	@pip install pandas pyarrow boto3 -q
	python scripts/generate_test_data.py --num-files 5 --rows-per-file 100

verify:
	@echo "=== processed_files ==="
	@docker exec week9-postgres-1 psql -U etl_user -d etl_target -c "SELECT * FROM processed_files ORDER BY id;"
	@echo ""
	@echo "=== sales ==="
	@docker exec week9-postgres-1 psql -U etl_user -d etl_target -c "SELECT * FROM sales ORDER BY id DESC LIMIT 10;"
	@echo ""
	@echo "=== dq_results ==="
	@docker exec week9-postgres-1 psql -U etl_user -d etl_target -c "SELECT * FROM dq_results ORDER BY id;"

psql:
	docker exec -it week9-postgres-1 psql -U etl_user -d etl_target

minio:
	open http://localhost:9001

airflow:
	open http://localhost:8080

logs:
	docker-compose logs -f

airflow-logs:
	docker-compose logs -f airflow-scheduler

status:
	docker-compose ps

clean:
	docker-compose down -v

all: up
	@sleep 10
	@make generate-data
	@echo ""
	@echo "Готово. Откройте http://localhost:8080, включите DAG, запустите"
	@echo "Проверка: make verify"
