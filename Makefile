.PHONY: up down seed run-dag backfill test bench lint clean help

help:
	@echo "UPI Transaction Lakehouse Pipeline Targets:"
	@echo "  make up        - Start all services (PostgreSQL, MinIO, Airflow, Trino)"
	@echo "  make seed      - Seed OLTP PostgreSQL database with synthetic UPI data"
	@echo "  make run-dag   - Unpause and trigger upi_daily_lakehouse Airflow DAG"
	@echo "  make backfill  - Backfill DAG across 3 historical dates (2026-09-01 to 2026-09-03)"
	@echo "  make test      - Run all pytest tests inside the Airflow container"
	@echo "  make bench     - Run partition pruning benchmark and update results.md"
	@echo "  make lint      - Run ruff code linter"
	@echo "  make down      - Stop and remove all containers"

up:
	docker compose up -d

down:
	docker compose down -v

seed:
	docker compose exec airflow-scheduler python src/seeder.py

run-dag:
	docker compose exec airflow-scheduler airflow dags unpause upi_daily_lakehouse
	docker compose exec airflow-scheduler airflow dags trigger upi_daily_lakehouse

backfill:
	docker compose exec airflow-scheduler airflow dags backfill \
		upi_daily_lakehouse \
		--start-date 2026-09-01 \
		--end-date 2026-09-03 \
		--reset-dagruns \
		--yes

test:
	docker compose exec airflow-scheduler pytest tests/ -v

bench:
	docker compose exec airflow-scheduler python benchmarks/partition_pruning.py

lint:
	docker compose exec airflow-scheduler ruff check .
