.PHONY: help setup build up down restart init-db migrate run-etl run-idempotency schedule runs dlq test lint typecheck logs scheduler-logs clean

COMPOSE = docker compose
EXEC_ETL = $(COMPOSE) exec etl-api

help: ## Muestra todos los comandos operativos del pipeline ETL
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

setup: ## Despliegue completo en un comando: copia .env, levanta API + Scheduler + DB y ejecuta lotes iniciales
	@test -f .env || cp .env.example .env
	$(COMPOSE) up -d --build
	$(EXEC_ETL) python -m src.cli init-db
	$(EXEC_ETL) python -m src.cli run --source csv --file sample_data/orders_batch_01.csv
	$(EXEC_ETL) python -m src.cli run --source rest_api
	@echo "============================================================"
	@echo " Observable ETL Pipeline activo:"
	@echo "  - FastAPI Telemetry & Swagger: http://localhost:8080/docs"
	@echo "  - Operational Metrics Summary: http://localhost:8080/metrics/summary"
	@echo "  - Scheduler Status:            http://localhost:8080/scheduler/status"
	@echo "  - Healthcheck:                 http://localhost:8080/health"
	@echo "============================================================"

build: ## Construye la imagen Docker compartida por etl-api y etl-scheduler
	@test -f .env || cp .env.example .env
	$(COMPOSE) build

up: ## Levanta PostgreSQL 16, FastAPI y el worker de programación etl-scheduler
	@test -f .env || cp .env.example .env
	$(COMPOSE) up -d --build

down: ## Detiene los contenedores preservando volúmenes
	$(COMPOSE) down

restart: ## Reinicia todos los contenedores del stack
	$(COMPOSE) restart

init-db: ## Inicializa tablas e índices en PostgreSQL 16 (pipeline_runs, dlq_records, curated_transactions)
	$(EXEC_ETL) python -m src.cli init-db

migrate: init-db ## Alias de init-db

run-etl: ## Ejecuta bajo demanda el lote CSV y el conector REST API
	$(EXEC_ETL) python -m src.cli run --source csv --file sample_data/orders_batch_01.csv
	$(EXEC_ETL) python -m src.cli run --source rest_api

run-idempotency: ## Ejecuta dos veces seguidas el mismo lote CSV para verificar idempotencia (0 duplicados)
	$(EXEC_ETL) python -m src.cli run --source csv --file sample_data/orders_batch_01.csv
	$(EXEC_ETL) python -m src.cli run --source csv --file sample_data/orders_batch_01.csv

schedule: ## Ejecuta una iteración programada de prueba desde el scheduler CLI
	$(EXEC_ETL) python -m src.cli schedule --interval 5 --max-iterations 2

runs: ## Lista las últimas ejecuciones registradas en PipelineRun
	$(EXEC_ETL) python -m src.cli runs --limit 20

dlq: ## Inspecciona los registros desviados a la Dead-Letter Queue (DLQ)
	$(EXEC_ETL) python -m src.cli dlq --limit 20

test: ## Ejecuta la suite completa de pruebas automatizadas con pytest
	$(EXEC_ETL) pytest -v

lint: ## Ejecuta análisis estático con Ruff
	$(EXEC_ETL) ruff check src tests

typecheck: ## Ejecuta verificación estricta de tipos con mypy
	$(EXEC_ETL) mypy src

logs: ## Muestra los logs estructurados JSON de todos los servicios
	$(COMPOSE) logs -f --tail=100

scheduler-logs: ## Muestra exclusivamente los logs JSON del worker etl-scheduler
	$(COMPOSE) logs -f --tail=100 etl-scheduler

clean: ## Detiene contenedores y elimina volúmenes locales (DESTRUCTIVO)
	$(COMPOSE) down -v --remove-orphans
