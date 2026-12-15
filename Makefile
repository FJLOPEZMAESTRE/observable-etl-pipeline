.PHONY: help setup build up down restart init-db migrate run-etl run-api-etl runs dlq test lint typecheck logs clean

COMPOSE = docker compose
EXEC_ETL = $(COMPOSE) exec etl-api

help: ## Muestra todos los comandos disponibles del pipeline ETL
	@grep -E '^[a-zA-Z_-]+:.*?## .*$$' $(MAKEFILE_LIST) | sort | awk 'BEGIN {FS = ":.*?## "}; {printf "\033[36m%-20s\033[0m %s\n", $$1, $$2}'

setup: ## Despliegue completo en un comando: copia .env, levanta servicios, inicializa tablas y ejecuta lote demo
	@test -f .env || cp .env.example .env
	$(COMPOSE) up -d --build
	$(EXEC_ETL) python -m cli init-db
	$(EXEC_ETL) python -m cli run --source csv --file sample_data/orders_batch_01.csv
	$(EXEC_ETL) python -m cli run --source rest_api
	@echo "============================================================"
	@echo " Observable ETL Pipeline activo:"
	@echo "  - FastAPI Telemetry & Swagger: http://localhost:8080/docs"
	@echo "  - Healthcheck:                 http://localhost:8080/health"
	@echo "============================================================"

build: ## Construye la imagen Docker del pipeline ETL y API
	@test -f .env || cp .env.example .env
	$(COMPOSE) build

up: ## Levanta PostgreSQL 16 y el servicio FastAPI/ETL en segundo plano
	@test -f .env || cp .env.example .env
	$(COMPOSE) up -d --build

down: ## Detiene los contenedores preservando datos y exportaciones
	$(COMPOSE) down

restart: ## Reinicia todos los contenedores
	$(COMPOSE) restart

init-db: ## Crea e inicializa el esquema transaccional en PostgreSQL 16 (runs, dlq_records, curated_transactions)
	$(EXEC_ETL) python -m cli init-db

migrate: init-db ## Alias de init-db para compatibilidad con flujos estándar

run-etl: ## Ejecuta el pipeline ETL sobre sample_data/orders_batch_01.csv y el conector REST API
	$(EXEC_ETL) python -m cli run --source csv --file sample_data/orders_batch_01.csv
	$(EXEC_ETL) python -m cli run --source rest_api

runs: ## Lista el historial observable de ejecuciones (PipelineRun) desde CLI
	$(EXEC_ETL) python -m cli runs --limit 20

dlq: ## Inspecciona los registros desviados a la Dead-Letter Queue (DLQ)
	$(EXEC_ETL) python -m cli dlq --limit 20

test: ## Ejecuta la suite completa de pruebas unitarias e integración con pytest
	$(EXEC_ETL) pytest -v

lint: ## Ejecuta análisis estático de estilo e imports con Ruff
	$(EXEC_ETL) ruff check src tests

typecheck: ## Ejecuta verificación estricta de tipos con mypy
	$(EXEC_ETL) mypy src

logs: ## Muestra los logs estructurados JSON en tiempo real
	$(COMPOSE) logs -f --tail=100

clean: ## Elimina contenedores y volúmenes de base de datos/exportaciones (DESTRUCTIVO)
	$(COMPOSE) down -v --remove-orphans
