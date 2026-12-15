# Observable ETL Pipeline

**Pipeline de Automatización de Datos y ETL Observable (Python 3.12 + Polars + Pydantic v2 + PostgreSQL 16 + FastAPI)** diseñado para ingesta multi-fuente resiliente, aislamiento de anomalías en **Dead-Letter Queue (DLQ)**, normalización tabular de alto rendimiento, **upserts idempotentes** y telemetría estructurada por corrida (`run_id`).

---

## 1. Arquitectura & Flujo E → V → T → L

```mermaid
flowchart LR
    A["Fuentes: REST API (429/5xx Retry + Rate Limit) / CSV / JSON"] --> B["Extractors (connectors/)"]
    B --> C["Validation Engine (Pydantic v2)"]
    C -->|"Registros Inválidos"| D["Dead-Letter Queue (dlq_records)"]
    C -->|"Registros Válidos"| E["Polars Transformer (UTC, FX USD, Deduplicación)"]
    E --> F["Idempotent Postgres Upsert (ON CONFLICT DO UPDATE)"]
    E --> G["Particionado Parquet / CSV (exports/)"]
    D & F --> H["Observability Tracker (PipelineRun + JSON Logs + Webhook Alerts)"]
    H --> I["FastAPI (:8080) & Typer CLI"]
```

---

## 2. Decisiones Técnicas Clave

1. **Resiliencia HTTP (`connectors/rest_api.py`)**:
   - Paginación automática con control de ritmo (*token-interval rate limiting*: `API_RATE_LIMIT_PER_SEC`).
   - Reintentos ante `429 Too Many Requests`, errores transitorios `5xx` (`500, 502, 503, 504`) y fallos de transporte (`httpx.TransportError`).
   - Respeta explícitamente la cabecera `Retry-After` cuando el servidor externo la envía; en su defecto aplica **exponential backoff con full jitter** para evitar *thundering herds*.

2. **Calidad de Datos sin Bloqueo de Lote (`validators/`)**:
   - Cada fila cruda pasa por `TransactionRecordSchema` (`Pydantic v2`) validando precisión `Decimal > 0`, divisas ISO soportadas, formato de correo electrónico, rangos de cantidad/descuento y fechas válidas.
   - Las filas corruptas o malformadas **no abortan el lote**: se desvían a `dlq_records` conservando el `raw_payload` íntegro y la lista estructurada de `error_reasons`.

3. **Transformación Vectorizada (`transformers/normalize.py`)**:
   - Construida con **Polars** para normalizar texto, estandarizar timestamps a UTC ISO-8601, calcular montos netos y equivalentes en USD (`Decimal` exacto) y deduplicar claves repetidas dentro de una misma ventana de ingesta conservando el evento más reciente.

4. **Idempotencia Transaccional (`loaders/postgres_loader.py`)**:
   - Escritura atómica mediante `INSERT INTO curated_transactions ... ON CONFLICT (external_id) DO UPDATE`. Re-ejecutar `N` veces el mismo lote actualiza metadatos sin duplicar registros financieros.

5. **Observabilidad & Alertas (`observability/`)**:
   - Bitácora estructurada JSON enriquecida mediante `contextvars` (`run_id`, `stage`, `source_name`).
   - Máquina de estados de ejecución: `RUNNING` → `SUCCESS` (0 rechazos), `PARTIAL_SUCCESS` (cargados + rechazos en DLQ bajo umbral crítico) o `FAILED`.
   - Evaluación automática de `reject_rate_pct` frente a `REJECT_THRESHOLD_PCT` con disparo de alerta estructurada y despacho opcional a `ALERT_WEBHOOK_URL` con timeout seguro.

---

## 3. Estructura del Repositorio

```text
observable-etl-pipeline/
├── src/
│   ├── pipeline/
│   │   ├── config.py                 # Configuración tipada con pydantic-settings
│   │   ├── models.py                 # SQLAlchemy 2.0: pipeline_runs, dlq_records, curated_transactions
│   │   ├── connectors/               # base.py, rest_api.py, csv_loader.py
│   │   ├── validators/               # schemas.py, engine.py
│   │   ├── transformers/             # normalize.py (Polars)
│   │   ├── loaders/                  # postgres_loader.py, parquet_exporter.py
│   │   ├── observability/            # logger.py, tracker.py, alerts.py
│   │   └── runner.py                 # Orquestador E -> V -> T -> L
│   ├── api/
│   │   └── main.py                   # FastAPI: /health, /runs, /runs/{run_id}, /dlq
│   └── cli.py                        # CLI Typer: init-db, run, runs, dlq, seed-samples
├── sample_data/
│   ├── orders_batch_01.csv
│   └── mock_api_payload.json
├── tests/
│   ├── conftest.py
│   ├── test_validators_and_dlq.py
│   ├── test_idempotency_and_retry.py
│   └── test_observability_and_api.py
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── .env.example
└── README.md
```

---

## 4. Inicio Rápido (Un Solo Comando)

```bash
make setup
```

Equivalente directo con Docker Compose (Windows PowerShell / Linux / macOS):
```powershell
Copy-Item .env.example .env
docker compose up -d --build
docker compose exec etl-api python -m cli init-db
docker compose exec etl-api python -m cli run --source csv --file sample_data/orders_batch_01.csv
docker compose exec etl-api python -m cli run --source rest_api
```

---

## 5. Uso de CLI y Endpoints FastAPI (`:8080`)

### Comandos CLI (`python -m cli`)
```bash
python -m cli init-db
python -m cli seed-samples
python -m cli run --source csv --file sample_data/orders_batch_01.csv
python -m cli run --source rest_api
python -m cli runs --limit 10
python -m cli dlq --limit 10
```

### Endpoints REST (`http://localhost:8080`)
- `GET  /health` — Estado operativo del servicio y conectividad PostgreSQL.
- `POST /runs` — Dispara una corrida ETL bajo demanda (`{"source": "csv", "file_path": "sample_data/orders_batch_01.csv"}` o `{"source": "rest_api"}`).
- `GET  /runs` — Historial paginado/filtrable de ejecuciones (`?status=PARTIAL_SUCCESS`).
- `GET  /runs/{run_id}` — Telemetría detallada de una corrida específica.
- `GET  /dlq` — Consulta de registros rechazados y sus motivos (`?run_id=...`).
- `GET  /docs` — Documentación interactiva OpenAPI / Swagger UI.

---

## 6. Pruebas Automatizadas

```bash
make test
# o directamente:
docker compose exec etl-api pytest -v
```
