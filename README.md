# Observable ETL Pipeline

**Pipeline de Automatización de Datos y ETL Observable (Python 3.12 + Polars + Pydantic v2 + PostgreSQL 16 + FastAPI)** diseñado para ingesta multi-fuente resiliente, aislamiento de anomalías en **Dead-Letter Queue (DLQ)**, normalización tabular vectorizada, **upserts idempotentes**, ejecución programada (**Cron / Interval Worker**) y telemetría estructurada por corrida (`run_id`).

---

## 1. Arquitectura & Orquestación (Fases 1, 2 y 3)

```mermaid
flowchart LR
    S["Triggers: Cron/Interval Worker | CLI | POST /runs"] --> A["Extractors (REST API 429/5xx Retry + CSV/JSON)"]
    A --> C["Validation Engine (Pydantic v2)"]
    C -->|"Filas Inválidas / Malformadas"| D["Dead-Letter Queue (dlq_records)"]
    C -->|"Registros Válidos"| E["Polars Transformer (UTC, FX USD, Deduplicación)"]
    E --> F["Idempotent Postgres Upsert (ON CONFLICT DO UPDATE)"]
    E --> G["Particionado Parquet Zstd (exports/)"]
    D & F --> H["Observability (PipelineRun + JSON Logs + Webhook Alerts)"]
    H --> I["FastAPI (:8080/metrics/summary, /runs, /dlq, /scheduler/status)"]
```

---

## 2. Decisiones Técnicas Clave

1. **Programación Recurrente y Bajo Demanda (`pipeline/scheduler.py`)**:
   - **Worker dedicado (`etl-scheduler`)** en Docker Compose y comando `python -m src.cli schedule` que soporta **expresiones Cron UTC de 5 campos** (`SCHEDULE_CRON="*/15 * * * *"`) o **intervalos fijos en segundos** (`SCHEDULE_INTERVAL_SECONDS=300`).
   - Protección con `threading.Lock` no bloqueante contra solapamiento de corridas (*overlap guard*) y manejo limpio de señales `SIGINT`/`SIGTERM` para apagado seguro en contenedores.
   - Mantiene coexistencia total con ejecuciones bajo demanda vía CLI (`python -m src.cli run ...`) y API REST (`POST /runs`).

2. **Resiliencia HTTP (`connectors/rest_api.py`)**:
   - Paginación automática con control de ritmo (*token-interval rate limiting*: `API_RATE_LIMIT_PER_SEC`).
   - Reintentos ante `429 Too Many Requests`, errores transitorios `5xx` (`500, 502, 503, 504`) y fallos de red (`httpx.TransportError`).
   - Respeta explícitamente la cabecera `Retry-After` cuando existe; en su defecto aplica **exponential backoff con full jitter**.

3. **Calidad de Datos sin Bloqueo de Lote (`validators/`)**:
   - Cada fila pasa por `RawTransactionInput` (`Pydantic v2`) validando precisión `Decimal > 0`, divisas ISO soportadas, formato de correo electrónico, rangos de descuento (`0..90%`) y fechas válidas.
   - Tanto las filas malformadas a nivel de parseo CSV/JSON (`stage="EXTRACTION"`) como las rechazadas por reglas de negocio (`stage="VALIDATION"`) se desvían a `dlq_records` con su `raw_payload` y `error_reasons`, sin abortar los registros válidos del mismo lote.

4. **Transformación Polars e Idempotencia (`transformers/` y `loaders/`)**:
   - **Polars** normaliza texto, convierte fechas a UTC ISO-8601, calcula montos netos en USD (`ROUND_HALF_UP`) y deduplica claves repetidas dentro del mismo lote (`keep="last"`).
   - **Idempotencia estricta**: `INSERT INTO curated_transactions ... ON CONFLICT (external_id) DO UPDATE`. Re-ejecutar el mismo lote `N` veces actualiza metadatos sin duplicar filas.

5. **Observabilidad Operativa (`observability/`)**:
   - Logs JSON estructurados en una línea enriquecidos con `contextvars` (`run_id`, `stage`, `source_name`).
   - Estados deterministas en `PipelineRun`: `RUNNING` → `SUCCESS` (`0` rechazos), `PARTIAL_SUCCESS` (válidos cargados + rechazos en DLQ) o `FAILED` (error crítico de etapa o umbral fatal).
   - Disparo automático de alertas (`WARNING` / `CRITICAL` + webhook opcional `ALERT_WEBHOOK_URL` con timeout seguro) ante fallos de etapa o cuando `records_rejected / max(records_extracted, 1)` supera `REJECT_THRESHOLD_PCT`.

---

## 3. Estructura del Repositorio

```text
observable-etl-pipeline/
├── src/
│   ├── pipeline/
│   │   ├── config.py                 # Configuración tipada con pydantic-settings
│   │   ├── models.py                 # SQLAlchemy 2.0: pipeline_runs, dlq_records, curated_transactions
│   │   ├── scheduler.py              # Motor recurrente Cron (5 campos) + Intervalos con cierre limpio
│   │   ├── connectors/               # base.py, rest_api.py, csv_loader.py
│   │   ├── validators/               # schemas.py, engine.py
│   │   ├── transformers/             # normalize.py (Polars)
│   │   ├── loaders/                  # postgres_loader.py, parquet_exporter.py
│   │   ├── observability/            # logger.py, tracker.py, alerts.py
│   │   └── runner.py                 # Orquestador E -> V -> T -> L
│   ├── api/
│   │   └── main.py                   # FastAPI: /health, /runs, /dlq, /curated, /scheduler/status, /metrics/summary
│   └── cli.py                        # CLI Typer: init-db, run, schedule, runs, dlq, seed-samples
├── sample_data/
│   ├── orders_batch_01.csv
│   └── mock_api_payload.json
├── tests/
│   ├── conftest.py
│   ├── test_validators_and_dlq.py
│   ├── test_idempotency_and_retry.py
│   ├── test_observability_and_api.py
│   └── test_scheduler_and_cli.py
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── .env.example
└── README.md
```

---

## 4. Configuración de Programación (`.env`)

| Variable | Ejemplo | Descripción |
| :--- | :--- | :--- |
| `SCHEDULE_ENABLED` | `true` | Activa el worker recurrente `etl-scheduler` |
| `SCHEDULE_CRON` | `*/15 * * * *` | Expresión Cron UTC de 5 campos (`min hour dom month dow`). Si se deja vacía, usa `SCHEDULE_INTERVAL_SECONDS` |
| `SCHEDULE_INTERVAL_SECONDS` | `300` | Intervalo fijo en segundos cuando `SCHEDULE_CRON` está vacío |
| `SCHEDULE_SOURCE` | `rest_api` | Conector a ejecutar periódicamente (`rest_api` o `csv`) |
| `SCHEDULE_FILE_PATH` | `sample_data/orders_batch_01.csv` | Ruta del archivo cuando `SCHEDULE_SOURCE=csv` |
| `REJECT_THRESHOLD_PCT` | `20.0` | Porcentaje máximo de rechazos antes de disparar alerta |
| `ALERT_WEBHOOK_URL` | *(vacío)* | URL opcional para recibir notificaciones JSON de alertas |

---

## 5. Guía Rápida de Ejecución

### Con Docker Compose / Makefile (Un Solo Comando)
```bash
make setup
make run-idempotency
make test
```

### Ejecución Local Directa con Python 3.12 (`venv`)
```powershell
python -m venv .venv
.\.venv\Scripts\pip install -r requirements.txt

# 1. Inicializar esquema y correr lote CSV dos veces para comprobar idempotencia
$env:DATABASE_URL = "sqlite:///local_warehouse.sqlite3"
.\.venv\Scripts\python -m src.cli init-db
.\.venv\Scripts\python -m src.cli run --source csv --file sample_data/orders_batch_01.csv
.\.venv\Scripts\python -m src.cli run --source csv --file sample_data/orders_batch_01.csv

# 2. Ejecutar worker programado (ejemplo acotado a 2 iteraciones con Cron o intervalo)
.\.venv\Scripts\python -m src.cli schedule --cron "*/15 * * * *" --source rest_api --max-iterations 1

# 3. Inspeccionar corridas y Dead-Letter Queue
.\.venv\Scripts\python -m src.cli runs --limit 10
.\.venv\Scripts\python -m src.cli dlq --limit 10

# 4. Suite de calidad completa
.\.venv\Scripts\pytest -v
.\.venv\Scripts\ruff check src tests
.\.venv\Scripts\mypy src
```

---

## 6. Endpoints FastAPI (`http://localhost:8080`)

- `GET  /health` — Salud operativa, estado SQL y conteo de tablas.
- `GET  /scheduler/status` — Modo activo (`cron` / `interval` / `disabled`) y próxima ejecución UTC.
- `GET  /metrics/summary` — Resumen global de corridas, tasa de rechazo acumulada, alertas y registros curados.
- `POST /runs` — Dispara corrida bajo demanda (`{"source": "csv", "file_path": "sample_data/orders_batch_01.csv"}` o `{"source": "rest_api"}`).
- `GET  /runs` y `GET /runs/{run_id}` — Historial y detalle de `PipelineRun`.
- `GET  /dlq` — Inspección de filas rechazadas en Dead-Letter Queue (`?run_id=...`).
- `GET  /curated` — Consulta de transacciones curadas e idempotentes.
- `GET  /docs` — Documentación interactiva OpenAPI / Swagger UI.
