"""
FastAPI Control Plane for Observable ETL Pipeline.
Exposes health probes, on-demand job triggers, run history telemetry, DLQ inspection,
scheduler status, and aggregated operational metrics.
"""
from __future__ import annotations

import asyncio
import contextlib
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any, Literal

from fastapi import Depends, FastAPI, HTTPException, Query, Request, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import func, select, text

from pipeline.config import PipelineSettings, get_settings
from pipeline.connectors.base import BaseConnector
from pipeline.connectors.csv_loader import CsvJsonFileConnector
from pipeline.connectors.rest_api import RestApiConnector
from pipeline.models import (
    CuratedTransaction,
    DatabaseManager,
    DLQRecord,
    PipelineRun,
    RunStatus,
)
from pipeline.runner import PipelineRunner
from pipeline.scheduler import CronExpression


# ------------------------------------------------------------------------------
# API Request & Response Schemas
# ------------------------------------------------------------------------------
class HealthResponse(BaseModel):
    status: str
    service: str = "observable-etl-pipeline"
    database: str
    curated_transactions_count: int
    total_runs_count: int


class SchedulerStatusResponse(BaseModel):
    enabled: bool
    mode: Literal["cron", "interval", "disabled"]
    schedule_cron: str | None
    schedule_interval_seconds: int
    target_source: str
    next_scheduled_run_utc: datetime | None


class MetricsSummaryResponse(BaseModel):
    total_runs: int
    runs_by_status: dict[str, int]
    total_records_extracted: int
    total_records_loaded: int
    total_records_rejected: int
    overall_reject_rate_pct: float
    curated_unique_transactions: int
    total_dlq_records: int
    alerts_triggered_count: int
    latest_run_id: str | None
    latest_run_status: str | None


class TriggerRunRequest(BaseModel):
    source: Literal["csv", "rest_api"] = Field(
        default="csv",
        description=(
            "Connector type to execute ('csv' for local CSV/JSON file, 'rest_api' for HTTP source)."
        ),
    )
    file_path: str | None = Field(
        default="sample_data/orders_batch_01.csv",
        description="Path to CSV/JSON batch file when source='csv'.",
    )


class PipelineRunResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    run_id: str
    source_name: str
    status: RunStatus
    started_at: datetime
    finished_at: datetime | None
    duration_ms: int | None
    records_extracted: int
    records_valid: int
    records_deduplicated: int
    records_loaded: int
    records_rejected: int
    reject_rate_pct: float
    alert_triggered: bool
    export_path: str | None
    error_summary: str | None


class DLQRecordResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    id: str
    run_id: str
    source_name: str
    external_id_hint: str | None
    stage: str
    raw_payload: dict[str, Any]
    error_reasons: list[str]
    created_at: datetime


class CuratedTransactionResponse(BaseModel):
    model_config = ConfigDict(from_attributes=True)

    external_id: str
    source_name: str
    last_run_id: str
    customer_id: str
    customer_email: str
    product_sku: str
    category: str
    quantity: int
    currency: str
    unit_price: Decimal
    discount_pct: Decimal
    gross_amount: Decimal
    net_amount: Decimal
    net_amount_usd: Decimal
    payment_status: str
    country_code: str
    event_timestamp_utc: datetime


# ------------------------------------------------------------------------------
# Dependencies & Connector Factory
# ------------------------------------------------------------------------------
def get_db_from_request(request: Request) -> DatabaseManager:
    db: DatabaseManager = request.app.state.db
    return db


def get_settings_from_request(request: Request) -> PipelineSettings:
    settings: PipelineSettings = request.app.state.settings
    return settings


def build_connector(
    source: str,
    settings: PipelineSettings,
    file_path: str | None = None,
) -> BaseConnector:
    if source == "csv":
        target = Path(file_path or settings.schedule_file_path)
        return CsvJsonFileConnector(target)
    if source == "rest_api":
        return RestApiConnector(
            base_url=settings.api_base_url,
            auth_token=settings.api_auth_token,
            timeout_seconds=settings.api_timeout_seconds,
            max_retries=settings.api_max_retries,
            backoff_base_seconds=settings.api_backoff_base_seconds,
            backoff_max_seconds=settings.api_backoff_max_seconds,
            rate_limit_per_sec=settings.api_rate_limit_per_sec,
            use_local_mock=settings.api_use_local_mock,
            mock_payload_path=settings.api_mock_payload_path,
        )
    raise ValueError(f"Unsupported connector source: '{source}'.")


# ------------------------------------------------------------------------------
# Application Factory
# ------------------------------------------------------------------------------
def create_app(
    *,
    db_manager: DatabaseManager | None = None,
    settings: PipelineSettings | None = None,
) -> FastAPI:
    resolved_settings = settings or get_settings()
    resolved_db = db_manager or DatabaseManager(resolved_settings.database_url)

    @asynccontextmanager
    async def lifespan(application: FastAPI) -> AsyncIterator[None]:
        application.state.db.init_schema()
        scheduler_task: asyncio.Task[None] | None = None

        if (
            resolved_settings.schedule_enabled
            and resolved_settings.schedule_interval_seconds > 0
            and not resolved_settings.schedule_cron.strip()
        ):

            async def _periodic_worker() -> None:
                while True:
                    await asyncio.sleep(resolved_settings.schedule_interval_seconds)
                    runner = PipelineRunner(application.state.db, resolved_settings)
                    connector = build_connector(
                        resolved_settings.schedule_source,
                        resolved_settings,
                        resolved_settings.schedule_file_path,
                    )
                    await asyncio.to_thread(runner.execute, connector)

            scheduler_task = asyncio.create_task(_periodic_worker())

        try:
            yield
        finally:
            if scheduler_task is not None:
                scheduler_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await scheduler_task

    application = FastAPI(
        title="Observable ETL Pipeline API",
        description=(
            "Control plane for triggering multi-source ETL runs, inspecting PipelineRun "
            "execution SLAs, monitoring Cron/Interval schedules, and auditing DLQ payloads."
        ),
        version="1.0.0",
        lifespan=lifespan,
    )
    application.state.db = resolved_db
    application.state.settings = resolved_settings

    @application.get("/health", response_model=HealthResponse, tags=["Health"])
    def healthcheck(
        db: DatabaseManager = Depends(get_db_from_request),
    ) -> HealthResponse:
        with db.session_scope() as session:
            session.execute(text("SELECT 1"))
            curated_count = (
                session.scalar(select(func.count()).select_from(CuratedTransaction))
                or 0
            )
            runs_count = (
                session.scalar(select(func.count()).select_from(PipelineRun)) or 0
            )
        return HealthResponse(
            status="ok",
            database="connected",
            curated_transactions_count=int(curated_count),
            total_runs_count=int(runs_count),
        )

    @application.get(
        "/scheduler/status",
        response_model=SchedulerStatusResponse,
        tags=["Observability & Scheduler"],
    )
    def scheduler_status(
        cfg: PipelineSettings = Depends(get_settings_from_request),
    ) -> SchedulerStatusResponse:
        cron_raw = cfg.schedule_cron.strip()
        next_fire: datetime | None = None
        if cron_raw:
            mode: Literal["cron", "interval", "disabled"] = "cron"
            if cfg.schedule_enabled:
                next_fire = CronExpression.parse(cron_raw).next_fire_after(
                    datetime.now(UTC)
                )
        elif cfg.schedule_interval_seconds > 0:
            mode = "interval"
        else:
            mode = "disabled"

        return SchedulerStatusResponse(
            enabled=cfg.schedule_enabled and mode != "disabled",
            mode=mode if cfg.schedule_enabled else "disabled",
            schedule_cron=cron_raw or None,
            schedule_interval_seconds=cfg.schedule_interval_seconds,
            target_source=cfg.schedule_source,
            next_scheduled_run_utc=next_fire,
        )

    @application.get(
        "/metrics/summary",
        response_model=MetricsSummaryResponse,
        tags=["Observability & Scheduler"],
    )
    def metrics_summary(
        db: DatabaseManager = Depends(get_db_from_request),
    ) -> MetricsSummaryResponse:
        with db.session_scope() as session:
            all_runs = list(
                session.scalars(
                    select(PipelineRun).order_by(PipelineRun.started_at.desc())
                ).all()
            )
            curated_count = (
                session.scalar(select(func.count()).select_from(CuratedTransaction))
                or 0
            )
            dlq_count = (
                session.scalar(select(func.count()).select_from(DLQRecord)) or 0
            )

        by_status: dict[str, int] = {s.value: 0 for s in RunStatus}
        extracted_sum = 0
        loaded_sum = 0
        rejected_sum = 0
        alerts_count = 0

        for r in all_runs:
            by_status[r.status.value] = by_status.get(r.status.value, 0) + 1
            extracted_sum += r.records_extracted
            loaded_sum += r.records_loaded
            rejected_sum += r.records_rejected
            if r.alert_triggered:
                alerts_count += 1

        overall_reject_pct = round(
            (rejected_sum / max(extracted_sum, 1)) * 100.0, 2
        )
        latest = all_runs[0] if all_runs else None

        return MetricsSummaryResponse(
            total_runs=len(all_runs),
            runs_by_status=by_status,
            total_records_extracted=extracted_sum,
            total_records_loaded=loaded_sum,
            total_records_rejected=rejected_sum,
            overall_reject_rate_pct=overall_reject_pct,
            curated_unique_transactions=int(curated_count),
            total_dlq_records=int(dlq_count),
            alerts_triggered_count=alerts_count,
            latest_run_id=latest.run_id if latest else None,
            latest_run_status=latest.status.value if latest else None,
        )

    @application.post(
        "/runs",
        response_model=PipelineRunResponse,
        status_code=status.HTTP_201_CREATED,
        tags=["Pipeline Runs"],
    )
    def trigger_pipeline_run(
        payload: TriggerRunRequest,
        db: DatabaseManager = Depends(get_db_from_request),
        cfg: PipelineSettings = Depends(get_settings_from_request),
    ) -> PipelineRun:
        try:
            connector = build_connector(payload.source, cfg, payload.file_path)
        except ValueError as exc:
            raise HTTPException(
                status_code=status.HTTP_400_BAD_REQUEST,
                detail=str(exc),
            ) from exc

        runner = PipelineRunner(db, cfg)
        result = runner.execute(connector)
        return result.run

    @application.get(
        "/runs",
        response_model=list[PipelineRunResponse],
        tags=["Pipeline Runs"],
    )
    def list_pipeline_runs(
        run_status: RunStatus | None = Query(default=None, alias="status"),
        source_name: str | None = Query(default=None),
        limit: int = Query(default=50, ge=1, le=500),
        db: DatabaseManager = Depends(get_db_from_request),
    ) -> list[PipelineRun]:
        stmt = select(PipelineRun).order_by(PipelineRun.started_at.desc()).limit(limit)
        if run_status is not None:
            stmt = stmt.where(PipelineRun.status == run_status)
        if source_name:
            stmt = stmt.where(PipelineRun.source_name == source_name)

        with db.session_scope() as session:
            return list(session.scalars(stmt).all())

    @application.get(
        "/runs/{run_id}",
        response_model=PipelineRunResponse,
        tags=["Pipeline Runs"],
    )
    def get_pipeline_run(
        run_id: str,
        db: DatabaseManager = Depends(get_db_from_request),
    ) -> PipelineRun:
        with db.session_scope() as session:
            run_obj = session.get(PipelineRun, run_id)
            if run_obj is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail=f"PipelineRun '{run_id}' not found.",
                )
            return run_obj

    @application.get(
        "/dlq",
        response_model=list[DLQRecordResponse],
        tags=["Dead-Letter Queue"],
    )
    def list_dlq_records(
        run_id: str | None = Query(default=None),
        source_name: str | None = Query(default=None),
        limit: int = Query(default=100, ge=1, le=500),
        db: DatabaseManager = Depends(get_db_from_request),
    ) -> list[DLQRecord]:
        stmt = select(DLQRecord).order_by(DLQRecord.created_at.desc()).limit(limit)
        if run_id:
            stmt = stmt.where(DLQRecord.run_id == run_id)
        if source_name:
            stmt = stmt.where(DLQRecord.source_name == source_name)

        with db.session_scope() as session:
            return list(session.scalars(stmt).all())

    @application.get(
        "/curated",
        response_model=list[CuratedTransactionResponse],
        tags=["Curated Warehouse"],
    )
    def list_curated_transactions(
        limit: int = Query(default=100, ge=1, le=500),
        db: DatabaseManager = Depends(get_db_from_request),
    ) -> list[CuratedTransaction]:
        stmt = (
            select(CuratedTransaction)
            .order_by(CuratedTransaction.event_timestamp_utc.desc())
            .limit(limit)
        )
        with db.session_scope() as session:
            return list(session.scalars(stmt).all())

    return application


app = create_app()
