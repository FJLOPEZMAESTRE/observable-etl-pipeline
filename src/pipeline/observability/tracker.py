"""Lifecycle tracker for PipelineRun (RUNNING -> SUCCESS | PARTIAL_SUCCESS | FAILED)."""
from __future__ import annotations

import logging
import time
import uuid
from datetime import UTC, datetime

from pipeline.models import DatabaseManager, PipelineRun, RunStatus
from pipeline.observability.logger import (
    current_run_id,
    current_source,
    current_stage,
    log_event,
)


class RunTracker:
    """Persists and updates PipelineRun operational state transitions atomically."""

    def __init__(self, db: DatabaseManager) -> None:
        self.db = db

    def start_run(self, source_name: str) -> tuple[PipelineRun, float]:
        """Creates a new RUNNING PipelineRun record and binds logging contextvars."""
        run_uuid = str(uuid.uuid4())
        started = datetime.now(UTC)
        perf_start = time.perf_counter()

        current_run_id.set(run_uuid)
        current_source.set(source_name)
        current_stage.set("INIT")

        run = PipelineRun(
            run_id=run_uuid,
            source_name=source_name,
            status=RunStatus.RUNNING,
            started_at=started,
        )
        with self.db.session_scope() as session:
            session.add(run)

        log_event(
            logging.INFO,
            f"Started ETL pipeline run for source '{source_name}'.",
            stage="INIT",
            context={"started_at": started.isoformat()},
        )
        return run, perf_start

    def complete_run(
        self,
        run_id: str,
        perf_start: float,
        *,
        records_extracted: int,
        records_valid: int,
        records_deduplicated: int,
        records_loaded: int,
        records_rejected: int,
        export_path: str | None = None,
        fail_on_threshold_breach: bool = False,
        reject_threshold_pct: float = 20.0,
    ) -> PipelineRun:
        """
        Determines final deterministic status:
        - FAILED if `fail_on_threshold_breach` is True and reject rate > threshold,
          or if extracted > 0 and 0 valid records could be loaded when all failed critically.
        - PARTIAL_SUCCESS if `records_rejected > 0` and `records_loaded > 0` (or all rejected
          into DLQ without fatal stage crash when extracted > 0 and loaded > 0).
        - SUCCESS if `records_rejected == 0`.
        """
        finished = datetime.now(UTC)
        duration_ms = max(1, int((time.perf_counter() - perf_start) * 1000))
        reject_pct = (records_rejected / max(records_extracted, 1)) * 100.0

        error_summary: str | None = None
        if (
            fail_on_threshold_breach
            and records_extracted > 0
            and reject_pct > reject_threshold_pct
        ):
            final_status = RunStatus.FAILED
            error_summary = (
                f"Critical reject threshold breached: {reject_pct:.2f}% > "
                f"{reject_threshold_pct:.2f}% ({records_rejected} rejected)."
            )
        elif records_extracted > 0 and records_valid == 0 and records_rejected > 0:
            final_status = RunStatus.FAILED
            error_summary = (
                f"All {records_rejected} extracted records failed validation "
                "and were routed to DLQ."
            )
        elif records_rejected > 0:
            final_status = RunStatus.PARTIAL_SUCCESS
            error_summary = (
                f"{records_rejected} record(s) routed to DLQ ({reject_pct:.2f}% reject rate)."
            )
        else:
            final_status = RunStatus.SUCCESS

        alert_needed = final_status == RunStatus.FAILED or (
            records_extracted > 0 and reject_pct > reject_threshold_pct
        )

        with self.db.session_scope() as session:
            persisted = session.get(PipelineRun, run_id)
            if persisted is None:
                raise RuntimeError(f"PipelineRun {run_id} not found in database.")
            persisted.status = final_status
            persisted.finished_at = finished
            persisted.duration_ms = duration_ms
            persisted.records_extracted = records_extracted
            persisted.records_valid = records_valid
            persisted.records_deduplicated = records_deduplicated
            persisted.records_loaded = records_loaded
            persisted.records_rejected = records_rejected
            persisted.export_path = export_path
            persisted.error_summary = error_summary
            persisted.alert_triggered = alert_needed
            session.add(persisted)
            updated = persisted

        log_event(
            logging.INFO,
            f"Completed ETL run with status {final_status.value} in {duration_ms}ms.",
            stage="COMPLETE",
            context={
                "status": final_status.value,
                "duration_ms": duration_ms,
                "records_extracted": records_extracted,
                "records_valid": records_valid,
                "records_deduplicated": records_deduplicated,
                "records_loaded": records_loaded,
                "records_rejected": records_rejected,
            },
        )
        return updated

    def fail_run(
        self,
        run_id: str,
        perf_start: float,
        error_message: str,
        *,
        records_extracted: int = 0,
        records_valid: int = 0,
        records_rejected: int = 0,
    ) -> PipelineRun:
        """Marks an active PipelineRun as FAILED upon an unrecoverable stage exception."""
        finished = datetime.now(UTC)
        duration_ms = max(1, int((time.perf_counter() - perf_start) * 1000))

        with self.db.session_scope() as session:
            persisted = session.get(PipelineRun, run_id)
            if persisted is None:
                raise RuntimeError(f"PipelineRun {run_id} not found in database.")
            persisted.status = RunStatus.FAILED
            persisted.finished_at = finished
            persisted.duration_ms = duration_ms
            persisted.records_extracted = records_extracted
            persisted.records_valid = records_valid
            persisted.records_rejected = records_rejected
            persisted.alert_triggered = True
            persisted.error_summary = error_message[:2000]
            session.add(persisted)
            updated = persisted

        log_event(
            logging.ERROR,
            f"ETL pipeline run failed: {error_message}",
            stage="FAILED",
            context={"duration_ms": duration_ms, "error": error_message},
        )
        return updated
