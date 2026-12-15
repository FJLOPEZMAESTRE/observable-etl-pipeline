"""Alert evaluator and safe webhook dispatcher for pipeline failures and DLQ spikes."""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

import httpx

from pipeline.models import PipelineRun, RunStatus
from pipeline.observability.logger import log_event


@dataclass(frozen=True)
class AlertEvent:
    """Immutable alert event emitted when a run fails or breaches rejection threshold."""

    run_id: str
    source_name: str
    severity: str
    reason: str
    status: str
    records_extracted: int
    records_rejected: int
    reject_rate_pct: float
    threshold_pct: float
    webhook_dispatched: bool
    emitted_at: str


class AlertManager:
    """Evaluates PipelineRun telemetry against quality SLAs and dispatches alerts."""

    def __init__(
        self,
        reject_threshold_pct: float = 20.0,
        webhook_url: str = "",
        webhook_timeout_seconds: float = 4.0,
        http_client: httpx.Client | None = None,
    ) -> None:
        self.reject_threshold_pct = reject_threshold_pct
        self.webhook_url = webhook_url.strip()
        self.webhook_timeout_seconds = webhook_timeout_seconds
        self._http_client = http_client

    def evaluate_and_notify(self, run: PipelineRun) -> AlertEvent | None:
        """
        Checks if `run` failed or if `records_rejected / max(records_extracted, 1) * 100`
        exceeds `reject_threshold_pct`. Logs a structured CRITICAL/WARNING alert and
        optionally dispatches a JSON webhook with a strict timeout.
        """
        reject_pct = (run.records_rejected / max(run.records_extracted, 1)) * 100.0
        is_failed = run.status == RunStatus.FAILED
        breached_threshold = (
            run.records_extracted > 0 and reject_pct > self.reject_threshold_pct
        )

        if not is_failed and not breached_threshold:
            return None

        if is_failed:
            severity = "CRITICAL"
            reason = (
                f"Pipeline execution failed for source '{run.source_name}': "
                f"{run.error_summary or 'Unknown fatal error'}"
            )
        else:
            severity = "WARNING"
            reason = (
                f"DLQ reject rate {reject_pct:.2f}% exceeded threshold "
                f"{self.reject_threshold_pct:.2f}% "
                f"({run.records_rejected}/{run.records_extracted} rejected)."
            )

        payload: dict[str, Any] = {
            "event": "etl_pipeline_alert",
            "run_id": run.run_id,
            "source_name": run.source_name,
            "severity": severity,
            "reason": reason,
            "status": run.status.value,
            "records_extracted": run.records_extracted,
            "records_loaded": run.records_loaded,
            "records_rejected": run.records_rejected,
            "reject_rate_pct": round(reject_pct, 2),
            "threshold_pct": self.reject_threshold_pct,
            "emitted_at": datetime.now(UTC).isoformat(),
        }

        log_level = logging.CRITICAL if severity == "CRITICAL" else logging.WARNING
        log_event(
            log_level,
            reason,
            stage="ALERTING",
            context=payload,
        )

        dispatched = False
        if self.webhook_url:
            dispatched = self._send_webhook_safely(payload)

        return AlertEvent(
            run_id=run.run_id,
            source_name=run.source_name,
            severity=severity,
            reason=reason,
            status=run.status.value,
            records_extracted=run.records_extracted,
            records_rejected=run.records_rejected,
            reject_rate_pct=round(reject_pct, 2),
            threshold_pct=self.reject_threshold_pct,
            webhook_dispatched=dispatched,
            emitted_at=str(payload["emitted_at"]),
        )

    def _send_webhook_safely(self, payload: dict[str, Any]) -> bool:
        """Posts alert payload to configured webhook without crashing on network errors."""
        try:
            if self._http_client is not None:
                response = self._http_client.post(
                    self.webhook_url,
                    json=payload,
                    timeout=self.webhook_timeout_seconds,
                )
            else:
                with httpx.Client(timeout=self.webhook_timeout_seconds) as client:
                    response = client.post(self.webhook_url, json=payload)
            response.raise_for_status()
            return True
        except Exception as exc:
            log_event(
                logging.ERROR,
                f"Failed to deliver alert webhook to {self.webhook_url}: {exc}",
                stage="ALERTING",
            )
            return False
