"""
Batch validation engine separating valid Pydantic v2 records from rejected DLQ payloads.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass, field
from typing import Any

from pydantic import ValidationError

from pipeline.connectors.base import ExtractedBatch
from pipeline.observability.logger import log_event
from pipeline.validators.schemas import RawTransactionInput


@dataclass(frozen=True)
class RejectedRecord:
    """Structured rejection envelope ready for persistence into `dlq_records`."""

    raw_payload: dict[str, Any]
    error_reasons: list[str]
    stage: str = "VALIDATION"
    external_id_hint: str | None = None


@dataclass
class ValidationOutcome:
    """Partitioned output of valid schemas vs rejected DLQ envelopes."""

    valid_records: list[RawTransactionInput] = field(default_factory=list)
    rejected_records: list[RejectedRecord] = field(default_factory=list)


class ValidationEngine:
    """Executes row-level Pydantic v2 validation without failing healthy records."""

    def validate_batch(self, batch: ExtractedBatch) -> ValidationOutcome:
        valid: list[RawTransactionInput] = []
        rejected: list[RejectedRecord] = []

        # 1. Include parse-level malformed rows captured during extraction
        for malformed in batch.malformed_rows:
            rejected.append(
                RejectedRecord(
                    raw_payload=malformed.raw_payload,
                    error_reasons=[malformed.error_reason],
                    stage="EXTRACTION",
                    external_id_hint=malformed.external_id_hint,
                )
            )

        # 2. Validate structured rows against RawTransactionInput
        for raw_row in batch.records:
            hint_val = raw_row.get("external_id")
            hint = str(hint_val).strip()[:120] if hint_val else None
            try:
                validated = RawTransactionInput.model_validate(raw_row)
                valid.append(validated)
            except ValidationError as exc:
                reasons = self._format_pydantic_errors(exc)
                rejected.append(
                    RejectedRecord(
                        raw_payload=dict(raw_row),
                        error_reasons=reasons,
                        stage="VALIDATION",
                        external_id_hint=hint,
                    )
                )

        log_event(
            logging.INFO,
            f"Validation finished: {len(valid)} valid, {len(rejected)} routed to DLQ.",
            stage="VALIDATE",
            context={
                "total_seen": batch.total_seen,
                "valid_count": len(valid),
                "rejected_count": len(rejected),
            },
        )
        return ValidationOutcome(valid_records=valid, rejected_records=rejected)

    @staticmethod
    def _format_pydantic_errors(exc: ValidationError) -> list[str]:
        reasons: list[str] = []
        for err in exc.errors():
            loc_path = ".".join(str(part) for part in err.get("loc", ())) or "__root__"
            msg = err.get("msg", "Validation error")
            reasons.append(f"{loc_path}: {msg}")
        return reasons
