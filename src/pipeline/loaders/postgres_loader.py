"""
Transactional PostgreSQL loader performing idempotent `INSERT ... ON CONFLICT DO UPDATE`
upserts into `curated_transactions` and persisting rejected envelopes into `dlq_records`.
"""
from __future__ import annotations

import json
import logging
import uuid
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.orm import Session

from pipeline.models import CuratedTransaction, DatabaseManager, DLQRecord
from pipeline.observability.logger import log_event
from pipeline.transformers.normalize import CuratedRecord
from pipeline.validators.engine import RejectedRecord


@dataclass(frozen=True)
class LoadSummary:
    """Counts persisted atomically during the Load stage."""

    records_loaded: int
    dlq_records_saved: int


def _sanitize_json_payload(payload: dict[str, Any]) -> dict[str, Any]:
    """Ensures arbitrary raw dicts are 100% JSON-serializable before DB storage."""
    serialized = json.dumps(payload, default=str, ensure_ascii=False)
    parsed: dict[str, Any] = json.loads(serialized)
    return parsed


class PostgresLoader:
    """Atomically upserts curated transactions and writes DLQ records."""

    def __init__(self, db: DatabaseManager, *, batch_chunk_size: int = 500) -> None:
        self.db = db
        self.batch_chunk_size = batch_chunk_size

    def load_batch(
        self,
        *,
        run_id: str,
        source_name: str,
        curated_records: list[CuratedRecord],
        rejected_records: list[RejectedRecord],
    ) -> LoadSummary:
        now = datetime.now(UTC)

        with self.db.session_scope() as session:
            loaded_count = self._upsert_curated(session, curated_records, now)
            dlq_count = self._insert_dlq(
                session,
                run_id=run_id,
                source_name=source_name,
                rejected_records=rejected_records,
                now=now,
            )

        log_event(
            logging.INFO,
            f"Atomic DB load complete: {loaded_count} upserted, {dlq_count} written to DLQ.",
            stage="LOAD",
            context={
                "records_loaded": loaded_count,
                "dlq_records_saved": dlq_count,
            },
        )
        return LoadSummary(
            records_loaded=loaded_count,
            dlq_records_saved=dlq_count,
        )

    def _upsert_curated(
        self,
        session: Session,
        curated_records: list[CuratedRecord],
        now: datetime,
    ) -> int:
        if not curated_records:
            return 0

        dialect_name = session.bind.dialect.name if session.bind is not None else "postgresql"
        insert_fn = sqlite_insert if dialect_name == "sqlite" else pg_insert

        rows_to_upsert: list[dict[str, Any]] = [
            {
                "id": str(uuid.uuid4()),
                "external_id": rec["external_id"],
                "source_name": rec["source_name"],
                "last_run_id": rec["last_run_id"],
                "customer_id": rec["customer_id"],
                "customer_email": rec["customer_email"],
                "product_sku": rec["product_sku"],
                "category": rec["category"],
                "quantity": rec["quantity"],
                "currency": rec["currency"],
                "unit_price": rec["unit_price"],
                "discount_pct": rec["discount_pct"],
                "fx_rate_to_usd": rec["fx_rate_to_usd"],
                "gross_amount": rec["gross_amount"],
                "net_amount": rec["net_amount"],
                "net_amount_usd": rec["net_amount_usd"],
                "payment_status": rec["payment_status"],
                "country_code": rec["country_code"],
                "event_timestamp_utc": rec["event_timestamp_utc"],
                "ingested_at_utc": now,
                "updated_at_utc": now,
            }
            for rec in curated_records
        ]

        updatable_columns = (
            "source_name",
            "last_run_id",
            "customer_id",
            "customer_email",
            "product_sku",
            "category",
            "quantity",
            "currency",
            "unit_price",
            "discount_pct",
            "fx_rate_to_usd",
            "gross_amount",
            "net_amount",
            "net_amount_usd",
            "payment_status",
            "country_code",
            "event_timestamp_utc",
            "updated_at_utc",
        )

        for start in range(0, len(rows_to_upsert), self.batch_chunk_size):
            chunk = rows_to_upsert[start : start + self.batch_chunk_size]
            stmt = insert_fn(CuratedTransaction).values(chunk)
            upsert_stmt = stmt.on_conflict_do_update(
                index_elements=[CuratedTransaction.external_id],
                set_={col: getattr(stmt.excluded, col) for col in updatable_columns},
            )
            session.execute(upsert_stmt)

        return len(rows_to_upsert)

    @staticmethod
    def _insert_dlq(
        session: Session,
        *,
        run_id: str,
        source_name: str,
        rejected_records: list[RejectedRecord],
        now: datetime,
    ) -> int:
        if not rejected_records:
            return 0

        dlq_entities = [
            DLQRecord(
                id=str(uuid.uuid4()),
                run_id=run_id,
                source_name=source_name,
                external_id_hint=rej.external_id_hint,
                stage=rej.stage,
                raw_payload=_sanitize_json_payload(rej.raw_payload),
                error_reasons=list(rej.error_reasons),
                created_at=now,
            )
            for rej in rejected_records
        ]
        session.add_all(dlq_entities)
        return len(dlq_entities)
