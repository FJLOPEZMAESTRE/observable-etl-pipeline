"""
SQLAlchemy 2.0 ORM models and database session management for PostgreSQL 16
(with seamless dialect compatibility for SQLite during isolated unit testing).
"""
from __future__ import annotations

import enum
import uuid
from collections.abc import Generator
from contextlib import contextmanager
from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

from sqlalchemy import (
    JSON,
    Boolean,
    CheckConstraint,
    DateTime,
    Enum,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    create_engine,
)
from sqlalchemy.engine import Engine
from sqlalchemy.orm import (
    DeclarativeBase,
    Mapped,
    Session,
    mapped_column,
    sessionmaker,
)


def utc_now() -> datetime:
    return datetime.now(UTC)


class Base(DeclarativeBase):
    """Declarative base for all ETL operational and curated tables."""


class RunStatus(str, enum.Enum):
    RUNNING = "RUNNING"
    SUCCESS = "SUCCESS"
    PARTIAL_SUCCESS = "PARTIAL_SUCCESS"
    FAILED = "FAILED"


class PipelineRun(Base):
    """Execution telemetry and lifecycle record for every ETL batch invocation."""

    __tablename__ = "pipeline_runs"

    run_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid.uuid4()),
    )
    source_name: Mapped[str] = mapped_column(String(120), nullable=False, index=True)
    status: Mapped[RunStatus] = mapped_column(
        Enum(RunStatus, native_enum=False, length=24),
        nullable=False,
        default=RunStatus.RUNNING,
        index=True,
    )
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        index=True,
    )
    finished_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
    )
    duration_ms: Mapped[int | None] = mapped_column(Integer, nullable=True)

    records_extracted: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    records_valid: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    records_deduplicated: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    records_loaded: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    records_rejected: Mapped[int] = mapped_column(Integer, nullable=False, default=0)

    alert_triggered: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    export_path: Mapped[str | None] = mapped_column(String(512), nullable=True)
    error_summary: Mapped[str | None] = mapped_column(Text, nullable=True)

    @property
    def reject_rate_pct(self) -> float:
        denominator = max(self.records_extracted, 1)
        return round((self.records_rejected / denominator) * 100.0, 2)


class DLQRecord(Base):
    """
    Dead-Letter Queue storage preserving rejected raw payloads and structured
    validation or parsing error reasons without aborting valid siblings.
    """

    __tablename__ = "dlq_records"

    id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid.uuid4()),
    )
    run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)
    source_name: Mapped[str] = mapped_column(String(120), nullable=False, index=True)
    external_id_hint: Mapped[str | None] = mapped_column(String(120), nullable=True, index=True)
    stage: Mapped[str] = mapped_column(String(40), nullable=False, default="VALIDATION")
    raw_payload: Mapped[dict[str, Any]] = mapped_column(JSON, nullable=False)
    error_reasons: Mapped[list[str]] = mapped_column(JSON, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
        index=True,
    )


class CuratedTransaction(Base):
    """
    Curated, normalized financial/order transaction table enforcing strict Decimal
    precision and idempotent upserts on business key `external_id`.
    """

    __tablename__ = "curated_transactions"
    __table_args__ = (
        UniqueConstraint("external_id", name="uq_curated_transactions_external_id"),
        CheckConstraint("unit_price > 0", name="ck_curated_unit_price_positive"),
        CheckConstraint("quantity >= 1", name="ck_curated_quantity_positive"),
        CheckConstraint("gross_amount >= 0", name="ck_curated_gross_non_negative"),
        CheckConstraint("net_amount_usd > 0", name="ck_curated_net_usd_positive"),
        Index("ix_curated_customer_event_ts", "customer_email", "event_timestamp_utc"),
    )

    id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        default=lambda: str(uuid.uuid4()),
    )
    external_id: Mapped[str] = mapped_column(String(80), nullable=False)
    source_name: Mapped[str] = mapped_column(String(120), nullable=False, index=True)
    last_run_id: Mapped[str] = mapped_column(String(36), nullable=False, index=True)

    customer_id: Mapped[str] = mapped_column(String(80), nullable=False, index=True)
    customer_email: Mapped[str] = mapped_column(String(254), nullable=False)
    product_sku: Mapped[str] = mapped_column(String(64), nullable=False, index=True)
    category: Mapped[str] = mapped_column(String(64), nullable=False)

    quantity: Mapped[int] = mapped_column(Integer, nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    unit_price: Mapped[Decimal] = mapped_column(Numeric(14, 2), nullable=False)
    discount_pct: Mapped[Decimal] = mapped_column(
        Numeric(5, 2),
        nullable=False,
        default=Decimal("0.00"),
    )
    fx_rate_to_usd: Mapped[Decimal] = mapped_column(Numeric(14, 6), nullable=False)
    gross_amount: Mapped[Decimal] = mapped_column(Numeric(16, 2), nullable=False)
    net_amount: Mapped[Decimal] = mapped_column(Numeric(16, 2), nullable=False)
    net_amount_usd: Mapped[Decimal] = mapped_column(Numeric(16, 2), nullable=False)

    payment_status: Mapped[str] = mapped_column(String(24), nullable=False, index=True)
    country_code: Mapped[str] = mapped_column(String(2), nullable=False)
    event_timestamp_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        index=True,
    )
    ingested_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
    )
    updated_at_utc: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        default=utc_now,
    )


class DatabaseManager:
    """Manages SQLAlchemy Engine, schema initialization, and transactional sessions."""

    def __init__(self, database_url: str) -> None:
        connect_args: dict[str, Any] = {}
        if database_url.startswith("sqlite"):
            connect_args["check_same_thread"] = False

        self.database_url = database_url
        self.engine: Engine = create_engine(
            database_url,
            pool_pre_ping=True,
            future=True,
            connect_args=connect_args,
        )
        self._session_factory = sessionmaker(
            bind=self.engine,
            autoflush=False,
            autocommit=False,
            expire_on_commit=False,
        )

    def init_schema(self) -> None:
        """Creates all operational and curated tables idempotently."""
        Base.metadata.create_all(bind=self.engine)

    @contextmanager
    def session_scope(self) -> Generator[Session, None, None]:
        """Provides an atomic transactional scope around a series of operations."""
        session = self._session_factory()
        try:
            yield session
            session.commit()
        except Exception:
            session.rollback()
            raise
        finally:
            session.close()
