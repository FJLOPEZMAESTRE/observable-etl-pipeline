"""Structured JSON logger enriched with run_id, stage, and source contextvars."""
from __future__ import annotations

import json
import logging
import sys
from contextvars import ContextVar
from datetime import UTC, datetime
from typing import Any

current_run_id: ContextVar[str | None] = ContextVar("current_run_id", default=None)
current_stage: ContextVar[str | None] = ContextVar("current_stage", default=None)
current_source: ContextVar[str | None] = ContextVar("current_source", default=None)


class StructuredJsonFormatter(logging.Formatter):
    """Formats Python LogRecords into single-line machine-parseable JSON events."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, Any] = {
            "timestamp": datetime.now(UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
            "run_id": getattr(record, "run_id", None) or current_run_id.get(),
            "stage": getattr(record, "stage", None) or current_stage.get(),
            "source_name": getattr(record, "source_name", None) or current_source.get(),
        }
        extra_context = getattr(record, "context", None)
        if isinstance(extra_context, dict):
            payload["context"] = extra_context
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str, ensure_ascii=False)


def configure_logger(level: str = "INFO", json_format: bool = True) -> logging.Logger:
    """Configures and returns the root `observable_etl` logger idempotently."""
    logger = logging.getLogger("observable_etl")
    logger.setLevel(getattr(logging, level.upper(), logging.INFO))
    logger.propagate = False

    if not logger.handlers:
        handler = logging.StreamHandler(sys.stdout)
        if json_format:
            handler.setFormatter(StructuredJsonFormatter())
        else:
            handler.setFormatter(
                logging.Formatter("%(asctime)s [%(levelname)s] %(name)s: %(message)s")
            )
        logger.addHandler(handler)
    return logger


def log_event(
    level: int,
    message: str,
    *,
    stage: str | None = None,
    context: dict[str, Any] | None = None,
) -> None:
    """Helper emitting a structured log entry with optional stage and context dictionary."""
    logger = logging.getLogger("observable_etl")
    if not logger.handlers:
        configure_logger()
    extra: dict[str, Any] = {}
    if stage is not None:
        extra["stage"] = stage
    if context is not None:
        extra["context"] = context
    logger.log(level, message, extra=extra)
