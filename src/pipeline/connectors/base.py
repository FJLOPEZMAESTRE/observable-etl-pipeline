"""Base extractor abstractions, rate limiter, and backoff + jitter utilities."""
from __future__ import annotations

import random
import time
from abc import ABC, abstractmethod
from collections.abc import Callable
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True)
class MalformedRow:
    """Represents a row rejected during raw parsing before schema validation."""

    raw_payload: dict[str, Any]
    error_reason: str
    external_id_hint: str | None = None


@dataclass
class ExtractedBatch:
    """Output container from any source connector."""

    source_name: str
    records: list[dict[str, Any]] = field(default_factory=list)
    malformed_rows: list[MalformedRow] = field(default_factory=list)
    metadata: dict[str, Any] = field(default_factory=dict)

    @property
    def total_seen(self) -> int:
        return len(self.records) + len(self.malformed_rows)


class RateLimiter:
    """Token-interval rate limiter enforcing maximum requests per second."""

    def __init__(
        self,
        calls_per_second: float,
        *,
        clock_fn: Callable[[], float] = time.monotonic,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        if calls_per_second <= 0:
            raise ValueError("calls_per_second must be greater than 0.")
        self.min_interval = 1.0 / calls_per_second
        self._clock_fn = clock_fn
        self._sleep_fn = sleep_fn
        self._last_call_at: float | None = None

    def acquire(self) -> float:
        """Blocks if needed to respect rate limit; returns actual slept seconds."""
        now = self._clock_fn()
        slept = 0.0
        if self._last_call_at is not None:
            elapsed = now - self._last_call_at
            remaining = self.min_interval - elapsed
            if remaining > 0:
                self._sleep_fn(remaining)
                slept = remaining
                now = self._clock_fn()
        self._last_call_at = now
        return slept


def compute_backoff_seconds(
    attempt_index: int,
    *,
    base_seconds: float = 0.5,
    max_seconds: float = 15.0,
    retry_after_header: str | None = None,
    rng: Callable[[float, float], float] = random.uniform,
) -> float:
    """
    Computes wait duration before next retry:
    1. Honors numeric HTTP `Retry-After` header (clamped to `max_seconds * 2`) when supplied.
    2. Otherwise computes exponential backoff with full jitter in [0.5 * cap, cap].
    """
    if retry_after_header is not None:
        cleaned = retry_after_header.strip()
        try:
            parsed = float(cleaned)
            if parsed >= 0:
                return min(parsed, max_seconds * 2.0)
        except ValueError:
            pass

    exponential_cap = min(max_seconds, base_seconds * (2 ** max(0, attempt_index)))
    return rng(exponential_cap * 0.5, exponential_cap)


class BaseConnector(ABC):
    """Abstract base interface for all ETL extraction connectors."""

    source_name: str

    @abstractmethod
    def extract(self) -> ExtractedBatch:
        """Extracts raw dictionaries and captures parse-level malformed rows."""
