"""
Lightweight, zero-dependency ETL Scheduler supporting both standard 5-field
Cron expressions (`minute hour day_of_month month day_of_week`) and fixed-interval
seconds, with overlap protection, structured JSON telemetry, and graceful shutdown.
"""
from __future__ import annotations

import logging
import signal
import threading
import time
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from types import FrameType

from pipeline.config import PipelineSettings
from pipeline.connectors.base import BaseConnector
from pipeline.models import DatabaseManager
from pipeline.observability.logger import log_event
from pipeline.runner import PipelineExecutionResult, PipelineRunner


def _parse_cron_field(token: str, min_val: int, max_val: int, field_name: str) -> set[int]:
    """Parses a single 5-field cron token (`*`, `*/n`, `a-b`, `a-b/n`, `a,b,c`)."""
    values: set[int] = set()
    for part in token.split(","):
        part = part.strip()
        if not part:
            raise ValueError(f"Empty token in cron {field_name} field.")

        step = 1
        if "/" in part:
            base_part, step_str = part.split("/", 1)
            if not step_str.isdigit() or int(step_str) <= 0:
                raise ValueError(f"Invalid step '/{step_str}' in cron {field_name}.")
            step = int(step_str)
        else:
            base_part = part

        if base_part == "*":
            start, end = min_val, max_val
        elif "-" in base_part:
            low_str, high_str = base_part.split("-", 1)
            start, end = int(low_str), int(high_str)
        else:
            start = end = int(base_part)
            if "/" in part:
                end = max_val

        if start < min_val or end > max_val or start > end:
            raise ValueError(
                f"Cron {field_name} range '{part}' out of bounds [{min_val}..{max_val}]."
            )

        for val in range(start, end + 1, step):
            # Normalize Sunday=7 -> 0 for day_of_week
            if field_name == "day_of_week" and val == 7:
                values.add(0)
            else:
                values.add(val)

    return values


@dataclass(frozen=True)
class CronExpression:
    """Compiled 5-field Cron schedule evaluated in UTC."""

    raw: str
    minutes: frozenset[int]
    hours: frozenset[int]
    days_of_month: frozenset[int]
    months: frozenset[int]
    days_of_week: frozenset[int]

    @classmethod
    def parse(cls, expression: str) -> CronExpression:
        parts = expression.strip().split()
        if len(parts) != 5:
            raise ValueError(
                f"Invalid cron expression '{expression}': expected 5 fields "
                "(minute hour day_of_month month day_of_week)."
            )
        return cls(
            raw=expression.strip(),
            minutes=frozenset(_parse_cron_field(parts[0], 0, 59, "minute")),
            hours=frozenset(_parse_cron_field(parts[1], 0, 23, "hour")),
            days_of_month=frozenset(_parse_cron_field(parts[2], 1, 31, "day_of_month")),
            months=frozenset(_parse_cron_field(parts[3], 1, 12, "month")),
            days_of_week=frozenset(_parse_cron_field(parts[4], 0, 7, "day_of_week")),
        )

    def matches(self, dt: datetime) -> bool:
        utc_dt = dt.astimezone(UTC)
        # In standard cron, Sunday=0, Monday=1..Saturday=6; Python weekday(): Monday=0..Sunday=6
        cron_dow = (utc_dt.weekday() + 1) % 7
        return (
            utc_dt.minute in self.minutes
            and utc_dt.hour in self.hours
            and utc_dt.day in self.days_of_month
            and utc_dt.month in self.months
            and cron_dow in self.days_of_week
        )

    def next_fire_after(self, after_dt: datetime) -> datetime:
        """Finds the next UTC minute strictly after `after_dt` matching this cron schedule."""
        candidate = after_dt.astimezone(UTC).replace(second=0, microsecond=0) + timedelta(
            minutes=1
        )
        max_horizon = candidate + timedelta(days=366 * 4)
        while candidate <= max_horizon:
            if candidate.month not in self.months:
                if candidate.month == 12:
                    candidate = candidate.replace(
                        year=candidate.year + 1, month=1, day=1, hour=0, minute=0
                    )
                else:
                    candidate = candidate.replace(
                        month=candidate.month + 1, day=1, hour=0, minute=0
                    )
                continue

            cron_dow = (candidate.weekday() + 1) % 7
            if (
                candidate.day not in self.days_of_month
                or cron_dow not in self.days_of_week
            ):
                candidate = (candidate + timedelta(days=1)).replace(hour=0, minute=0)
                continue

            if candidate.hour not in self.hours:
                candidate = (candidate + timedelta(hours=1)).replace(minute=0)
                continue

            if candidate.minute not in self.minutes:
                candidate += timedelta(minutes=1)
                continue

            return candidate

        raise ValueError(f"Cron expression '{self.raw}' did not match within 4 years.")


class PipelineScheduler:
    """
    Executes recurring ETL runs driven either by a 5-field Cron expression or a
    fixed interval in seconds, preventing concurrent overlapping runs.
    """

    def __init__(
        self,
        *,
        db: DatabaseManager,
        settings: PipelineSettings,
        connector_factory: Callable[[], BaseConnector],
        cron_expr: str = "",
        interval_seconds: int = 0,
        clock_fn: Callable[[], datetime] = lambda: datetime.now(UTC),
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        cleaned_cron = cron_expr.strip()
        if not cleaned_cron and interval_seconds <= 0:
            raise ValueError(
                "PipelineScheduler requires either a non-empty cron_expr or interval_seconds > 0."
            )

        self.db = db
        self.settings = settings
        self.connector_factory = connector_factory
        self.cron = CronExpression.parse(cleaned_cron) if cleaned_cron else None
        self.interval_seconds = interval_seconds
        self._clock_fn = clock_fn
        self._sleep_fn = sleep_fn
        self._stop_event = threading.Event()
        self._run_lock = threading.Lock()
        self.iterations_completed = 0

    def request_stop(self) -> None:
        """Signals the scheduler loop to exit cleanly after the current step."""
        self._stop_event.set()

    def install_signal_handlers(self) -> None:
        """Registers SIGINT / SIGTERM handlers for clean container shutdown."""

        def _handler(signum: int, _frame: FrameType | None) -> None:
            log_event(
                logging.INFO,
                f"Scheduler received signal {signum}; initiating graceful shutdown.",
                stage="SCHEDULER",
            )
            self.request_stop()

        signal.signal(signal.SIGINT, _handler)
        signal.signal(signal.SIGTERM, _handler)

    def run_loop(
        self,
        *,
        run_immediately: bool = False,
        max_iterations: int | None = None,
    ) -> list[PipelineExecutionResult]:
        """Runs the scheduled loop until stopped or `max_iterations` is reached."""
        results: list[PipelineExecutionResult] = []
        mode_desc = (
            f"cron='{self.cron.raw}'"
            if self.cron is not None
            else f"interval={self.interval_seconds}s"
        )
        log_event(
            logging.INFO,
            f"Starting ETL scheduler worker ({mode_desc}).",
            stage="SCHEDULER",
            context={"mode": mode_desc, "run_immediately": run_immediately},
        )

        if run_immediately and not self._stop_event.is_set():
            res = self._trigger_once()
            if res is not None:
                results.append(res)
            if max_iterations is not None and self.iterations_completed >= max_iterations:
                return results

        while not self._stop_event.is_set():
            wait_secs = self._seconds_until_next_tick()
            if not self._interruptible_wait(wait_secs):
                break

            res = self._trigger_once()
            if res is not None:
                results.append(res)

            if max_iterations is not None and self.iterations_completed >= max_iterations:
                break

        log_event(
            logging.INFO,
            f"ETL scheduler stopped cleanly after {self.iterations_completed} iteration(s).",
            stage="SCHEDULER",
        )
        return results

    def _seconds_until_next_tick(self) -> float:
        if self.cron is not None:
            now = self._clock_fn()
            next_dt = self.cron.next_fire_after(now)
            return max(0.0, (next_dt - now).total_seconds())
        return float(self.interval_seconds)

    def _interruptible_wait(self, total_seconds: float) -> bool:
        """Sleeps in short chunks so SIGTERM/stop requests interrupt promptly."""
        if total_seconds <= 0:
            return not self._stop_event.is_set()

        remaining = total_seconds
        chunk = 1.0
        while remaining > 0 and not self._stop_event.is_set():
            step = min(chunk, remaining)
            self._sleep_fn(step)
            remaining -= step
        return not self._stop_event.is_set()

    def _trigger_once(self) -> PipelineExecutionResult | None:
        if not self._run_lock.acquire(blocking=False):
            log_event(
                logging.WARNING,
                "Skipping scheduled tick because previous ETL run is still in progress.",
                stage="SCHEDULER",
            )
            return None

        try:
            runner = PipelineRunner(self.db, self.settings)
            connector = self.connector_factory()
            result = runner.execute(connector)
            self.iterations_completed += 1
            log_event(
                logging.INFO,
                f"Scheduled iteration #{self.iterations_completed} finished with "
                f"status={result.run.status.value}.",
                stage="SCHEDULER",
                context={
                    "iteration": self.iterations_completed,
                    "run_id": result.run.run_id,
                    "status": result.run.status.value,
                    "records_loaded": result.run.records_loaded,
                    "records_rejected": result.run.records_rejected,
                },
            )
            return result
        finally:
            self._run_lock.release()
