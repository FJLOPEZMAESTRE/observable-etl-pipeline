"""
Typer CLI for Observable ETL Pipeline.
Supports both `python -m src.cli <cmd>` and `python -m cli <cmd>`.

Commands:
  - init-db:      Initialize operational and curated PostgreSQL tables.
  - run:          Execute on-demand ETL job once (or periodically with --interval).
  - schedule:     Run dedicated recurring scheduler worker (5-field Cron or fixed interval).
  - runs:         Inspect recent PipelineRun telemetry records.
  - dlq:          Inspect Dead-Letter Queue rejected payloads and error reasons.
  - seed-samples: Verify sample CSV and mock API JSON payloads.
"""
from __future__ import annotations

import json
import sys
import time
from pathlib import Path

# Ensure `src/` is on sys.path even when invoked as `python -m src.cli` without PYTHONPATH
_SRC_DIR = str(Path(__file__).resolve().parent)
if _SRC_DIR not in sys.path:
    sys.path.insert(0, _SRC_DIR)

import typer  # noqa: E402
from sqlalchemy import select  # noqa: E402

from api.main import build_connector  # noqa: E402
from pipeline.config import get_settings  # noqa: E402
from pipeline.models import (  # noqa: E402
    DatabaseManager,
    DLQRecord,
    PipelineRun,
    RunStatus,
)
from pipeline.runner import PipelineRunner  # noqa: E402
from pipeline.scheduler import PipelineScheduler  # noqa: E402

cli_app = typer.Typer(
    name="observable-etl",
    help="Observable Multi-Source ETL Pipeline CLI (Extract -> Validate -> Transform -> Load).",
    no_args_is_help=True,
)


@cli_app.command("init-db")
def init_db_command() -> None:
    """Initializes PostgreSQL schema (pipeline_runs, dlq_records, curated_transactions)."""
    settings = get_settings()
    db = DatabaseManager(settings.database_url)
    db.init_schema()
    typer.echo("[OK] Database schema initialized successfully.")


@cli_app.command("run")
def run_command(
    source: str = typer.Option(
        "csv",
        "--source",
        "-s",
        help="Connector source to run: 'csv' or 'rest_api'.",
    ),
    file_path: str = typer.Option(
        "sample_data/orders_batch_01.csv",
        "--file",
        "-f",
        help="Path to CSV/JSON batch file when --source=csv.",
    ),
    interval_seconds: int = typer.Option(
        0,
        "--interval",
        "-i",
        min=0,
        help="Optional repeat interval in seconds for scheduled execution (0 = run once).",
    ),
) -> None:
    """Executes an on-demand E -> V -> T -> L pipeline run and prints telemetry."""
    settings = get_settings()
    db = DatabaseManager(settings.database_url)
    db.init_schema()
    runner = PipelineRunner(db, settings)

    while True:
        connector = build_connector(source, settings, file_path)
        result = runner.execute(connector)
        run = result.run
        typer.echo(
            f"[RUN {run.run_id}] source={run.source_name} | status={run.status.value} | "
            f"extracted={run.records_extracted} | valid={run.records_valid} | "
            f"deduped={run.records_deduplicated} | loaded={run.records_loaded} | "
            f"rejected={run.records_rejected} ({run.reject_rate_pct}%) | "
            f"duration={run.duration_ms}ms"
        )
        if result.alert is not None:
            typer.echo(
                f"  [ALERT:{result.alert.severity}] {result.alert.reason}",
                err=True,
            )

        if interval_seconds <= 0:
            if run.status == RunStatus.FAILED:
                raise typer.Exit(code=1)
            break

        time.sleep(interval_seconds)


@cli_app.command("schedule")
def schedule_command(
    cron_expr: str = typer.Option(
        "",
        "--cron",
        "-c",
        help="5-field UTC Cron schedule (e.g. '*/15 * * * *'). Overrides SCHEDULE_CRON.",
    ),
    interval_seconds: int = typer.Option(
        0,
        "--interval",
        "-i",
        min=0,
        help="Fixed interval in seconds without --cron (overrides SCHEDULE_INTERVAL_SECONDS).",
    ),
    source: str = typer.Option(
        "",
        "--source",
        "-s",
        help="Scheduled connector ('rest_api' or 'csv'). Defaults to SCHEDULE_SOURCE.",
    ),
    file_path: str = typer.Option(
        "",
        "--file",
        "-f",
        help="CSV/JSON batch path when source='csv'. Defaults to SCHEDULE_FILE_PATH.",
    ),
    run_on_startup: bool = typer.Option(
        True,
        "--run-on-startup/--no-run-on-startup",
        help="Execute an initial ETL pass immediately upon worker startup.",
    ),
    max_iterations: int = typer.Option(
        0,
        "--max-iterations",
        min=0,
        help="Stop automatically after N runs (0 = run indefinitely as daemon).",
    ),
) -> None:
    """Starts the recurring ETL scheduler worker using Cron or fixed-interval cadence."""
    settings = get_settings()
    resolved_cron = cron_expr.strip() or settings.schedule_cron.strip()
    resolved_interval = (
        interval_seconds
        if interval_seconds > 0
        else settings.schedule_interval_seconds
    )
    resolved_source = source.strip() or settings.schedule_source
    resolved_file = file_path.strip() or settings.schedule_file_path

    if (
        not resolved_cron
        and resolved_interval <= 0
        and not settings.schedule_enabled
    ):
        typer.echo(
            "[SCHEDULER IDLE] SCHEDULE_ENABLED=false and no --cron/--interval set. Exiting."
        )
        return

    if not resolved_cron and resolved_interval <= 0:
        resolved_interval = 300  # Safe default 5-minute cadence when SCHEDULE_ENABLED=true

    db = DatabaseManager(settings.database_url)
    db.init_schema()

    scheduler = PipelineScheduler(
        db=db,
        settings=settings,
        connector_factory=lambda: build_connector(
            resolved_source, settings, resolved_file
        ),
        cron_expr=resolved_cron,
        interval_seconds=resolved_interval,
    )
    if max_iterations == 0:
        scheduler.install_signal_handlers()

    results = scheduler.run_loop(
        run_immediately=run_on_startup,
        max_iterations=max_iterations if max_iterations > 0 else None,
    )
    typer.echo(f"[SCHEDULER DONE] Completed {len(results)} scheduled execution(s).")


@cli_app.command("runs")
def list_runs_command(
    limit: int = typer.Option(20, "--limit", "-n", min=1, max=200),
    status_filter: str | None = typer.Option(None, "--status", help="Filter by run status."),
) -> None:
    """Lists recent PipelineRun executions and quality metrics."""
    settings = get_settings()
    db = DatabaseManager(settings.database_url)
    db.init_schema()

    stmt = select(PipelineRun).order_by(PipelineRun.started_at.desc()).limit(limit)
    if status_filter:
        stmt = stmt.where(PipelineRun.status == RunStatus(status_filter.upper()))

    with db.session_scope() as session:
        runs = list(session.scalars(stmt).all())

    if not runs:
        typer.echo("No pipeline runs recorded yet.")
        return

    for r in runs:
        typer.echo(
            f"{r.started_at.isoformat()} | {r.run_id} | {r.status.value:<15} | "
            f"src={r.source_name:<24} | ext={r.records_extracted} "
            f"load={r.records_loaded} dlq={r.records_rejected} ({r.reject_rate_pct}%)"
        )


@cli_app.command("dlq")
def list_dlq_command(
    run_id: str | None = typer.Option(None, "--run-id", help="Filter DLQ by run_id."),
    limit: int = typer.Option(20, "--limit", "-n", min=1, max=200),
) -> None:
    """Inspects rejected records stored in the Dead-Letter Queue."""
    settings = get_settings()
    db = DatabaseManager(settings.database_url)
    db.init_schema()

    stmt = select(DLQRecord).order_by(DLQRecord.created_at.desc()).limit(limit)
    if run_id:
        stmt = stmt.where(DLQRecord.run_id == run_id)

    with db.session_scope() as session:
        items = list(session.scalars(stmt).all())

    if not items:
        typer.echo("Dead-Letter Queue is empty.")
        return

    for item in items:
        reasons = "; ".join(item.error_reasons)
        typer.echo(
            f"[{item.stage}] run={item.run_id} | hint={item.external_id_hint or 'N/A'} | "
            f"reasons={reasons} | raw={json.dumps(item.raw_payload, ensure_ascii=False)}"
        )


@cli_app.command("seed-samples")
def seed_samples_command(
    output_dir: Path = typer.Option(Path("sample_data"), "--output-dir"),
) -> None:
    """Verifies sample CSV and mock API JSON files in sample_data/."""
    output_dir.mkdir(parents=True, exist_ok=True)
    csv_file = output_dir / "orders_batch_01.csv"
    json_file = output_dir / "mock_api_payload.json"
    typer.echo(
        f"[OK] Sample datasets verified at: {csv_file} (exists={csv_file.exists()}), "
        f"{json_file} (exists={json_file.exists()})"
    )


if __name__ == "__main__":
    cli_app()
