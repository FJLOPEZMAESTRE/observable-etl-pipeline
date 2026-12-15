"""
Tests for CronExpression parsing, PipelineScheduler recurring execution
with idempotency, and Typer CLI (`init-db`, `run`, `runs`, `dlq`, `schedule`).
"""
from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest
from sqlalchemy import func, select
from typer.testing import CliRunner

from cli import cli_app
from pipeline.config import PipelineSettings, get_settings
from pipeline.connectors.csv_loader import CsvJsonFileConnector
from pipeline.models import CuratedTransaction, DatabaseManager, PipelineRun
from pipeline.scheduler import CronExpression, PipelineScheduler


class TestCronAndRecurringScheduler:
    def test_cron_expression_parsing_and_next_fire_calculation(self) -> None:
        cron = CronExpression.parse("*/15 8-18 * * 1-5")
        # Monday 2026-12-14 10:07:32 UTC -> next fire is 2026-12-14 10:15:00 UTC
        ref = datetime(2026, 12, 14, 10, 7, 32, tzinfo=UTC)
        nxt = cron.next_fire_after(ref)
        assert nxt == datetime(2026, 12, 14, 10, 15, 0, tzinfo=UTC)

        # Year-end rollover: 2026-12-31 23:55 UTC -> 2027-01-01 00:00 UTC
        yearly = CronExpression.parse("0 0 1 1 *")
        nye = datetime(2026, 12, 31, 23, 55, 0, tzinfo=UTC)
        assert yearly.next_fire_after(nye) == datetime(2027, 1, 1, 0, 0, 0, tzinfo=UTC)

    @pytest.mark.parametrize(
        "bad_cron",
        [
            "* * *",
            "65 * * * *",
            "* 25 * * *",
            "*/0 * * * *",
            "10-5 * * * *",
        ],
    )
    def test_invalid_cron_expressions_raise_value_error(self, bad_cron: str) -> None:
        with pytest.raises(ValueError):
            CronExpression.parse(bad_cron)

    def test_scheduler_executes_multiple_iterations_idempotently(
        self,
        db_manager: DatabaseManager,
        test_settings: PipelineSettings,
        sample_csv_path: Path,
    ) -> None:
        slept_chunks: list[float] = []
        scheduler = PipelineScheduler(
            db=db_manager,
            settings=test_settings,
            connector_factory=lambda: CsvJsonFileConnector(sample_csv_path),
            interval_seconds=30,
            sleep_fn=lambda secs: slept_chunks.append(secs),
        )

        results = scheduler.run_loop(run_immediately=True, max_iterations=2)

        assert len(results) == 2
        assert scheduler.iterations_completed == 2
        assert results[0].run.run_id != results[1].run.run_id
        assert sum(slept_chunks) == pytest.approx(30.0)

        with db_manager.session_scope() as session:
            runs_count = session.scalar(select(func.count()).select_from(PipelineRun))
            curated_count = session.scalar(
                select(func.count()).select_from(CuratedTransaction)
            )

        assert runs_count == 2
        # Despite 2 scheduled runs of 6 valid unique records each, curated table stays at 6
        assert curated_count == 6


class TestTyperCLICommands:
    def test_cli_run_runs_dlq_and_schedule_commands(
        self,
        tmp_path: Path,
        monkeypatch: pytest.MonkeyPatch,
        sample_csv_path: Path,
        sample_mock_json_path: Path,
    ) -> None:
        cli_db = tmp_path / "cli_test.sqlite3"
        monkeypatch.setenv("DATABASE_URL", f"sqlite:///{cli_db}")
        monkeypatch.setenv("EXPORT_DIR", str(tmp_path / "exports"))
        monkeypatch.setenv("API_USE_LOCAL_MOCK", "true")
        monkeypatch.setenv("API_MOCK_PAYLOAD_PATH", str(sample_mock_json_path))
        get_settings.cache_clear()

        runner = CliRunner()
        try:
            # 1. init-db
            res_init = runner.invoke(cli_app, ["init-db"])
            assert res_init.exit_code == 0
            assert "initialized successfully" in res_init.stdout

            # 2. on-demand run on sample CSV
            res_run = runner.invoke(
                cli_app,
                ["run", "--source", "csv", "--file", str(sample_csv_path)],
            )
            assert res_run.exit_code == 0
            assert "status=PARTIAL_SUCCESS" in res_run.stdout
            assert "loaded=6" in res_run.stdout
            assert "rejected=4" in res_run.stdout

            # 3. inspect runs from CLI
            res_runs = runner.invoke(cli_app, ["runs", "--limit", "5"])
            assert res_runs.exit_code == 0
            assert "PARTIAL_SUCCESS" in res_runs.stdout
            assert "orders_batch_01.csv" in res_runs.stdout

            # 4. inspect DLQ from CLI
            res_dlq = runner.invoke(cli_app, ["dlq", "--limit", "10"])
            assert res_dlq.exit_code == 0
            assert "TX-2026-BAD-PRICE" in res_dlq.stdout
            assert "Malformed CSV row" in res_dlq.stdout

            # 5. bounded scheduled run via CLI
            res_sched = runner.invoke(
                cli_app,
                [
                    "schedule",
                    "--interval",
                    "1",
                    "--source",
                    "rest_api",
                    "--max-iterations",
                    "1",
                ],
            )
            assert res_sched.exit_code == 0
            assert "[SCHEDULER DONE] Completed 1 scheduled execution(s)." in res_sched.stdout
        finally:
            get_settings.cache_clear()
