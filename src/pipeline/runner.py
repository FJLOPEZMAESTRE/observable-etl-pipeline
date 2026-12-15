"""
End-to-end Observable ETL Orchestrator (Extract -> Validate -> Transform -> Load -> Alert).
"""
from __future__ import annotations

from dataclasses import dataclass

from pipeline.config import PipelineSettings, get_settings
from pipeline.connectors.base import BaseConnector
from pipeline.loaders.parquet_exporter import ParquetExporter
from pipeline.loaders.postgres_loader import PostgresLoader
from pipeline.models import DatabaseManager, PipelineRun
from pipeline.observability.alerts import AlertEvent, AlertManager
from pipeline.observability.logger import configure_logger, current_stage
from pipeline.observability.tracker import RunTracker
from pipeline.transformers.normalize import PolarsTransformer
from pipeline.validators.engine import ValidationEngine


@dataclass(frozen=True)
class PipelineExecutionResult:
    """Complete result envelope returned after executing an ETL batch run."""

    run: PipelineRun
    alert: AlertEvent | None


class PipelineRunner:
    """Coordinates connectors, validators, Polars transformers, DB upserts, and telemetry."""

    def __init__(
        self,
        db: DatabaseManager,
        settings: PipelineSettings | None = None,
        *,
        alert_manager: AlertManager | None = None,
    ) -> None:
        self.settings = settings or get_settings()
        configure_logger(
            level=self.settings.log_level,
            json_format=self.settings.log_json_format,
        )
        self.db = db
        self.tracker = RunTracker(db)
        self.validator = ValidationEngine()
        self.transformer = PolarsTransformer()
        self.loader = PostgresLoader(db)
        self.exporter = (
            ParquetExporter(self.settings.export_dir)
            if self.settings.export_parquet_enabled
            else None
        )
        self.alert_manager = alert_manager or AlertManager(
            reject_threshold_pct=self.settings.reject_threshold_pct,
            webhook_url=self.settings.alert_webhook_url,
            webhook_timeout_seconds=self.settings.alert_webhook_timeout_seconds,
        )

    def execute(
        self,
        connector: BaseConnector,
        *,
        raise_on_failure: bool = False,
    ) -> PipelineExecutionResult:
        """
        Runs the full E -> V -> T -> L cycle for `connector`, recording per-stage
        observability, DLQ isolation, idempotent upserts, and SLA alert evaluation.
        """
        run_record, perf_start = self.tracker.start_run(connector.source_name)
        extracted_count = 0
        valid_count = 0
        rejected_count = 0

        try:
            # 1. EXTRACT
            current_stage.set("EXTRACT")
            extracted_batch = connector.extract()
            extracted_count = extracted_batch.total_seen

            # 2. VALIDATE (partition healthy rows vs DLQ envelopes)
            current_stage.set("VALIDATE")
            validation = self.validator.validate_batch(extracted_batch)
            valid_count = len(validation.valid_records)
            rejected_count = len(validation.rejected_records)

            # 3. TRANSFORM (Polars normalization, UTC standardization, deduplication, FX USD)
            current_stage.set("TRANSFORM")
            transformed = self.transformer.transform(
                validation.valid_records,
                source_name=connector.source_name,
                run_id=run_record.run_id,
            )

            # 4. LOAD (Atomic PostgreSQL ON CONFLICT DO UPDATE + DLQ persistence)
            current_stage.set("LOAD")
            load_summary = self.loader.load_batch(
                run_id=run_record.run_id,
                source_name=connector.source_name,
                curated_records=transformed.records,
                rejected_records=validation.rejected_records,
            )

            # 5. OPTIONAL CURATED LAKEHOUSE EXPORT (Parquet)
            export_path: str | None = None
            if self.exporter is not None and not transformed.dataframe.is_empty():
                current_stage.set("EXPORT")
                export_path = self.exporter.export(
                    transformed.dataframe,
                    run_id=run_record.run_id,
                )

            # 6. COMPLETE RUN & EVALUATE ALERT SLAs
            current_stage.set("COMPLETE")
            completed_run = self.tracker.complete_run(
                run_record.run_id,
                perf_start,
                records_extracted=extracted_count,
                records_valid=valid_count,
                records_deduplicated=transformed.duplicates_removed,
                records_loaded=load_summary.records_loaded,
                records_rejected=load_summary.dlq_records_saved,
                export_path=export_path,
                fail_on_threshold_breach=self.settings.fail_on_threshold_breach,
                reject_threshold_pct=self.settings.reject_threshold_pct,
            )
            alert = self.alert_manager.evaluate_and_notify(completed_run)
            return PipelineExecutionResult(run=completed_run, alert=alert)

        except Exception as exc:
            failed_run = self.tracker.fail_run(
                run_record.run_id,
                perf_start,
                str(exc),
                records_extracted=extracted_count,
                records_valid=valid_count,
                records_rejected=rejected_count,
            )
            alert = self.alert_manager.evaluate_and_notify(failed_run)
            if raise_on_failure:
                raise
            return PipelineExecutionResult(run=failed_run, alert=alert)
