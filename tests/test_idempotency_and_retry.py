"""
Tests for idempotent PostgreSQL/SQLAlchemy ON CONFLICT DO UPDATE upserts
and HTTP REST connector resilience (429 Retry-After, 503 exponential backoff, pagination).
"""
from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import httpx
from sqlalchemy import func, select

from pipeline.config import PipelineSettings
from pipeline.connectors.csv_loader import CsvJsonFileConnector
from pipeline.connectors.rest_api import RestApiConnector
from pipeline.models import CuratedTransaction, DatabaseManager, RunStatus
from pipeline.runner import PipelineRunner


class TestIdempotentUpserts:
    def test_re_executing_same_batch_produces_zero_duplicates_and_updates_existing_rows(
        self,
        db_manager: DatabaseManager,
        test_settings: PipelineSettings,
        sample_csv_path: Path,
        tmp_path: Path,
    ) -> None:
        runner = PipelineRunner(db_manager, test_settings)

        # First execution
        first_run = runner.execute(CsvJsonFileConnector(sample_csv_path)).run
        assert first_run.records_loaded == 6

        # Second identical execution
        second_run = runner.execute(CsvJsonFileConnector(sample_csv_path)).run
        assert second_run.records_loaded == 6

        with db_manager.session_scope() as session:
            total_curated = session.scalar(
                select(func.count()).select_from(CuratedTransaction)
            )
            tx_1001 = session.scalar(
                select(CuratedTransaction).where(
                    CuratedTransaction.external_id == "TX-2026-1001"
                )
            )

        assert total_curated == 6
        assert tx_1001 is not None
        assert tx_1001.last_run_id == second_run.run_id

        # Third execution with an updated status/quantity on TX-2026-1001 -> updates in place
        update_csv = tmp_path / "orders_update.csv"
        update_csv.write_text(
            "external_id,customer_id,customer_email,product_sku,category,quantity,"
            "unit_price,currency,discount_pct,fx_rate_to_usd,payment_status,country_code,event_timestamp\n"
            "TX-2026-1001,CUST-8801,ana.martinez@industrias-alfa.com,SKU-SENSOR-PRO,"
            "INDUSTRIAL_IOT,10,125.50,USD,0.00,1.000000,REFUNDED,US,2026-12-14T18:00:00Z\n",
            encoding="utf-8",
        )
        third_run = runner.execute(CsvJsonFileConnector(update_csv)).run
        assert third_run.status == RunStatus.SUCCESS

        with db_manager.session_scope() as session:
            final_count = session.scalar(
                select(func.count()).select_from(CuratedTransaction)
            )
            updated_tx = session.scalar(
                select(CuratedTransaction).where(
                    CuratedTransaction.external_id == "TX-2026-1001"
                )
            )

        assert final_count == 6
        assert updated_tx is not None
        assert updated_tx.quantity == 10
        assert updated_tx.payment_status == "REFUNDED"
        assert updated_tx.net_amount_usd == Decimal("1255.00")
        assert updated_tx.last_run_id == third_run.run_id


class TestHttpRetryRateLimitAndPagination:
    def test_rest_connector_retries_on_429_retry_after_and_503_then_paginates(
        self,
        db_manager: DatabaseManager,
        test_settings: PipelineSettings,
    ) -> None:
        recorded_sleeps: list[float] = []
        call_counts = {"page_1": 0, "page_2": 0}

        def mock_handler(request: httpx.Request) -> httpx.Response:
            page = request.url.params.get("page")
            if page == "1":
                call_counts["page_1"] += 1
                if call_counts["page_1"] == 1:
                    return httpx.Response(
                        429,
                        headers={"Retry-After": "1.75"},
                        json={"detail": "Rate limit exceeded"},
                    )
                if call_counts["page_1"] == 2:
                    return httpx.Response(
                        503,
                        json={"detail": "Upstream gateway temporarily unavailable"},
                    )
                return httpx.Response(
                    200,
                    json={
                        "items": [
                            {
                                "external_id": "HTTP-TX-01",
                                "customer_id": "CUST-501",
                                "customer_email": "a@partner.io",
                                "product_sku": "SKU-MOD-1",
                                "category": "CLOUD",
                                "quantity": 2,
                                "unit_price": "100.00",
                                "currency": "USD",
                                "payment_status": "PAID",
                                "country_code": "US",
                                "event_timestamp": "2026-12-13T10:00:00Z",
                            }
                        ],
                        "next_page": 2,
                    },
                )

            call_counts["page_2"] += 1
            return httpx.Response(
                200,
                json={
                    "items": [
                        {
                            "external_id": "HTTP-TX-02",
                            "customer_id": "CUST-502",
                            "customer_email": "b@partner.io",
                            "product_sku": "SKU-MOD-2",
                            "category": "CLOUD",
                            "quantity": 1,
                            "unit_price": "250.00",
                            "currency": "USD",
                            "payment_status": "CAPTURED",
                            "country_code": "US",
                            "event_timestamp": "2026-12-13T11:00:00Z",
                        }
                    ],
                    "next_page": None,
                },
            )

        mock_client = httpx.Client(transport=httpx.MockTransport(mock_handler))
        connector = RestApiConnector(
            base_url="https://api.partner-test.local/v1",
            max_retries=3,
            backoff_base_seconds=0.2,
            backoff_max_seconds=5.0,
            rate_limit_per_sec=1000.0,
            use_local_mock=False,
            http_client=mock_client,
            sleep_fn=lambda secs: recorded_sleeps.append(secs),
        )

        runner = PipelineRunner(db_manager, test_settings)
        result = runner.execute(connector)

        assert result.run.status == RunStatus.SUCCESS
        assert result.run.records_extracted == 2
        assert result.run.records_loaded == 2
        assert connector.total_retries_performed == 2
        assert call_counts == {"page_1": 3, "page_2": 1}
        # First retry sleep must honor Retry-After: 1.75s
        assert any(abs(s - 1.75) < 1e-6 for s in recorded_sleeps)

    def test_exhausted_retries_marks_pipeline_run_as_failed(
        self,
        db_manager: DatabaseManager,
        test_settings: PipelineSettings,
    ) -> None:
        always_503 = httpx.Client(
            transport=httpx.MockTransport(
                lambda _req: httpx.Response(503, json={"detail": "Outage"})
            )
        )
        connector = RestApiConnector(
            base_url="https://api.partner-test.local/v1",
            max_retries=2,
            backoff_base_seconds=0.01,
            rate_limit_per_sec=1000.0,
            use_local_mock=False,
            http_client=always_503,
            sleep_fn=lambda _s: None,
        )

        runner = PipelineRunner(db_manager, test_settings)
        result = runner.execute(connector)

        assert result.run.status == RunStatus.FAILED
        assert result.run.alert_triggered is True
        assert result.alert is not None
        assert result.alert.severity == "CRITICAL"
        assert "HTTP 503" in (result.run.error_summary or "")
