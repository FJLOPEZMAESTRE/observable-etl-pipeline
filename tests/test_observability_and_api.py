"""
Tests for PipelineRun lifecycle states (SUCCESS, PARTIAL_SUCCESS, FAILED),
threshold breach webhook alerting, and FastAPI observability endpoints.
"""
from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import httpx
from fastapi.testclient import TestClient

from pipeline.config import PipelineSettings
from pipeline.connectors.csv_loader import CsvJsonFileConnector
from pipeline.models import DatabaseManager, RunStatus
from pipeline.observability.alerts import AlertManager
from pipeline.runner import PipelineRunner


class TestObservabilityAndAlertThresholds:
    def test_clean_batch_achieves_success_without_alerts(
        self,
        db_manager: DatabaseManager,
        test_settings: PipelineSettings,
        tmp_path: Path,
    ) -> None:
        clean_csv = tmp_path / "clean_orders.csv"
        clean_csv.write_text(
            "external_id,customer_id,customer_email,product_sku,category,quantity,"
            "unit_price,currency,discount_pct,fx_rate_to_usd,payment_status,country_code,event_timestamp\n"
            "CLEAN-01,CUST-1,ok@corp.com,SKU-1,IOT,1,99.95,USD,0,1.0,PAID,US,2026-12-13T10:00:00Z\n",
            encoding="utf-8",
        )

        runner = PipelineRunner(db_manager, test_settings)
        result = runner.execute(CsvJsonFileConnector(clean_csv))

        assert result.run.status == RunStatus.SUCCESS
        assert result.run.records_rejected == 0
        assert result.run.alert_triggered is False
        assert result.alert is None

    def test_high_rejection_rate_triggers_warning_alert_and_webhook(
        self,
        db_manager: DatabaseManager,
        test_settings: PipelineSettings,
        sample_csv_path: Path,
    ) -> None:
        # sample_csv_path has 4 rejected out of 11 (36.36% > 25.0% threshold)
        dispatched_payloads: list[dict[str, Any]] = []

        def webhook_handler(request: httpx.Request) -> httpx.Response:
            dispatched_payloads.append(json.loads(request.content.decode("utf-8")))
            return httpx.Response(200, json={"received": True})

        webhook_client = httpx.Client(transport=httpx.MockTransport(webhook_handler))
        alert_mgr = AlertManager(
            reject_threshold_pct=25.0,
            webhook_url="https://hooks.alerts.local/etl",
            http_client=webhook_client,
        )

        runner = PipelineRunner(db_manager, test_settings, alert_manager=alert_mgr)
        result = runner.execute(CsvJsonFileConnector(sample_csv_path))

        assert result.run.status == RunStatus.PARTIAL_SUCCESS
        assert result.run.alert_triggered is True
        assert result.alert is not None
        assert result.alert.severity == "WARNING"
        assert result.alert.webhook_dispatched is True
        assert len(dispatched_payloads) == 1
        assert dispatched_payloads[0]["run_id"] == result.run.run_id
        assert dispatched_payloads[0]["records_rejected"] == 4


class TestFastApiControlPlane:
    def test_health_trigger_runs_and_dlq_endpoints(
        self,
        api_client: TestClient,
        sample_csv_path: Path,
    ) -> None:
        # 1. Healthcheck
        health_res = api_client.get("/health")
        assert health_res.status_code == 200
        assert health_res.json()["status"] == "ok"
        assert health_res.json()["database"] == "connected"

        # 2. Trigger CSV ETL Run via POST /runs
        post_csv = api_client.post(
            "/runs",
            json={"source": "csv", "file_path": str(sample_csv_path)},
        )
        assert post_csv.status_code == 201
        csv_run = post_csv.json()
        run_id = csv_run["run_id"]
        assert csv_run["status"] == "PARTIAL_SUCCESS"
        assert csv_run["records_loaded"] == 6
        assert csv_run["records_rejected"] == 4

        # 3. Trigger REST API Mock ETL Run via POST /runs
        post_api = api_client.post("/runs", json={"source": "rest_api"})
        assert post_api.status_code == 201
        api_run = post_api.json()
        assert api_run["status"] == "PARTIAL_SUCCESS"
        # mock_api_payload.json has 5 items across 2 pages: 1 bad discount (99.50%),
        # and API-TX-2026-5001 duplicated across page 1 & 2 => 3 unique loaded, 1 rejected
        assert api_run["records_extracted"] == 5
        assert api_run["records_deduplicated"] == 1
        assert api_run["records_loaded"] == 3
        assert api_run["records_rejected"] == 1

        # 4. List Runs & Retrieve Single Run
        list_res = api_client.get("/runs?status=PARTIAL_SUCCESS")
        assert list_res.status_code == 200
        assert len(list_res.json()) == 2

        detail_res = api_client.get(f"/runs/{run_id}")
        assert detail_res.status_code == 200
        assert detail_res.json()["run_id"] == run_id

        not_found = api_client.get("/runs/non-existent-uuid")
        assert not_found.status_code == 404

        # 5. Inspect DLQ filtered by run_id
        dlq_res = api_client.get(f"/dlq?run_id={run_id}")
        assert dlq_res.status_code == 200
        dlq_items = dlq_res.json()
        assert len(dlq_items) == 4
        assert all(item["run_id"] == run_id for item in dlq_items)

        # 6. Inspect Curated Warehouse (6 from CSV + 3 from REST API = 9 unique records)
        curated_res = api_client.get("/curated")
        assert curated_res.status_code == 200
        assert len(curated_res.json()) == 9
