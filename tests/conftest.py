"""Shared pytest fixtures for Observable ETL Pipeline unit and integration tests."""
from __future__ import annotations

from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from api.main import create_app
from pipeline.config import PipelineSettings
from pipeline.models import DatabaseManager

REPO_ROOT = Path(__file__).resolve().parent.parent
SAMPLE_CSV_PATH = REPO_ROOT / "sample_data" / "orders_batch_01.csv"
SAMPLE_MOCK_JSON_PATH = REPO_ROOT / "sample_data" / "mock_api_payload.json"


@pytest.fixture
def sample_csv_path() -> Path:
    return SAMPLE_CSV_PATH


@pytest.fixture
def sample_mock_json_path() -> Path:
    return SAMPLE_MOCK_JSON_PATH


@pytest.fixture
def test_settings(tmp_path: Path) -> PipelineSettings:
    db_file = tmp_path / "test_observable_etl.sqlite3"
    export_dir = tmp_path / "exports" / "curated"
    return PipelineSettings(
        DATABASE_URL=f"sqlite:///{db_file}",
        API_BASE_URL="https://api.partner-test.local/v1",
        API_MAX_RETRIES=3,
        API_BACKOFF_BASE_SECONDS=0.05,
        API_BACKOFF_MAX_SECONDS=1.0,
        API_RATE_LIMIT_PER_SEC=100.0,
        API_USE_LOCAL_MOCK=True,
        API_MOCK_PAYLOAD_PATH=SAMPLE_MOCK_JSON_PATH,
        REJECT_THRESHOLD_PCT=25.0,
        FAIL_ON_THRESHOLD_BREACH=False,
        ALERT_WEBHOOK_URL="",
        EXPORT_DIR=export_dir,
        EXPORT_PARQUET_ENABLED=True,
        LOG_LEVEL="INFO",
        LOG_JSON_FORMAT=True,
    )


@pytest.fixture
def db_manager(test_settings: PipelineSettings) -> DatabaseManager:
    manager = DatabaseManager(test_settings.database_url)
    manager.init_schema()
    return manager


@pytest.fixture
def api_client(
    db_manager: DatabaseManager,
    test_settings: PipelineSettings,
) -> TestClient:
    app = create_app(db_manager=db_manager, settings=test_settings)
    return TestClient(app)
