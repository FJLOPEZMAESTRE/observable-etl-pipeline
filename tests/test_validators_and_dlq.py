"""
Tests for strict Pydantic v2 validation, parse-level malformed row isolation,
DLQ routing without aborting healthy siblings, and Polars deduplication/normalization.
"""
from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from pydantic import ValidationError
from sqlalchemy import select

from pipeline.config import PipelineSettings
from pipeline.connectors.csv_loader import CsvJsonFileConnector
from pipeline.models import CuratedTransaction, DatabaseManager, DLQRecord, RunStatus
from pipeline.runner import PipelineRunner
from pipeline.validators.schemas import RawTransactionInput


class TestSchemaValidationRules:
    def test_valid_multicurrency_record_normalizes_cleanly(self) -> None:
        rec = RawTransactionInput.model_validate(
            {
                "external_id": " tx-100 ",
                "customer_id": " cust-01 ",
                "customer_email": "  USER@Example.COM ",
                "product_sku": " sku-abc ",
                "category": "  industrial   sensors ",
                "quantity": "3",
                "unit_price": "150.25",
                "currency": "eur",
                "discount_pct": "10.0",
                "payment_status": "paid",
                "country_code": "es",
                "event_timestamp": "2026-12-10T12:00:00-04:00",
            }
        )
        assert rec.external_id == "TX-100"
        assert rec.customer_email == "user@example.com"
        assert rec.currency == "EUR"
        assert rec.fx_rate_to_usd == Decimal("0.920000")
        assert rec.event_timestamp.utcoffset() is not None
        assert rec.event_timestamp.hour == 16  # 12:00 -04:00 -> 16:00 UTC

    @pytest.mark.parametrize(
        "bad_patch,expected_field",
        [
            ({"unit_price": "-10.00"}, "unit_price"),
            ({"unit_price": "0"}, "unit_price"),
            ({"customer_email": "invalid-email"}, "customer_email"),
            ({"currency": "BTC"}, "currency"),
            ({"discount_pct": "95.00"}, "discount_pct"),
            ({"quantity": 0}, "quantity"),
            ({"fx_rate_to_usd": "1.25", "currency": "USD"}, "USD"),
            ({"event_timestamp": "2026-99-99T00:00:00Z"}, "event_timestamp"),
        ],
    )
    def test_invalid_fields_raise_validation_error(
        self,
        bad_patch: dict[str, object],
        expected_field: str,
    ) -> None:
        base = {
            "external_id": "TX-VALID-01",
            "customer_id": "CUST-01",
            "customer_email": "ops@company.com",
            "product_sku": "SKU-01",
            "quantity": 2,
            "unit_price": "49.99",
            "currency": "USD",
            "payment_status": "PAID",
            "country_code": "US",
            "event_timestamp": "2026-12-10T10:00:00Z",
        }
        base.update(bad_patch)
        with pytest.raises(ValidationError) as exc_info:
            RawTransactionInput.model_validate(base)
        assert expected_field in str(exc_info.value)


class TestBatchDLQRoutingAndDeduplication:
    def test_sample_csv_routes_invalid_and_malformed_rows_to_dlq_without_aborting_batch(
        self,
        db_manager: DatabaseManager,
        test_settings: PipelineSettings,
        sample_csv_path: Path,
    ) -> None:
        runner = PipelineRunner(db_manager, test_settings)
        connector = CsvJsonFileConnector(sample_csv_path)

        result = runner.execute(connector)
        run = result.run

        # sample_data/orders_batch_01.csv contains:
        # - 11 data rows total:
        #   * 7 valid rows (including TX-2026-1002 duplicated twice)
        #   * 3 schema-invalid rows (negative price, bad email, BTC currency)
        #   * 1 parse-level malformed CSV row (15 columns instead of 13)
        assert run.status == RunStatus.PARTIAL_SUCCESS
        assert run.records_extracted == 11
        assert run.records_valid == 7
        assert run.records_deduplicated == 1
        assert run.records_loaded == 6
        assert run.records_rejected == 4

        with db_manager.session_scope() as session:
            curated = list(session.scalars(select(CuratedTransaction)).all())
            dlq_entries = list(
                session.scalars(
                    select(DLQRecord).where(DLQRecord.run_id == run.run_id)
                ).all()
            )

        assert len(curated) == 6
        assert len(dlq_entries) == 4

        # Verify Polars kept the latest event for duplicated TX-2026-1002 (PAID, 10% discount)
        tx_1002 = next(c for c in curated if c.external_id == "TX-2026-1002")
        assert tx_1002.payment_status == "PAID"
        assert tx_1002.discount_pct == Decimal("10.00")
        # 2 * 310.00 = 620.00 gross -> -10% = 558.00 EUR -> / 0.92 = 606.52 USD
        assert tx_1002.gross_amount == Decimal("620.00")
        assert tx_1002.net_amount == Decimal("558.00")
        assert tx_1002.net_amount_usd == Decimal("606.52")

        # Verify DLQ contains both EXTRACTION and VALIDATION failure stages with clear reasons
        stages = {d.stage for d in dlq_entries}
        assert stages == {"EXTRACTION", "VALIDATION"}
        flattened_reasons = " | ".join(
            reason for d in dlq_entries for reason in d.error_reasons
        )
        assert "unit_price" in flattened_reasons
        assert "customer_email" in flattened_reasons
        assert "currency" in flattened_reasons
        assert "Malformed CSV row" in flattened_reasons

        # Verify partitioned Parquet export was generated
        assert run.export_path is not None
        parquet_files = list(Path(run.export_path).rglob("*.parquet"))
        assert len(parquet_files) >= 1
