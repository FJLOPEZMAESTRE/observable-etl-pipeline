"""
Polars-powered normalization, UTC timestamp standardization, intra-batch
deduplication, and exact Decimal financial derivation.
"""
from __future__ import annotations

import logging
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import ROUND_HALF_UP, Decimal
from typing import TypedDict

import polars as pl

from pipeline.observability.logger import log_event
from pipeline.validators.schemas import RawTransactionInput

TWO_DECIMALS = Decimal("0.01")
SIX_DECIMALS = Decimal("0.000001")


def _q2(val: Decimal) -> Decimal:
    return val.quantize(TWO_DECIMALS, rounding=ROUND_HALF_UP)


def _q6(val: Decimal) -> Decimal:
    return val.quantize(SIX_DECIMALS, rounding=ROUND_HALF_UP)


class CuratedRecord(TypedDict):
    external_id: str
    source_name: str
    last_run_id: str
    customer_id: str
    customer_email: str
    product_sku: str
    category: str
    quantity: int
    currency: str
    unit_price: Decimal
    discount_pct: Decimal
    fx_rate_to_usd: Decimal
    gross_amount: Decimal
    net_amount: Decimal
    net_amount_usd: Decimal
    payment_status: str
    country_code: str
    event_timestamp_utc: datetime
    event_date: str


@dataclass
class TransformResult:
    """Output of the Polars transformation and deduplication stage."""

    records: list[CuratedRecord]
    dataframe: pl.DataFrame
    duplicates_removed: int


class PolarsTransformer:
    """Normalizes validated transactions, deduplicates by business key, and derives USD metrics."""

    def transform(
        self,
        valid_records: list[RawTransactionInput],
        *,
        source_name: str,
        run_id: str,
    ) -> TransformResult:
        if not valid_records:
            empty_df = pl.DataFrame(
                schema={
                    "external_id": pl.String,
                    "source_name": pl.String,
                    "last_run_id": pl.String,
                    "customer_id": pl.String,
                    "customer_email": pl.String,
                    "product_sku": pl.String,
                    "category": pl.String,
                    "quantity": pl.Int64,
                    "currency": pl.String,
                    "unit_price": pl.String,
                    "discount_pct": pl.String,
                    "fx_rate_to_usd": pl.String,
                    "gross_amount": pl.String,
                    "net_amount": pl.String,
                    "net_amount_usd": pl.String,
                    "payment_status": pl.String,
                    "country_code": pl.String,
                    "event_timestamp_iso": pl.String,
                    "event_date": pl.String,
                }
            )
            return TransformResult(records=[], dataframe=empty_df, duplicates_removed=0)

        # Stage into Polars DataFrame for vectorized string cleanup, ordering, and deduplication
        staged_rows = [
            {
                "row_idx": idx,
                "external_id": rec.external_id,
                "customer_id": rec.customer_id,
                "customer_email": rec.customer_email,
                "product_sku": rec.product_sku,
                "category": rec.category,
                "quantity": rec.quantity,
                "currency": rec.currency,
                "unit_price_str": str(rec.unit_price),
                "discount_pct_str": str(rec.discount_pct),
                "fx_rate_str": str(rec.fx_rate_to_usd or Decimal("1.000000")),
                "payment_status": rec.payment_status,
                "country_code": rec.country_code,
                "event_epoch_us": int(rec.event_timestamp.astimezone(UTC).timestamp() * 1_000_000),
                "event_timestamp_iso": rec.event_timestamp.astimezone(UTC).isoformat(),
            }
            for idx, rec in enumerate(valid_records)
        ]

        raw_df = pl.DataFrame(staged_rows)
        normalized_df = (
            raw_df.with_columns(
                pl.col("external_id").str.strip_chars().str.to_uppercase(),
                pl.col("customer_id").str.strip_chars().str.to_uppercase(),
                pl.col("customer_email").str.strip_chars().str.to_lowercase(),
                pl.col("product_sku").str.strip_chars().str.to_uppercase(),
                pl.col("category").str.strip_chars().str.to_uppercase(),
                pl.col("currency").str.strip_chars().str.to_uppercase(),
                pl.col("payment_status").str.strip_chars().str.to_uppercase(),
                pl.col("country_code").str.strip_chars().str.to_uppercase(),
            )
            .sort(["event_epoch_us", "row_idx"])
            .unique(subset=["external_id"], keep="last", maintain_order=True)
        )

        duplicates_removed = len(valid_records) - normalized_df.height

        curated_records: list[CuratedRecord] = []
        export_rows: list[dict[str, object]] = []

        for row in normalized_df.iter_rows(named=True):
            qty = int(row["quantity"])
            unit_price = _q2(Decimal(str(row["unit_price_str"])))
            discount_pct = _q2(Decimal(str(row["discount_pct_str"])))
            fx_rate = _q6(Decimal(str(row["fx_rate_str"])))

            gross_amount = _q2(Decimal(qty) * unit_price)
            discount_factor = (Decimal("100.00") - discount_pct) / Decimal("100.00")
            net_amount = _q2(gross_amount * discount_factor)
            net_amount_usd = _q2(net_amount / fx_rate)

            event_dt = datetime.fromisoformat(str(row["event_timestamp_iso"])).astimezone(UTC)
            event_date_str = event_dt.strftime("%Y-%m-%d")

            curated: CuratedRecord = {
                "external_id": str(row["external_id"]),
                "source_name": source_name,
                "last_run_id": run_id,
                "customer_id": str(row["customer_id"]),
                "customer_email": str(row["customer_email"]),
                "product_sku": str(row["product_sku"]),
                "category": str(row["category"]),
                "quantity": qty,
                "currency": str(row["currency"]),
                "unit_price": unit_price,
                "discount_pct": discount_pct,
                "fx_rate_to_usd": fx_rate,
                "gross_amount": gross_amount,
                "net_amount": net_amount,
                "net_amount_usd": net_amount_usd,
                "payment_status": str(row["payment_status"]),
                "country_code": str(row["country_code"]),
                "event_timestamp_utc": event_dt,
                "event_date": event_date_str,
            }
            curated_records.append(curated)

            export_rows.append(
                {
                    "external_id": curated["external_id"],
                    "source_name": source_name,
                    "last_run_id": run_id,
                    "customer_id": curated["customer_id"],
                    "customer_email": curated["customer_email"],
                    "product_sku": curated["product_sku"],
                    "category": curated["category"],
                    "quantity": qty,
                    "currency": curated["currency"],
                    "unit_price": str(unit_price),
                    "discount_pct": str(discount_pct),
                    "fx_rate_to_usd": str(fx_rate),
                    "gross_amount": str(gross_amount),
                    "net_amount": str(net_amount),
                    "net_amount_usd": str(net_amount_usd),
                    "payment_status": curated["payment_status"],
                    "country_code": curated["country_code"],
                    "event_timestamp_iso": event_dt.isoformat(),
                    "event_date": event_date_str,
                }
            )

        curated_df = pl.DataFrame(export_rows)
        log_event(
            logging.INFO,
            f"Transformed {len(curated_records)} unique records "
            f"(removed {duplicates_removed} intra-batch duplicate(s)).",
            stage="TRANSFORM",
            context={
                "input_valid": len(valid_records),
                "output_unique": len(curated_records),
                "duplicates_removed": duplicates_removed,
            },
        )
        return TransformResult(
            records=curated_records,
            dataframe=curated_df,
            duplicates_removed=duplicates_removed,
        )
