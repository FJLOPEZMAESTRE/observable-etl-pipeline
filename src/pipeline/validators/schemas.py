"""
Pydantic v2 schemas and domain quality rules for incoming transaction records.
"""
from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from decimal import Decimal, InvalidOperation
from typing import Any

from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    field_validator,
    model_validator,
)

SUPPORTED_CURRENCIES: dict[str, Decimal] = {
    "USD": Decimal("1.000000"),
    "EUR": Decimal("0.920000"),
    "VES": Decimal("52.450000"),
    "COP": Decimal("4150.000000"),
    "MXN": Decimal("20.150000"),
    "BRL": Decimal("5.850000"),
}

ALLOWED_PAYMENT_STATUSES = frozenset(
    {"PAID", "CAPTURED", "SETTLED", "PENDING", "AUTHORIZED", "REFUNDED"}
)

EMAIL_PATTERN = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,24}$")
COUNTRY_PATTERN = re.compile(r"^[A-Za-z]{2}$")
EXTERNAL_ID_PATTERN = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_\-:.]{1,79}$")


def _parse_decimal(value: Any, field_label: str) -> Decimal:
    if value is None or (isinstance(value, str) and not value.strip()):
        raise ValueError(f"{field_label} is required.")
    if isinstance(value, bool):
        raise ValueError(f"{field_label} cannot be boolean.")
    cleaned = str(value).strip().replace(",", "")
    try:
        dec = Decimal(cleaned)
    except InvalidOperation as exc:
        raise ValueError(f"Invalid decimal format for {field_label}: '{value}'.") from exc
    if not dec.is_finite():
        raise ValueError(f"{field_label} must be a finite decimal number.")
    return dec


class RawTransactionInput(BaseModel):
    """Strict Pydantic v2 contract for an extracted transaction/order record."""

    model_config = ConfigDict(str_strip_whitespace=True, extra="ignore")

    external_id: str = Field(..., min_length=2, max_length=80)
    customer_id: str = Field(..., min_length=2, max_length=80)
    customer_email: str = Field(..., min_length=5, max_length=254)
    product_sku: str = Field(..., min_length=2, max_length=64)
    category: str = Field(default="GENERAL", min_length=2, max_length=64)
    quantity: int = Field(..., ge=1, le=100_000)
    unit_price: Decimal
    currency: str = Field(..., min_length=3, max_length=3)
    discount_pct: Decimal = Field(default=Decimal("0.00"))
    fx_rate_to_usd: Decimal | None = Field(default=None)
    payment_status: str = Field(..., min_length=3, max_length=24)
    country_code: str = Field(default="US", min_length=2, max_length=2)
    event_timestamp: datetime

    @field_validator("external_id")
    @classmethod
    def validate_external_id(cls, value: str) -> str:
        normalized = value.strip().upper()
        if not EXTERNAL_ID_PATTERN.match(normalized):
            raise ValueError(
                f"external_id '{value}' contains invalid characters or length."
            )
        return normalized

    @field_validator("customer_id", "product_sku")
    @classmethod
    def normalize_identifiers(cls, value: str) -> str:
        cleaned = value.strip().upper()
        if not cleaned:
            raise ValueError("Identifier cannot be blank.")
        return cleaned

    @field_validator("category", mode="before")
    @classmethod
    def normalize_category(cls, value: Any) -> str:
        if value is None or str(value).strip() == "":
            return "GENERAL"
        return " ".join(str(value).strip().upper().split())

    @field_validator("customer_email")
    @classmethod
    def validate_email(cls, value: str) -> str:
        normalized = value.strip().lower()
        if not EMAIL_PATTERN.match(normalized):
            raise ValueError(f"Invalid email address format: '{value}'.")
        return normalized

    @field_validator("unit_price", mode="before")
    @classmethod
    def validate_unit_price(cls, value: Any) -> Decimal:
        dec = _parse_decimal(value, "unit_price")
        if dec <= Decimal("0.00"):
            raise ValueError("unit_price must be strictly greater than 0.")
        return dec

    @field_validator("discount_pct", mode="before")
    @classmethod
    def validate_discount_pct(cls, value: Any) -> Decimal:
        if value is None or str(value).strip() == "":
            return Decimal("0.00")
        dec = _parse_decimal(value, "discount_pct")
        if dec < Decimal("0.00") or dec > Decimal("90.00"):
            raise ValueError("discount_pct must be between 0.00 and 90.00.")
        return dec

    @field_validator("currency")
    @classmethod
    def validate_currency(cls, value: str) -> str:
        code = value.strip().upper()
        if code not in SUPPORTED_CURRENCIES:
            supported = ", ".join(sorted(SUPPORTED_CURRENCIES))
            raise ValueError(
                f"Unsupported currency '{value}'. Allowed ISO codes: {supported}."
            )
        return code

    @field_validator("fx_rate_to_usd", mode="before")
    @classmethod
    def validate_fx_rate(cls, value: Any) -> Decimal | None:
        if value is None or str(value).strip() == "":
            return None
        dec = _parse_decimal(value, "fx_rate_to_usd")
        if dec <= Decimal("0.000000"):
            raise ValueError("fx_rate_to_usd must be strictly greater than 0.")
        return dec

    @field_validator("payment_status")
    @classmethod
    def validate_payment_status(cls, value: str) -> str:
        status = value.strip().upper()
        if status not in ALLOWED_PAYMENT_STATUSES:
            allowed = ", ".join(sorted(ALLOWED_PAYMENT_STATUSES))
            raise ValueError(
                f"Invalid payment_status '{value}'. Allowed: {allowed}."
            )
        return status

    @field_validator("country_code", mode="before")
    @classmethod
    def validate_country_code(cls, value: Any) -> str:
        if value is None or str(value).strip() == "":
            return "US"
        cleaned = str(value).strip().upper()
        if not COUNTRY_PATTERN.match(cleaned):
            raise ValueError(f"country_code '{value}' must be a 2-letter ISO code.")
        return cleaned

    @field_validator("event_timestamp", mode="before")
    @classmethod
    def parse_and_validate_timestamp(cls, value: Any) -> datetime:
        if isinstance(value, datetime):
            dt = value
        elif isinstance(value, str) and value.strip():
            raw = value.strip()
            normalized_iso = raw.replace("Z", "+00:00").replace("/", "-")
            try:
                dt = datetime.fromisoformat(normalized_iso)
            except ValueError as exc:
                raise ValueError(
                    f"Unparseable ISO timestamp '{value}'."
                ) from exc
        else:
            raise ValueError("event_timestamp is required.")

        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=UTC)
        else:
            dt = dt.astimezone(UTC)

        max_allowed_future = datetime.now(UTC) + timedelta(days=2)
        if dt > max_allowed_future:
            raise ValueError(
                f"event_timestamp '{dt.isoformat()}' cannot be in the far future."
            )
        if dt.year < 2000:
            raise ValueError(
                f"event_timestamp '{dt.isoformat()}' precedes minimum year 2000."
            )
        return dt

    @model_validator(mode="after")
    def populate_and_verify_fx_rate(self) -> RawTransactionInput:
        if self.currency == "USD":
            if self.fx_rate_to_usd is not None and self.fx_rate_to_usd != Decimal("1"):
                raise ValueError("USD transactions must have fx_rate_to_usd equal to 1.0.")
            self.fx_rate_to_usd = Decimal("1.000000")
        elif self.fx_rate_to_usd is None:
            self.fx_rate_to_usd = SUPPORTED_CURRENCIES[self.currency]
        return self
