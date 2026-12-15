"""
Resilient HTTP REST API Connector supporting pagination, rate limiting,
Retry-After header compliance, exponential backoff + jitter (via tenacity/httpx),
and deterministic local mock mode.
"""
from __future__ import annotations

import json
import logging
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

import httpx
from tenacity import Retrying, retry_if_exception_type, stop_after_attempt

from pipeline.connectors.base import (
    BaseConnector,
    ExtractedBatch,
    MalformedRow,
    RateLimiter,
    compute_backoff_seconds,
)
from pipeline.observability.logger import log_event

RETRYABLE_STATUS_CODES = frozenset({429, 500, 502, 503, 504})


class TransientHttpError(Exception):
    """Internal exception triggering retry with optional Retry-After hint."""

    def __init__(
        self,
        message: str,
        *,
        status_code: int | None = None,
        retry_after: str | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.retry_after = retry_after


class RestApiConnector(BaseConnector):
    """Extracts paginated records from an external REST endpoint or local mock payload."""

    def __init__(
        self,
        *,
        base_url: str,
        endpoint: str = "/transactions",
        source_name: str = "rest_api",
        auth_token: str = "",
        timeout_seconds: float = 10.0,
        max_retries: int = 4,
        backoff_base_seconds: float = 0.5,
        backoff_max_seconds: float = 15.0,
        rate_limit_per_sec: float = 5.0,
        use_local_mock: bool = False,
        mock_payload_path: Path | None = None,
        http_client: httpx.Client | None = None,
        sleep_fn: Callable[[float], None] = time.sleep,
    ) -> None:
        self.base_url = base_url.rstrip("/")
        self.endpoint = "/" + endpoint.lstrip("/")
        self.source_name = source_name
        self.auth_token = auth_token
        self.timeout_seconds = timeout_seconds
        self.max_retries = max_retries
        self.backoff_base_seconds = backoff_base_seconds
        self.backoff_max_seconds = backoff_max_seconds
        self.use_local_mock = use_local_mock
        self.mock_payload_path = mock_payload_path
        self._http_client = http_client
        self._sleep_fn = sleep_fn
        self._rate_limiter = RateLimiter(rate_limit_per_sec, sleep_fn=sleep_fn)
        self.total_retries_performed: int = 0

    def extract(self) -> ExtractedBatch:
        if self.use_local_mock and self._http_client is None:
            return self._extract_from_local_mock()
        return self._extract_via_http()

    def _extract_from_local_mock(self) -> ExtractedBatch:
        if self.mock_payload_path is None or not self.mock_payload_path.exists():
            raise FileNotFoundError(
                f"Local mock payload file not found: {self.mock_payload_path}"
            )
        raw_content = json.loads(self.mock_payload_path.read_text(encoding="utf-8"))
        pages: list[dict[str, Any]]
        if isinstance(raw_content, dict) and isinstance(raw_content.get("pages"), list):
            pages = raw_content["pages"]
        elif isinstance(raw_content, dict):
            pages = [raw_content]
        elif isinstance(raw_content, list):
            pages = [{"items": raw_content, "next_page": None}]
        else:
            raise ValueError("Unsupported mock_api_payload.json root structure.")

        records: list[dict[str, Any]] = []
        malformed: list[MalformedRow] = []
        for idx, page in enumerate(pages, start=1):
            self._parse_page_items(page.get("items", []), idx, records, malformed)

        log_event(
            logging.INFO,
            f"Extracted {len(records)} records and {len(malformed)} malformed items from mock.",
            stage="EXTRACT",
            context={"pages": len(pages), "source": str(self.mock_payload_path)},
        )
        return ExtractedBatch(
            source_name=self.source_name,
            records=records,
            malformed_rows=malformed,
            metadata={"mode": "local_mock", "pages_fetched": len(pages)},
        )

    def _extract_via_http(self) -> ExtractedBatch:
        headers: dict[str, str] = {"Accept": "application/json"}
        if self.auth_token:
            headers["Authorization"] = f"Bearer {self.auth_token}"

        records: list[dict[str, Any]] = []
        malformed: list[MalformedRow] = []
        page_num: int | None = 1
        pages_fetched = 0

        owns_client = self._http_client is None
        client = self._http_client or httpx.Client(
            timeout=self.timeout_seconds,
            headers=headers,
        )

        try:
            while page_num is not None:
                payload = self._fetch_page_with_retry(client, page_num, headers)
                pages_fetched += 1

                if isinstance(payload, list):
                    self._parse_page_items(payload, page_num, records, malformed)
                    page_num = None
                elif isinstance(payload, dict):
                    raw_items = (
                        payload.get("items")
                        if "items" in payload
                        else payload.get("data", payload.get("results", []))
                    )
                    if not isinstance(raw_items, list):
                        malformed.append(
                            MalformedRow(
                                raw_payload={"page": page_num, "body": payload},
                                error_reason="API page payload 'items' is not a JSON list.",
                            )
                        )
                        break

                    self._parse_page_items(raw_items, page_num, records, malformed)
                    next_page = payload.get("next_page")
                    if isinstance(next_page, int) and next_page > page_num:
                        page_num = next_page
                    elif payload.get("has_more") is True:
                        page_num += 1
                    else:
                        page_num = None
                else:
                    malformed.append(
                        MalformedRow(
                            raw_payload={"page": page_num, "body": str(payload)},
                            error_reason="Unexpected non-object/non-array JSON root from API.",
                        )
                    )
                    break
        finally:
            if owns_client:
                client.close()

        log_event(
            logging.INFO,
            f"Extracted {len(records)} records across {pages_fetched} HTTP page(s).",
            stage="EXTRACT",
            context={
                "pages_fetched": pages_fetched,
                "retries_performed": self.total_retries_performed,
                "malformed_count": len(malformed),
            },
        )
        return ExtractedBatch(
            source_name=self.source_name,
            records=records,
            malformed_rows=malformed,
            metadata={
                "mode": "http",
                "pages_fetched": pages_fetched,
                "retries_performed": self.total_retries_performed,
            },
        )

    def _fetch_page_with_retry(
        self,
        client: httpx.Client,
        page_num: int,
        headers: dict[str, str],
    ) -> Any:
        url = f"{self.base_url}{self.endpoint}"

        def _wait_strategy(retry_state: Any) -> float:
            exc = retry_state.outcome.exception() if retry_state.outcome else None
            retry_after = exc.retry_after if isinstance(exc, TransientHttpError) else None
            # attempt_number starts at 1 on first failure
            delay = compute_backoff_seconds(
                retry_state.attempt_number - 1,
                base_seconds=self.backoff_base_seconds,
                max_seconds=self.backoff_max_seconds,
                retry_after_header=retry_after,
            )
            self.total_retries_performed += 1
            log_event(
                logging.WARNING,
                f"Transient API error on page {page_num}; retrying in {delay:.3f}s "
                f"(attempt {retry_state.attempt_number}/{self.max_retries}).",
                stage="EXTRACT",
                context={
                    "page": page_num,
                    "attempt": retry_state.attempt_number,
                    "delay_seconds": round(delay, 3),
                    "retry_after": retry_after,
                    "error": str(exc),
                },
            )
            return delay

        retrying = Retrying(
            stop=stop_after_attempt(self.max_retries + 1),
            retry=retry_if_exception_type(TransientHttpError),
            wait=_wait_strategy,
            sleep=self._sleep_fn,
            reraise=True,
        )

        for attempt in retrying:
            with attempt:
                self._rate_limiter.acquire()
                try:
                    response = client.get(
                        url,
                        params={"page": page_num},
                        headers=headers,
                    )
                except httpx.TransportError as exc:
                    raise TransientHttpError(
                        f"HTTP transport error fetching {url}: {exc}"
                    ) from exc

                if response.status_code in RETRYABLE_STATUS_CODES:
                    raise TransientHttpError(
                        f"HTTP {response.status_code} from {url}",
                        status_code=response.status_code,
                        retry_after=response.headers.get("Retry-After"),
                    )

                response.raise_for_status()
                return response.json()

        raise RuntimeError("Unreachable retry loop exit.")

    @staticmethod
    def _parse_page_items(
        items: list[Any],
        page_num: int,
        records: list[dict[str, Any]],
        malformed: list[MalformedRow],
    ) -> None:
        for idx, item in enumerate(items):
            if isinstance(item, dict):
                records.append(item)
            else:
                malformed.append(
                    MalformedRow(
                        raw_payload={"page": page_num, "index": idx, "raw_item": item},
                        error_reason=(
                            f"Expected JSON object in page {page_num} index {idx}, "
                            f"got {type(item).__name__}."
                        ),
                    )
                )
