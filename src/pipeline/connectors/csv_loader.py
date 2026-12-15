"""
Fault-tolerant CSV / JSON / JSONL batch extractor.
Captures malformed lines (e.g., column count mismatch, corrupt JSON line) into
`ExtractedBatch.malformed_rows` so they land in DLQ without aborting valid siblings.
"""
from __future__ import annotations

import csv
import json
import logging
from pathlib import Path
from typing import Any

from pipeline.connectors.base import BaseConnector, ExtractedBatch, MalformedRow
from pipeline.observability.logger import log_event


class CsvJsonFileConnector(BaseConnector):
    """Extracts records from a local CSV, JSON, or JSONL file."""

    def __init__(
        self,
        file_path: Path | str,
        *,
        source_name: str | None = None,
    ) -> None:
        self.file_path = Path(file_path)
        self.source_name = source_name or f"file:{self.file_path.name}"

    def extract(self) -> ExtractedBatch:
        if not self.file_path.exists():
            raise FileNotFoundError(f"Input batch file does not exist: {self.file_path}")

        suffix = self.file_path.suffix.lower()
        if suffix == ".csv":
            batch = self._extract_csv()
        elif suffix in {".json", ".jsonl", ".ndjson"}:
            batch = self._extract_json_or_jsonl(is_jsonl=suffix != ".json")
        else:
            raise ValueError(
                f"Unsupported file extension '{suffix}'. Expected .csv, .json, or .jsonl."
            )

        log_event(
            logging.INFO,
            f"File extraction complete for '{self.file_path.name}': "
            f"{len(batch.records)} structured rows, {len(batch.malformed_rows)} malformed rows.",
            stage="EXTRACT",
            context={
                "file": str(self.file_path),
                "records": len(batch.records),
                "malformed_rows": len(batch.malformed_rows),
            },
        )
        return batch

    def _extract_csv(self) -> ExtractedBatch:
        records: list[dict[str, Any]] = []
        malformed: list[MalformedRow] = []

        with self.file_path.open("r", encoding="utf-8", newline="") as handle:
            reader = csv.reader(handle)
            try:
                raw_headers = next(reader)
            except StopIteration:
                return ExtractedBatch(
                    source_name=self.source_name,
                    records=[],
                    malformed_rows=[],
                    metadata={"file": str(self.file_path), "empty": True},
                )

            headers = [h.strip() for h in raw_headers]
            expected_cols = len(headers)

            for line_num, row in enumerate(reader, start=2):
                if not row or all(cell.strip() == "" for cell in row):
                    continue

                if len(row) != expected_cols:
                    hint = row[0].strip() if row and row[0].strip() else None
                    malformed.append(
                        MalformedRow(
                            raw_payload={
                                "_line_number": line_num,
                                "_expected_columns": expected_cols,
                                "_actual_columns": len(row),
                                "_raw_cells": row,
                            },
                            error_reason=(
                                f"Malformed CSV row at line {line_num}: expected "
                                f"{expected_cols} columns, got {len(row)}."
                            ),
                            external_id_hint=hint,
                        )
                    )
                    continue

                row_dict = {
                    headers[idx]: cell.strip() for idx, cell in enumerate(row)
                }
                records.append(row_dict)

        return ExtractedBatch(
            source_name=self.source_name,
            records=records,
            malformed_rows=malformed,
            metadata={"file": str(self.file_path), "format": "csv"},
        )

    def _extract_json_or_jsonl(self, *, is_jsonl: bool) -> ExtractedBatch:
        records: list[dict[str, Any]] = []
        malformed: list[MalformedRow] = []
        content = self.file_path.read_text(encoding="utf-8").strip()

        if not content:
            return ExtractedBatch(
                source_name=self.source_name,
                records=[],
                malformed_rows=[],
                metadata={"file": str(self.file_path), "empty": True},
            )

        if is_jsonl:
            for line_num, raw_line in enumerate(content.splitlines(), start=1):
                stripped = raw_line.strip()
                if not stripped:
                    continue
                try:
                    parsed = json.loads(stripped)
                    if isinstance(parsed, dict):
                        records.append(parsed)
                    else:
                        malformed.append(
                            MalformedRow(
                                raw_payload={"_line_number": line_num, "_value": parsed},
                                error_reason=f"JSONL line {line_num} is not a JSON object.",
                            )
                        )
                except json.JSONDecodeError as exc:
                    malformed.append(
                        MalformedRow(
                            raw_payload={"_line_number": line_num, "_raw_line": stripped},
                            error_reason=f"Invalid JSON syntax at line {line_num}: {exc.msg}",
                        )
                    )
            return ExtractedBatch(
                source_name=self.source_name,
                records=records,
                malformed_rows=malformed,
                metadata={"file": str(self.file_path), "format": "jsonl"},
            )

        parsed_root = json.loads(content)
        raw_list: list[Any]
        if isinstance(parsed_root, list):
            raw_list = parsed_root
        elif isinstance(parsed_root, dict):
            if "pages" in parsed_root and isinstance(parsed_root["pages"], list):
                raw_list = [
                    item
                    for page in parsed_root["pages"]
                    if isinstance(page, dict)
                    for item in page.get("items", [])
                ]
            else:
                raw_list = parsed_root.get(
                    "items",
                    parsed_root.get("records", parsed_root.get("data", [])),
                )
        else:
            raise ValueError("JSON batch root must be an array or object containing items.")

        for idx, entry in enumerate(raw_list):
            if isinstance(entry, dict):
                records.append(entry)
            else:
                malformed.append(
                    MalformedRow(
                        raw_payload={"_index": idx, "_value": entry},
                        error_reason=f"JSON item at index {idx} is not an object.",
                    )
                )

        return ExtractedBatch(
            source_name=self.source_name,
            records=records,
            malformed_rows=malformed,
            metadata={"file": str(self.file_path), "format": "json"},
        )
