"""Curated Hive-style date-partitioned Parquet / CSV exporter powered by Polars."""
from __future__ import annotations

import logging
from pathlib import Path

import polars as pl

from pipeline.observability.logger import log_event


class ParquetExporter:
    """Exports curated Polars DataFrames partitioned by `event_date=YYYY-MM-DD`."""

    def __init__(self, export_dir: Path | str, *, fmt: str = "parquet") -> None:
        self.export_dir = Path(export_dir)
        self.fmt = fmt.lower()
        if self.fmt not in {"parquet", "csv"}:
            raise ValueError("fmt must be either 'parquet' or 'csv'.")

    def export(self, dataframe: pl.DataFrame, *, run_id: str) -> str | None:
        if dataframe.is_empty():
            return None

        self.export_dir.mkdir(parents=True, exist_ok=True)
        written_files: list[Path] = []

        if "event_date" in dataframe.columns:
            partitions = dataframe.partition_by("event_date", as_dict=True)
            for key_tuple, part_df in partitions.items():
                date_val = str(key_tuple[0])
                part_folder = self.export_dir / f"event_date={date_val}"
                part_folder.mkdir(parents=True, exist_ok=True)
                target = part_folder / f"run_{run_id}.{self.fmt}"
                self._write_frame(part_df, target)
                written_files.append(target)
        else:
            target = self.export_dir / f"run_{run_id}.{self.fmt}"
            self._write_frame(dataframe, target)
            written_files.append(target)

        log_event(
            logging.INFO,
            f"Exported curated dataset across {len(written_files)} partitioned {self.fmt} file(s).",
            stage="EXPORT",
            context={
                "export_dir": str(self.export_dir),
                "files": [str(p) for p in written_files],
            },
        )
        return str(self.export_dir)

    def _write_frame(self, df: pl.DataFrame, path: Path) -> None:
        if self.fmt == "parquet":
            df.write_parquet(path, compression="zstd")
        else:
            df.write_csv(path)
