"""Tabular normalization, deduplication, and derived financial metrics package."""

from pipeline.transformers.normalize import CuratedRecord, PolarsTransformer, TransformResult

__all__ = ["CuratedRecord", "PolarsTransformer", "TransformResult"]
