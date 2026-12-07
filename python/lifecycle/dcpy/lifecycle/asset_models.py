"""Data models for lifecycle assets (products, templates, etc.)."""

from dataclasses import dataclass
from pathlib import Path

from dcpy.lifecycle.products import Product

__all__ = ["IngestTemplate", "Product"]


@dataclass
class IngestTemplate:
    """Represents an ingest template."""

    name: str
    path: Path
