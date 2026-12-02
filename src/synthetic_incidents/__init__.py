"""Deterministic, offline synthetic incident fixtures."""

from .config import GeneratorConfig
from .generator import generate_dataset
from .models import SourceRecord, SyntheticDataset

__all__ = ["GeneratorConfig", "SourceRecord", "SyntheticDataset", "generate_dataset"]
