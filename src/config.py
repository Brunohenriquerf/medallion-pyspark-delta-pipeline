"""Centralized configuration for the Medallion PySpark & Delta Lake FX pipeline."""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path


@dataclass(frozen=True)
class PipelineConfig:
    """Configuration paths and parameters for Bronze, Silver, and Gold layers."""

    base_dir: Path = Path("data")
    api_base_url: str = "https://api.frankfurter.app"
    base_currency: str = "BRL"
    target_currencies: tuple[str, ...] = ("USD", "EUR", "GBP", "CAD", "AUD", "JPY")
    default_start_date: str = "2026-01-01"
    lookback_days: int = 3
    request_timeout_seconds: int = 20

    @property
    def bronze_dir(self) -> Path:
        return self.base_dir / "bronze" / "fx_rates"

    @property
    def silver_dir(self) -> Path:
        return self.base_dir / "silver" / "fx_rates"

    @property
    def gold_dir(self) -> Path:
        return self.base_dir / "gold"

    @property
    def watermark_file(self) -> Path:
        return self.base_dir / "state" / "watermark.json"


CURRENCY_METADATA: dict[str, tuple[str, str]] = {
    "BRL": ("Brazilian Real", "South America"),
    "USD": ("US Dollar", "North America"),
    "EUR": ("Euro", "Europe"),
    "GBP": ("British Pound Sterling", "Europe"),
    "CAD": ("Canadian Dollar", "North America"),
    "AUD": ("Australian Dollar", "Oceania"),
    "JPY": ("Japanese Yen", "Asia"),
}
