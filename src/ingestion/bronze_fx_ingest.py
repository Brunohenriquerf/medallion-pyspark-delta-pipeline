"""Incremental Bronze ingestion from the Frankfurter FX Rates API."""

from __future__ import annotations

import json
import logging
import uuid
from datetime import date, datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from src.config import PipelineConfig

logger = logging.getLogger(__name__)


def build_http_session() -> requests.Session:
    """Create an HTTP session with exponential-backoff retry logic."""
    retry = Retry(
        total=4,
        backoff_factor=1.5,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
    )
    session = requests.Session()
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.headers.update({"User-Agent": "medallion-pyspark-delta-pipeline/1.0"})
    return session


def read_watermark(watermark_file: Path, fallback_start_date: str) -> str:
    """Return the last ingested ISO date or the configured fallback start date."""
    if not watermark_file.exists():
        return fallback_start_date
    payload = json.loads(watermark_file.read_text(encoding="utf-8"))
    return payload.get("last_rate_date", fallback_start_date)


def write_watermark(watermark_file: Path, last_rate_date: str, batch_id: str) -> None:
    """Atomically persist the latest successfully ingested rate_date."""
    watermark_file.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = watermark_file.with_suffix(".tmp")
    tmp_path.write_text(
        json.dumps(
            {
                "last_rate_date": last_rate_date,
                "last_batch_id": batch_id,
                "updated_at_utc": datetime.now(timezone.utc).isoformat(),
            },
            indent=2,
        ),
        encoding="utf-8",
    )
    tmp_path.replace(watermark_file)


def compute_fetch_window(
    watermark_date: str,
    end_date: str,
    lookback_days: int,
) -> tuple[str, str]:
    """Apply a small lookback window so late-arriving rate corrections are captured."""
    start_dt = date.fromisoformat(watermark_date) - timedelta(days=lookback_days)
    end_dt = date.fromisoformat(end_date)
    if start_dt > end_dt:
        start_dt = end_dt
    return start_dt.isoformat(), end_dt.isoformat()


def normalize_api_payload(
    raw_payload: dict[str, Any],
    batch_id: str,
    ingested_at_utc: str,
    source_url: str,
) -> list[dict[str, Any]]:
    """Flatten Frankfurter time-series JSON into Bronze JSONL records."""
    base_currency = raw_payload["base"]
    rates_by_date: dict[str, dict[str, float]] = raw_payload.get("rates", {})
    records: list[dict[str, Any]] = []

    for rate_date, currency_map in sorted(rates_by_date.items()):
        for target_currency, rate_value in sorted(currency_map.items()):
            records.append(
                {
                    "rate_date": rate_date,
                    "base_currency": base_currency,
                    "target_currency": target_currency,
                    "exchange_rate": float(rate_value),
                    "_batch_id": batch_id,
                    "_ingested_at": ingested_at_utc,
                    "_source_url": source_url,
                }
            )
    return records


def ingest_bronze(
    config: PipelineConfig,
    start_date: str | None = None,
    end_date: str | None = None,
) -> Path | None:
    """Fetch incremental FX rates and write partitioned JSONL to the Bronze layer."""
    resolved_end = end_date or date.today().isoformat()
    watermark = start_date or read_watermark(config.watermark_file, config.default_start_date)
    fetch_start, fetch_end = compute_fetch_window(
        watermark_date=watermark,
        end_date=resolved_end,
        lookback_days=config.lookback_days,
    )

    symbols = ",".join(config.target_currencies)
    url = f"{config.api_base_url}/{fetch_start}..{fetch_end}"
    params = {"from": config.base_currency, "to": symbols}

    logger.info("Fetching FX rates from %s (%s -> %s)", url, fetch_start, fetch_end)
    session = build_http_session()
    response = session.get(url, params=params, timeout=config.request_timeout_seconds)
    response.raise_for_status()

    batch_id = uuid.uuid4().hex[:12]
    ingested_at_utc = datetime.now(timezone.utc).isoformat()
    records = normalize_api_payload(
        raw_payload=response.json(),
        batch_id=batch_id,
        ingested_at_utc=ingested_at_utc,
        source_url=response.url,
    )

    if not records:
        logger.warning("No FX rate records returned for window %s..%s", fetch_start, fetch_end)
        return None

    ingest_partition = date.today().isoformat()
    output_dir = config.bronze_dir / f"ingest_date={ingest_partition}"
    output_dir.mkdir(parents=True, exist_ok=True)
    output_file = output_dir / f"fx_rates_{batch_id}.jsonl"

    with output_file.open("w", encoding="utf-8") as handle:
        for row in records:
            handle.write(json.dumps(row) + "\n")

    max_rate_date = max(row["rate_date"] for row in records)
    write_watermark(config.watermark_file, max_rate_date, batch_id)
    logger.info("Wrote %d Bronze records to %s (watermark=%s)", len(records), output_file, max_rate_date)
    return output_file
