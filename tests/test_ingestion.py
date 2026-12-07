"""Unit tests for incremental watermark and Bronze payload normalization."""

from pathlib import Path

from src.ingestion.bronze_fx_ingest import (
    compute_fetch_window,
    normalize_api_payload,
    read_watermark,
    write_watermark,
)


def test_watermark_roundtrip(tmp_path: Path) -> None:
    wm_file = tmp_path / "state" / "watermark.json"
    assert read_watermark(wm_file, "2026-01-01") == "2026-01-01"

    write_watermark(wm_file, "2026-03-15", batch_id="abc123")
    assert read_watermark(wm_file, "2026-01-01") == "2026-03-15"


def test_compute_fetch_window_applies_lookback() -> None:
    start, end = compute_fetch_window("2026-03-10", "2026-03-20", lookback_days=3)
    assert start == "2026-03-07"
    assert end == "2026-03-20"


def test_normalize_api_payload_flattens_nested_rates() -> None:
    sample_payload = {
        "amount": 1.0,
        "base": "BRL",
        "start_date": "2026-03-01",
        "end_date": "2026-03-02",
        "rates": {
            "2026-03-01": {"USD": 0.195, "EUR": 0.180},
            "2026-03-02": {"USD": 0.197},
        },
    }
    rows = normalize_api_payload(
        raw_payload=sample_payload,
        batch_id="batch01",
        ingested_at_utc="2026-03-03T12:00:00+00:00",
        source_url="https://api.frankfurter.app/2026-03-01..2026-03-02",
    )
    assert len(rows) == 3
    assert rows[0]["rate_date"] == "2026-03-01"
    assert rows[0]["base_currency"] == "BRL"
    assert {r["target_currency"] for r in rows} == {"USD", "EUR"}
