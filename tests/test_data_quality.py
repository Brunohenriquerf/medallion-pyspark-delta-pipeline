"""Unit tests for declarative Silver Data Quality checks."""

from src.quality.data_quality import validate_records_pure


def test_dq_passes_on_valid_records() -> None:
    records = [
        {"rate_date": "2026-03-01", "base_currency": "BRL", "target_currency": "USD", "exchange_rate": 0.195},
        {"rate_date": "2026-03-01", "base_currency": "BRL", "target_currency": "EUR", "exchange_rate": 0.180},
    ]
    results = validate_records_pure(records)
    assert all(check.passed for check in results)


def test_dq_detects_duplicates_and_non_positive_rates() -> None:
    records = [
        {"rate_date": "2026-03-01", "base_currency": "BRL", "target_currency": "USD", "exchange_rate": 0.195},
        {"rate_date": "2026-03-01", "base_currency": "BRL", "target_currency": "USD", "exchange_rate": -0.5},
    ]
    results = {c.check_name: c for c in validate_records_pure(records)}
    assert not results["unique_composite_key"].passed
    assert results["unique_composite_key"].failed_records == 1
    assert not results["positive_exchange_rate"].passed
    assert results["positive_exchange_rate"].failed_records == 1
