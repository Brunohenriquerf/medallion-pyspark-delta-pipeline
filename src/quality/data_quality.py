"""Declarative Data Quality gate executed between Silver and Gold layers."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Iterable, Mapping, Any


@dataclass(frozen=True)
class DQCheckResult:
    """Outcome of a single Data Quality assertion."""

    check_name: str
    passed: bool
    failed_records: int
    details: str


class DataQualityError(RuntimeError):
    """Raised when one or more critical Data Quality checks fail."""


def validate_records_pure(
    records: Iterable[Mapping[str, Any]],
    required_fields: tuple[str, ...] = ("rate_date", "base_currency", "target_currency", "exchange_rate"),
) -> list[DQCheckResult]:
    """Run core DQ checks on an iterable of dictionaries (Spark-independent for fast unit testing)."""
    rows = list(records)
    results: list[DQCheckResult] = []

    results.append(
        DQCheckResult(
            check_name="non_empty_dataset",
            passed=len(rows) > 0,
            failed_records=0 if rows else 1,
            details=f"Row count = {len(rows)}",
        )
    )

    null_failures = sum(
        1 for row in rows if any(row.get(field) in (None, "") for field in required_fields)
    )
    results.append(
        DQCheckResult(
            check_name="required_fields_not_null",
            passed=null_failures == 0,
            failed_records=null_failures,
            details=f"Rows missing required fields {required_fields}: {null_failures}",
        )
    )

    non_positive = sum(
        1
        for row in rows
        if row.get("exchange_rate") is None or float(row["exchange_rate"]) <= 0
    )
    results.append(
        DQCheckResult(
            check_name="positive_exchange_rate",
            passed=non_positive == 0,
            failed_records=non_positive,
            details=f"Rows with exchange_rate <= 0: {non_positive}",
        )
    )

    seen_keys: set[tuple[Any, Any, Any]] = set()
    duplicates = 0
    for row in rows:
        key = (row.get("rate_date"), row.get("base_currency"), row.get("target_currency"))
        if key in seen_keys:
            duplicates += 1
        else:
            seen_keys.add(key)

    results.append(
        DQCheckResult(
            check_name="unique_composite_key",
            passed=duplicates == 0,
            failed_records=duplicates,
            details=f"Duplicate (rate_date, base_currency, target_currency) keys: {duplicates}",
        )
    )

    return results


def enforce_silver_quality(silver_df: Any) -> list[DQCheckResult]:
    """Execute distributed PySpark DQ checks on the Silver DataFrame and fail fast on violations."""
    from pyspark.sql import functions as F

    total_rows = silver_df.count()
    null_rows = silver_df.filter(
        F.col("rate_date").isNull()
        | F.col("base_currency").isNull()
        | F.col("target_currency").isNull()
        | F.col("exchange_rate").isNull()
    ).count()
    non_positive_rows = silver_df.filter(F.col("exchange_rate") <= 0).count()
    duplicate_groups = (
        silver_df.groupBy("rate_date", "base_currency", "target_currency")
        .count()
        .filter(F.col("count") > 1)
        .count()
    )

    results = [
        DQCheckResult("non_empty_dataset", total_rows > 0, 0 if total_rows > 0 else 1, f"Total rows: {total_rows}"),
        DQCheckResult("required_fields_not_null", null_rows == 0, null_rows, f"Null key/rate rows: {null_rows}"),
        DQCheckResult("positive_exchange_rate", non_positive_rows == 0, non_positive_rows, f"Rates <= 0: {non_positive_rows}"),
        DQCheckResult("unique_composite_key", duplicate_groups == 0, duplicate_groups, f"Duplicate keys: {duplicate_groups}"),
    ]

    failed = [check for check in results if not check.passed]
    if failed:
        summary = "; ".join(f"{c.check_name} ({c.details})" for c in failed)
        raise DataQualityError(f"Silver Data Quality gate failed: {summary}")

    return results
