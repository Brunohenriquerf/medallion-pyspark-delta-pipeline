"""Gold layer dimensional Star Schema & financial window metrics."""

from __future__ import annotations

import logging

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F

from src.config import CURRENCY_METADATA, PipelineConfig

logger = logging.getLogger(__name__)


def build_dim_currency(spark: SparkSession) -> DataFrame:
    """Create the currency dimension table."""
    rows = [
        (code, name, region)
        for code, (name, region) in sorted(CURRENCY_METADATA.items())
    ]
    return spark.createDataFrame(rows, ["currency_code", "currency_name", "region"])


def build_dim_date(silver_df: DataFrame) -> DataFrame:
    """Create a calendar date dimension from observed FX dates."""
    return (
        silver_df.select("rate_date")
        .distinct()
        .withColumn("date_key", F.date_format("rate_date", "yyyyMMdd").cast("int"))
        .withColumn("year", F.year("rate_date"))
        .withColumn("quarter", F.quarter("rate_date"))
        .withColumn("month", F.month("rate_date"))
        .withColumn("month_name", F.date_format("rate_date", "MMMM"))
        .withColumn("day_of_week", F.dayofweek("rate_date"))
        .withColumn("is_weekend", F.dayofweek("rate_date").isin(1, 7))
        .orderBy("rate_date")
    )


def build_fact_fx_rates(silver_df: DataFrame) -> DataFrame:
    """Compute daily pct change, 7d/30d moving averages, and 30d rolling volatility."""
    pair_window = Window.partitionBy("base_currency", "target_currency").orderBy("rate_date")
    rolling_7d = pair_window.rowsBetween(-6, 0)
    rolling_30d = pair_window.rowsBetween(-29, 0)

    return (
        silver_df.withColumn("date_key", F.date_format("rate_date", "yyyyMMdd").cast("int"))
        .withColumn("rate_double", F.col("exchange_rate").cast("double"))
        .withColumn("prev_day_rate", F.lag("rate_double", 1).over(pair_window))
        .withColumn(
            "daily_pct_change",
            F.when(
                F.col("prev_day_rate").isNotNull() & (F.col("prev_day_rate") != 0),
                F.round(
                    ((F.col("rate_double") - F.col("prev_day_rate")) / F.col("prev_day_rate"))
                    * 100.0,
                    4,
                ),
            ),
        )
        .withColumn("ma_7d", F.round(F.avg("rate_double").over(rolling_7d), 6))
        .withColumn("ma_30d", F.round(F.avg("rate_double").over(rolling_30d), 6))
        .withColumn("volatility_30d", F.round(F.stddev("rate_double").over(rolling_30d), 6))
        .select(
            "date_key",
            "rate_date",
            "base_currency",
            "target_currency",
            "exchange_rate",
            "daily_pct_change",
            "ma_7d",
            "ma_30d",
            "volatility_30d",
            "_ingested_at",
        )
    )


def write_gold_star_schema(
    spark: SparkSession,
    silver_df: DataFrame,
    config: PipelineConfig,
) -> dict[str, int]:
    """Materialize Gold Delta tables (dim_currency, dim_date, fact_fx_rates)."""
    tables = {
        "dim_currency": build_dim_currency(spark),
        "dim_date": build_dim_date(silver_df),
        "fact_fx_rates": build_fact_fx_rates(silver_df),
    }
    row_counts: dict[str, int] = {}

    for table_name, df in tables.items():
        target_path = str(config.gold_dir / table_name)
        df.write.format("delta").mode("overwrite").option("overwriteSchema", "true").save(target_path)
        count = df.count()
        row_counts[table_name] = count
        logger.info("Materialized Gold table %s (%d rows) -> %s", table_name, count, target_path)

    return row_counts
