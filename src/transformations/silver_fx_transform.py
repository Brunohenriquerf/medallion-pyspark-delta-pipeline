"""Silver layer transformation: schema enforcement, deduplication, and Delta MERGE INTO."""

from __future__ import annotations

import logging

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

from src.config import PipelineConfig

logger = logging.getLogger(__name__)

BRONZE_FX_SCHEMA = StructType(
    [
        StructField("rate_date", StringType(), nullable=False),
        StructField("base_currency", StringType(), nullable=False),
        StructField("target_currency", StringType(), nullable=False),
        StructField("exchange_rate", DoubleType(), nullable=False),
        StructField("_batch_id", StringType(), nullable=False),
        StructField("_ingested_at", StringType(), nullable=False),
        StructField("_source_url", StringType(), nullable=True),
    ]
)


def clean_and_deduplicate(bronze_df: DataFrame) -> DataFrame:
    """Enforce types, compute deterministic hash, and deduplicate by composite natural key."""
    typed_df = (
        bronze_df.withColumn("rate_date", F.to_date(F.col("rate_date"), "yyyy-MM-dd"))
        .withColumn("base_currency", F.upper(F.trim(F.col("base_currency"))))
        .withColumn("target_currency", F.upper(F.trim(F.col("target_currency"))))
        .withColumn("exchange_rate", F.col("exchange_rate").cast("decimal(18, 6)"))
        .withColumn("_ingested_at", F.to_timestamp(F.col("_ingested_at")))
        .withColumn(
            "_record_hash",
            F.sha2(
                F.concat_ws(
                    "||",
                    F.col("rate_date").cast("string"),
                    F.col("base_currency"),
                    F.col("target_currency"),
                    F.col("exchange_rate").cast("string"),
                ),
                256,
            ),
        )
        .filter(F.col("rate_date").isNotNull() & (F.col("exchange_rate") > 0))
    )

    dedup_window = Window.partitionBy(
        "rate_date", "base_currency", "target_currency"
    ).orderBy(F.col("_ingested_at").desc(), F.col("_batch_id").desc())

    return (
        typed_df.withColumn("_row_num", F.row_number().over(dedup_window))
        .filter(F.col("_row_num") == 1)
        .drop("_row_num")
    )


def merge_to_silver(spark: SparkSession, config: PipelineConfig) -> DataFrame:
    """Read Bronze JSONL files and idempotently MERGE into the Silver Delta table."""
    bronze_glob = str(config.bronze_dir / "ingest_date=*" / "*.jsonl")
    raw_df = spark.read.schema(BRONZE_FX_SCHEMA).json(bronze_glob)
    staged_df = clean_and_deduplicate(raw_df)

    silver_path = str(config.silver_dir)
    if DeltaTable.isDeltaTable(spark, silver_path):
        logger.info("Executing Delta MERGE INTO %s", silver_path)
        delta_target = DeltaTable.forPath(spark, silver_path)
        (
            delta_target.alias("target")
            .merge(
                staged_df.alias("source"),
                """
                target.rate_date = source.rate_date
                AND target.base_currency = source.base_currency
                AND target.target_currency = source.target_currency
                """,
            )
            .whenMatchedUpdate(
                condition="source._ingested_at >= target._ingested_at AND source._record_hash <> target._record_hash",
                set={
                    "exchange_rate": "source.exchange_rate",
                    "_batch_id": "source._batch_id",
                    "_ingested_at": "source._ingested_at",
                    "_source_url": "source._source_url",
                    "_record_hash": "source._record_hash",
                },
            )
            .whenNotMatchedInsertAll()
            .execute()
        )
    else:
        logger.info("Initializing new Silver Delta table at %s", silver_path)
        (
            staged_df.write.format("delta")
            .mode("overwrite")
            .partitionBy("base_currency")
            .save(silver_path)
        )

    return spark.read.format("delta").load(silver_path)
