"""End-to-end CLI entrypoint for the Medallion PySpark & Delta Lake FX pipeline."""

from __future__ import annotations

import argparse
import logging

from src.config import PipelineConfig
from src.ingestion.bronze_fx_ingest import ingest_bronze
from src.quality.data_quality import enforce_silver_quality
from src.transformations.gold_fx_star_schema import write_gold_star_schema
from src.transformations.silver_fx_transform import merge_to_silver
from src.transformations.spark_session import create_spark_session


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Run Medallion PySpark + Delta FX pipeline")
    parser.add_argument("--start-date", default=None, help="Override watermark start date (YYYY-MM-DD)")
    parser.add_argument("--end-date", default=None, help="End date (YYYY-MM-DD, defaults to today)")
    parser.add_argument("--skip-ingest", action="store_true", help="Skip Bronze API ingestion")
    return parser.parse_args()


def main() -> None:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s | %(levelname)s | %(name)s | %(message)s",
    )
    args = parse_args()
    config = PipelineConfig()

    if not args.skip_ingest:
        ingest_bronze(config=config, start_date=args.start_date, end_date=args.end_date)

    spark = create_spark_session()
    try:
        silver_df = merge_to_silver(spark=spark, config=config)
        dq_results = enforce_silver_quality(silver_df)
        for check in dq_results:
            logging.info("DQ PASS | %s | %s", check.check_name, check.details)

        counts = write_gold_star_schema(spark=spark, silver_df=silver_df, config=config)
        logging.info("Pipeline completed successfully. Gold table counts: %s", counts)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
