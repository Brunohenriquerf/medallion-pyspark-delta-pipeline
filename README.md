# Medallion PySpark & Delta Lake Pipeline — Incremental FX Analytics

[![CI](https://github.com/Brunohenriquerf/medallion-pyspark-delta-pipeline/actions/workflows/ci.yml/badge.svg)](https://github.com/Brunohenriquerf/medallion-pyspark-delta-pipeline/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/Python-3.11+-3776AB?logo=python&logoColor=white)
![PySpark](https://img.shields.io/badge/PySpark-3.5-E25A1C?logo=apachespark&logoColor=white)
![Delta Lake](https://img.shields.io/badge/Delta%20Lake-3.2-00ADD8)

End-to-end **Data Engineering pipeline** built with **PySpark** and **Delta Lake** implementing the **Medallion Architecture (Bronze → Silver → Gold)** over daily foreign exchange (FX) rates from the public [Frankfurter API](https://www.frankfurter.app/).

Designed with production patterns used in **Azure Databricks** & **Azure Data Factory** environments: watermark-based incremental ingestion, deterministic deduplication before `MERGE INTO`, automated Data Quality gates, and a BI-ready Star Schema.

---

## Architecture

```mermaid
flowchart LR
    API["Frankfurter FX API<br/>Public REST"] -->|"Incremental Watermark<br/>Retry & Backoff"| BRZ["Bronze Layer<br/>Raw JSONL + Metadata<br/>Partitioned by ingest_date"]
    BRZ -->|"PySpark Schema Enforcement<br/>ROW_NUMBER Dedup + Delta MERGE"| SLV["Silver Layer<br/>Delta Table: fx_rates<br/>Idempotent Upsert"]
    SLV -->|"Data Quality Gate<br/>Nulls, Uniqueness, Range"| DQ{"DQ Checks<br/>Pass?"}
    DQ -->|"Yes"| GLD["Gold Layer: Star Schema<br/>dim_currency, dim_date, fact_fx_rates<br/>7d/30d MA & Volatility"]
    DQ -->|"No"| FAIL["Fail Fast<br/>Structured DQ Report"]
    GLD --> BI["BI / Analytics<br/>Power BI / Databricks SQL"]
```

---

## Key Engineering Highlights

| Pattern | Implementation |
| :--- | :--- |
| **Incremental Watermark Ingestion** | Persists the last successfully ingested `rate_date` in `state/watermark.json` and only fetches new dates (with configurable lookback window for late-arriving corrections). |
| **Idempotent Upserts (`MERGE INTO`)** | Deduplicates incoming Bronze batches via `ROW_NUMBER() OVER (PARTITION BY rate_date, base_currency, target_currency ORDER BY _ingested_at DESC)` before executing a Delta Lake `MERGE INTO` with timestamp guards. |
| **Data Quality Gate** | Validates primary-key uniqueness, non-null constraints, domain rules (`rate > 0`), and row-count thresholds between Silver and Gold — halting the pipeline on critical failures. |
| **Dimensional Modeling (Gold)** | Builds a Star Schema (`dim_currency`, `dim_date`, `fact_fx_rates`) with PySpark Window functions computing `daily_pct_change`, `ma_7d`, `ma_30d`, and `volatility_30d`. |
| **CI & Reproducibility** | Includes `pytest` test suite, `Dockerfile`, and GitHub Actions CI workflow. |

---

## Project Structure

```text
medallion-pyspark-delta-pipeline/
├── .github/workflows/ci.yml          # Automated linting & unit tests
├── Dockerfile                        # Reproducible Python + Java + PySpark image
├── requirements.txt
├── src/
│   ├── config.py                     # Pipeline configuration & paths
│   ├── pipeline.py                   # End-to-end CLI entrypoint
│   ├── ingestion/
│   │   └── bronze_fx_ingest.py       # Incremental API extractor w/ retries & watermark
│   ├── transformations/
│   │   ├── spark_session.py          # Delta-configured SparkSession factory
│   │   ├── silver_fx_transform.py    # Schema enforcement, dedup & Delta MERGE INTO
│   │   └── gold_fx_star_schema.py    # Star schema + window analytics (MA/volatility)
│   └── quality/
│       └── data_quality.py           # Declarative DQ checks & structured report
└── tests/
    ├── test_ingestion.py             # Watermark & API payload parsing tests
    └── test_data_quality.py          # Pure-Python & DQ rule validation tests
```

---

## Running Locally

### 1. Local Python / PySpark
```bash
python -m venv .venv
source .venv/bin/activate  # Windows: .venv\Scripts\activate
pip install -r requirements.txt

# Run full incremental Bronze -> Silver -> DQ -> Gold pipeline
python -m src.pipeline --start-date 2026-01-01
```

### 2. Via Docker (includes Java 17 + PySpark + Delta Lake)
```bash
docker build -t medallion-fx-pipeline .
docker run --rm -v "$(pwd)/data:/app/data" medallion-fx-pipeline --start-date 2026-01-01
```

### 3. Run Tests
```bash
pytest -v
```

---

## Adapting to Azure Databricks + Azure Data Factory

- **Orchestration:** Trigger `bronze_fx_ingest.py` (or an ADF Copy Activity to ADLS Gen2 `/bronze`) followed by Databricks Workflow tasks running `silver_fx_transform.py` → `data_quality.py` → `gold_fx_star_schema.py`.
- **Storage:** Replace local `data/` paths in `src/config.py` with Unity Catalog Volumes or `abfss://<container>@<storage>.dfs.core.windows.net/`.
