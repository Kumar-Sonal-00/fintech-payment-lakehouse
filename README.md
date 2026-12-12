# Fintech Payment & Settlement Lakehouse

## About the Project

In fintech payment and settlement pipelines, two operational challenges come up constantly:

1. **Dirty or duplicate event streams:** Upstream payment gateways and event producers can emit malformed or invalid transactions—such as non-positive/invalid amounts (INVALID_AMOUNT), missing merchant identifiers (MISSING_MERCHANT_ID), or unsupported currencies (UNSUPPORTED_CURRENCY)—as well as duplicate or out-of-order retries for the same event_id. Aborting an entire batch on a bad record delays settlement reporting, while blindly ingesting duplicates inflates transaction volume and revenue.
2. **Mutable merchant terms over time:** Merchants change tier, risk_rating, fee_bps, merchant_name, and country_code across snapshots. Overwriting dimension attributes in place rewrites history and makes historical fee calculations inaccurate.

This project implements a **Fintech Payment & Settlement Lakehouse** using **PySpark**, **Delta Lake**, **SQL**, **Databricks Asset Bundles**, and **GitHub Actions** CI to address both problems cleanly across a **Medallion Architecture** with explicit quarantine routing and **Slowly Changing Dimension Type 2 (SCD2)** tracking.

## Architecture & How the Pipeline Works

The lakehouse uses a **Medallion Architecture** with explicit quarantine routing so bad records are isolated with reason codes while valid payments continue through enrichment and dimensional modeling:

    [Raw Payment Events & Merchant Snapshots]
                        │
                        ▼
            ┌───────────────────────┐
            │   Bronze (Raw Delta)  │  <- Raw ingestion & source metadata
            └───────────┬───────────┘
                        │
                ┌───────┴───────┐
                ▼               ▼
        ┌───────────────┐ ┌─────────────────────────┐
        │ Silver        │ │ Quarantine Dataset      │
        │ (Cleaned &    │ │ (quarantine_reason:     │
        │  Deduplicated)│ │  INVALID_AMOUNT,        │
        └───────┬───────┘ │  MISSING_MERCHANT_ID,   │
                │         │  UNSUPPORTED_CURRENCY)  │
                ▼         └─────────────────────────┘
        ┌───────────────────────────────────────────┐
        │ Gold (Dimensional Model + SCD Type 2)     │
        │ - SCD Type 2 merchant dimension history   │
        │ - Enriched payment facts & fee estimates  │
        └───────────────────┬───────────────────────┘
                            │
                            ▼
             [Settlement, Finance, Risk & BI]

- **Bronze -> Silver (src/transformations/bronze_to_silver.py):** Evaluates incoming payment events against data quality checks, routes invalid rows to quarantine with explicit quarantine_reason codes (INVALID_AMOUNT, MISSING_MERCHANT_ID, UNSUPPORTED_CURRENCY) without failing the batch, and deduplicates valid events deterministically by event_id (event_version descending, \_ingested_at descending) so the latest valid version is retained.
- **Silver -> Gold (src/transformations/silver_to_gold.py):** Normalizes merchant snapshot batches (merchants_snapshot.csv, merchants_snapshot_batch2.csv), computes a SHA-256 attr_hash across tracked fields (merchant_name, tier, risk_rating, fee_bps, country_code), generates SCD Type 2 delta rows (is_current, effective_from, effective_to, merge_key) for Delta MERGE (apply_merchant_scd2), and enriches Silver payment events with current merchant attributes and estimated_fee_amount (ROUND(amount_clean \* (fee_bps / 10000.0), 4)).
- **DDL, Bundles & CI (sql/, databricks.yml, resources/, .github/workflows/):** Defines target Lakehouse tables/schemas, configures Databricks Asset Bundles, and runs automated CI checks alongside pytest unit tests and synthetic fixtures in sample_data/.

For deeper design notes, see docs/architecture.md.

## Repository Structure

    ├── .github/workflows/       # GitHub Actions CI validation workflows
    ├── docs/                    # Architecture and design documentation
    ├── resources/               # Databricks Asset Bundle job/resource definitions
    ├── sample_data/             # Synthetic JSON & CSV fixtures for unit tests
    ├── sql/                     # Warehouse and Lakehouse SQL DDL scripts
    ├── src/
    │   ├── common/              # Shared helpers and utilities
    │   └── transformations/     # Bronze-to-Silver and Silver-to-Gold PySpark pipelines
    ├── tests/                   # PyTest unit tests for DQ, deduplication, SCD2 & facts
    ├── databricks.yml           # Databricks Asset Bundle root configuration
    └── README.md

## Running Unit Tests Locally

### Linux / macOS / CI

    export PYTHONPATH=.
    pytest -v

### Windows (PowerShell)

    $env:PYTHONPATH = "."
    $env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"
    $env:HADOOP_HOME = "C:\hadoop"
    $env:SPARK_LOCAL_IP = "127.0.0.1"
    $env:PYSPARK_PYTHON = "C:\Python314\python.exe"
    $env:PYSPARK_DRIVER_PYTHON = "C:\Python314\python.exe"
    python -m pytest -v

(Note: Datasets in sample_data/ are synthetic test fixtures created for local verification and portfolio demonstration.)
